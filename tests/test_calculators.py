import json
import math
import re
import unittest
from pathlib import Path

import numpy as np
import pytest

import toshi_hazard_post.calculators as calculators
from toshi_hazard_post.calculators import (
    SUM_BLOCK_SIZE,
    _block_weighted_sum,
    _block_weighted_sum_sq_dev,
    _blocked_sum,
    _composite_rate,
    composite_rate_bounds,
    cov,
    prob_to_rate,
    rate_to_prob,
)


def run_as_python(monkeypatch):
    """Replace every numba kernel in calculators with its plain Python function, so that a kernel and the helpers it
    calls all run in Python. Coverage cannot trace compiled code, and Python checks every array index where numba
    reads past the end of an array without an error."""
    for name, value in list(vars(calculators).items()):
        if hasattr(value, "py_func"):
            monkeypatch.setattr(calculators, name, value.py_func)


def aggs_of_values(values, weights, quantiles, **kwargs):
    """The mean, std and quantiles of values (level, branch), each branch its own component branch, so that the
    values are the composite rates."""
    nbranches = values.shape[1]
    index_table = np.arange(nbranches, dtype=np.uint32)[:, None]
    return calculators.composite_rate_aggs(index_table, values.T, weights, quantiles, [np.arange(nbranches)], **kwargs)


def mean_std(values, weights):
    mean, std, _ = aggs_of_values(values, weights, [])
    return mean, std


def weighted_quantiles(values, weights, quantiles, **kwargs):
    return aggs_of_values(values, weights, quantiles, **kwargs)[2]


def composite_rates(branch_index_table, component_rates):
    """The rates of the composite branches (level, composite branch), added in column order."""
    rates = np.zeros((component_rates.shape[1], len(branch_index_table)))
    for column in branch_index_table.T:
        rates = rates + component_rates[column].T
    return rates


class TestProbRate(unittest.TestCase):
    def setUp(self):
        self._probs = np.arange(0.1, 1.0, 0.1)
        self._inv_time = 5.5

        self._rates_file = Path(Path(__file__).parent, 'fixtures/calculators', 'rates.json')
        self._rates = np.array(json.loads(self._rates_file.read_text()))

    def test_prob_to_rate(self):

        rates = prob_to_rate(self._probs, self._inv_time)

        assert rates.shape == self._rates.shape
        assert np.allclose(rates, self._rates)

    def test_rate_to_prob(self):

        probs = rate_to_prob(self._rates, self._inv_time)

        assert probs.shape == self._probs.shape
        assert np.allclose(probs, self._probs)


@pytest.fixture
def weights_and_values():
    filepath = Path(__file__).parent / 'fixtures' / 'calculators' / 'weights_and_values.json'
    w_and_v = json.loads(filepath.read_text())
    weights = np.array(w_and_v['weights'])
    values = np.array(w_and_v['values'])
    # (level, branch)
    return weights, np.vstack((values, values * 2.0))


def fsum_mean_std(values, weights):
    """The weighted mean and std of each level, with exactly rounded sums."""
    sum_weights = math.fsum(weights)
    mean = [math.fsum(weights * level) / sum_weights for level in values]
    std = [
        math.sqrt(math.fsum(weights * (level - m) ** 2) / sum_weights) for level, m in zip(values, mean, strict=True)
    ]
    return np.array(mean), np.array(std)


# the kernels compiled, or run as plain Python (see run_as_python)
@pytest.fixture(params=["jit", "python"])
def kernel(request, monkeypatch):
    if request.param == "python":
        run_as_python(monkeypatch)


@pytest.mark.usefixtures("kernel")
class TestMeanStd:
    def test_stored_values(self, weights_and_values):
        weights, values = weights_and_values
        mean, std = mean_std(values, weights)

        assert mean == pytest.approx(np.array([4.48577620473112, 4.48577620473112 * 2.0]))
        assert std == pytest.approx(np.array([2.6294520822489, 2.6294520822489 * 2.0]))

    def test_matches_numpy(self):
        rng = np.random.default_rng(0)
        # (level, branch), with levels that differ by orders of magnitude like a hazard curve
        values = rng.random((5, 1000)) * np.logspace(-1, -7, 5)[:, None]
        weights = rng.random(1000)

        mean, std = mean_std(values, weights)

        mean_expected = np.average(values, weights=weights, axis=1)
        variance_expected = np.average((values - mean_expected[:, None]) ** 2, weights=weights, axis=1)
        assert mean.shape == std.shape == (5,)
        np.testing.assert_allclose(mean, mean_expected, rtol=1e-12)
        np.testing.assert_allclose(std, np.sqrt(variance_expected), rtol=1e-12)

    def test_weights_not_normalized(self, weights_and_values):
        weights, values = weights_and_values
        mean, std = mean_std(values, weights)
        mean_scaled, std_scaled = mean_std(values, weights * 7.0)

        assert mean_scaled == pytest.approx(mean)
        assert std_scaled == pytest.approx(std)

    # an infinite rate comes from a probability of 1.0. It is either in the block the deviations are taken from
    # (the first with weight, after a block without), or in a later block
    @pytest.mark.parametrize("position", [SUM_BLOCK_SIZE, SUM_BLOCK_SIZE + 3, 3 * SUM_BLOCK_SIZE - 1])
    def test_infinite_value_gives_infinite_mean(self, position):
        nbranches = 3 * SUM_BLOCK_SIZE
        values = np.vstack((np.linspace(1.0, 2.0, nbranches), np.linspace(1.0, 2.0, nbranches)))
        values[1, position] = np.inf
        weights = np.ones(nbranches)
        weights[:SUM_BLOCK_SIZE] = 0.0
        weights[position] = 1.0

        mean, std = mean_std(values, weights)

        assert mean[1] == np.inf
        assert np.isnan(std[1])
        # the other level is not affected
        assert mean[0] == pytest.approx(np.average(values[0], weights=weights), rel=1e-12)

    def test_std_much_smaller_than_mean(self):
        # the deviations are taken from a value near the mean, so they keep their precision
        rng = np.random.default_rng(4)
        values = 1e-3 + 1e-12 * rng.random((1, 10_000))
        weights = rng.random(10_000)

        mean, std = mean_std(values, weights)

        mean_expected, std_expected = fsum_mean_std(values, weights)
        np.testing.assert_allclose(mean, mean_expected, rtol=1e-14)
        np.testing.assert_allclose(std, std_expected, rtol=1e-13)

    # lengths either side of a whole number of blocks, and leading blocks with no weight, which cannot give the
    # value the deviations are taken from
    @pytest.mark.parametrize("nbranches", [1, 3, SUM_BLOCK_SIZE - 1, SUM_BLOCK_SIZE + 1, 4 * SUM_BLOCK_SIZE + 3])
    @pytest.mark.parametrize("zero_weight_blocks", [0, 2])
    def test_block_boundaries(self, nbranches, zero_weight_blocks):
        rng = np.random.default_rng(nbranches)
        values = np.exp(rng.normal(0.0, 1.0, (2, nbranches)))
        weights = rng.random(nbranches)
        weights[: zero_weight_blocks * SUM_BLOCK_SIZE] = 0.0
        if not weights.any():
            weights[-1] = 1.0

        mean, std = mean_std(values, weights)

        mean_expected, std_expected = fsum_mean_std(values, weights)
        np.testing.assert_allclose(mean, mean_expected, rtol=1e-14)
        np.testing.assert_allclose(std, std_expected, rtol=1e-13, atol=1e-300)

    def test_zero_mean(self, weights_and_values):
        weights, values = weights_and_values
        mean, std = mean_std(values * 0.0, weights)
        weighted_cov = cov(mean, std)
        assert (weighted_cov == 0).all()


def test_mean_std_rounding_error_does_not_grow_with_branches():
    # summing these branches one after the other gives a mean with a relative error of 9e-14
    rng = np.random.default_rng(0)
    values = rng.random((2, 1_000_000))
    weights = rng.random(1_000_000)

    mean, std = mean_std(values, weights)

    sum_weights = math.fsum(weights)
    mean_expected = [math.fsum(weights * level) / sum_weights for level in values]
    std_expected = [
        math.sqrt(math.fsum(weights * (level - m) ** 2) / sum_weights)
        for level, m in zip(values, mean_expected, strict=True)
    ]
    np.testing.assert_allclose(mean, mean_expected, rtol=2e-14)
    np.testing.assert_allclose(std, std_expected, rtol=2e-14)


# the lengths are either side of a whole number of blocks
@pytest.mark.parametrize("nterms", [0, 1, SUM_BLOCK_SIZE - 1, SUM_BLOCK_SIZE, 3 * SUM_BLOCK_SIZE + 7])
class TestBlockedSums:
    @pytest.fixture
    def weights_and_values(self, nterms):
        rng = np.random.default_rng(nterms)
        return rng.random(nterms), rng.random(nterms)

    @pytest.mark.parametrize("func", [_blocked_sum, _blocked_sum.py_func], ids=["jit", "python"])
    def test_blocked_sum(self, func, weights_and_values):
        _, values = weights_and_values
        assert func(values) == pytest.approx(math.fsum(values), rel=1e-14)

    @pytest.mark.parametrize("func", [_block_weighted_sum, _block_weighted_sum.py_func], ids=["jit", "python"])
    def test_block_weighted_sum(self, func, weights_and_values):
        weights, values = weights_and_values
        expected = math.fsum(weights * (values - 0.3))
        assert func(values, weights, 0, len(values), 0.3) == pytest.approx(expected, rel=1e-12, abs=1e-300)

    @pytest.mark.parametrize(
        "func", [_block_weighted_sum_sq_dev, _block_weighted_sum_sq_dev.py_func], ids=["jit", "python"]
    )
    def test_block_weighted_sum_sq_dev(self, func, weights_and_values):
        weights, values = weights_and_values
        expected = math.fsum(weights * ((values - 0.3) - 0.1) ** 2)
        assert func(values, weights, 0, len(values), 0.3, 0.1) == pytest.approx(expected, rel=1e-14, abs=1e-300)


def reference_weighted_quantiles(values, weights, quantiles):
    """The weighted quantile definition, by sorting every value of each level. Returns (quantile, level)."""
    wq = []
    for level in values:
        sorter = np.argsort(level, kind='stable')
        quantiles_at_values = np.cumsum(weights[sorter]) - 0.5 * weights[sorter]
        quantiles_at_values /= np.sum(weights)
        wq.append(np.interp(quantiles, quantiles_at_values, level[sorter]))
    return np.array(wq).T


def quantile_cases():
    """Awkward (values with shape (level, branch), weights) pairs, by name."""
    rng = np.random.default_rng(0)
    n = 3000
    weights = rng.random(n)
    lognormal = np.exp(rng.normal(0.0, 1.0, (3, n)))
    return {
        "hazard curve like": (lognormal * np.logspace(-1, -7, 3)[:, None], weights),
        "heavy skew": (np.exp(rng.normal(0.0, 4.0, (3, n))), weights),
        "one huge outlier": (np.concatenate([lognormal, np.full((3, 1), 1e12)], axis=1), np.append(weights, 0.5)),
        "two distant clusters": (1.0 + (rng.random((3, n)) > 0.5) + 1e-9 * rng.random((3, n)), weights),
        "many ties": (rng.integers(0, 20, (3, n)).astype(float), weights),
        "mostly zero": (lognormal * (rng.random((3, n)) > 0.9), weights),
        "all but one zero": (np.concatenate([np.zeros((3, n)), np.ones((3, 1))], axis=1), np.append(weights, 0.5)),
        "all equal": (np.full((3, n), 2.5), weights),
        "some zero weights": (lognormal, weights * (rng.random(n) > 0.3)),
        "few heavy weights": (lognormal, np.exp(rng.normal(0.0, 5.0, n))),
        "weights not normalized": (lognormal, weights * 7.0),
        "an infinite value": (np.concatenate([lognormal, np.full((3, 1), np.inf)], axis=1), np.append(weights, 0.5)),
        "negative values": (rng.normal(0.0, 1.0, (3, n)), weights),
        "5 branches": (rng.random((3, 5)), rng.random(5)),
        "2 branches": (rng.random((3, 2)), rng.random(2)),
        "1 branch": (rng.random((3, 1)), rng.random(1)),
    }


@pytest.mark.usefixtures("kernel")
class TestQuantiles:
    QUANTILES = [0.0, 0.001, 0.005, 0.025, 0.1, 0.25, 0.5, 0.75, 0.9, 0.975, 0.995, 0.999, 1.0]

    def test_weighted_quantiles(self):
        values = np.array([[1.0, 2.0, 3.0, 4.0, 5.0]])
        weights = np.array([1.0, 0.0, 0.0, 1.0, 1.0])

        quantiles = weighted_quantiles(values, weights, [0.5])

        # (quantile, level)
        assert quantiles.shape == (1, 1)
        assert quantiles[0, 0] == pytest.approx(4.0)

    def test_fixture(self):
        fixtures = Path(__file__).parent / 'fixtures' / 'calculators'
        weights = np.load(fixtures / 'weights.npy')
        # the fixture is stored as (branch, level)
        rates = np.load(fixtures / 'branch_rates.npy').T
        aggs_expected = np.load(fixtures / 'agg_0p2.npy')

        aggs = weighted_quantiles(rates, weights, [0.2])

        np.testing.assert_allclose(aggs, aggs_expected, verbose=True)

    # with the default sizes the values of a bin are sorted, with the smaller sizes the values of crowded bins are
    # put in bins again
    @pytest.mark.parametrize("nbins,sort_size", [(calculators.QUANTILE_NBINS, 4096), (64, 16), (4, 1)])
    @pytest.mark.parametrize("case", quantile_cases().keys())
    def test_matches_sorting_every_value(self, case, nbins, sort_size):
        values, weights = quantile_cases()[case]

        quantiles = weighted_quantiles(values, weights, self.QUANTILES, nbins=nbins, sort_size=sort_size)

        expected = reference_weighted_quantiles(values, weights, self.QUANTILES)
        assert quantiles.shape == (len(self.QUANTILES), values.shape[0])
        np.testing.assert_allclose(quantiles, expected, rtol=1e-10)

    @pytest.mark.parametrize("nbins,sort_size", [(calculators.QUANTILE_NBINS, 4096), (64, 16)])
    @pytest.mark.parametrize("case", quantile_cases().keys())
    def test_loose_bounds(self, case, nbins, sort_size):
        # the bounds only have to hold every value of a level: they set the bins, not the quantiles. Two component
        # branches that no composite branch uses, but which are listed in its column, widen them
        values, weights = quantile_cases()[case]
        nbranches = values.shape[1]
        smallest = values.min(axis=1)
        largest_finite = np.where(np.isinf(values), -np.inf, values).max(axis=1)
        widen = 0.5 * (1.0 + np.abs(smallest))
        component_rates = np.vstack((values.T, smallest - widen, largest_finite + widen))
        index_table = np.arange(nbranches, dtype=np.uint32)[:, None]

        _, _, quantiles = calculators.composite_rate_aggs(
            index_table, component_rates, weights, self.QUANTILES, [np.arange(nbranches + 2)],
            nbins=nbins, sort_size=sort_size,
        )  # fmt: skip

        expected = reference_weighted_quantiles(values, weights, self.QUANTILES)
        np.testing.assert_allclose(quantiles, expected, rtol=1e-10)

    def test_equal_values_are_in_branch_order(self):
        # the weight of the last of the equal values sets where interpolation to the next value starts, so
        # the quantile is different if the branches are in another order
        values = np.array([[0.0, 0.0, 0.0, 1.0]])
        weights = np.array([0.1, 0.2, 0.3, 0.4])
        reordered_weights = np.array([0.3, 0.2, 0.1, 0.4])

        quantiles = weighted_quantiles(values, weights, [0.6], nbins=4, sort_size=1)
        reordered = weighted_quantiles(values, reordered_weights, [0.6], nbins=4, sort_size=1)

        assert quantiles[0, 0] == pytest.approx(reference_weighted_quantiles(values, weights, [0.6])[0, 0])
        assert reordered[0, 0] == pytest.approx(reference_weighted_quantiles(values, reordered_weights, [0.6])[0, 0])
        assert quantiles[0, 0] != pytest.approx(reordered[0, 0])

    def test_quantiles_in_any_order(self):
        values, weights = quantile_cases()["hazard curve like"]

        quantiles = weighted_quantiles(values, weights, [0.9, 0.1, 0.5], nbins=64, sort_size=16)

        expected = reference_weighted_quantiles(values, weights, [0.9, 0.1, 0.5])
        np.testing.assert_allclose(quantiles, expected, rtol=1e-10)

    def test_does_not_change_arguments(self):
        values, weights = quantile_cases()["hazard curve like"]
        values_before, weights_before = values.copy(), weights.copy()

        weighted_quantiles(values, weights, self.QUANTILES, nbins=64, sort_size=16)

        assert np.array_equal(values, values_before)
        assert np.array_equal(weights, weights_before)


def test_quantiles_of_many_branches():
    # enough branches that the default sizes put the values in bins, with ties and levels of all zeros
    rng = np.random.default_rng(0)
    n = 200_000
    values = np.exp(rng.normal(0.0, 1.0, (4, n))) * np.logspace(-1, -7, 4)[:, None]
    values[2, rng.random(n) > 0.4] = 0.0
    values[3] = 0.0
    weights = rng.random(n)
    quantiles = [0.005, 0.01, 0.025, 0.5, 0.2, 0.8, 0.1, 0.9]

    wq = weighted_quantiles(values, weights, quantiles)

    np.testing.assert_allclose(wq, reference_weighted_quantiles(values, weights, quantiles), rtol=1e-10)


def composite_rate_case():
    """An index table with 3 columns drawing on separate component branches, and their component rates."""
    rng = np.random.default_rng(5)
    # 12 component branches x 5 levels, with zeros at the higher levels and one infinite rate
    component_rates = np.exp(rng.normal(0.0, 1.0, (12, 5))) * np.logspace(-1, -5, 5)[None, :]
    component_rates[rng.random((12, 5)) < 0.3] = 0.0
    component_rates[:, 4] = 0.0
    component_rates[5, 2] = np.inf
    return component_rates, [np.array([0, 1, 2, 3]), np.array([4, 5, 6, 7]), np.array([8, 9, 10, 11])]


def test_composite_rate_bounds_hold_every_composite_rate():
    component_rates, columns = composite_rate_case()
    rng = np.random.default_rng(6)
    # some of the combinations of one component branch from each column
    branch_index_table = np.stack([rng.choice(column, 20) for column in columns], axis=1)
    rates = composite_rates(branch_index_table, component_rates)

    lo, hi, hi_finite = composite_rate_bounds(columns, component_rates)

    assert np.all(lo <= rates.min(axis=1))
    assert np.all(hi >= rates.max(axis=1))
    assert np.all(hi_finite >= np.where(np.isinf(rates), -np.inf, rates).max(axis=1))


def test_composite_rate_bounds_are_exact_for_every_combination():
    component_rates, columns = composite_rate_case()
    branch_index_table = np.array(np.meshgrid(*columns, indexing='ij')).reshape(len(columns), -1).T
    rates = composite_rates(branch_index_table, component_rates)

    lo, hi, hi_finite = composite_rate_bounds(columns, component_rates)

    assert lo.tolist() == rates.min(axis=1).tolist()
    assert hi.tolist() == rates.max(axis=1).tolist()
    assert hi_finite.tolist() == np.where(np.isinf(rates), -np.inf, rates).max(axis=1).tolist()
    # the level with an infinite rate
    assert hi[2] == np.inf and np.isfinite(hi_finite[2])


@pytest.mark.parametrize("func", [_composite_rate, _composite_rate.py_func], ids=["jit", "python"])
@pytest.mark.parametrize("index_dtype", [np.uint8, np.uint16, np.uint32])
# 4 columns is unrolled, the others take the loop
@pytest.mark.parametrize("ncomponents", [1, 2, 3, 4, 5])
def test_composite_rate_is_summed_in_column_order(func, index_dtype, ncomponents):
    # composite_rate_bounds() relies on the order, so this must be bit-identical
    rng = np.random.default_rng(7)
    level_rates = rng.random(30)
    branch_index_table = rng.integers(0, 30, (200, ncomponents)).astype(index_dtype)

    rates = [func(branch_index_table, i, level_rates, ncomponents) for i in range(200)]

    assert rates == composite_rates(branch_index_table, level_rates[:, None])[0].tolist()


def component_aggs_case(ncomponents, nbranches):
    """An index table with ncomponents columns, each drawing on its own component branches, with component rates
    that have zeros, a level of all zeros and an infinite rate, and weights of which some are zero."""
    rng = np.random.default_rng(ncomponents)
    per_column = 6
    component_rates = np.exp(rng.normal(0.0, 1.0, (ncomponents * per_column, 6))) * np.logspace(-1, -6, 6)[None, :]
    component_rates[rng.random(component_rates.shape) < 0.3] = 0.0
    component_rates[:, 5] = 0.0
    component_rates[2, 3] = np.inf
    columns = [np.arange(k * per_column, (k + 1) * per_column) for k in range(ncomponents)]
    branch_index_table = np.stack([rng.choice(column, nbranches) for column in columns], axis=1).astype(np.uint16)
    weights = rng.random(nbranches) * (rng.random(nbranches) > 0.2)
    return branch_index_table, component_rates, weights, columns


COMPONENT_AGGS_QUANTILES = [0.0, 0.005, 0.01, 0.1, 0.5, 0.9, 0.975, 1.0]


@pytest.mark.usefixtures("kernel")
class TestCompositeRateAggs:
    FINITE = [0, 1, 2, 4, 5]  # level 3 has an infinite rate, which has no meaningful mean

    def check(self, case, **kwargs):
        """Check the aggregates against their definitions, worked out from every composite rate."""
        table, component_rates, weights, columns = case
        rates = composite_rates(table, component_rates)

        mean, std, wq = calculators.composite_rate_aggs(
            table, component_rates, weights, COMPONENT_AGGS_QUANTILES, columns, **kwargs
        )

        expected_mean, expected_std = fsum_mean_std(rates[self.FINITE], weights)
        np.testing.assert_allclose(mean[self.FINITE], expected_mean, rtol=1e-12)
        np.testing.assert_allclose(std[self.FINITE], expected_std, rtol=1e-10, atol=1e-300)
        expected_wq = reference_weighted_quantiles(rates, weights, COMPONENT_AGGS_QUANTILES)
        np.testing.assert_allclose(wq, expected_wq, rtol=1e-10)

    # the NSHM tables have 4 columns, which has its own loop
    @pytest.mark.parametrize("ncomponents", [4, 3, 1])
    # small bins and sorts, so that the bins holding the quantiles are put in bins again
    @pytest.mark.parametrize("nbins, sort_size", [(64, 16), (16384, 4096)])
    # tables smaller and larger than the default sort_size
    @pytest.mark.parametrize("nbranches", [50, 5000])
    def test_against_definition(self, ncomponents, nbins, sort_size, nbranches):
        self.check(component_aggs_case(ncomponents, nbranches), nbins=nbins, sort_size=sort_size)

    def test_leading_blocks_without_weight(self):
        # the deviations are taken from the mean of the first block with weight, so the blocks before it are skipped
        table, component_rates, weights, columns = component_aggs_case(4, 5000)
        weights[: 2 * SUM_BLOCK_SIZE + 5] = 0.0

        self.check((table, component_rates, weights, columns), nbins=64, sort_size=16)

    def test_docs_simple_version(self):
        # the simple version of the calculation in the docs gives the same results
        docs = Path(__file__).parent.parent / 'docs' / 'aggregate_calculation.md'
        code = re.search(r"```python\n(.*?)```", docs.read_text(), re.DOTALL)
        assert code is not None
        namespace = {"np": np}
        exec(code.group(1), namespace)
        table, component_rates, weights, columns = component_aggs_case(4, 5000)
        component_rates = component_rates[:, [0, 1, 2, 4, 5]]
        quantiles = [0.005, 0.01, 0.1, 0.5, 0.9, 0.975]
        args = (table, component_rates, weights, quantiles)

        expected = namespace["simple_aggs"](*args)  # type: ignore[operator]

        for a, e in zip(calculators.composite_rate_aggs(*args, columns), expected, strict=True):
            np.testing.assert_allclose(a, e, rtol=1e-10, strict=True)

    def test_infinite_rate_gives_infinite_mean(self):
        # component 2 is in the first column and drawn by about one in six composite branches, so its infinite
        # rate at level 3 is in the block the deviations are taken from. The weights are all positive: a branch
        # with zero weight and an infinite rate adds 0 * inf, NaN, to the mean
        table, component_rates, weights, columns = component_aggs_case(4, 5000)
        weights = np.linspace(0.5, 1.5, weights.shape[0])
        assert (table[:SUM_BLOCK_SIZE, 0] == 2).any()

        mean, std, wq = calculators.composite_rate_aggs(table, component_rates, weights, [], columns)

        assert mean[3] == np.inf
        assert np.isnan(std[3])

    def test_no_quantiles(self):
        table, component_rates, weights, columns = component_aggs_case(4, 5000)

        mean, std, wq = calculators.composite_rate_aggs(table, component_rates, weights, [], columns)

        # bit-identical: the mean and std do not depend on the quantiles
        expected_mean, expected_std, _ = calculators.composite_rate_aggs(
            table, component_rates, weights, COMPONENT_AGGS_QUANTILES, columns
        )
        assert wq.shape == (0, 6)
        np.testing.assert_array_equal(mean, expected_mean, strict=True)
        np.testing.assert_array_equal(std, expected_std, strict=True)


@pytest.mark.parametrize(
    "kwargs, match",
    [
        (dict(nbins=3), "nbins"),
        (dict(nbins=65537), "nbins"),
        (dict(weights=np.ones(7)), "weights"),
        (dict(weights=np.ones(20)), "weights"),
        (dict(branch_index_table=np.zeros((0, 2), dtype=np.uint16), weights=np.ones(0)), "at least one"),
        (dict(columns=[np.arange(2)]), "columns"),
    ],
)
def test_composite_rate_aggs_rejects(kwargs, match):
    table, component_rates, weights, columns = component_aggs_case(2, 10)
    args = dict(
        branch_index_table=table, component_rates=component_rates, weights=weights, quantiles=[0.5], columns=columns
    )
    args.update(kwargs)
    with pytest.raises(ValueError, match=match):
        calculators.composite_rate_aggs(**args)


# build_branch_index_table() uses the smallest unsigned type that holds the component indices
@pytest.mark.parametrize("dtype", [np.uint8, np.uint16, np.uint32])
def test_warm_up_compiles_the_composite_rate_aggs_kernel_for_the_types_of_an_aggregation(dtype):
    calculators.warm_up(np.dtype(dtype))
    signatures = list(calculators._composite_rate_aggs.signatures)
    # the index table type and float64 rates, as calc_aggregation() passes
    table, component_rates, weights, columns = component_aggs_case(4, 5000)
    calculators.composite_rate_aggs(table.astype(dtype), component_rates, weights, [0.005, 0.5, 0.995], columns)
    assert calculators._composite_rate_aggs.signatures == signatures
