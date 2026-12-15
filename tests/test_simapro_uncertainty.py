import math

import pytest
from stats_arrays import LognormalUncertainty, NormalUncertainty

from bw2io.extractors.simapro_csv import SimaProCSVExtractor


def test_normal_field_is_twice_the_standard_deviation():
    # SimaPro stores "2*SD" for normal distributions
    dist = SimaProCSVExtractor.create_distribution("10", "Normal", "3", "0", "0")
    assert dist["uncertainty type"] == NormalUncertainty.id
    assert dist["loc"] == 10.0
    assert dist["scale"] == pytest.approx(1.5)


def test_normal_scale_independent_of_square_root():
    # 2*SD of 0.2 means SD 0.1, not sqrt(0.2) = 0.447
    dist = SimaProCSVExtractor.create_distribution("1", "Normal", "0.2", "0", "0")
    assert dist["scale"] == pytest.approx(0.1)


def test_lognormal_field_is_squared_geometric_standard_deviation():
    # Unchanged: "SD^2" for lognormal, so sigma = ln(sqrt(1.21)) = ln(1.1)
    dist = SimaProCSVExtractor.create_distribution("5", "Lognormal", "1.21", "0", "0")
    assert dist["uncertainty type"] == LognormalUncertainty.id
    assert dist["scale"] == pytest.approx(math.log(1.1))
    assert dist["loc"] == pytest.approx(math.log(5.0))
