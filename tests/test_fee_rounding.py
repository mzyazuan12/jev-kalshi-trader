import pytest
from crypto_edge.risk import estimated_taker_fee


@pytest.mark.parametrize('qty,price,fee', [
    (3, .32, .0457), (3, .33, .0465), (1, .70, .0147),
    (1, .72, .0142), (1, .67, .0155), (1, .50, .0175),
    (0, .50, 0), (1, 0, 0), (1, 1, 0),
])
def test_current_centicent_rounding_matches_recorded_fills(qty, price, fee):
    assert estimated_taker_fee(qty, price) == pytest.approx(fee)


def test_round_trip_includes_both_fees():
    net = .65 - .62 - estimated_taker_fee(1, .62) - estimated_taker_fee(1, .65)
    assert net == pytest.approx(-.0025)
    net = .66 - .62 - estimated_taker_fee(1, .62) - estimated_taker_fee(1, .66)
    assert net == pytest.approx(.0077)
