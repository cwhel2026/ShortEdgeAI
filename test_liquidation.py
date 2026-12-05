from universal import simulated_liquidation_price
import pytest

def test_liquidation_boundaries():
    assert simulated_liquidation_price(100,"long")==pytest.approx(90/.995)
    assert simulated_liquidation_price(100,"short")==pytest.approx(110/1.005)
    with pytest.raises(ValueError): simulated_liquidation_price(100,"long",10,.1)
