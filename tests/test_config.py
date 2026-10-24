from casamove.config import load_config


def test_default_config_has_fixed_step_zero_contract() -> None:
    config = load_config()

    assert config["project"]["slot_minutes"] == 30
    assert config["project"]["target_column"] == "demand_next_30min"
    assert config["project"]["expected_zone_count"] == 16
    assert config["ml"]["metrics"] == ["rmse", "mae"]

