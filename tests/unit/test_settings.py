import pytest

from energy_lakehouse.errors import ConfigurationError
from energy_lakehouse.settings import load_settings

ENVIRONMENT = "ENERGY_LAKEHOUSE_ENVIRONMENT"
PROFILE = "ENERGY_LAKEHOUSE_DATABRICKS_PROFILE"


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch) -> None:
    for name in (ENVIRONMENT, PROFILE, "ENVIRONMENT", "DATABRICKS_PROFILE"):
        monkeypatch.delenv(name, raising=False)


@pytest.mark.parametrize("environment", ["dev", "prod"])
def test_loads_prefixed_variables(monkeypatch, environment) -> None:
    monkeypatch.setenv(ENVIRONMENT, environment)
    monkeypatch.setenv(PROFILE, "energy-lakehouse")

    settings = load_settings()

    assert settings.environment == environment
    assert settings.databricks_profile == "energy-lakehouse"


def test_unknown_environment_raises(monkeypatch) -> None:
    monkeypatch.setenv(ENVIRONMENT, "staging")
    monkeypatch.setenv(PROFILE, "energy-lakehouse")

    with pytest.raises(ConfigurationError, match=ENVIRONMENT):
        load_settings()


def test_missing_variable_raises(monkeypatch) -> None:
    monkeypatch.setenv(PROFILE, "energy-lakehouse")

    with pytest.raises(ConfigurationError, match=ENVIRONMENT):
        load_settings()


def test_empty_profile_raises(monkeypatch) -> None:
    monkeypatch.setenv(ENVIRONMENT, "dev")
    monkeypatch.setenv(PROFILE, "")

    with pytest.raises(ConfigurationError, match=PROFILE):
        load_settings()


def test_unprefixed_variables_are_ignored(monkeypatch) -> None:
    monkeypatch.setenv("ENVIRONMENT", "prod")
    monkeypatch.setenv("DATABRICKS_PROFILE", "energy-lakehouse")

    with pytest.raises(ConfigurationError, match=ENVIRONMENT):
        load_settings()


def test_error_message_is_one_line(monkeypatch) -> None:
    with pytest.raises(ConfigurationError) as excinfo:
        load_settings()

    message = str(excinfo.value)
    assert "\n" not in message
    assert ENVIRONMENT in message
    assert PROFILE in message
