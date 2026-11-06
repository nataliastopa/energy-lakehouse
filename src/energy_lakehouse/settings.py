from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from energy_lakehouse.errors import ConfigurationError
from energy_lakehouse.raw_layout import Environment

# The Databricks SDK reads its own DATABRICKS_* variables; a project prefix keeps ours apart.
ENV_PREFIX = "ENERGY_LAKEHOUSE_"


class Settings(BaseSettings):
    # No defaults: a missing variable must not silently select prod or the DEFAULT profile.
    model_config = SettingsConfigDict(env_prefix=ENV_PREFIX, frozen=True)

    environment: Environment
    databricks_profile: str = Field(min_length=1)


def load_settings() -> Settings:
    try:
        return Settings()
    except ValidationError as err:
        problems = "; ".join(
            f"{ENV_PREFIX}{'_'.join(str(part) for part in error['loc']).upper()}: {error['msg']}"
            for error in err.errors()
        )
        msg = f"invalid settings: {problems}"
        raise ConfigurationError(msg) from err
