from datetime import datetime


class EnergyLakehouseError(Exception):
    """Raised deliberately by the pipeline, so callers can tell it apart from a bug."""


class SourceSchemaError(EnergyLakehouseError):
    """A source response breaks the data contract: bad envelope, missing or mistyped used field."""


class SourceIncompleteError(EnergyLakehouseError):
    """Validated rows are not a complete, consistent set for the period they claim to cover."""


class SourceUnavailableError(EnergyLakehouseError):
    """A source kept failing with network errors or 5xx responses until retries ran out."""


class SourceRequestError(EnergyLakehouseError):
    """A source answered with a status that retrying cannot fix, such as a 4xx."""

    def __init__(self, url: str, status_code: int) -> None:
        super().__init__(f"GET {url} returned HTTP {status_code}")
        self.status_code = status_code


class ConfigurationError(EnergyLakehouseError):
    """Environment variables required by settings.py are missing or invalid."""


class RawFileExistsError(EnergyLakehouseError):
    """A raw file is already at the target path; raw is append-only, so it is never overwritten."""

    def __init__(self, path: str) -> None:
        super().__init__(f"raw file already exists, refusing to overwrite: {path}")
        self.path = path


class RawLayoutError(EnergyLakehouseError):
    """A complete raw run does not hold what the raw layout promises, so bronze cannot load it."""


class RawNotReadyError(EnergyLakehouseError):
    """Raw has no complete run for a business date that the transform is about to load."""

    def __init__(self, missing: tuple[str, ...]) -> None:
        super().__init__(f"no complete raw run for: {', '.join(missing)}")
        self.missing = missing


class SourceFutureTimeError(EnergyLakehouseError):
    """A source timestamp is later than the run time, which disproves its assumed timezone."""

    def __init__(self, measured_at_utc: datetime, now_utc: datetime) -> None:
        super().__init__(
            f"source measured_at {measured_at_utc.isoformat()} is later than the run time "
            f"{now_utc.isoformat()}; the UTC inference in ADR 0005 does not hold"
        )
        self.measured_at_utc = measured_at_utc
        self.now_utc = now_utc


class ScheduledFilesFailedError(EnergyLakehouseError):
    """Some files of a scheduled run failed; the others were still fetched and stored."""

    def __init__(self, total: int, failures: tuple[tuple[str, EnergyLakehouseError], ...]) -> None:
        details = "; ".join(f"{name}: {error}" for name, error in failures)
        super().__init__(f"{len(failures)} of {total} scheduled files failed: {details}")
        self.failures = failures


class JobRunError(EnergyLakehouseError):
    """A Databricks job could not be found, or its run ended without SUCCESS or timed out."""
