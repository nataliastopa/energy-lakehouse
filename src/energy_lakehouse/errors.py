class EnergyLakehouseError(Exception):
    """Raised deliberately by the pipeline, so callers can tell it apart from a bug."""


class SourceSchemaError(EnergyLakehouseError):
    """A source response breaks the data contract: bad envelope, missing or mistyped used field."""


class SourceIncompleteError(EnergyLakehouseError):
    """Validated rows do not cover exactly the expected periods of a business date."""


class SourceUnavailableError(EnergyLakehouseError):
    """A source kept failing with network errors or 5xx responses until retries ran out."""


class SourceRequestError(EnergyLakehouseError):
    """A source answered with a status that retrying cannot fix, such as a 4xx."""

    def __init__(self, url: str, status_code: int) -> None:
        super().__init__(f"GET {url} returned HTTP {status_code}")
        self.status_code = status_code
