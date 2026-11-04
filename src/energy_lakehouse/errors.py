class EnergyLakehouseError(Exception):
    """Raised deliberately by the pipeline, so callers can tell it apart from a bug."""


class SourceSchemaError(EnergyLakehouseError):
    """A source response breaks the data contract: bad envelope, missing or mistyped used field."""


class SourceIncompleteError(EnergyLakehouseError):
    """Validated rows do not cover exactly the expected periods of a business date."""
