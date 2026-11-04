from typing import ClassVar

from pydantic import BaseModel, ConfigDict


def require_str(value: object) -> str:
    # Pydantic reports only ValueError as a validation error; a TypeError would escape as a crash.
    if not isinstance(value, str):
        msg = f"expected a JSON string, got {type(value).__name__}"
        raise ValueError(msg)
    return value


class SourceRow(BaseModel):
    # Strict: a value of another type than the contract says is a contract break, not something to
    # coerce (ADR 0002, ADR 0005).
    model_config = ConfigDict(strict=True, frozen=True, extra="ignore")

    # Fields seen in tests/fixtures/README.md that we do not use; anything else is unknown.
    KNOWN_UNUSED_FIELDS: ClassVar[frozenset[str]]
