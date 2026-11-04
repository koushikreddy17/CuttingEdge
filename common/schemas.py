"""Loads the JSON message schemas in /schemas and validates messages against them."""

import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"


def _load(name: str) -> Draft202012Validator:
    schema = json.loads((SCHEMA_DIR / name).read_text())
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


TELEMETRY = _load("telemetry.schema.json")
EVENT = _load("event.schema.json")
VERTIPORT_STATUS = _load("vertiport_status.schema.json")


def errors(validator: Draft202012Validator, message: dict) -> list[str]:
    """Return a list of readable validation errors (empty list = valid)."""
    return [
        f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}"
        for e in validator.iter_errors(message)
    ]
