"""Explicit configuration for manually run DataMart-V2 scripts."""

import json
from pathlib import Path


CONFIG_PATH = Path("/etc/datamart-scripts/datamart_config.json")
DATABASE_KEYS = {
    "host": "HOST_SERVER",
    "database": "PSYCOPG2_DATABASE",
    "user": "PSYCOPG2_USER",
    "password": "PSYCOPG2_PASS",
}


class ConfigurationError(ValueError):
    """Safe to display: messages contain setting names, never their values."""


def load_database_parameters(path=CONFIG_PATH):
    """Read fresh settings without displaying credentials or falling back to legacy."""
    try:
        with Path(path).open(encoding="utf-8") as stream:
            settings = json.load(stream)
    except (OSError, ValueError):
        raise ConfigurationError("Cannot read valid JSON from the DataMart-V2 configuration file") from None
    if not isinstance(settings, dict):
        raise ConfigurationError("DataMart-V2 configuration must be a JSON object")
    missing = [key for key in DATABASE_KEYS.values()
               if not isinstance(settings.get(key), str) or not settings[key].strip()]
    if missing:
        raise ConfigurationError("Missing required database settings: " + ", ".join(missing))
    return {parameter: settings[key] for parameter, key in DATABASE_KEYS.items()}
