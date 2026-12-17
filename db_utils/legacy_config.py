"""Database parameters for scripts that still write to the original DataMart."""

import json
from pathlib import Path


CONFIG_PATH = Path(__file__).resolve().parents[1] / ".env" / "pgdb_config.json"
DATABASE_KEYS = {
    "host": "HOST_SERVER",
    "database": "PSYCOPG2_DATABASE",
    "user": "PSYCOPG2_USER",
    "password": "PSYCOPG2_PASS",
}


def load_database_parameters(path=CONFIG_PATH):
    """Load the legacy target without falling back to DataMart-V2 credentials."""
    try:
        with Path(path).open(encoding="utf-8") as stream:
            settings = json.load(stream)
    except (OSError, ValueError):
        raise ValueError("Cannot read valid legacy database configuration") from None
    if not isinstance(settings, dict):
        raise ValueError("Legacy database configuration must be a JSON object")
    missing = [key for key in DATABASE_KEYS.values()
               if not isinstance(settings.get(key), str) or not settings[key].strip()]
    if missing:
        raise ValueError("Missing required legacy database settings: " + ", ".join(missing))
    return {parameter: settings[key] for parameter, key in DATABASE_KEYS.items()}
