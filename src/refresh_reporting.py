"""Refresh reporting materialized views in DataMart-V2 after manual imports."""

import argparse
import logging
from time import perf_counter

import psycopg2
from psycopg2 import sql

from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src.weekly_cost_source import prepare_refresh, record_refresh


logger = logging.getLogger(__name__)
# Keep dependency order explicit as reporting contracts add materialized views.
MATERIALIZED_VIEWS = (
    ("r365", "mv_recipe_components"),
    ("r365", "mv_recipe_item_quantities"),
)


def refresh_reporting(*, dry_run=False):
    """Refresh, analyze, and count each view; propagate errors for rollback."""
    if dry_run:
        for schema, view in MATERIALIZED_VIEWS:
            logger.info("Dry run: REFRESH MATERIALIZED VIEW %s.%s;", schema, view)
            logger.info("Dry run: ANALYZE %s.%s;", schema, view)
            logger.info("Dry run: SELECT COUNT(*) AS row_count FROM %s.%s;", schema, view)
        return

    parameters = load_database_parameters()
    completed = []
    with DatabaseConnection(connection_parameters=parameters) as db:
        tracked = prepare_refresh(db)
        for schema, view in MATERIALIZED_VIEWS:
            name = f"{schema}.{view}"
            identifier = sql.Identifier(schema, view)
            logger.info("Refresh starting: %s", name)
            started = perf_counter()
            db.execute(sql.SQL("REFRESH MATERIALIZED VIEW {};").format(identifier))
            db.execute(sql.SQL("ANALYZE {};").format(identifier))
            db.execute(sql.SQL("SELECT COUNT(*) AS row_count FROM {};").format(identifier))
            row_count = db.fetchone()['row_count']
            completed.append((name, perf_counter() - started, row_count))
        if tracked:
            record_refresh(db)
    # Completion means the transaction committed, including all requested views.
    for name, elapsed, row_count in completed:
        logger.info("Refresh complete: %s; elapsed=%.2fs; rows=%s", name, elapsed, f"{row_count:,}")
    return completed

def run_module(options):
    from src.maintenance_results import ModuleResult
    completed = refresh_reporting(dry_run=options.dry_run)
    return ModuleResult('refresh-reporting', metrics={
        'Views refreshed': 0 if options.dry_run else len(completed),
        **{f'{name} rows inspected': rows for name, _, rows in (completed or [])},
    })


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true",
                        help="Display planned operations without configuration or database access")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        refresh_reporting(dry_run=args.dry_run)
    except ConfigurationError as error:
        logger.error("Reporting refresh configuration error: %s", error)
        return 1
    except (ConnectionError, psycopg2.Error) as error:
        # Driver messages may contain credentials or source data. Surface the
        # failure type and SQLSTATE, while the reusable function propagates it.
        logger.error("Reporting refresh failed (%s, SQLSTATE %s); no refresh was committed. "
                     "Check V2 access, view existence, and refresh permissions. "
                     "Earlier import steps remain committed.",
                     type(error).__name__, getattr(error, 'pgcode', None) or 'unavailable')
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
