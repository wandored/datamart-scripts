"""Provenance shared by V2 reporting refresh and weekly snapshots."""
from pathlib import Path

SQL_ROOT = Path(__file__).resolve().parents[1] / 'db_utils' / 'weekly_costs'
SOURCE_SQL = (SQL_ROOT / 'source.sql').read_text()
# Serialize publication and tracked refreshes. Source table locks protect imports.
LOCK_KEY = 738102465


def prepare_refresh(db):
    """Keep refresh usable before costing deployment; lock the tracked contract afterward."""
    db.execute("SELECT to_regclass('reporting.weekly_cost_source_state') AS object")
    if db.fetchone()['object'] is None:
        return False
    db.execute('SELECT pg_advisory_xact_lock(%s)', (LOCK_KEY,))
    db.execute('LOCK TABLE r365.recipe_items, r365.ingredients, r365.purchase_items, '
               'r365.units_of_measure, r365.menu_items, core.menu_item_mapping, '
               'core.restaurants, r365.locations IN SHARE MODE')
    return True


def record_refresh(db):
    """Called in the same transaction as both materialized-view refreshes."""
    db.execute(SOURCE_SQL)
    fingerprint = db.fetchone()['fingerprint']
    db.execute('''UPDATE reporting.weekly_cost_source_state
                  SET refreshed_at = clock_timestamp(), refreshed_revision = revision,
                      source_fingerprint = %s WHERE id''', (fingerprint,))
