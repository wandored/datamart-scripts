"""Manually refresh complete R365 ingredient snapshots in DataMart-V2."""

import argparse
import csv
from pathlib import Path
import re

import psycopg2
from psycopg2 import errorcodes

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import (
    DOWNLOADS, INGREDIENT_COLUMNS, RECIPE_COLUMNS,
    get_ingredient_snapshot_csv, get_recipe_items_csv,
)
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src import ingredient_snapshot
from src.ingredient_snapshot import SnapshotError
from src.recipe_schema import validate_schema


def validate_structure(path, columns):
    with Path(path).open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, [])
        if len(header) != len(columns) or set(header) != set(columns):
            raise SnapshotError('CSV headers must match the complete R365 export')
        for number, row in enumerate(reader, 2):
            if len(row) != len(header):
                raise SnapshotError(f'Malformed CSV row {number}: wrong field count')


def update_recipe_csvs(recipe_items_path, ingredients_path, *, dry_run=False,
                       allow_large_reduction=False):
    for path, columns in ((recipe_items_path, RECIPE_COLUMNS), (ingredients_path, INGREDIENT_COLUMNS)):
        validate_structure(path, columns)
    recipes = get_recipe_items_csv(recipe_items_path).to_dict('records')
    ingredients = get_ingredient_snapshot_csv(ingredients_path).to_dict('records')
    if not recipes or not ingredients:
        raise SnapshotError('Both complete CSV exports must be nonempty')
    if any(not row.get('name') or not row['name'].strip() for row in recipes):
        raise SnapshotError('Every recipe must have a name')
    print(f'CSV rows validated: recipe_items={len(recipes):,}; ingredients={len(ingredients):,}.')
    if dry_run:
        print('Offline dry run complete; no configuration or database access. '
              'Identities, schema and snapshot reductions have not been checked.')
        return
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        # Serialize even with writers that do not cooperate with advisory locks.
        db.execute('LOCK TABLE r365.recipe_items, r365.ingredients IN SHARE ROW EXCLUSIVE MODE')
        db.execute('LOCK TABLE r365.purchase_items IN SHARE MODE')
        definitions = validate_schema(db)
        state = ingredient_snapshot.read_state(db)
        plan = ingredient_snapshot.build_plan(
            recipes, ingredients, state['recipe_items'], state['purchase_items'], state['ingredients'],
            historical_names=state['historical_names'], allow_large_reduction=allow_large_reduction)
        print('Planned import counts: ' + ', '.join(f'{key}={value:,}' for key, value in plan['counts'].items()))
        for issue in plan['issues']:
            print(f"CSV row {issue['source_row']}: {issue['field']} identity {issue['status']}; UUID left NULL.")
        ingredient_snapshot.apply_plan(db, plan)
        if validate_schema(db) != definitions:
            raise SnapshotError('Reporting view definitions changed during import; rolling back')
    print('DataMart-V2 committed: recipe and ingredient updates completed in one transaction.')
    return plan


def check_database_schema():
    with DatabaseConnection(connection_parameters=load_database_parameters()) as db:
        db.execute('SET TRANSACTION READ ONLY')
        validate_schema(db)
    print('DataMart-V2 schema and five reporting views validated; no database writes.')


def safe_database_error(error):
    """Use server codes/identifiers only; never driver messages or row DETAIL."""
    code = error.pgcode
    label = 'connection or driver failure; verify V2 connectivity and access'
    if code and re.fullmatch('[0-9A-Z]{5}', code):
        try:
            label = f'SQLSTATE {code} ({errorcodes.lookup(code)})'
        except KeyError:
            label = f'SQLSTATE {code}'
    constraint = getattr(error.diag, 'constraint_name', None)
    if constraint and re.fullmatch('[a-zA-Z_][a-zA-Z_0-9]{0,62}', constraint):
        label += f'; constraint={constraint}'
    return label


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--recipe-items-csv', default=DOWNLOADS / 'RecipeItems.csv')
    parser.add_argument('--ingredients-csv', default=DOWNLOADS / 'ingredients.csv')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', action='store_true', help='Validate CSVs offline without database access')
    mode.add_argument('--validate-schema', action='store_true', help='Read-only V2 schema and view validation; no CSVs needed')
    parser.add_argument('--allow-large-reduction', action='store_true',
                        help='Allow reviewed count reductions/removals above 20%%; never allows empty files')
    args = parser.parse_args(argv)
    try:
        if args.validate_schema:
            check_database_schema()
        else:
            update_recipe_csvs(args.recipe_items_csv, args.ingredients_csv, dry_run=args.dry_run,
                               allow_large_reduction=args.allow_large_reduction)
    except (ConfigurationError, SnapshotError) as error:
        parser.exit(1, f'Recipe CSV validation failed: {error}. No changes committed.\n')
    except psycopg2.Error as error:
        parser.exit(1, f'Recipe CSV database error: {safe_database_error(error)}. No changes committed.\n')
    except ConnectionError:
        parser.exit(1, 'Recipe CSV database connection failed; verify V2 host, access and authentication. No changes committed.\n')
    except (OSError, ValueError, csv.Error):
        parser.exit(1, 'Recipe CSV parsing failed; check files, numeric/UUID/date values and required fields. No changes committed.\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
