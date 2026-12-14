"""Synchronize complete recipe/ingredient snapshots in DataMart-V2 using stable IDs."""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path

import psycopg2

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import (
    DOWNLOADS, INGREDIENT_COLUMNS, RECIPE_COLUMNS,
    get_ingredient_snapshot_csv, get_recipe_items_csv,
)
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src import recipe_snapshot


def validate_structure(path, columns):
    """Reject malformed rows and duplicate headers before pandas interpretation."""
    with Path(path).open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, [])
        if len(header) != len(columns) or set(header) != set(columns):
            raise ValueError(f'{path}: CSV columns do not match the complete export')
        for number, row in enumerate(reader, start=2):
            if len(row) != len(header):
                raise ValueError(f'{path}: malformed CSV row {number}')


def update_recipe_csvs(recipe_items_path, ingredients_path, *, dry_run=False,
                       allow_large_reduction=False,
                       report_path=Path('output/v2_recipe_snapshot_review.json')):
    for path, columns in ((recipe_items_path, RECIPE_COLUMNS), (ingredients_path, INGREDIENT_COLUMNS)):
        validate_structure(path, columns)
    recipes = get_recipe_items_csv(recipe_items_path).to_dict('records')
    ingredients = get_ingredient_snapshot_csv(ingredients_path).to_dict('records')
    if not recipes or not ingredients:
        raise ValueError('Complete recipe and ingredient snapshots must both be nonempty')
    print(f'CSV rows validated: recipe_items={len(recipes):,}; ingredients={len(ingredients):,}.')
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ' +
                   (', READ ONLY' if dry_run else ''))
        if not dry_run:
            db.execute('LOCK TABLE r365.recipe_items, r365.ingredients IN SHARE ROW EXCLUSIVE MODE')
        state = recipe_snapshot.read_state(db)
        if not state['purchase_items']:
            raise ValueError('Purchase item master is empty; refresh API ingestion before reconciliation')
        plan = recipe_snapshot.build_plan(
            recipes, ingredients, state['recipe_items'], state['purchase_items'], state['ingredients'],
            allow_large_reduction=allow_large_reduction,
            historical_names=state['historical_names'],
        )
        plan['dependencies'] = recipe_snapshot.recipe_dependencies(db, plan['retired'])
        retired_ids = {row['id'] for row in plan['retired']}
        prep_references = Counter(row['item_id'] for row in plan['ingredients']
                                  if row['item_type'] == 'recipe' and row['item_id'] in retired_ids)
        plan['dependencies'].extend(dict(table='incoming ingredient snapshot', recipe_id=uid,
                                         reference_count=count) for uid, count in prep_references.items())
        review = {key: plan[key] for key in ('counts', 'changes', 'issues', 'blocking', 'dependencies')}
        report_path = Path(report_path)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(review, indent=2, default=str) + '\n', encoding='utf-8')
        print(', '.join(f'{key}={value:,}' for key, value in sorted(plan['counts'].items())))
        print(f'Snapshot review: {report_path}')
        if plan['blocking']:
            raise ValueError('; '.join(plan['blocking']))
        if not dry_run:
            recipe_snapshot.apply_plan(db, plan)
    print('Read-only V2 preview; no database changes.' if dry_run else
          'DataMart-V2 recipe snapshot committed; absent ingredient lines removed, '
          'absent recipe masters retained as inactive.')
    return plan


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--recipe-items-csv', default=DOWNLOADS / 'RecipeItems.csv')
    parser.add_argument('--ingredients-csv', default=DOWNLOADS / 'ingredients.csv')
    parser.add_argument('--dry-run', action='store_true', help='Plan using read-only V2 master data; no writes')
    parser.add_argument('--allow-large-reduction', action='store_true',
                        help='Allow reviewed snapshot reductions/removals exceeding 20 percent')
    parser.add_argument('--report', type=Path, default=Path('output/v2_recipe_snapshot_review.json'))
    args = parser.parse_args(argv)
    try:
        update_recipe_csvs(args.recipe_items_csv, args.ingredients_csv, dry_run=args.dry_run,
                           allow_large_reduction=args.allow_large_reduction, report_path=args.report)
    except ConfigurationError as error:
        parser.exit(1, f'Recipe CSV configuration error: {error}\n')
    except (ValueError, csv.Error) as error:
        parser.exit(1, f'Recipe snapshot validation failed: {error}. No changes committed.\n')
    except (OSError, ConnectionError, psycopg2.Error):
        parser.exit(1, 'Recipe snapshot failed; verify V2 access, the identifier migration, '
                    'complete exports, and the review report. No changes committed.\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
