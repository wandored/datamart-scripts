"""Manually upsert weekly R365 recipe exports into DataMart-V2."""

import argparse

import psycopg2

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import (
    DOWNLOADS,
    INGREDIENT_KEYS,
    get_ingredients_csv,
    get_recipe_items_csv,
)
from db_utils.v2_config import ConfigurationError, load_database_parameters
from src.r365_sync.writing import write_to_db


def update_recipe_csvs(recipe_items_path, ingredients_path, *, dry_run=False):
    # Validate both exports before opening a connection or changing either table.
    recipes = get_recipe_items_csv(recipe_items_path)
    ingredients = get_ingredients_csv(ingredients_path)
    print(f"CSV rows validated: recipe_items={len(recipes):,}; ingredients={len(ingredients):,}.")
    if dry_run:
        print("Dry run complete; no database connection opened.")
        return
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        recipe_count = write_to_db(recipes, "recipe_items", "r365", db=db)
        ingredient_count = write_to_db(
            ingredients, "ingredients", "r365", db=db, conflict_columns=INGREDIENT_KEYS
        )
    print(f"DataMart-V2 committed: recipe_items upserted={recipe_count:,}; "
          f"ingredients upserted={ingredient_count:,}.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recipe-items-csv", default=DOWNLOADS / "RecipeItems.csv")
    parser.add_argument("--ingredients-csv", default=DOWNLOADS / "ingredients.csv")
    parser.add_argument("--dry-run", action="store_true", help="Validate CSVs without credentials or database access")
    args = parser.parse_args(argv)
    try:
        update_recipe_csvs(args.recipe_items_csv, args.ingredients_csv, dry_run=args.dry_run)
    except ConfigurationError as error:
        parser.exit(1, f"Recipe CSV configuration error: {error}\n")
    except (OSError, ValueError, ConnectionError, psycopg2.Error):
        # Driver and parsing exceptions can contain credentials or source records.
        parser.exit(1, "Recipe CSV update failed; verify both CSV exports, configuration, "
                    "database access and table definitions. No partial update was committed.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
