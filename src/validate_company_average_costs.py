"""Read-only before/after costing validation using current recipes at historical prices."""
import argparse
import json
from pathlib import Path

from src import update_weekly_recipe_costs as weekly

VALIDATION_SQL = """
, sales AS MATERIALIZED (
    SELECT s.restaurant_id, a.recipe_id, s.quantity_sold, s.net_sales
    FROM toast.v_daily_item_sales s
    LEFT JOIN assignments a ON a.restaurant_id=s.restaurant_id
      AND a.toast_menu_item_id=s.toast_menu_item_id
    WHERE s.business_date BETWEEN %(week_start)s AND %(week_end)s
), scopes AS (SELECT NULL::integer AS restaurant_id UNION ALL SELECT 17)
SELECT jsonb_build_object(
 'metrics', (SELECT jsonb_agg(jsonb_build_object(
   'restaurant_id', scope.restaurant_id,
   'complete_recipe_records', (SELECT count(*) FROM recipes r WHERE recipe_complete
     AND (scope.restaurant_id IS NULL OR r.restaurant_id=scope.restaurant_id)),
   'incomplete_recipe_records', (SELECT count(*) FROM recipes r WHERE NOT recipe_complete
     AND (scope.restaurant_id IS NULL OR r.restaurant_id=scope.restaurant_id)),
   'missing_ingredient_prices', (SELECT count(*) FROM ingredients i WHERE selected_unit_cost IS NULL
     AND (scope.restaurant_id IS NULL OR i.restaurant_id=scope.restaurant_id)),
   'company_average_ingredient_prices', (SELECT count(*) FROM ingredients i WHERE cost_source='COMPANY_AVERAGE'
     AND (scope.restaurant_id IS NULL OR i.restaurant_id=scope.restaurant_id)),
   'sales', (SELECT jsonb_build_object(
       'net_sales', sum(s.net_sales),
       'sales_weighted_coverage', sum(s.net_sales) FILTER (WHERE r.recipe_complete) / nullif(sum(s.net_sales),0),
       'known_theoretical_recipe_cost', sum(s.quantity_sold*r.known_subtotal),
       'complete_theoretical_recipe_cost', sum(s.quantity_sold*r.recipe_cost))
     FROM sales s LEFT JOIN recipes r USING(restaurant_id,recipe_id)
     WHERE scope.restaurant_id IS NULL OR s.restaurant_id=scope.restaurant_id)
 )) FROM scopes scope),
 'changed_valid_local_prices', (SELECT count(*) FROM ingredients i JOIN local_ingredients l
   USING(restaurant_id,item_id,reporting_uom_id)
   WHERE l.selected_unit_cost IS NOT NULL AND
     (i.selected_unit_cost,i.cost_source,i.price_age_days,i.invoice_unit_cost,i.invoice_date,
      i.inventory_unit_cost,i.inventory_date,i.inventory_conflict,i.calculation_status)
     IS DISTINCT FROM
     (l.selected_unit_cost,l.cost_source,l.price_age_days,l.invoice_unit_cost,l.invoice_date,
      l.inventory_unit_cost,l.inventory_date,l.inventory_conflict,l.calculation_status)),
 'filet', (SELECT jsonb_agg(to_jsonb(r)) FROM recipes r
     WHERE r.restaurant_id=17 AND r.recipe_name='MENU Prime Center Cut Filet 12oz'),
 'cinnamon', (SELECT jsonb_agg(to_jsonb(i)) FROM ingredients i
     WHERE i.item_name='OTHER Spice Cinnamon Ground'),
 'cinnamon_donors', (SELECT jsonb_agg(to_jsonb(l)) FROM local_ingredients l
     WHERE l.item_name='OTHER Spice Cinnamon Ground' AND l.selected_unit_cost IS NOT NULL)
) AS result
"""


def validate(parameters, indexes):
    results = []
    with weekly.DatabaseConnection(connection_parameters=parameters) as db:
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        weekly.configure_timeout(db, 600)
        db.execute(weekly.CALENDAR_SQL)
        weeks = [dict(w) for w in db.fetchall() if w['week_index'] in indexes]
        if {w['week_index'] for w in weeks} != set(indexes):
            raise ValueError('Requested week indexes are absent from the fiscal calendar')
        db.execute(weekly.SOURCE_SQL)
        source = db.fetchone()
        db.execute('SELECT * FROM reporting.weekly_cost_source_state WHERE id')
        state = db.fetchone()
        weekly.validate_source(state, source['fingerprint'], None, None, True)
        for week in weeks:
            result = dict(week_index=week['week_index'], week_start=str(week['week_start']),
                          week_end=str(week['week_end']), snapshot_basis=weekly.ESTIMATE,
                          source_fingerprint=source['fingerprint'], source_revision=state['revision'],
                          calculation_version=weekly.CALCULATION_VERSION)
            for mode in ('before', 'after'):
                query = weekly.CALCULATE_SQL
                if mode == 'before':
                    query = query.replace('ON l.selected_unit_cost IS NULL',
                                          'ON false AND l.selected_unit_cost IS NULL')
                weekly.timed_execute(db, f"Week {week['week_index']} {mode}",
                                     query + VALIDATION_SQL, dict(week, restaurant_id=None))
                result[mode] = db.fetchone()['result']
            if result['after']['changed_valid_local_prices']:
                raise ValueError('Fallback changed a valid local ingredient price')
            results.append(result)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--week-index', nargs='+', type=int, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    results = validate(weekly.load_database_parameters(), args.week_index)
    args.output.write_text(json.dumps(results, indent=2, default=str) + '\n')
    print(f'Read-only validation saved to {args.output}')


if __name__ == '__main__':
    main()
