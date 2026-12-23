"""Company fallback acceptance against disposable PostgreSQL only."""
from decimal import Decimal
from pathlib import Path
from datetime import datetime
from unittest.mock import patch
import unittest
from uuid import UUID

from src import update_weekly_recipe_costs as costs
from test_weekly_recipe_costs import WeeklyCostPostgresTests, calendar_week


class CompanyAverageTests(WeeklyCostPostgresTests):
    def calculated(self, table='ingredients', restaurant=1, week=None):
        with costs.DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('SET TRANSACTION READ ONLY')
            db.execute(costs.CALCULATE_SQL + f' SELECT * FROM {table}',
                       dict(week or calendar_week(), restaurant_id=restaurant,
                            price_cutoff=(week or calendar_week())['week_end']))
            return [dict(r) for r in db.fetchall()]

    def add_third_restaurant(self):
        self.execute("INSERT INTO r365.locations VALUES ('00000000-0000-0000-0000-000000000004')")

    def test_single_donor_metadata_and_filtered_preview(self):
        self.invoice(8, restaurant=2, day='2026-12-15')
        i = self.calculated()[0]
        self.assertEqual((i['selected_unit_cost'], i['fallback_restaurant_count'],
                          i['fallback_min_unit_cost'], i['fallback_max_unit_cost']), (8,1,8,8))
        self.assertEqual(str(i['fallback_oldest_price_date']), '2026-12-15')
        self.assertEqual(i['price_age_days'], 0)
        r = self.calculated('recipes')[0]
        self.assertTrue(r['recipe_complete'])
        self.assertTrue(r['contains_estimated_prices'])
        self.assertEqual(r['recipe_cost'], 16)

    def test_multiple_donors_equal_weight_local_source_precedence_and_no_recursion(self):
        self.add_third_restaurant()
        self.invoice(4, restaurant=2, quantity=100, day='2026-12-14')
        self.invoice(20, restaurant=4)
        self.execute('''INSERT INTO reporting.v_inventory_item_valuation
            (restaurant_id,item_id,reporting_uom_id,business_date,unit_cost_reporting)
            VALUES (2,%s,%s,'2026-12-15',10)''', (self.item,self.uom))
        i = self.calculated()[0]
        self.assertEqual((i['selected_unit_cost'], i['fallback_restaurant_count'],
                          i['fallback_min_unit_cost'], i['fallback_max_unit_cost']), (15,2,10,20))
        # Adding another missing recipient must not become a third donor.
        self.assign_recipe(self.recipe, restaurant=4)
        self.refresh()
        self.execute('DELETE FROM reporting.test_purchases WHERE restaurant_id=4')
        rows = self.calculated(restaurant=None)
        recipients = [r for r in rows if r['cost_source']=='COMPANY_AVERAGE']
        self.assertEqual(len(recipients),2)
        self.assertTrue(all(r['fallback_restaurant_count']==1 and r['selected_unit_cost']==10 for r in recipients))

    def test_cutoff_and_week_independence(self):
        self.invoice(4, restaurant=2, day='2026-12-08')
        self.invoice(10, restaurant=2, day='2026-12-15')
        self.invoice(999, restaurant=2, day='2026-12-16')
        earlier = dict(calendar_week(), week_end=calendar_week()['week_start'])
        self.assertEqual(self.calculated(week=earlier)[0]['selected_unit_cost'],4)
        self.assertEqual(self.calculated()[0]['selected_unit_cost'],10)

    def test_future_only_and_invalid_prices_do_not_contribute(self):
        for price, day in [(999,'2026-12-16'),(0,'2026-12-15'),(-4,'2026-12-14')]:
            self.invoice(price,restaurant=2,day=day)
        self.assertIsNone(self.calculated()[0]['selected_unit_cost'])

    def test_uom_identity_and_purchase_identity_required(self):
        self.invoice(10,restaurant=2)
        self.execute('UPDATE reporting.test_purchases SET reporting_uom_id=%s', (UUID(int=901),))
        self.assertIsNone(self.calculated()[0]['selected_unit_cost'])
        self.execute('UPDATE reporting.test_purchases SET reporting_uom_id=%s,item_id=%s', (self.uom,UUID(int=101)))
        self.assertIsNone(self.calculated()[0]['selected_unit_cost'])
        self.execute('UPDATE reporting.test_purchases SET item_id=%s', (self.item,))
        self.execute('UPDATE r365.purchase_items SET reporting_uom_id=NULL')
        self.refresh()
        self.assertIsNone(self.calculated()[0]['selected_unit_cost'])

    def test_valid_local_prices_and_metadata_unchanged(self):
        self.invoice(4)
        self.inventory(9)
        self.invoice(100,restaurant=2)
        i = self.calculated()[0]
        self.assertEqual((i['invoice_unit_cost'],i['inventory_unit_cost'],i['selected_unit_cost'],i['cost_source']), (4,9,9,'INVENTORY'))
        self.assertIsNone(i['fallback_restaurant_count'])
        self.assertFalse(self.calculated('recipes')[0]['contains_estimated_prices'])

    def test_fallback_cannot_repair_invalid_quantity_or_conversion(self):
        self.invoice(4,restaurant=2)
        self.execute("UPDATE r365.ingredients SET qty=-1")
        self.refresh()
        self.assertFalse(self.calculated('recipes')[0]['recipe_complete'])
        self.execute("UPDATE r365.ingredients SET qty=4,uofm='Unknown'")
        self.refresh()
        r = self.calculated('recipes')[0]
        self.assertFalse(r['recipe_complete'])
        self.assertIsNone(r['recipe_cost'])

    def test_published_fallback_is_not_a_future_donor(self):
        self.invoice(4,restaurant=2)
        self.run_week()
        self.execute('DELETE FROM reporting.test_purchases')
        self.assertIsNone(self.calculated()[0]['selected_unit_cost'])

    def test_current_tables_retain_fallback_metadata(self):
        self.execute(Path('db_utils/schema/reporting_current_costs.sql').read_text())
        from src import update_current_costs as current
        from src.maintenance_results import RunOptions
        self.invoice(4,restaurant=2)
        with patch.object(current, 'datetime') as clock, patch.object(costs, 'load_database_parameters', return_value=self.params):
            clock.now.return_value = datetime(2026,12,15)
            current.run_module(RunOptions())
        self.assertEqual(self.execute('SELECT cost_source,fallback_restaurant_count FROM reporting.current_ingredient_cost WHERE restaurant_id=1'), [('COMPANY_AVERAGE',1)])
        self.assertEqual(self.execute('SELECT contains_estimated_prices FROM reporting.current_recipe_cost'), [(True,)])

    def test_donor_date_range_and_conflicting_inventory(self):
        self.add_third_restaurant()
        self.invoice(4,restaurant=2,day='2026-12-08')
        self.invoice(12,restaurant=4,day='2026-12-14')
        self.execute("""INSERT INTO reporting.v_inventory_item_valuation
            (restaurant_id,item_id,reporting_uom_id,business_date,unit_cost_reporting)
            VALUES (2,%s,%s,'2026-12-15',40),(2,%s,%s,'2026-12-15',50)""",
            (self.item,self.uom,self.item,self.uom))
        i = self.calculated()[0]
        self.assertEqual(i['selected_unit_cost'],8)
        self.assertEqual(str(i['fallback_oldest_price_date']),'2026-12-08')
        self.assertEqual(str(i['fallback_newest_price_date']),'2026-12-14')
        self.assertEqual(i['price_age_days'],7)
