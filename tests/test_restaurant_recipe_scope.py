from pathlib import Path
import sqlite3
import unittest


class RestaurantRecipeScope(unittest.TestCase):
    def test_scope(self):
        query = (Path(__file__).resolve().parents[1] / 'db_utils/weekly_costs/calculate.sql').read_text()
        scope = query.split(', invoice_days AS (')[0].replace('%(restaurant_id)s::integer', '?').replace('%(restaurant_id)s', '?')
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript("""
        ATTACH ':memory:' AS core;
        ATTACH ':memory:' AS r365;
        CREATE TABLE core.restaurants(id, r365_guid, active);
        INSERT INTO core.restaurants VALUES (1,10,1),(2,20,1);
        CREATE TABLE r365.locations(id);
        INSERT INTO r365.locations VALUES (10),(20);
        CREATE TABLE core.menu_item_mapping(restaurant_id,toast_menu_item_id,r365_menu_item_id,r365_pos_item_id);
        INSERT INTO core.menu_item_mapping VALUES (1,1,10,1),(1,2,10,2),(1,3,30,3),(2,4,20,4);
        CREATE TABLE r365.menu_items(id,recipe_id,is_recipe_assigned,name,is_active);
        INSERT INTO r365.menu_items VALUES (10,100,1,'A',1),(20,200,1,'B',1),(30,300,0,'C',1);
        CREATE TABLE r365.mv_recipe_item_quantities(recipe_id,item_id,reporting_uom_id);
        INSERT INTO r365.mv_recipe_item_quantities VALUES (100,5,1),(100,6,1),(200,5,1),(300,8,1);
        """)
        def rows(table, store=None):
            return db.execute(scope + ' SELECT * FROM ' + table + ' ORDER BY 1,2', (store,store)).fetchall()
        self.assertEqual(rows('restaurant_recipes'), [(1,100),(2,200)])
        self.assertEqual(rows('required_items'), [(1,5,1),(1,6,1),(2,5,1)])
        self.assertEqual(rows('restaurant_recipes',2), [(2,200)])
        self.assertEqual(len(rows('assignments')),4)
