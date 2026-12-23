"""Stable identity name comparisons and replacement-item setup review."""
import csv
from pathlib import Path
from unittest.mock import Mock
import unittest
from uuid import UUID

from src import menu_item_matching as matching, update_menu_csvs
from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import MENU_ITEM_COLUMNS
from test_daily_maintenance_postgres import DailyMappingPostgresTests


def scenario(new_identity=False):
    toast=dict(restaurant_id=1,restaurant_name='Restaurant',toast_restaurant_id=UUID(int=1),
               toast_menu_item_id=UUID(int=100),toast_name='Tomahawk Steak 32oz',
               concept='Casual',r365_guid=UUID(int=11))
    old=dict(id=UUID(int=200),name='Casual - Tomahawk Steak',recipe_id=UUID(int=400),
             is_recipe_assigned=True,category_2='Entree',is_active=True)
    new={**old,'id':UUID(int=201) if new_identity else old['id'],
         'name':'Casual - Tomahawk Steak 32oz','recipe_id':None,'is_recipe_assigned':False,'category_2':None}
    menus=[old,new] if new_identity else [new]
    positions=[dict(pos_item_id=10,pos_item_name=new['name'],menu_item=new['name'])]
    saved=[dict(restaurant_id=1,toast_menu_item_id=toast['toast_menu_item_id'],
                r365_menu_item_id=old['id'],r365_pos_item_id=10)]
    return [toast],menus,positions,saved


class ReviewTests(unittest.TestCase):
    def review(self,inputs,changes=()):
        proposed,report=matching.build_mapping(*inputs)
        return proposed,matching.build_action_review(*inputs,report,changes)

    def test_issue_33_new_r365_uuid_after_toast_rename_reports_new_setup(self):
        inputs=scenario(True)
        proposed,rows=self.review(inputs)
        self.assertFalse(proposed)
        replacement=next(r for r in rows if r['mapping_status']=='replacement_identity_review')
        self.assertEqual(replacement['current_name'],'Casual - Tomahawk Steak 32oz')
        self.assertEqual(replacement['category_2_status'],'MISSING')
        self.assertEqual(replacement['recipe_status'],'MISSING / REVIEW')
        self.assertEqual(replacement['existing_menu_id'],UUID(int=200))
        self.assertEqual(replacement['r365_menu_item_id'],UUID(int=201))
        self.assertEqual(inputs[3][0]['r365_menu_item_id'],UUID(int=200))

    def test_unchanged_ids_both_names_changed_mapping_preserved(self):
        inputs=scenario()
        menu=inputs[1][0]
        menu.update(recipe_id=UUID(int=400),is_recipe_assigned=True,category_2='Entree')
        changes=[dict(source_system='R365 menu',source_id=str(menu['id']),restaurant_key='',
                      previous_name='Casual - Tomahawk Steak',current_name=menu['name'],evidence='Observed stable identity'),
                 dict(source_system='Toast',source_id=str(UUID(int=100)),restaurant_key=str(UUID(int=1)),
                      previous_name='Tomahawk Steak',current_name='Tomahawk Steak 32oz',evidence='Observed stable identity')]
        proposed,rows=self.review(inputs,changes)
        self.assertFalse(proposed)
        self.assertEqual({r['source_system'] for r in rows},{'Toast','R365 menu'})
        self.assertTrue(all(r['mapping_status']=='existing_unchanged' for r in rows))
        self.assertTrue(all(r['recipe_status']=='ASSIGNED' for r in rows))

    def test_r365_rename_without_matching_toast_name_is_reported_by_saved_id(self):
        inputs=scenario()
        inputs[0][0]['toast_name']='Tomahawk Steak'
        _,rows=self.review(inputs)
        self.assertTrue(any('unmatched_menu' in r['mapping_status'] for r in rows))
        self.assertEqual(rows[0]['category_2_status'],'MISSING')

    def test_new_identity_reusing_old_name_is_not_inferred_as_rename(self):
        db=Mock();db.fetchall.return_value=[dict(source_id='old',restaurant_key='',name='Burger')]
        changes=matching.observe_names(db,'R365 menu',[('new','','Burger')],dry_run=True)
        self.assertEqual(changes,[])
        db.executemany.assert_not_called()

    def test_baseline_and_then_rename(self):
        db=Mock();db.fetchall.return_value=[]
        self.assertEqual(matching.observe_names(db,'Toast',[('guid','restaurant','Old')],dry_run=True),[])
        db.fetchall.return_value=[dict(source_id='guid',restaurant_key='restaurant',name='Old')]
        changes=matching.observe_names(db,'Toast',[('guid','restaurant','New')],dry_run=True)
        self.assertEqual(changes[0]['previous_name'],'Old')
        self.assertEqual(matching.observe_names(db,'Toast',[('guid','other-restaurant','New')],dry_run=True),[])

    def test_inactive_mapped_item_and_conflicting_identity(self):
        inputs=scenario(True);inputs[1][0]['is_active']=False
        proposed,rows=self.review(inputs)
        self.assertFalse(proposed)
        self.assertTrue(any(r['mapping_status']=='mapped_r365_inactive' for r in rows))
        self.assertTrue(any(r['mapping_status']=='replacement_identity_review' for r in rows))

    def test_absent_mapped_toast_keeps_restaurant_identifiers(self):
        inputs=scenario()
        inputs[0].clear()
        inputs[3][0].update(restaurant_name='Restaurant',toast_restaurant_id=UUID(int=1))
        _,rows=self.review(inputs)
        self.assertEqual(rows[0]['restaurant_name'],'Restaurant')
        self.assertEqual(rows[0]['toast_restaurant_id'],UUID(int=1))
        self.assertEqual(rows[0]['mapping_status'],'mapped_toast_absent')

    def test_specialty_exclusions_and_non_recipe_category(self):
        inputs=scenario()
        _,report=matching.build_mapping(*inputs)
        self.assertEqual(matching.build_action_review(*inputs,report,specialty_names=['Tomahawk Steak 32oz']),[])
        self.assertEqual(matching.recipe_review_status({'category_2':'Gift Card'}),'NOT REQUIRED')
        self.assertEqual(matching.recipe_review_status({'is_recipe_assigned':False}),'MISSING / REVIEW')

    def test_restaurant_console_deduplication_keeps_full_csv_rows(self):
        inputs=scenario(True)
        inputs[0].append({**inputs[0][0],'restaurant_id':2,'toast_restaurant_id':UUID(int=2)})
        inputs[3].append({**inputs[3][0],'restaurant_id':2})
        _,rows=self.review(inputs)
        self.assertEqual(len(rows),4)
        self.assertEqual(matching.action_report(rows).rows,[])


class NameReviewPostgresTests(DailyMappingPostgresTests):
    def name_rows(self, result):
        self.assertTrue(all(report.title != 'MENU ITEM NAME CHANGES' for report in result.findings))
        with Path(result.metrics['Action review CSV']).open() as stream:
            return [tuple(row.get(c) for c in matching.ACTION_COLUMNS[:7])
                    for row in csv.DictReader(stream) if row['previous_name']]


    def test_import_compares_names_before_upsert_and_observations_survive_reconciliation(self):
        update_menu_csvs.update_menu_csvs(self.menu_path,self.pos_path)
        self.reconcile()
        self.export(self.menu_path,MENU_ITEM_COLUMNS,[{'Id':str(UUID(int=200)),
                    'Name':'Steakhouse - Renamed Pie','Category 2':''}])
        changes=[]
        update_menu_csvs.update_menu_csvs(self.menu_path,self.pos_path,name_changes=changes)
        self.assertEqual(changes[0]['previous_name'],'Steakhouse - The BT Chocolate Icebox Pie')
        self.assertEqual(changes[0]['current_name'],'Steakhouse - Renamed Pie')
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute("UPDATE toast.menu_items SET name='Renamed Pie'")
        result=self.reconcile()
        self.assertTrue(any(row[0]=='Toast' and row[1]=='The BT Chocolate Icebox Pie' for row in self.name_rows(result)))
        self.assertTrue(any(row[0]=='R365 menu' and row[2]=='Steakhouse - Renamed Pie' for row in self.name_rows(result)))
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('SELECT count(*) AS n FROM core.menu_item_mapping WHERE r365_menu_item_id=%s',(UUID(int=200),))
            self.assertEqual(db.fetchone()['n'],2)
        with Path(result.metrics['Action review CSV']).open() as stream:
            rows=list(csv.DictReader(stream))
        self.assertEqual({r['restaurant_id'] for r in rows},{'1','2'})
        self.assertTrue(all(r['toast_restaurant_id'] and r['toast_menu_item_id'] for r in rows))

    def test_initial_toast_baseline_is_silent_and_repeat_observation_does_not_duplicate(self):
        update_menu_csvs.update_menu_csvs(self.menu_path,self.pos_path)
        self.reconcile();self.reconcile()
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute('SELECT count(*) AS n FROM core.menu_name_changes')
            self.assertEqual(db.fetchone()['n'],0)
            db.execute("UPDATE toast.menu_items SET name='New Pie'")
        self.reconcile();self.reconcile()
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute("SELECT count(*) AS n FROM core.menu_name_changes WHERE source_system='Toast'")
            self.assertEqual(db.fetchone()['n'],2)

    def test_historical_toast_label_reconciles_initial_baseline_without_claiming_catalog_rename(self):
        update_menu_csvs.update_menu_csvs(self.menu_path,self.pos_path)
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute("ALTER TABLE toast.selections ADD COLUMN business_date date DEFAULT CURRENT_DATE-1")
            db.execute("UPDATE toast.menu_items SET name='New Pie'")
        result=self.reconcile()
        rows=[r for r in self.name_rows(result) if r[0]=='Toast']
        self.assertTrue(rows)
        self.assertEqual(rows[0][1],'The BT Chocolate Icebox Pie')
        self.assertIn('Historical sales label',rows[0][6])
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute("SELECT count(*) AS n FROM core.menu_name_changes WHERE evidence LIKE 'Historical sales label%'")
            self.assertEqual(db.fetchone()['n'],2)

    def test_published_r365_name_reconciliation_uses_same_id(self):
        update_menu_csvs.update_menu_csvs(self.menu_path,self.pos_path)
        with DatabaseConnection(connection_parameters=self.params) as db:
            db.execute("""CREATE SCHEMA reporting;
                CREATE TABLE reporting.weekly_cost_runs (run_id uuid,execution_status text,completed_at timestamptz);
                CREATE TABLE reporting.weekly_menu_recipe_assignment (run_id uuid,r365_menu_item_id uuid,menu_name text);
                INSERT INTO reporting.weekly_cost_runs VALUES (%s,'PUBLISHED',now());
                INSERT INTO reporting.weekly_menu_recipe_assignment VALUES (%s,%s,'Steakhouse - Previous Pie')""",
                (UUID(int=900),UUID(int=900),UUID(int=200)))
        result=self.reconcile()
        self.assertTrue(any(r[0]=='R365 menu' and r[1]=='Steakhouse - Previous Pie' for r in self.name_rows(result)))
