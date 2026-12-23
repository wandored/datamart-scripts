"""The former correction command now performs a complete, repeatable calculation."""
from datetime import date, datetime, timedelta
from decimal import Decimal
import unittest
from unittest.mock import patch

from src import update_weekly_recipe_costs as costs
from test_weekly_recipe_costs import WeeklyCostPostgresTests, calendar_week, NY, WEDNESDAY


class CorrectionCompatibilityTests(unittest.TestCase):
    def test_old_entrypoint_requires_no_reason_and_forwards_to_normal_calculation(self):
        with patch.object(costs,'process_week',return_value={'recipe_records':1}) as calculate:
            result=costs.correct_week({},calendar_week())
        self.assertEqual(result,{'recipe_records':1})
        self.assertNotIn('backfill',calculate.call_args.kwargs)


class RecalculationPostgresTests(WeeklyCostPostgresTests):
    def test_failed_recalculation_retains_current_rows_and_failure_history(self):
        self.invoice(4); self.run_week()
        before=self.execute('SELECT * FROM reporting.weekly_recipe_cost')
        with patch.object(costs,'PUBLISH_SQL',costs.PUBLISH_SQL.replace('FROM ingredients\n)', 'FROM ingredients WHERE 1/0=1\n)')):
            with self.assertRaises(Exception): self.run_week()
        self.assertEqual(self.execute('SELECT * FROM reporting.weekly_recipe_cost'),before)
        self.assertEqual(self.execute('SELECT execution_status,is_current FROM reporting.weekly_cost_runs ORDER BY started_at'),
                         [('PUBLISHED',True),('FAILED',False)])

    def test_failure_after_superseding_restores_previous_publication(self):
        self.invoice(4); self.run_week()
        self.execute("""CREATE FUNCTION reporting.reject_new_publication() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN IF NEW.execution_status='PUBLISHED' AND OLD.execution_status='RUNNING' THEN
          RAISE EXCEPTION 'synthetic'; END IF; RETURN NEW; END $$;
          CREATE TRIGGER reject_new BEFORE UPDATE ON reporting.weekly_cost_runs
          FOR EACH ROW EXECUTE FUNCTION reporting.reject_new_publication();""")
        with self.assertRaises(Exception): self.run_week()
        self.assertEqual(self.execute('SELECT execution_status,is_current FROM reporting.weekly_cost_runs ORDER BY started_at'),
                         [('PUBLISHED',True),('FAILED',False)])
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_recipe_cost'),[(1,)])

    def test_current_week_cutoff_applies_to_local_and_company_prices(self):
        self.invoice(4,day='2026-12-11')
        self.invoice(999,day='2026-12-15')
        self.inventory(500,day='2026-12-15')
        costs.process_week(self.params,calendar_week(),now=datetime(2026,12,12,12,tzinfo=NY))
        self.assertEqual(self.ingredient()[2:],(Decimal(4),'INVOICE'))
        self.assertEqual(self.execute('SELECT price_cutoff FROM reporting.weekly_cost_runs'),[(date(2026,12,12),)])

    def test_current_week_company_donors_respect_cutoff(self):
        self.invoice(6,restaurant=2,day='2026-12-11')
        self.invoice(999,restaurant=2,day='2026-12-15')
        costs.process_week(self.params,calendar_week(),now=datetime(2026,12,12,12,tzinfo=NY))
        self.assertEqual(self.ingredient()[2:],(Decimal(6),'COMPANY_AVERAGE'))

    def test_full_recalculation_after_former_correction_window(self):
        self.invoice(4); self.run_week()
        self.execute('UPDATE r365.ingredients SET qty=8'); self.refresh()
        costs.process_week(self.params,calendar_week(),now=WEDNESDAY+timedelta(days=90))
        self.assertEqual(self.execute('SELECT recipe_cost FROM reporting.weekly_recipe_cost c JOIN reporting.weekly_cost_runs r USING(run_id) WHERE r.is_current'),[(Decimal(16),)])

    def test_retired_in_place_api_cannot_modify_history(self):
        self.invoice(4); self.run_week()
        with self.assertRaisesRegex(Exception,'retired'):
            self.execute('SELECT reporting.check_weekly_correction_window(run_id) FROM reporting.weekly_cost_runs')
        self.conn.rollback()
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.weekly_cost_corrections'),[(0,)])


class MigrationContractPostgresTests(WeeklyCostPostgresTests):
    def apply_recalculation_migration(self):
        self.execute("""CREATE VIEW reporting.test_extended_contract AS
          SELECT r.run_id,r.fiscal_year,'preserved extension'::text AS extended_column
          FROM reporting.weekly_cost_runs r WHERE r.execution_status='PUBLISHED';
          CREATE VIEW reporting.test_cogs_contract AS
          SELECT weekly_cost_runs.run_id,weekly_cost_runs.completed_at
          FROM reporting.weekly_cost_runs WHERE weekly_cost_runs.execution_status='PUBLISHED';""")
        self.contract_columns=self.execute("SELECT column_name FROM information_schema.columns WHERE table_schema='reporting' AND table_name='test_extended_contract' ORDER BY ordinal_position")
        super().apply_recalculation_migration()

    def test_migration_preserves_extended_view_shape_and_filters_authoritative_run(self):
        self.invoice(4);self.run_week();self.run_week()
        self.assertEqual(self.execute("SELECT column_name FROM information_schema.columns WHERE table_schema='reporting' AND table_name='test_extended_contract' ORDER BY ordinal_position"),self.contract_columns)
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.test_extended_contract'),[(1,)],
                         self.execute("SELECT pg_get_viewdef('reporting.test_extended_contract'::regclass,true)"))
        self.assertEqual(self.execute('SELECT count(*) FROM reporting.test_cogs_contract'),[(1,)])
        self.assertEqual(self.execute('SELECT extended_column FROM reporting.test_extended_contract'),[('preserved extension',)])
