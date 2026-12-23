"""Fiscal selection, quiet console behavior and argument forwarding regressions."""
from contextlib import redirect_stdout
from datetime import date, timedelta
import io
import unittest
from unittest.mock import patch

from src import update_weekly_recipe_costs as costs, run_v2_updates as runner
from src.maintenance_registry import ModuleSpec, REGISTRY
from src.maintenance_results import ModuleResult, Report
from test_weekly_recipe_costs import calendar_week


class SelectionTests(unittest.TestCase):
    def test_all_seven_weekdays_and_current_override(self):
        previous=calendar_week(date(2026,12,9),week=1)
        current=calendar_week(date(2026,12,16),week=2)
        for offset in range(7):
            day=date(2026,12,16)+timedelta(days=offset)
            with self.subTest(day=day):
                self.assertEqual(costs.select_weeks([previous,current],day),[previous if offset<3 else current])
                self.assertEqual(costs.select_weeks([previous,current],day,current_week=True),[current])

    def test_year_period_multiple_periods_and_five_week_period(self):
        weeks=[calendar_week(date(2026,10,7)+timedelta(weeks=n),period=11 if n<5 else 12,
                             week=n+1 if n<5 else n-4,index=100+n) for n in range(8)]
        today=date(2026,11,15)
        self.assertEqual(len(costs.select_weeks(weeks,today,year=2026)),6)
        self.assertEqual(len(costs.select_weeks(weeks,today,year=2026,periods=[11])),5)
        self.assertEqual(len(costs.select_weeks(weeks,today,year=2026,periods=[11,12])),6)
        self.assertEqual(costs.select_weeks(weeks,today,year=2026,periods=[11],week=5),[weeks[4]])

    def test_daily_selectors_forwarded(self):
        observed=[]
        def execute(spec,options):
            observed.append(options)
            return ModuleResult(spec.identifier)
        with patch.object(runner,'execute_module',side_effect=execute),redirect_stdout(io.StringIO()):
            self.assertEqual(runner.main(['--year','2026','--period','1','2']),0)
        self.assertTrue(all(o.year==2026 and o.periods==(1,2) for o in observed))
        observed.clear()
        with patch.object(runner,'execute_module',side_effect=execute),redirect_stdout(io.StringIO()):
            self.assertEqual(runner.main(['--current-week']),0)
        self.assertTrue(all(o.current_week for o in observed))

    def test_default_execution_order(self):
        self.assertEqual([s.identifier for s in runner.select_modules(REGISTRY)],
                         ['update-recipe-csvs','update-menu-csvs','update-inventory-templates',
                          'menu-mapping','refresh-reporting','weekly-recipe-costs','audit-recipes'])


class ConsoleTests(unittest.TestCase):
    def render(self,result,verbose=False):
        output=io.StringIO()
        with redirect_stdout(output):
            code=runner.render_results([ModuleSpec('test','Test','unused',1)],{'test':result},1,verbose=verbose)
        return code,output.getvalue()

    def test_success_quiet_retains_metrics_and_skips_empty_sections(self):
        result=ModuleResult('test',metrics={'Records':50},findings=[Report('empty','EMPTY')])
        code,output=self.render(result)
        self.assertEqual(code,0)
        self.assertNotIn('Records',output)
        self.assertNotIn('EMPTY',output)
        self.assertIn('EXECUTION SUMMARY',output)
        self.assertEqual(result.metrics,{'Records':50})

    def test_verbose_and_actionable_findings(self):
        result=ModuleResult('test',metrics={'Records':50},findings=[Report('rename','RENAME',('Name',),[('New',)])])
        _,quiet=self.render(result)
        _,verbose=self.render(result,True)
        self.assertIn('RENAME',quiet)
        self.assertIn('Records: 50',verbose)

    def test_warnings_failures_and_dependency_reasons_visible(self):
        code,output=self.render(ModuleResult('test','FAILED',warnings=['Stale source'],errors=['SQLSTATE 57014']))
        self.assertEqual(code,1)
        self.assertIn('WARNING: Stale source',output)
        self.assertLess(output.index('*** FAILURES ***'),output.index('EXECUTION SUMMARY'))
        self.assertIn('SQLSTATE 57014',output)
        _,output=self.render(ModuleResult('test','SKIPPED',errors=['Required upstream module did not complete']))
        self.assertIn('Required upstream',output)
