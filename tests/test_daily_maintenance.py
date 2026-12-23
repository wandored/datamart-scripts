"""Daily orchestration and outstanding menu exceptions; no external systems."""

from contextlib import redirect_stdout
from dataclasses import replace
import importlib
import io
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

from src import menu_item_matching as matching, run_v2_updates as runner
from src.maintenance_registry import MENU_REPORT, REGISTRY, ModuleSpec
from src.maintenance_results import ModuleResult, Report, RunOptions

mapping = importlib.import_module('src.menu-mapping')


def toast(restaurant=1, name='The BT Chocolate Icebox Pie'):
    return dict(restaurant_id=restaurant, toast_restaurant_id=UUID(int=restaurant),
                toast_menu_item_id=UUID(int=100), toast_name=name,
                concept='Steakhouse', r365_guid=UUID(int=restaurant + 10))


def menu(category=None, recipe=None):
    return dict(id=UUID(int=200), name='Steakhouse - The BT Chocolate Icebox Pie',
                category_1='Food', category_2=category, category_3=None,
                recipe_id=recipe, is_active=True)


def review(toasts=None, menus=None, positions=None, saved=None):
    toasts = [toast()] if toasts is None else toasts
    menus = [menu()] if menus is None else menus
    positions = [dict(pos_item_id=88752, pos_item_name=menus[0]['name'], menu_item=menus[0]['name'])] if positions is None else positions
    _, report = matching.build_mapping(toasts, menus, positions, saved or [])
    items = matching.build_item_review(toasts, menus, [])
    return matching.mapping_result(toasts, menus, positions, report, items, 0)


class MenuFindingTests(unittest.TestCase):
    def test_pie_persists_with_existing_mapping_and_disappears_after_categorization(self):
        saved = [dict(restaurant_id=1, toast_menu_item_id=UUID(int=100),
                      r365_menu_item_id=UUID(int=200), r365_pos_item_id=88752)]
        for _ in range(2):
            result = review(saved=saved)
            self.assertEqual(result.findings[0].rows, [
                ('The BT Chocolate Icebox Pie', 'Steakhouse - The BT Chocolate Icebox Pie', 'MISSING')])
            self.assertEqual(result.metrics['Mappings unchanged'], 1)
        result = review(menus=[menu('Dessert')], saved=saved)
        self.assertEqual(result.findings[0].rows, [])
        self.assertEqual(result.metrics['Categorized items without recipe (informational)'], 1)

    def test_missing_category_survives_ambiguity_but_recipe_only_is_not_a_finding(self):
        self.assertEqual(review(toasts=[toast(name='Unknown')]).metrics['Toast items without R365 menu match'], 1)
        ambiguous = review(menus=[menu(), {**menu(), 'id': UUID(int=201)}])
        self.assertEqual(len(ambiguous.findings[0].rows), 2)
        self.assertEqual(ambiguous.metrics['Ambiguous or conflicting matches'], 1)
        self.assertEqual(review(menus=[menu('Dessert')]).findings[0].rows, [])

    def test_abacus_with_category_is_not_missing_even_without_pos_or_recipe(self):
        name = 'Abacus XXIV Cabernet'
        for recipe in (None, UUID(int=300)):
            item = {**menu('Wine', recipe), 'name': f'Steakhouse - {name}'}
            result = review(toasts=[toast(name=name)], menus=[item], positions=[])
            self.assertEqual(result.findings[0].rows, [])

    def test_missing_list_requires_name_match_and_excludes_specialty(self):
        toasts = [toast(name='Abacus XXIV Cabernet')]
        item = {**menu(), 'name': 'Steakhouse - Abacus XXIV Cabernet'}
        self.assertEqual(matching.build_item_review(toasts, [item], ['Abacus XXIV Cabernet']), [])
        self.assertEqual(review(toasts=toasts).findings[0].rows, [])
        self.assertEqual(review(toasts=[]).findings[0].rows, [])

    def test_tomahawk_replacement_with_missing_category_survives_saved_mapping(self):
        old = {**menu('Entree', UUID(int=300)), 'name': 'Steakhouse - Tomahawk Steak'}
        new = {**menu(), 'id': UUID(int=201), 'name': 'Steakhouse - Tomahawk Steak 32oz'}
        saved = [dict(restaurant_id=1, toast_menu_item_id=UUID(int=100),
                      r365_menu_item_id=old['id'], r365_pos_item_id=88752)]
        result = review(toasts=[toast(name='Tomahawk Steak 32oz')], menus=[old, new], saved=saved)
        self.assertEqual(result.findings[0].rows, [
            ('Tomahawk Steak 32oz', 'Steakhouse - Tomahawk Steak 32oz', 'MISSING')])

    def test_restaurant_copies_deduplicate_but_distinct_menu_targets_do_not(self):
        result = review(toasts=[toast(1), toast(2)])
        self.assertEqual(len(result.findings[0].rows), 1)
        self.assertEqual(result.metrics['Toast identities inspected'], 2)

    def test_no_pos_link_does_not_hide_category_work(self):
        result = review(positions=[])
        self.assertEqual(len(result.findings[0].rows), 1)
        self.assertEqual(result.metrics['Missing POS links'], 1)

    def test_no_action_message_and_unknown_report_are_distinct(self):
        spec = next(s for s in REGISTRY if s.identifier == 'menu-mapping')
        for result, message in [(review(menus=[menu('Dessert')]), 'No menu items requiring Category 2 assignment.'),
                                (ModuleResult('menu-mapping', 'FAILED'), 'Report could not be generated')]:
            output = io.StringIO()
            with redirect_stdout(output):
                runner.render_results([spec], {'menu-mapping': result}, 1)
            self.assertNotIn('No menu items requiring', output.getvalue())
            if result.status == 'FAILED':
                self.assertIn('FAILURES', output.getvalue())
            if result.status == 'FAILED':
                self.assertNotIn('No menu items requiring', output.getvalue())

    def test_stale_source_does_not_claim_clean_catalog(self):
        result = matching.mapping_result([], [], [], [], [], 0, warnings=['Stale source'])
        self.assertEqual(result.status, 'WARNING')
        self.assertIn('coverage is incomplete', result.findings[0].empty_message)

    def test_old_csv_provenance_after_failed_import(self):
        with patch.object(mapping, 'update_mapping', return_value=review()):
            result = mapping.run_module(RunOptions(previous_results={
                'update-menu-csvs': ModuleResult('update-menu-csvs', 'FAILED')}))
        self.assertEqual(result.status, 'WARNING')
        self.assertIn('previously imported', result.warnings[0])

    def test_source_failure_becomes_failed_result_with_no_false_empty_findings(self):
        spec = next(s for s in REGISTRY if s.identifier == 'menu-mapping')
        with patch.object(mapping, 'update_mapping', side_effect=RuntimeError('private detail')):
            result = runner.execute_module(spec, RunOptions())
        self.assertEqual(result.status, 'FAILED')
        self.assertFalse(result.findings)
        self.assertNotIn('private detail', str(result.errors))


class OrchestrationTests(unittest.TestCase):
    def setUp(self):
        self.output = self.enterContext(redirect_stdout(io.StringIO()))

    def run_specs(self, failed=(), specs=None):
        executed = []
        def execute(spec, options):
            executed.append(spec.identifier)
            if spec.identifier in failed:
                return ModuleResult(spec.identifier, 'FAILED')
            return review() if spec.identifier == 'menu-mapping' else ModuleResult(spec.identifier)
        specs = specs or runner.select_modules(REGISTRY)
        return runner.run_modules(specs, RunOptions(), execute), executed

    def test_cost_failure_preserves_menu_report_and_refresh(self):
        results, executed = self.run_specs(['weekly-recipe-costs'])
        self.assertEqual(len(results['menu-mapping'].findings[0].rows), 1)
        self.assertIn('refresh-reporting', executed)
        self.assertIn('audit-recipes', executed)
        self.assertEqual(runner.render_results(runner.select_modules(REGISTRY), results, 1), 1)

    def test_recipe_failure_skips_dependents_but_menu_still_runs(self):
        results, executed = self.run_specs(['update-recipe-csvs'])
        self.assertIn('menu-mapping', executed)
        self.assertNotIn('refresh-reporting', executed)
        self.assertNotIn('audit-recipes', executed)
        self.assertEqual(results['audit-recipes'].status, 'SKIPPED')
        # Current-recipe calculations registered as dependent are skipped too.
        specs = [ModuleSpec('recipes', 'Recipes', 'unused', 1),
                 ModuleSpec('costs', 'Current recipe costs', 'unused', 2, dependencies=('recipes',))]
        results, executed = self.run_specs(['recipes'], specs)
        self.assertEqual(results['costs'].status, 'SKIPPED')

    def test_menu_import_failure_does_not_block_mapping(self):
        results, executed = self.run_specs(['update-menu-csvs'])
        self.assertIn('menu-mapping', executed)
        self.assertEqual(results['refresh-reporting'].status, 'SKIPPED')

    def test_optional_budget_failure_blocks_refresh(self):
        specs = runner.select_modules(REGISTRY, budget_year='2026')
        results, executed = self.run_specs(['budget-update'], specs)
        self.assertEqual(results['refresh-reporting'].status, 'SKIPPED')
        self.assertIn('menu-mapping', executed)

    def test_new_independent_module_and_disabled_removed_modules(self):
        extra = ModuleSpec('extra', 'Independent extra', 'unused', 80)
        specs = runner.select_modules((*REGISTRY, extra), skip=('weekly-recipe-costs',))
        results, executed = self.run_specs(specs=specs)
        self.assertEqual(results['extra'].status, 'SUCCESS')
        for registry in [tuple(s for s in REGISTRY if s.identifier != 'update-recipe-csvs'),
                         tuple(replace(s, enabled=False) if s.identifier == 'update-recipe-csvs' else s for s in REGISTRY)]:
            results, executed = self.run_specs(specs=runner.select_modules(registry))
            self.assertIn('menu-mapping', executed)
            self.assertEqual(results['refresh-reporting'].status, 'SKIPPED')

    def test_only_skip_schema_and_unknown_selection(self):
        specs = runner.select_modules(REGISTRY, only=('menu-mapping',))
        self.assertEqual([s.identifier for s in specs], ['menu-mapping'])
        specs = runner.select_modules(REGISTRY, only=('update-menu-csvs', 'menu-mapping'))
        self.assertEqual(len(specs), 2)
        with self.assertRaises(ValueError):
            runner.select_modules(REGISTRY, only=('unknown',))
        results, executed = self.run_specs(specs=runner.select_modules(REGISTRY, only=('audit-recipes',)))
        self.assertFalse(executed)
        self.assertTrue(results['audit-recipes'].errors)

    def test_business_findings_do_not_fail_execution(self):
        results, _ = self.run_specs()
        self.assertEqual(runner.render_results(runner.select_modules(REGISTRY), results, 1), 0)

    def test_arbitrary_module_findings_render_without_runner_changes(self):
        spec = ModuleSpec('extra', 'Extra', 'unused', 1)
        result = ModuleResult('extra', findings=[Report('extra', 'CUSTOM FINDINGS', ('Value',), [('Example',)])])
        runner.render_results([spec], {'extra': result}, 1)
        self.assertIn('CUSTOM FINDINGS', self.output.getvalue())
        self.assertIn('Example', self.output.getvalue())

    def test_overlapping_runner_is_rejected(self):
        with patch.object(runner.fcntl, 'flock', side_effect=BlockingIOError), \
                patch.object(runner, 'execute_module') as execute:
            self.assertEqual(runner.main(['--only', 'menu-mapping']), 1)
        execute.assert_not_called()
        self.assertIn('report could not be generated', self.output.getvalue())

    def test_entrypoint_contract_and_exception_isolation(self):
        spec = ModuleSpec('extra', 'Extra', 'unused', 1)
        with patch.object(runner.importlib, 'import_module', return_value=SimpleNamespace(run_module=lambda options: 0)):
            self.assertEqual(runner.execute_module(spec, RunOptions()).status, 'FAILED')


class DailyCostPolicyTests(unittest.TestCase):
    def run_daily(self, *, published=None, day_offset=0, process_error=None):
        from datetime import timedelta
        from src import update_weekly_recipe_costs as costs
        from test_weekly_recipe_costs import calendar_week, WEDNESDAY
        db = Mock()
        db.fetchall.return_value = [calendar_week()]
        db.fetchone.return_value = published
        with patch.object(costs, 'DatabaseConnection') as connection, \
                patch.object(costs, 'load_database_parameters', return_value={}), \
                patch.object(costs, 'datetime') as clock, \
                patch.object(costs, 'process_week', return_value={'recipe_records': 2}, side_effect=process_error) as process, \
                patch.object(costs, 'correct_week') as correct:
            connection.return_value.__enter__.return_value = db
            clock.now.return_value = WEDNESDAY + timedelta(days=day_offset)
            result = costs.run_module(RunOptions())
        correct.assert_not_called()
        return result, process

    def test_published_week_recalculates_normally(self):
        result, process = self.run_daily(published={'run_id': UUID(int=1)})
        process.assert_called_once()
        self.assertEqual(result.metrics['Weeks published'], 1)

    def test_non_wednesday_recalculates(self):
        result, process = self.run_daily(day_offset=1)
        process.assert_called_once()
        self.assertEqual(result.status, 'SUCCESS')

    def test_wednesday_uses_existing_publication_without_backfill(self):
        result, process = self.run_daily()
        self.assertEqual(result.metrics['Weeks published'], 1)
        self.assertNotIn('backfill', process.call_args.kwargs)

    def test_provenance_failure_retains_actionable_reason(self):
        result, _ = self.run_daily(process_error=ValueError('Recipe reporting provenance is stale'))
        self.assertEqual(result.status, 'FAILED')
        self.assertIn('provenance is stale', result.errors[0])
