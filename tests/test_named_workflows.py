import unittest
from types import SimpleNamespace
from src.run_v2_updates import workflow, REGISTRY, run_modules
from src.maintenance_results import ModuleResult, RunOptions


class NamedWorkflows(unittest.TestCase):
    def jobs(self, menu=False, recipe=False, freeze=False):
        return workflow(SimpleNamespace(menu_item=menu, recipe_update=recipe, freeze=freeze), REGISTRY)

    def test_menu(self):
        self.assertEqual([s.identifier for s in self.jobs(menu=True)],
                         ['update-menu-csvs', 'menu-mapping', 'refresh-reporting'])

    def test_recipe(self):
        self.assertEqual([s.identifier for s in self.jobs(recipe=True)],
                         ['update-recipe-csvs', 'refresh-reporting', 'weekly-recipe-costs', 'audit-recipes'])

    def test_freeze(self):
        self.assertEqual([s.identifier for s in self.jobs(freeze=True)], ['refresh-reporting', 'weekly-recipe-costs'])

    def test_failed_import_blocks_costs_without_preventing_independent_imports(self):
        for status in ('FAILED', 'SKIPPED'):
            calls = []
            def execute(spec, options):
                calls.append(spec.identifier)
                return ModuleResult(spec.identifier, status)
            run_modules(self.jobs(True, True, True), RunOptions(), execute)
            self.assertEqual(calls, ['update-recipe-csvs', 'update-menu-csvs'])
