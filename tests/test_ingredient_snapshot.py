"""Offline identity and snapshot reconciliation tests."""

import unittest
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

from src.ingredient_snapshot import build_plan, SnapshotError, SOURCE_COLUMNS
from src import run_v2_updates


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        self.recipes = [{'id': UUID(int=1), 'name': 'Recipe'}, {'id': UUID(int=2), 'name': 'Prep'}]
        self.purchases = [{'id': UUID(int=3), 'name': 'Item'}]
        self.line = dict.fromkeys(SOURCE_COLUMNS)
        self.line.update(recipe='Recipe', item='Item', qty=Decimal('1.1234567890123456789'), uofm='Each')

    def plan(self, lines=None, old=(), **kwargs):
        return build_plan(self.recipes, lines if lines is not None else [self.line],
                          self.recipes, self.purchases, old, **kwargs)

    def test_parent_purchase_subrecipe_and_unresolved(self):
        plan = self.plan([self.line, dict(self.line, item='Prep'), dict(self.line, item='Unknown')])
        a, b, c = plan['ingredients']
        self.assertEqual(a['recipe_id'], UUID(int=1))
        self.assertEqual((a['item_type'], a['item_id']), ('purchase_item', UUID(int=3)))
        self.assertEqual((b['item_type'], b['item_id']), ('recipe', UUID(int=2)))
        self.assertEqual((c['item_type'], c['item_id']), (None, None))
        self.assertEqual(plan['counts']['unresolved_ingredients'], 1)
        self.assertEqual(plan['issues'][0]['source_row'], 4)

    def test_unknown_parent_and_exact_name_matching(self):
        plan = self.plan([dict(self.line, recipe='recipe', item=' Item')])
        self.assertIsNone(plan['ingredients'][0]['recipe_id'])
        self.assertIsNone(plan['ingredients'][0]['item_id'])
        self.assertEqual(plan['counts']['unresolved_parent_recipes'], 1)

    def test_ambiguity_across_types_and_within_master(self):
        for candidate in ({'id': UUID(int=4), 'name': 'Item'}, {'id': UUID(int=5), 'name': 'Recipe'}):
            with self.subTest(candidate=candidate):
                self.purchases.append(candidate)
                plan = self.plan([self.line, dict(self.line, item='Recipe')])
                self.assertGreater(plan['counts']['ambiguous_identity_matches'], 0)
                self.purchases.pop()

    def test_historical_names_and_name_reuse(self):
        history = [{'name': 'Old item', 'item_id': UUID(int=3), 'item_type': 'purchase_item'}]
        plan = self.plan([dict(self.line, item='Old item')], historical_names=history)
        self.assertEqual(plan['ingredients'][0]['item_id'], UUID(int=3))
        self.assertEqual(plan['ingredients'][0]['item'], 'Old item')
        self.purchases.append({'id': UUID(int=4), 'name': 'Old item'})
        plan = self.plan([dict(self.line, item='Old item')], historical_names=history)
        self.assertIsNone(plan['ingredients'][0]['item_id'])

    def test_bigint_ids_collision_check_and_repeated_lines(self):
        with patch('src.ingredient_snapshot.secrets.randbits', side_effect=[0, 4, 4, 5]):
            plan = self.plan([self.line, self.line])
        self.assertEqual([r['ingredient_line_id'] for r in plan['ingredients']], [4, 5])
        self.assertEqual(plan['counts']['repeated_source_lines'], 1)
        again = self.plan([self.line, self.line], plan['ingredients'])
        self.assertEqual(again['ingredients'], plan['ingredients'])
        self.assertEqual(again['counts']['new_ingredient_lines'], 0)
        self.assertEqual(again['counts']['updated_ingredient_lines'], 0)

    def test_reordering_changed_quantity_unit_yield_and_recipe_assignment(self):
        first = self.plan()['ingredients']
        for field, value in [('qty', Decimal('7')), ('uofm', 'Oz'), ('yield_percent', Decimal('75'))]:
            with self.subTest(field=field):
                changed = self.plan([dict(self.line, **{field: value})], first)
                self.assertEqual(changed['ingredients'][0]['ingredient_line_id'], first[0]['ingredient_line_id'])
                self.assertEqual(changed['counts']['updated_ingredient_lines'], 1)
        reassigned = self.plan([dict(self.line, recipe='Prep')], first, allow_large_reduction=True)
        self.assertNotEqual(reassigned['ingredients'][0]['ingredient_line_id'], first[0]['ingredient_line_id'])
        self.assertEqual(reassigned['counts']['removed_ingredient_lines'], 1)
        lines = [self.line, dict(self.line, qty=Decimal('2'))]
        first = self.plan(lines)['ingredients']
        again = self.plan(lines[::-1], first)
        self.assertEqual({r['qty']: r['ingredient_line_id'] for r in first},
                         {r['qty']: r['ingredient_line_id'] for r in again['ingredients']})

    def test_ambiguous_edited_repeats_fail_without_arbitrary_pairing(self):
        first = self.plan([self.line, self.line])['ingredients']
        with self.assertRaisesRegex(SnapshotError, 'Ambiguous edited'):
            self.plan([dict(self.line, qty=Decimal('3')), dict(self.line, qty=Decimal('4'))], first)

    def test_deletion_and_reduction_guards(self):
        first = self.plan([self.line] * 10)['ingredients']
        plan = self.plan([self.line] * 9, first)
        self.assertEqual(plan['counts']['removed_ingredient_lines'], 1)
        self.assertEqual(len(plan['ingredients']), 9)
        with self.assertRaisesRegex(SnapshotError, '20%'):
            self.plan([self.line], first)
        self.assertEqual(len(self.plan([self.line], first, allow_large_reduction=True)['ingredients']), 1)
        with self.assertRaisesRegex(SnapshotError, 'nonempty'):
            self.plan([], first, allow_large_reduction=True)

    def test_optional_budget_order_and_schema_only_mode(self):
        with patch.object(run_v2_updates.subprocess, 'run') as run:
            run.return_value.returncode = 0
            run_v2_updates.main(['--budget-year', '2026'])
            self.assertEqual([c.args[0][2] for c in run.call_args_list],
                             [*run_v2_updates.MODULES[:-2], 'src.budget-update', *run_v2_updates.MODULES[-2:]])
            run.reset_mock()
            run_v2_updates.main(['--validate-schema'])
            self.assertEqual(run.call_count, 1)
            self.assertEqual(run.call_args.args[0][2:], ['src.update_recipe_csvs', '--validate-schema'])


if __name__ == '__main__':
    unittest.main()
