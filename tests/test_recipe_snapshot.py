"""Identity resolution and complete composition reconciliation, without credentials."""

import unittest
from decimal import Decimal
from uuid import UUID

from db_utils.r365_csv_importers import INGREDIENT_COLUMNS, RECIPE_COLUMNS
from src.recipe_snapshot import build_plan


def recipe(number=1, name='Recipe'):
    row = dict.fromkeys(RECIPE_COLUMNS.values())
    row.update(id=UUID(int=number), name=name, active=True, yield_qty=Decimal('1'), yield_uofm='Each')
    return row


def line(item='Item', parent='Recipe', qty='1', uofm='Each'):
    row = dict.fromkeys(INGREDIENT_COLUMNS.values())
    row.update(recipe=parent, item=item, qty=Decimal(qty), uofm=uofm, yield_percent=Decimal('100'))
    return row


def saved(lines, recipes=None, purchases=None):
    recipes = recipes or [recipe()]
    purchases = purchases or [dict(id=UUID(int=100), name='Item')]
    plan = build_plan(recipes, lines, [], purchases, [])
    return [{**row, 'ingredient_line_id': i + 1} for i, row in enumerate(plan['ingredients'])]


class SnapshotPlanTests(unittest.TestCase):
    def test_purchase_rename_keeps_uuid_and_canonicalizes_stale_csv_name(self):
        old = saved([line()])
        plan = build_plan([recipe()], [line()], [recipe()],
                          [dict(id=UUID(int=100), name='Renamed Item')], old)
        self.assertEqual(plan['ingredients'][0]['item'], 'Renamed Item')
        self.assertEqual(plan['ingredients'][0]['item_id'], UUID(int=100))
        self.assertEqual(plan['counts']['ingredient_renamed'], 1)
        self.assertEqual(plan['counts']['ingredient_removed'], 0)

    def test_parent_recipe_rename_with_unchanged_uuid(self):
        old = saved([line()])
        plan = build_plan([recipe(name='New Recipe')], [line()], [recipe()],
                          [dict(id=UUID(int=100), name='Item')], old)
        self.assertFalse(plan['blocking'])
        self.assertEqual(plan['ingredients'][0]['recipe'], 'New Recipe')
        self.assertEqual(plan['ingredients'][0]['recipe_id'], UUID(int=1))
        self.assertEqual(plan['counts']['recipe_renamed'], 1)

    def test_nested_recipe_rename_retains_uuid_and_item_type(self):
        recipes = [recipe(), recipe(2, 'Prep')]
        old = saved([line('Prep')], recipes=recipes)
        plan = build_plan([recipe(), recipe(2, 'New Prep')], [line('Prep')], recipes, [], old)
        self.assertFalse(plan['blocking'])
        self.assertEqual(plan['ingredients'][0]['item'], 'New Prep')
        self.assertEqual(plan['ingredients'][0]['item_type'], 'recipe')
        self.assertEqual(plan['ingredients'][0]['item_id'], UUID(int=2))

    def test_quantity_units_yield_instructions_change_without_new_identity(self):
        old = saved([line()])
        changed = {**line(qty='2', uofm='Oz'), 'yield_percent': Decimal('80'), 'instructions': 'Mix'}
        plan = build_plan([recipe()], [changed], [recipe()],
                          [dict(id=UUID(int=100), name='Item')], old)
        self.assertEqual(plan['counts']['ingredient_changed'], 1)
        self.assertEqual(plan['counts']['ingredient_added'], 0)
        self.assertEqual(plan['ingredients'][0]['ingredient_line_id'], 1)

    def test_removed_ingredient_and_new_recipe_new_item(self):
        purchases = [dict(id=UUID(int=100), name='Item'), dict(id=UUID(int=101), name='New')]
        old = saved([line(), line(qty='2')])
        plan = build_plan([recipe(), recipe(2, 'New Recipe')],
                          [line(), line('New', 'New Recipe')], [recipe()], purchases, old,
                          allow_large_reduction=True)
        self.assertEqual(plan['counts']['ingredient_removed'], 1)
        self.assertEqual(plan['counts']['ingredient_added'], 1)
        self.assertEqual(plan['counts']['recipe_added'], 1)

    def test_duplicate_multiplicity_reorder_and_idempotency(self):
        source = [line(), line(), line(qty='2')]
        old = saved(source)
        plan = build_plan([recipe()], source[::-1], [recipe()],
                          [dict(id=UUID(int=100), name='Item')], old)
        self.assertEqual(len(plan['ingredients']), 3)
        self.assertEqual(plan['counts']['ingredient_unchanged'], 3)
        self.assertFalse(plan['changes'])
        self.assertFalse(plan['removed'])
        self.assertEqual({row['ingredient_line_id'] for row in plan['ingredients']}, {1, 2, 3})

    def test_unresolved_reference_remains_null_and_reported(self):
        plan = build_plan([recipe()], [line('Unknown')], [], [], [])
        self.assertIsNone(plan['ingredients'][0]['item_id'])
        self.assertIsNone(plan['ingredients'][0]['item_type'])
        self.assertEqual(plan['counts']['unresolved'], 1)

    def test_ambiguous_name_across_masters_blocks_without_guessing(self):
        plan = build_plan([recipe(), recipe(2, 'Item')], [line()], [],
                          [dict(id=UUID(int=100), name='Item')], [])
        self.assertEqual(plan['counts']['ambiguous'], 1)
        self.assertTrue(plan['blocking'])
        self.assertIsNone(plan['ingredients'][0]['item_id'])

    def test_reassigned_historical_name_blocks_even_after_multiple_imports(self):
        history = [dict(item_type='purchase_item', item_id=UUID(int=100), name='Old Name')]
        plan = build_plan([recipe()], [line('Old Name')], [],
                          [dict(id=UUID(int=100), name='New Name'),
                           dict(id=UUID(int=101), name='Old Name')], [], historical_names=history)
        self.assertEqual(plan['counts']['ambiguous'], 1)
        self.assertTrue(plan['blocking'])

    def test_unresolved_parent_and_large_reduction_block(self):
        missing = build_plan([recipe()], [line(parent='Missing')], [], [], [])
        self.assertTrue(missing['blocking'])
        old = saved([line()] * 10)
        reduced = build_plan([recipe()], [line()], [recipe()],
                             [dict(id=UUID(int=100), name='Item')], old)
        self.assertTrue(reduced['blocking'])
        for recipes, lines in (([], [line()]), ([recipe()], [])):
            with self.assertRaises(ValueError):
                build_plan(recipes, lines, [], [], [])

    def test_absent_recipe_is_retained_for_dependency_safety(self):
        plan = build_plan([recipe()], [line()], [recipe(), recipe(2, 'Retired')],
                          [dict(id=UUID(int=100), name='Item')], [], allow_large_reduction=True)
        self.assertEqual(plan['retired'][0]['id'], UUID(int=2))
        self.assertEqual(plan['counts']['recipe_retired'], 1)

    def test_retired_prep_references_keep_their_proven_identity(self):
        old_recipes = [recipe(), recipe(2, 'Retired Prep')]
        old = saved([line('Retired Prep')], recipes=old_recipes)
        plan = build_plan([recipe()], [line('Retired Prep')], old_recipes, [], old,
                          allow_large_reduction=True)
        self.assertEqual(plan['ingredients'][0]['item_id'], UUID(int=2))
        self.assertEqual(plan['ingredients'][0]['item_type'], 'recipe')
        self.assertFalse(plan['issues'])

    def test_honey_butter_initialization_removes_only_stale_lines(self):
        recipes = [recipe(i, f'Recipe {i}') for i in range(1, 26)]
        incoming = [line('OTHER Honey Butter', row['name']) for row in recipes]
        old = [{**line(name, row['name']), 'ingredient_line_id': index * 2 + offset}
               for index, row in enumerate(recipes)
               for offset, name in enumerate(('OTHER Butter Honey', 'OTHER Honey Butter'), start=1)]
        plan = build_plan(recipes, incoming, recipes,
                          [dict(id=UUID(int=100), name='OTHER Honey Butter')], old,
                          allow_large_reduction=True)
        self.assertEqual(len(plan['ingredients']), 25)
        self.assertEqual(len(plan['removed']), 25)
        self.assertTrue(all(row['item'] == 'OTHER Butter Honey' for row in plan['removed']))
        self.assertEqual({row['item_id'] for row in plan['ingredients']}, {UUID(int=100)})
