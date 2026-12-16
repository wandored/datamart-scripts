import csv
import importlib
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import UUID

from src import menu_item_matching as module

legacy = importlib.import_module('archive.src.menu-item-map')


class MenuMappingTests(unittest.TestCase):
    def test_stdout_lists_only_missing_category_2_and_deduplicates_concept_names(self):
        items = [
            dict(r365_name='Steakhouse - Burger', category_2=None),
            dict(r365_name='Casual - Burger', category_2=None),
            dict(r365_name='Casual - Burger', category_2=None),
            dict(r365_name='Casual - Soup', category_2='  '),
            dict(r365_name='Casual - Salad', category_2='Salad', recipe_id=None),
            dict(r365_name='Steakhouse - FRIED', category_2=None, is_active=False),
            dict(r365_name='Steakhouse - JACK DANIELS HONEY', category_2=None, is_active=False),
        ]
        output = io.StringIO()
        with redirect_stdout(output):
            module.print_missing_category_2(items)
        self.assertEqual(output.getvalue().splitlines(), [
            'R365 items missing category_2 (3):',
            '  Casual - Burger', '  Casual - Soup', '  Steakhouse - Burger',
        ])
        output = io.StringIO()
        with redirect_stdout(output):
            module.print_missing_category_2([])
        self.assertEqual(output.getvalue(), 'R365 items missing category_2 (0):\n')

    def toast(self, restaurant=1, concept='Casual', name='Burger'):
        return dict(restaurant_id=restaurant, toast_restaurant_id=UUID(int=restaurant),
                    toast_menu_item_id=UUID(int=99), toast_name=name,
                    concept=concept, r365_guid=UUID(int=restaurant + 100))

    def sources(self):
        return ([dict(id=UUID(int=10), name='Casual - Burger'),
                 dict(id=UUID(int=20), name='Steakhouse - Burger')],
                [dict(pos_item_id=1000, menu_item='Casual - Burger'),
                 dict(pos_item_id=2000, menu_item='Steakhouse - Burger')])

    def test_restaurants_share_concept_targets_but_keep_toast_scope(self):
        menus, pos = self.sources()
        rows, report = module.build_mapping([
            self.toast(1), self.toast(2), self.toast(3, 'Steakhouse'),
        ], menus, pos, [])
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0][2:], rows[1][2:])
        self.assertEqual(rows[2][2:], (UUID(int=20), 2000))
        self.assertTrue(all(row['status'] == 'matched' for row in report))

    def test_case_whitespace_normalized_but_punctuation_preserved(self):
        menus, pos = self.sources()
        rows, _ = module.build_mapping([self.toast(concept=' CASUAL ', name=' burger ')], menus, pos, [])
        self.assertEqual(len(rows), 1)
        rows, report = module.build_mapping([self.toast(name='Burger!')], menus, pos, [])
        self.assertFalse(rows)
        self.assertEqual(report[0]['status'], 'unmatched_menu')

    def test_ambiguous_candidates_never_picked(self):
        menus, pos = self.sources()
        for more_menus, more_pos, status in [
            (menus + [dict(id=UUID(int=30), name='casual - burger')], pos, 'ambiguous_menu'),
            (menus, pos + [dict(pos_item_id=3000, menu_item='Casual - Burger')], 'ambiguous_pos'),
            (menus, [], 'unmatched_pos'),
        ]:
            rows, report = module.build_mapping([self.toast()], more_menus, more_pos, [])
            self.assertFalse(rows)
            self.assertEqual(report[0]['status'], status)

    def test_missing_links_concept_name_and_duplicate_restaurant_assignments(self):
        menus, pos = self.sources()
        for changes, status in [({'restaurant_id': None}, 'missing_restaurant_link'),
                                ({'r365_guid': None}, 'missing_restaurant_link'),
                                ({'concept': None}, 'missing_concept'),
                                ({'toast_name': None}, 'missing_toast_name')]:
            row = self.toast()
            row.update(changes)
            rows, report = module.build_mapping([row], menus, pos, [])
            self.assertFalse(rows)
            self.assertEqual(report[0]['status'], status)
        rows, report = module.build_mapping([self.toast(), self.toast()], menus, pos, [])
        self.assertFalse(rows)
        self.assertTrue(all(row['status'] == 'ambiguous_restaurant' for row in report))

    def test_existing_matches_are_preserved_and_conflicts_reported(self):
        menus, pos = self.sources()
        existing = [dict(restaurant_id=1, toast_menu_item_id=UUID(int=99),
                         r365_menu_item_id=UUID(int=10), r365_pos_item_id=1000)]
        for toast, status in [(self.toast(), 'existing_unchanged'),
                              (self.toast(concept='Steakhouse'), 'existing_conflict'),
                              (self.toast(name='Renamed'), 'existing_unmatched_menu')]:
            rows, report = module.build_mapping([toast], menus, pos, existing)
            self.assertFalse(rows)
            self.assertEqual(report[0]['status'], status)
            self.assertEqual(report[0]['existing_pos_id'], 1000)

    def test_empty_sources_and_write_batches_count_actual_inserts(self):
        self.assertEqual(module.build_mapping([], [], [], []), ([], []))
        db = Mock()
        db.fetchall.side_effect = [[{}] * 499, [{}]]
        rows = [(i, UUID(int=99), UUID(int=10), 1000) for i in range(501)]
        self.assertEqual(module.write_mappings(db, rows), 500)
        self.assertEqual(db.executemany.call_count, 2)
        self.assertIn('DO NOTHING', db.executemany.call_args.args[0])
        db.reset_mock()
        self.assertEqual(module.write_mappings(db, []), 0)
        db.executemany.assert_not_called()

    def test_preview_is_read_only_and_write_requires_schema(self):
        menus, pos = self.sources()
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(legacy, 'DatabaseConnection') as connection, \
                patch.object(legacy, 'read_sources', return_value=([self.toast()], menus, pos, [], False)), \
                patch.object(legacy, 'write_mappings') as write:
            path = Path(directory) / 'review.csv'
            legacy.main(['--report', str(path), '--items-report', str(path.with_name('items.csv'))])
            db = connection.return_value.__enter__.return_value
            self.assertIn('READ ONLY', db.execute.call_args.args[0])
            write.assert_not_called()
            self.assertIn('matched', path.read_text())
            with path.with_name('items.csv').open(newline='') as stream:
                items = list(csv.DictReader(stream))
            self.assertEqual(items[0]['missing_fields'], 'recipe_id|category_1|category_2|category_3')
            with self.assertRaisesRegex(ValueError, 'Apply'):
                legacy.main(['--write', '--report', str(path)])
            write.assert_not_called()

    def test_write_failure_reaches_transaction_exit(self):
        menus, pos = self.sources()
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(legacy, 'DatabaseConnection') as connection, \
                patch.object(legacy, 'read_sources', return_value=([self.toast()], menus, pos, [], True)), \
                patch.object(legacy, 'write_mappings', side_effect=RuntimeError('write failed')):
            with self.assertRaises(RuntimeError):
                legacy.main(['--write', '--report', str(Path(directory) / 'review.csv'),
                             '--items-report', str(Path(directory) / 'items.csv')])
            self.assertIs(connection.return_value.__exit__.call_args.args[0], RuntimeError)

    def test_recipe_and_each_category_are_reviewed_independently(self):
        complete = dict(id=UUID(int=10), name='Casual - Burger', recipe_id=UUID(int=50),
                        is_recipe_assigned=True, category_1='Food', category_2='Entree', category_3='Burger')
        self.assertEqual(module.build_item_review([self.toast()], [complete], []), [])
        for field in ('recipe_id', 'category_1', 'category_2', 'category_3'):
            for blank in (None, '', '  '):
                with self.subTest(field=field, blank=blank):
                    menu = {**complete, field: blank}
                    report = module.build_item_review([self.toast()], [menu], [])
                    self.assertEqual(len(report), 1)
                    self.assertEqual(report[0]['missing_fields'], field)

    def test_review_preserves_concepts_restaurants_and_ambiguous_r365_candidates(self):
        menus, _ = self.sources()
        menus.append(dict(id=UUID(int=30), name='casual - burger'))
        toast = [self.toast(1), self.toast(2), self.toast(3, 'Steakhouse'), self.toast(1)]
        report = module.build_item_review(toast, menus, [])
        self.assertEqual(len(report), 5)
        self.assertEqual({row['r365_menu_item_id'] for row in report if row['concept'] == 'Steakhouse'},
                         {UUID(int=20)})

    def test_setup_review_includes_existing_mappings_without_pos_matches(self):
        menus, _ = self.sources()
        previous = [dict(restaurant_id=1, toast_menu_item_id=UUID(int=99),
                         r365_menu_item_id=UUID(int=10), r365_pos_item_id=1000)]
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(legacy, 'DatabaseConnection'), \
                patch.object(legacy, 'read_sources', return_value=([self.toast()], menus, [], previous, True)), \
                patch.object(legacy, 'write_mappings') as write:
            path = Path(directory) / 'review.csv'
            items_path = Path(directory) / 'items.csv'
            legacy.main(['--report', str(path), '--items-report', str(items_path)])
            write.assert_not_called()
            with items_path.open(newline='') as stream:
                items = list(csv.DictReader(stream))
            self.assertEqual(items[0]['r365_menu_item_id'], str(UUID(int=10)))
            self.assertIn('existing_unmatched_pos', path.read_text())

    def test_review_retains_specialty_and_modifier_exclusions(self):
        names = ['No Cheese', 'Seat 1', '& Sauce', 'Splash Soda', 'Peanut Allergy',
                 'Sauce for Salad', 'Sauce for Steak', 'Sauce for Sand', 'Sauce for Taco',
                 'Burger Catering', 'Sauce for Cali-Club', 'Sauce for Edge', 'Special Modifier']
        toast = [self.toast(name=name) for name in names]
        menus = [dict(id=UUID(int=index + 1), name=f'Casual - {name}')
                 for index, name in enumerate(names)]
        self.assertEqual(module.build_item_review(toast, menus, ['Special Modifier']), [])

    def test_empty_and_unlinked_sources_and_report_path_collision(self):
        menus, _ = self.sources()
        self.assertEqual(module.build_item_review([], menus, []), [])
        self.assertEqual(module.build_item_review([self.toast()], [], []), [])
        for changes in ({'restaurant_id': None}, {'r365_guid': None}, {'concept': None},
                        {'toast_name': None}):
            self.assertEqual(module.build_item_review([{**self.toast(), **changes}], menus, []), [])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'review.csv'
            with self.assertRaisesRegex(ValueError, 'different paths'):
                module.write_review_reports(path, path, [], [], [])
            module.write_review_reports(path, path.with_name('items.csv'), [], [], [])
            with path.with_name('items.csv').open(newline='') as stream:
                self.assertEqual(list(csv.reader(stream)), [list(module.ITEM_REVIEW_COLUMNS)])
