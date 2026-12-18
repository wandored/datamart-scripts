import csv
from datetime import date, datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from src import update_inventory_templates as sync
from src.maintenance_registry import REGISTRY
from src.maintenance_results import RunOptions


class InventoryTemplateTests(unittest.TestCase):
    def export(self, rows, extra=()):
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / 'templates.csv'
        with path.open('w', newline='', encoding='utf-8-sig') as stream:
            writer = csv.DictWriter(stream, fieldnames=['ID', 'Location', 'Name', 'Type', 'Item Count', *extra])
            writer.writeheader()
            writer.writerows(rows)
        return path

    def row(self, **changes):
        return {'ID': '1', 'Location': 'R365 location', 'Name': 'Food', 'Type': 'Weekly', 'Item Count': '12', **changes}

    def parsed(self):
        return dict(id=1, restaurant_id=7, location_name='R365 location', name='Food', recurrence='Weekly', item_count=12)

    def test_old_and_new_exports(self):
        row = sync.read_templates(self.export([self.row()]))[0]
        self.assertNotIn('created_on', row)
        path = self.export([self.row(**{'Created On': '10/27/2024 12:20:13 PM', 'Modified On': ''})], sync.OPTIONAL)
        row = sync.read_templates(path, 'UTC')[0]
        self.assertEqual(row['created_on'], datetime(2024, 10, 27, 12, 20, 13, tzinfo=timezone.utc))
        self.assertIsNone(row['modified_on'])
        with self.assertRaises(sync.ValidationError):
            sync.read_templates(path, None)

    def test_confirmed_new_york_default_handles_summer_and_winter(self):
        for value, hour in (('01/15/2026 12:00 PM', 17), ('07/15/2026 12:00 PM', 16)):
            path = self.export([self.row(**{'Created On': value})], ('Created On',))
            parsed = sync.read_templates(path)[0]['created_on']
            self.assertEqual(parsed.hour, hour)
            self.assertEqual(parsed.tzinfo, timezone.utc)

    def test_invalid_inputs(self):
        for rows, extra in [([], ()), ([self.row(), self.row()], ()),
                            ([self.row(**{'Item Count': '-1'})], ()),
                            ([self.row(**{'Item Count': '1.5'})], ()),
                            ([self.row(**{'Created On': 'bad'})], ('Created On',)),
                            ([self.row()], ('unexpected',))]:
            with self.subTest(rows=rows), self.assertRaises(sync.ValidationError):
                sync.read_templates(self.export(rows, extra), 'UTC')

    def test_timestamp_dst_validation(self):
        for value in ('11/01/2026 01:30 AM', '03/08/2026 02:30 AM', '02/30/2026 12:00 PM'):
            with self.assertRaises(ValueError):
                sync.source_timestamp(value, 'America/New_York')

    def test_mapping_requires_unique_r365_name(self):
        rows = [self.parsed()]
        self.assertEqual(sync.resolve_locations(rows, [{'name': 'R365 location', 'restaurant_id': 9}])[0]['restaurant_id'], 9)
        for mappings in ([], [{'name': 'R365 location', 'restaurant_id': i} for i in (1, 2)]):
            with self.assertRaises(sync.ValidationError) as error:
                sync.resolve_locations(rows, mappings)
            self.assertEqual(error.exception.unresolved, ['R365 location'])

    def test_latest_evidence_and_conflicts(self):
        base = dict(restaurant_id=7, template_name='Food')
        observations = [dict(base, business_date=date(2026, 1, 1), is_gl_posting=False),
                        dict(base, business_date=date(2026, 1, 2), is_gl_posting=True)]
        evidence, warnings = sync.classifications(observations)
        self.assertTrue(evidence[(7, 'Food')])
        self.assertEqual(len(warnings), 1)
        observations.append(dict(base, business_date=date(2026, 1, 2), is_gl_posting=False))
        self.assertEqual(sync.classifications(observations)[0], {})

    def test_idempotence_timestamp_preservation_and_identity_change(self):
        row = self.parsed()
        row['created_on'] = datetime(2024, 1, 1, tzinfo=timezone.utc)
        changes, _, _ = sync.plan_changes([row], {}, {(7, 'Food'): True})
        existing = {1: changes[0]}
        self.assertEqual(sync.plan_changes([self.parsed()], existing, {}), ([], 1, []))
        changed = dict(row, modified_on=datetime(2026, 1, 1, tzinfo=timezone.utc))
        self.assertEqual(len(sync.plan_changes([changed], existing, {})[0]), 1)
        changed = dict(row, item_count=13)
        self.assertEqual(len(sync.plan_changes([changed], existing, {})[0]), 1)
        changed = dict(row, name='Renamed')
        self.assertIsNone(sync.plan_changes([changed], existing, {})[0][0]['is_gl_posting'])

    def test_deactivation_requires_complete_verified_count(self):
        rows = [self.parsed()]
        old = {r['id']: dict(r, is_active=True, created_on=None, modified_on=None, is_gl_posting=None)
               for r in [dict(rows[0], id=i) for i in range(1, 7)]}
        self.assertEqual(sync.plan_changes(rows, old, {})[2], [])
        for count in (None, 2, 1):
            with self.assertRaises(sync.ValidationError):
                sync.plan_changes(rows, old, {}, complete=True, expected_count=count)
        remaining = [dict(rows[0], id=i) for i in range(1, 6)]
        self.assertEqual(sync.plan_changes(remaining, old, {}, complete=True, expected_count=5)[2], [6])

    def test_registry_independent_and_missing_file_skipped(self):
        spec = next(s for s in REGISTRY if s.identifier == 'update-inventory-templates')
        self.assertEqual(spec.dependencies, ())
        with tempfile.TemporaryDirectory() as directory, patch.object(sync, 'DOWNLOADS', Path(directory)):
            self.assertEqual(sync.run_module(RunOptions()).status, 'SKIPPED')


if __name__ == '__main__':
    unittest.main()
