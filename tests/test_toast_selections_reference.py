"""Optional offline parity checks against the read-only reference checkout.

Set DATAMART_INGESTION_REFERENCE to its repository root to enable these tests.
Only synthetic selections and mocked writers are used.
"""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import importlib
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

import requests

from archive.src.toast_sync import orders, selections
from test_toast_orders_nested_sync import complete_order
from test_toast_orders_sync import BUSINESS_DATE, RESTAURANT_ID, table_counts

REFERENCE = os.environ.get("DATAMART_INGESTION_REFERENCE")
ROOT = Path(__file__).resolve().parents[1]
STAMP = datetime(2026, 10, 1, tzinfo=timezone.utc)


@unittest.skipUnless(REFERENCE, "Set DATAMART_INGESTION_REFERENCE for reference parity checks")
class ReferenceParityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Imports must not create caches in the read-only reference repository.
        cls.previous_bytecode = sys.dont_write_bytecode
        sys.dont_write_bytecode = True
        sys.path.insert(0, str(Path(REFERENCE) / "src"))
        cls.addClassCleanup(sys.path.pop, 0)
        cls.addClassCleanup(setattr, sys, "dont_write_bytecode", cls.previous_bytecode)
        cls.reference_orders = importlib.import_module("datamart_ingestion.toast_sync.orders")
        cls.reference_selections = importlib.import_module("datamart_ingestion.toast_sync.selections")

    def test_identical_nested_source_selections_produce_identical_aggregates(self):
        actual_source, expected_source = [], []
        for restaurant in (RESTAURANT_ID, UUID(int=98765)):
            for day in (BUSINESS_DATE, BUSINESS_DATE + timedelta(days=1)):
                for voided in (None, False, True):
                    for null_dimensions in (False, True):
                        payload = complete_order()
                        payload["businessDate"] = int(day.strftime("%Y%m%d"))
                        item = payload["checks"][0]["selections"][0]
                        item.update(voided=voided, quantity=Decimal("12345678901234567890.123456789012345678901"),
                                    receiptLinePrice=Decimal("0.00000000000000000000000000000000001"),
                                    refundDetails={"refundAmount": Decimal("1.234567890123456789"),
                                                   "taxRefundAmount": Decimal("99")},
                                    salesCategory={"guid": str(UUID(int=restaurant.int + 1))})
                        modifier = item["modifiers"][0]
                        # The same item may appear as both a parent and a child.
                        modifier.update(item=deepcopy(item["item"]), selectionType=item.get("selectionType"),
                                        salesCategory=deepcopy(item["salesCategory"]))
                        if null_dimensions:
                            for row in (item, modifier):
                                row.update(item=None, diningOption=None, salesCategory=None, selectionType=None,
                                           quantity=None, receiptLinePrice=None, tax=None, refundDetails=None)
                        actual = orders.flatten_order(deepcopy(payload), restaurant, day, STAMP)["selections"]
                        expected = self.reference_orders.flatten_order(deepcopy(payload), restaurant, day, STAMP)["selections"]
                        self.assertEqual(actual, expected)
                        actual_source.extend(actual)
                        expected_source.extend(expected)
        self.assertEqual(selections.aggregate(actual_source, STAMP),
                         self.reference_selections.aggregate(expected_source, STAMP))

    def test_daily_snapshot_workflow_matches_reference(self):
        changed = complete_order()
        changed["checks"][0]["selections"][0]["quantity"] = 999
        cases = [[], [complete_order()], [complete_order(), complete_order()],
                 [complete_order(), {}], [complete_order(), changed], requests.Timeout()]
        for payload in cases:
            calls = []
            for module in (orders, self.reference_orders):
                client = Mock()
                if isinstance(payload, Exception):
                    client.get_paged_response_data.side_effect = payload
                else:
                    client.get_paged_response_data.return_value = deepcopy(payload)
                counts = table_counts(1)
                # This checkout intentionally has no transactional service-charge table.
                counts = {table: counts.get(table, {"inserted": 0, "updated": 0})
                          for table in module.TABLE_COLUMNS}
                with patch.object(module, "datetime", wraps=datetime) as clock, \
                        patch.object(module.logger, "error"), \
                        patch.object(module, "upsert_order_tables", return_value=counts) as write:
                    clock.now.return_value = STAMP
                    result = module.sync(client, [{"toast_guid": RESTAURANT_ID}],
                                         business_date_start=BUSINESS_DATE, business_date_end=BUSINESS_DATE)
                calls.append((result, write.call_args))
            for key in ("requested", "returned", "rejected", "duplicates", "api_errors", "database_errors"):
                self.assertEqual(calls[0][0][key], calls[1][0][key])
            self.assertEqual(None if calls[0][1] is None else calls[0][1].kwargs,
                             None if calls[1][1] is None else calls[1][1].kwargs)

    def test_partition_writes_match_reference_including_locks_and_chunks(self):
        row = selections.aggregate(orders.flatten_order(complete_order(), RESTAURANT_ID,
                                                       BUSINESS_DATE, STAMP)["selections"], STAMP)[0]
        rows = [{**row, "item_id": UUID(int=index)} for index in range(205)]
        partitions = {(BUSINESS_DATE, RESTAURANT_ID): rows,
                      (BUSINESS_DATE + timedelta(days=1), RESTAURANT_ID): []}
        results, calls = [], []
        for module in (selections, self.reference_selections):
            module.validate_partitions(partitions)
            db = Mock()
            results.append(module.replace_partitions(partitions, db))
            calls.append(db.mock_calls)
        self.assertEqual(results[0], results[1])
        self.assertEqual(calls[0], calls[1])

    def test_table_and_migration_match_reference(self):
        def selection_ddl(path):
            sql = path.read_text()
            start = sql.index("CREATE TABLE IF NOT EXISTS toast.selections (")
            return sql[start:sql.index("CREATE TABLE IF NOT EXISTS toast.payments (", start)].strip()

        self.assertEqual(selection_ddl(ROOT / "db_utils/schema/toast_orders.sql"),
                         selection_ddl(Path(REFERENCE) / "sql/reference/toast_orders.sql"))
        self.assertEqual((ROOT / "db_utils/schema/toast_selections_daily_migration.sql").read_text(),
                         (Path(REFERENCE) / "sql/proposals/toast_selections_daily.sql").read_text())


if __name__ == "__main__":
    unittest.main()
