"""Daily selection reconciliation and replacement; synthetic API/DB only."""

import unittest
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import Mock, patch
from uuid import UUID

import psycopg2
import requests

from test_toast_orders_nested_sync import complete_order
from test_toast_orders_sync import BUSINESS_DATE, RESTAURANT_ID, order, table_counts

from archive.src.toast_sync import orders, selections

STAMP = datetime(2026, 10, 1, tzinfo=timezone.utc)
PARTITION = (BUSINESS_DATE, RESTAURANT_ID)


def source_rows(payload=None):
    return orders.flatten_order(payload or complete_order(), RESTAURANT_ID,
                                BUSINESS_DATE, STAMP)["selections"]


class SelectionAggregationTests(unittest.TestCase):
    def test_same_grain_name_is_max_and_refunds_are_not_subtracted(self):
        first = source_rows()[1]
        first.update(quantity=Decimal("0.125"), receipt_line_price=Decimal("10.25"),
                     tax=Decimal("0.75"), refund_amount=Decimal("2.25"),
                     display_name="A", parent_selection_id=None)
        second = {**first, "id": UUID(int=999), "display_name": "Z",
                  "parent_selection_id": first["id"]}
        rows = selections.aggregate([first, second], STAMP)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(set(row), set(selections.COLUMNS))
        self.assertEqual(row["selection_count"], 2)
        self.assertEqual(row["quantity_sold"], Decimal("0.250"))
        self.assertEqual(row["net_sales"], Decimal("20.50"))
        self.assertEqual(row["refund_amount"], Decimal("4.50"))
        self.assertEqual(row["tax_amount"], Decimal("1.50"))
        self.assertEqual(row["display_name"], "Z")
        self.assertNotIn("parent_selection_id", row)

    def test_every_grain_dimension_separates_groups_even_with_same_name(self):
        first = source_rows()[1]
        first.update(selection_type="NONE", dining_option_id=UUID(int=40),
                     sales_category_id=UUID(int=41))
        changes = {"business_date": BUSINESS_DATE + timedelta(days=1),
                   "restaurant_id": UUID(int=50), "item_id": UUID(int=51),
                   "dining_option_id": UUID(int=52), "sales_category_id": UUID(int=53),
                   "selection_type": "SPECIAL_REQUEST"}
        for column, value in changes.items():
            with self.subTest(column=column):
                rows = selections.aggregate([first, {**first, column: value}], STAMP)
                self.assertEqual(len(rows), 2)
                self.assertEqual(sum(row["selection_count"] for row in rows), 2)

    def test_null_dimensions_and_sql_sum_null_semantics(self):
        row = source_rows()[1]
        row.update(dict.fromkeys(("item_id", "dining_option_id", "sales_category_id", "selection_type")))
        row.update(dict.fromkeys(selections.MEASURES.values()))
        row["display_name"] = None
        result = selections.aggregate([row, row], STAMP)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["selection_count"], 2)
        for column in selections.MEASURES:
            self.assertIsNone(result[0][column])
        mixed = {**row, "quantity": Decimal("0.1"), "refund_amount": Decimal(0)}
        result = selections.aggregate([row, mixed], STAMP)[0]
        self.assertEqual(result["quantity_sold"], Decimal("0.1"))
        self.assertEqual(result["refund_amount"], Decimal(0))
        self.assertIsNone(result["net_sales"])

    def test_only_explicit_selection_void_is_excluded(self):
        rows = source_rows()
        self.assertTrue(rows[0]["voided"])
        self.assertIsNone(rows[1]["voided"])
        rows[2]["voided"] = False
        result = selections.aggregate(rows, STAMP)
        # complete_order has voided order/check parents; only the selection flag applies.
        self.assertEqual(sum(row["selection_count"] for row in result), 3)
        self.assertEqual(selections.aggregate([rows[0]], STAMP), [])

    def test_fractional_precision_beyond_decimal_default_context(self):
        row = source_rows()[1]
        row.update(quantity=Decimal("12345678901234567890.123456789012345678901"),
                   receipt_line_price=Decimal("0.00000000000000000000000000000000001"))
        result = selections.aggregate([row, row], STAMP)[0]
        self.assertEqual(result["quantity_sold"], Decimal("24691357802469135780.246913578024691357802"))
        self.assertEqual(result["net_sales"], Decimal("0.00000000000000000000000000000000002"))

    def test_financial_reconciliation_all_nonvoided_source_measures(self):
        payload = complete_order()
        source = payload["checks"][0]["selections"][0]
        source["voided"] = False
        source["refundDetails"] = {"refundAmount": Decimal("1.234567890123456789")}
        rows = source_rows(payload)
        aggregates = selections.aggregate(rows, STAMP)
        for target, source in selections.MEASURES.items():
            expected = sum((row[source] for row in rows
                            if row["voided"] is not True and row[source] is not None), Decimal(0))
            actual = sum((row[target] for row in aggregates if row[target] is not None), Decimal(0))
            self.assertEqual(actual, expected, target)
        self.assertEqual(sum(row["selection_count"] for row in aggregates), 4)

    def test_validation_rejects_bad_partitions_before_database_connection(self):
        row = selections.aggregate(source_rows(), STAMP)[0]
        cases = ([row, row], [{**row, "restaurant_id": UUID(int=99)}],
                 [{**row, "quantity_sold": Decimal("NaN")}],
                 [{**row, "selection_count": 0}], [{**row, "last_synced_at": datetime(2026, 1, 1)}])
        tables = {table: [] for table in orders.TABLE_COLUMNS}
        for rows in cases:
            with self.subTest(rows=rows), patch.object(orders, "DatabaseConnection") as db:
                with self.assertRaises(ValueError):
                    orders.upsert_order_tables(tables, selection_partitions={PARTITION: rows})
                db.assert_not_called()


class SelectionSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.locations = [{"toast_guid": RESTAURANT_ID}]
        self.write = self.enterContext(patch.object(orders, "upsert_order_tables", return_value=table_counts(1)))
        self.enterContext(patch.object(orders.logger, "info"))
        self.enterContext(patch.object(orders.logger, "error"))

    def dated(self, **kwargs):
        return orders.sync(self.client, self.locations, business_date_start=BUSINESS_DATE,
                           business_date_end=kwargs.pop("end", BUSINESS_DATE), **kwargs)

    def partitions(self):
        return self.write.call_args.kwargs["selection_partitions"]

    def test_dated_snapshot_deduplicates_orders_before_aggregation(self):
        self.client.get_paged_response_data.return_value = [complete_order(), complete_order()]
        result = self.dated()
        self.assertEqual(result["duplicates"], 1)
        self.assertEqual(sum(row["selection_count"] for row in self.partitions()[PARTITION]), 3)

    def test_successful_empty_day_replaces_partition(self):
        self.client.get_paged_response_data.return_value = []
        self.dated()
        self.assertEqual(self.partitions(), {PARTITION: []})

    def test_successful_orders_without_selections_and_all_voided_clear_partition(self):
        for payload in (order(), complete_order()):
            for check in payload["checks"]:
                for item in check["selections"]:
                    item.update(voided=True, modifiers=[])
            with self.subTest(payload=payload):
                self.client.get_paged_response_data.return_value = [payload]
                self.dated()
                self.assertEqual(self.partitions(), {PARTITION: []})

    def test_api_failure_does_not_write_and_next_day_still_runs(self):
        self.client.get_paged_response_data.side_effect = [requests.Timeout(), []]
        result = self.dated(end=BUSINESS_DATE + timedelta(days=1))
        self.assertEqual(result["api_errors"], 1)
        self.write.assert_called_once()
        self.assertEqual(self.partitions(), {(BUSINESS_DATE + timedelta(days=1), RESTAURANT_ID): []})

    def test_rejected_order_or_conflict_never_replaces_partial_daily_totals(self):
        changed = complete_order()
        changed["checks"][0]["selections"][0]["quantity"] = 999
        for payload in ([complete_order(), {}], [complete_order(), changed]):
            with self.subTest(payload=payload):
                self.client.get_paged_response_data.return_value = payload
                result = self.dated()
                self.assertGreater(result["rejected"], 0)
                self.assertEqual(self.partitions(), {})

    def test_dry_run_builds_daily_aggregates_but_does_not_write(self):
        self.client.get_paged_response_data.return_value = [complete_order()]
        with patch.object(selections, "aggregate", wraps=selections.aggregate) as aggregate:
            self.dated(dry_run=True)
        aggregate.assert_called_once()
        self.write.assert_not_called()

    def test_multiple_restaurants_and_dates_have_explicit_replacement_scopes(self):
        other_restaurant = UUID(int=98765)
        self.locations.append({"toast_guid": other_restaurant})
        next_day = BUSINESS_DATE + timedelta(days=1)
        later = complete_order()
        later["businessDate"] = int(next_day.strftime("%Y%m%d"))
        self.client.get_paged_response_data.side_effect = [[complete_order()], [later], [], [later]]
        self.dated(end=next_day)
        self.assertEqual([list(call.kwargs["selection_partitions"]) for call in self.write.call_args_list], [
            [PARTITION], [(next_day, RESTAURANT_ID)],
            [(BUSINESS_DATE, other_restaurant)], [(next_day, other_restaurant)]])

    def test_pagination_failure_after_full_page_preserves_partition(self):
        from db_utils.toast_utils import ToastClient
        self.client = object.__new__(ToastClient)
        response = Mock()
        response.json.return_value = [order(i) for i in range(1, 101)]
        with patch.object(self.client, "request", side_effect=[response, requests.Timeout()]), \
                patch("db_utils.toast_utils.time.sleep"):
            self.assertEqual(self.dated()["api_errors"], 1)
        self.write.assert_not_called()


class SelectionTransactionTests(unittest.TestCase):
    """Exercise real DatabaseConnection commit/rollback with a synthetic driver."""

    def setUp(self):
        self.committed = []
        self.pending = []
        self.fail_insert = False
        self.connection = Mock(autocommit=False)
        cursor = self.connection.cursor.return_value

        def execute(query, params):
            if query.startswith("DELETE FROM toast.selections"):
                self.pending = [row for row in self.pending
                                if (row["business_date"], row["restaurant_id"]) != params]

        def insert(cursor, query, values, page_size):
            if self.fail_insert:
                raise psycopg2.DataError("synthetic insert failure")
            self.pending.extend(dict(zip(selections.COLUMNS, value)) for value in values)

        def commit():
            self.committed = deepcopy(self.pending)

        def rollback():
            self.pending = deepcopy(self.committed)

        cursor.execute.side_effect = execute
        self.connection.commit.side_effect = commit
        self.connection.rollback.side_effect = rollback
        self.enterContext(patch("db_utils.dbconnect.psycopg2.connect", return_value=self.connection))
        self.enterContext(patch("db_utils.dbconnect.execute_values", side_effect=insert))
        self.enterContext(patch.object(orders, "upsert_rows", return_value={"inserted": 0, "updated": 0}))
        self.tables = orders.flatten_order(complete_order(), RESTAURANT_ID, BUSINESS_DATE, STAMP)

    def replace(self, rows):
        return orders.upsert_order_tables(self.tables, selection_partitions={PARTITION: rows})

    def test_rerun_and_changed_source_replace_totals_and_remove_missing_groups(self):
        rows = selections.aggregate(source_rows(), STAMP)
        self.replace(rows)
        initial = deepcopy(self.committed)
        self.replace(rows)
        self.assertEqual(self.committed, initial)
        changed = [{**rows[0], "quantity_sold": Decimal("0.5"), "net_sales": Decimal("7.25")}]
        self.replace(changed)
        self.assertEqual(self.committed, changed)
        self.connection.rollback.assert_not_called()

    def test_insert_failure_restores_deleted_partition_and_does_not_commit(self):
        rows = selections.aggregate(source_rows(), STAMP)
        self.replace(rows)
        initial = deepcopy(self.committed)
        self.connection.commit.reset_mock()
        self.fail_insert = True
        with self.assertRaises(psycopg2.DataError), self.assertLogs(orders.logger, "ERROR"):
            self.replace([{**rows[0], "net_sales": Decimal("999")}])
        self.assertEqual(self.pending, initial)
        self.assertEqual(self.committed, initial)
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()

    def test_zero_snapshot_clears_only_selected_date_and_restaurant(self):
        row = selections.aggregate(source_rows(), STAMP)[0]
        other_day = BUSINESS_DATE + timedelta(days=1)
        other_restaurant = UUID(int=98765)
        other_date_row = {**row, "business_date": other_day}
        other_location_row = {**row, "restaurant_id": other_restaurant}
        self.replace([row])
        orders.upsert_order_tables(self.tables, selection_partitions={
            (other_day, RESTAURANT_ID): [other_date_row],
            (BUSINESS_DATE, other_restaurant): [other_location_row]})
        empty_tables = {table: [] for table in orders.TABLE_COLUMNS}
        orders.upsert_order_tables(empty_tables, selection_partitions={PARTITION: []})
        self.assertEqual(self.committed, [other_location_row, other_date_row])

    def test_raw_selections_never_reach_guid_upsert(self):
        with patch.object(orders, "upsert_rows", return_value={"inserted": 0, "updated": 0}) as upsert:
            self.replace(selections.aggregate(source_rows(), STAMP))
        self.assertNotIn("selections", [call.args[1] for call in upsert.call_args_list])

    def test_later_order_table_failure_rolls_back_selection_replacement(self):
        rows = selections.aggregate(source_rows(), STAMP)
        self.replace(rows)
        initial = deepcopy(self.committed)
        self.connection.commit.reset_mock()

        def write(rows, table, columns, db):
            if table == "applied_taxes":
                raise psycopg2.DataError("synthetic tax failure")
            return {"inserted": 0, "updated": 0}

        with patch.object(orders, "upsert_rows", side_effect=write), \
                self.assertRaises(psycopg2.DataError), self.assertLogs(orders.logger, "ERROR"):
            self.replace([])
        self.assertEqual(self.pending, initial)
        self.connection.rollback.assert_called_once()
        self.connection.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
