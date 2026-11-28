"""Daily selection facts, built only from complete restaurant/business-day snapshots."""

from datetime import date, datetime
from decimal import Decimal, localcontext
from uuid import UUID

GRAIN = ("business_date", "restaurant_id", "item_id", "dining_option_id",
         "sales_category_id", "selection_type")
MEASURES = {"quantity_sold": "quantity", "net_sales": "receipt_line_price",
            "refund_amount": "refund_amount", "tax_amount": "tax"}
COLUMNS = (*GRAIN, "display_name", "selection_count", *MEASURES, "last_synced_at")


def aggregate(rows, synced_at):
    """Match SQL COUNT/SUM/MAX, including null keys and all-null measure groups.

    Prices and refunds remain separate source measures; neither multiplication by
    quantity nor another refund subtraction is appropriate here. Modifier rows
    are ordinary selections. Only an explicit selection void excludes a row.
    """
    rows = [row for row in rows if row["voided"] is not True]
    # NUMERIC has no declared scale. Widen Decimal's default 28-digit context so
    # summation cannot round long fractional source values or large totals.
    numbers = [row[source] for row in rows for source in MEASURES.values()
               if row[source] is not None]
    precision = (max(value.adjusted() for value in numbers)
                 - min(value.as_tuple().exponent for value in numbers)
                 + 1 + len(str(len(rows)))) if numbers else 28
    groups = {}
    with localcontext() as context:
        context.prec = max(28, precision)
        for row in rows:
            key = tuple(row[column] for column in GRAIN)
            if key not in groups:
                groups[key] = {**dict(zip(GRAIN, key)), "display_name": None,
                               "selection_count": 0, **dict.fromkeys(MEASURES),
                               "last_synced_at": synced_at}
            result = groups[key]
            result["selection_count"] += 1
            name = row["display_name"]
            if name is not None and (result["display_name"] is None or name > result["display_name"]):
                result["display_name"] = name
            for target, source in MEASURES.items():
                value = row[source]
                if value is not None:
                    result[target] = value if result[target] is None else result[target] + value
    return list(groups.values())


def validate_partitions(partitions):
    """Reject malformed replacements before opening the write transaction."""
    for (business_date, restaurant_id), rows in partitions.items():
        if type(business_date) is not date or not isinstance(restaurant_id, UUID):
            raise ValueError("Selection partition requires a business date and restaurant UUID")
        seen = set()
        for row in rows:
            if set(row) != set(COLUMNS):
                raise ValueError("Unexpected aggregate selection columns")
            if (row["business_date"], row["restaurant_id"]) != (business_date, restaurant_id):
                raise ValueError("Selection aggregate is outside its replacement partition")
            key = tuple(row[column] for column in GRAIN)
            if key in seen:
                raise ValueError("Duplicate selection aggregate grain")
            seen.add(key)
            for column in ("item_id", "dining_option_id", "sales_category_id"):
                if row[column] is not None and not isinstance(row[column], UUID):
                    raise ValueError("Selection dimension must be a UUID or null")
            for column in ("selection_type", "display_name"):
                if row[column] is not None and not isinstance(row[column], str):
                    raise ValueError("Selection text must be a string or null")
            if type(row["selection_count"]) is not int or not 0 < row["selection_count"] < 2**63:
                raise ValueError("Selection count must be a positive bigint")
            for column in MEASURES:
                value = row[column]
                if value is not None and (not isinstance(value, Decimal) or not value.is_finite()):
                    raise ValueError("Selection measure must be a finite Decimal or null")
            stamp = row["last_synced_at"]
            if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
                raise ValueError("Selection sync timestamp must have an offset")


def replace_partitions(partitions, db):
    """Caller owns the transaction; empty validated snapshots clear stale facts."""
    inserted = 0
    for (business_date, restaurant_id), rows in sorted(partitions.items()):
        # Serialize replacements even when a partition has no existing rows.
        db.execute("SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(%s, 0))",
                   (f"toast.selections:{restaurant_id}:{business_date}",))
        db.execute("DELETE FROM toast.selections WHERE business_date = %s AND restaurant_id = %s",
                   (business_date, restaurant_id))
        for offset in range(0, len(rows), 100):
            values = [tuple(row[column] for column in COLUMNS) for row in rows[offset:offset + 100]]
            db.executemany(f"INSERT INTO toast.selections ({', '.join(COLUMNS)}) VALUES %s",
                           values, page_size=len(values))
        inserted += len(rows)
    return {"inserted": inserted, "updated": 0}
