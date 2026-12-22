"""Independently synchronize the R365 inventory template master into DataMart V2."""

import argparse
import csv
from datetime import datetime, timezone
import os
from pathlib import Path
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import psycopg2
from psycopg2 import sql

from db_utils.dbconnect import DatabaseConnection
from db_utils.r365_csv_importers import DOWNLOADS
from db_utils.v2_config import load_database_parameters
from src.maintenance_results import ModuleResult

# Confirmed R365 export timezone; independent of restaurant/server timezones.
SOURCE_TIMEZONE = 'America/New_York'

REQUIRED = {'ID', 'Location', 'Name', 'Type', 'Item Count'}
OPTIONAL = {'Created On': 'created_on', 'Modified On': 'modified_on'}
FIELDS = ('restaurant_id', 'location_name', 'name', 'recurrence', 'item_count',
          'created_on', 'modified_on', 'is_gl_posting', 'is_active')


class ValidationError(ValueError):
    def __init__(self, errors, unresolved=()):
        self.errors = errors
        self.unresolved = sorted(set(unresolved))
        super().__init__('; '.join(errors))


def source_timestamp(value, source_timezone):
    if not value.strip():
        return None
    if not source_timezone:
        raise ValueError('source timezone must be explicitly configured for nonempty timestamps')
    zone = ZoneInfo(source_timezone)
    for fmt in ('%m/%d/%Y %I:%M:%S %p', '%m/%d/%Y %I:%M %p'):
        try:
            naive = datetime.strptime(value.strip(), fmt)
            break
        except ValueError:
            pass
    else:
        raise ValueError('invalid R365 timestamp (expected MM/DD/YYYY hh:mm[:ss] AM/PM)')
    candidates = {naive.replace(tzinfo=zone, fold=fold).astimezone(timezone.utc)
                  for fold in (0, 1)
                  if naive.replace(tzinfo=zone, fold=fold).astimezone(timezone.utc)
                  .astimezone(zone).replace(tzinfo=None) == naive}
    if len(candidates) != 1:
        raise ValueError('ambiguous or nonexistent source timestamp')
    return candidates.pop()


def read_templates(path, source_timezone=SOURCE_TIMEZONE):
    rows, errors, seen = [], [], set()
    with Path(path).open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        headers = reader.fieldnames or []
        if (len(headers) != len(set(headers)) or not REQUIRED <= set(headers)
                or set(headers) - REQUIRED - OPTIONAL.keys()):
            raise ValidationError(['Unexpected CSV columns'])
        for line, raw in enumerate(reader, 2):
            try:
                if None in raw or any(value is None for value in raw.values()):
                    raise ValueError('incorrect column count')
                for key in REQUIRED:
                    if not raw[key].strip():
                        raise ValueError(f'missing {key}')
                for key in ('ID', 'Item Count'):
                    if not re.fullmatch(r'\d+', raw[key].strip()) or int(raw[key]) > 2147483647:
                        raise ValueError(f'invalid {key}')
                identifier = int(raw['ID'])
                if identifier <= 0 or identifier in seen:
                    raise ValueError('invalid or duplicate template ID')
                seen.add(identifier)
                row = dict(id=identifier, location_name=raw['Location'], name=raw['Name'],
                           recurrence=raw['Type'], item_count=int(raw['Item Count']))
                for header, field in OPTIONAL.items():
                    if header in raw:
                        row[field] = source_timestamp(raw[header], source_timezone)
                rows.append(row)
            except (ValueError, ZoneInfoNotFoundError) as error:
                errors.append(f'Row {line}: {error}')
    if not rows:
        errors.append('Empty export cannot be imported')
    if errors:
        raise ValidationError(errors)
    return rows


def resolve_locations(rows, mappings):
    by_name = {}
    for mapping in mappings:
        by_name.setdefault(mapping['name'], set()).add(mapping['restaurant_id'])
    unresolved = sorted({r['location_name'] for r in rows
                         if len(by_name.get(r['location_name'], set())) != 1})
    if unresolved:
        raise ValidationError(['Unresolved or ambiguous locations: ' + ', '.join(unresolved)], unresolved)
    return [dict(r, restaurant_id=next(iter(by_name[r['location_name']]))) for r in rows]


def classifications(observations):
    groups, result, warnings = {}, {}, []
    for row in observations:
        if row['is_gl_posting'] is not None and row['business_date'] is not None:
            groups.setdefault((row['restaurant_id'], row['template_name']), []).append(row)
    for key, rows in groups.items():
        latest = max(row['business_date'] for row in rows)
        values = {row['is_gl_posting'] for row in rows if row['business_date'] == latest}
        if len({row['is_gl_posting'] for row in rows}) > 1:
            warnings.append(f'Conflicting GL observations: restaurant {key[0]}, template {key[1]}')
        if len(values) == 1:
            result[key] = values.pop()
    return result, warnings


def plan_changes(rows, existing, evidence, *, complete=False, expected_count=None):
    if complete and (expected_count is None or expected_count != len(rows)):
        raise ValidationError(['Complete export requires an independently verified --expected-count matching the CSV'])
    changes, unchanged = [], 0
    for row in rows:
        old = existing.get(row['id'], {})
        same_identity = all(old.get(k) == row[k] for k in ('restaurant_id', 'name'))
        new = dict(row, is_active=True)
        for field in OPTIONAL.values():
            # Blank and omitted source values never erase known source timestamps.
            new[field] = row.get(field) or old.get(field)
        new['is_gl_posting'] = evidence.get((row['restaurant_id'], row['name']),
                                           old.get('is_gl_posting') if same_identity else None)
        if not old or any(new[field] != old[field] for field in FIELDS):
            changes.append(new)
        else:
            unchanged += 1
    missing = [key for key, row in existing.items()
               if row['is_active'] and key not in {r['id'] for r in rows}] if complete else []
    # Reject large reductions even with an accidentally confirmed partial snapshot.
    active = sum(row['is_active'] for row in existing.values())
    if missing and len(missing) > max(1, active * 0.2):
        raise ValidationError(['Complete export would deactivate over 20% of active templates; review the export'])
    return changes, unchanged, missing


def synchronize(path, *, source_timezone=SOURCE_TIMEZONE, dry_run=False, complete=False, expected_count=None):
    rows = read_templates(path, source_timezone)
    with DatabaseConnection(connection_parameters=load_database_parameters()) as db:
        if dry_run:
            db.execute('SET TRANSACTION READ ONLY')
        else:
            db.execute('LOCK TABLE r365.inventory_templates IN SHARE ROW EXCLUSIVE MODE')
        db.execute('''SELECT l.name, r.id AS restaurant_id FROM r365.locations l
                      JOIN core.restaurants r ON r.r365_guid = l.id''')
        rows = resolve_locations(rows, db.fetchall())
        db.execute('''SELECT r.id AS restaurant_id, c.template_name, c.business_date, c.is_gl_posting
                      FROM r365.v_inventory_counts c JOIN core.restaurants r ON r.r365_guid = c.location_id
                      WHERE c.is_completed OR c.is_approved''')
        evidence, warnings = classifications(db.fetchall())
        db.execute("SELECT to_regclass('r365.inventory_templates') AS relation")
        exists = db.fetchone()['relation'] is not None
        if exists:
            db.execute('SELECT * FROM r365.inventory_templates')
            existing = {r['id']: dict(r) for r in db.fetchall()}
        else:
            existing = {}
        changes, unchanged, missing = plan_changes(rows, existing, evidence,
                                                    complete=complete, expected_count=expected_count)
        if not dry_run:
            columns = ('id', *FIELDS)
            query = sql.SQL('''INSERT INTO r365.inventory_templates ({columns}) VALUES ({values})
                ON CONFLICT (id) DO UPDATE SET {updates}, last_synced_at = CURRENT_TIMESTAMP''').format(
                columns=sql.SQL(', ').join(map(sql.Identifier, columns)),
                values=sql.SQL(', ').join(sql.Placeholder() for _ in columns),
                updates=sql.SQL(', ').join(sql.SQL('{} = EXCLUDED.{}').format(sql.Identifier(f), sql.Identifier(f))
                                           for f in FIELDS))
            for row in changes:
                db.execute(query, tuple(row[f] for f in columns))
            if missing:
                db.execute('''UPDATE r365.inventory_templates SET is_active = FALSE,
                              last_synced_at = CURRENT_TIMESTAMP WHERE id = ANY(%s)''', (missing,))
        final = {**existing, **{r['id']: r for r in changes}}
        active = [r for key, r in final.items() if r['is_active'] and key not in missing]
        metrics = {'Templates read': len(rows), 'Templates inserted': sum(r['id'] not in existing for r in changes),
                   'Templates updated': sum(r['id'] in existing for r in changes),
                   'Templates unchanged': unchanged, 'Templates deactivated': len(missing),
                   'Active templates': len(active), 'Distinct restaurants': len({r['restaurant_id'] for r in active}),
                   'Weekly templates': sum(r['recurrence'].lower() == 'weekly' for r in active),
                   'Daily templates': sum(r['recurrence'].lower() == 'daily' for r in active),
                   'GL-affecting templates': sum(r['is_gl_posting'] is True for r in active),
                   'Weekly GL-affecting templates': sum(r['is_gl_posting'] is True and r['recurrence'].lower() == 'weekly' for r in active),
                   'Unknown GL classifications': sum(r['is_gl_posting'] is None for r in active),
                   'Unresolved locations': 0, 'Validation exceptions': 0}
    return metrics, warnings


def run_module(options):
    path = DOWNLOADS / 'InventoryCountTemplates.csv'
    if not path.exists():
        return ModuleResult('update-inventory-templates', 'SKIPPED', warnings=['Template CSV is missing'],
                            outcome_code='OPTIONAL_INPUT_MISSING')
    try:
        metrics, warnings = synchronize(path, source_timezone=os.environ.get('R365_CSV_TIMEZONE', SOURCE_TIMEZONE), dry_run=options.dry_run)
        return ModuleResult('update-inventory-templates', metrics=metrics, warnings=warnings)
    except ValidationError as error:
        return ModuleResult('update-inventory-templates', 'FAILED',
                            metrics={'Validation exceptions': len(error.errors), 'Unresolved locations': len(error.unresolved)},
                            errors=error.errors)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--csv', type=Path, default=DOWNLOADS / 'InventoryCountTemplates.csv')
    parser.add_argument('--source-timezone', default=os.environ.get('R365_CSV_TIMEZONE', SOURCE_TIMEZONE))
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--complete-export', action='store_true', help='Assert this is a verified complete replacement export')
    parser.add_argument('--expected-count', type=int, help='Independently verified complete export row count')
    args = parser.parse_args(argv)
    if not args.csv.exists():
        print('SKIPPED: Template CSV is missing')
        return 0
    try:
        metrics, warnings = synchronize(args.csv, source_timezone=args.source_timezone, dry_run=args.dry_run,
                                         complete=args.complete_export, expected_count=args.expected_count)
    except ValidationError as error:
        print(f'Validation exceptions: {len(error.errors)}; Unresolved locations: {len(error.unresolved)}')
        for message in error.errors:
            print(message)
        return 1
    except (OSError, ValueError, ConnectionError, psycopg2.Error):
        print('Inventory template sync failed; verify V2 configuration, migration and access. No partial import committed.')
        return 1
    print('DRY RUN — proposed results' if args.dry_run else 'Inventory template synchronization complete')
    for key, value in metrics.items():
        print(f'{key}: {value}')
    for warning in warnings:
        print(f'WARNING: {warning}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
