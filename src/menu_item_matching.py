"""Shared Toast/R365 matching, source reads, inserts, and review reports.

Database connections and target configuration belong to the calling command.
"""

import csv
from collections import Counter, defaultdict
from pathlib import Path

REPORT_COLUMNS = (
    'restaurant_id', 'toast_restaurant_id', 'toast_menu_item_id', 'toast_name',
    'concept', 'status', 'r365_menu_item_id', 'r365_pos_item_id',
    'candidate_menu_ids', 'candidate_pos_ids',
    'existing_menu_id', 'existing_pos_id',
)
ITEM_REVIEW_COLUMNS = (
    'restaurant_id', 'toast_restaurant_id', 'toast_menu_item_id', 'toast_name',
    'concept', 'r365_menu_item_id', 'r365_name', 'is_active', 'recipe_id', 'is_recipe_assigned',
    'category_1', 'category_2', 'category_3', 'missing_fields',
    'r365_pos_item_ids', 'r365_pos_item_names',
)
SPECIALTY_PATH = Path(__file__).resolve().parents[1] / 'specialty.txt'
EXCLUDED_PREFIXES = ('No ', 'Seat ', '& ', 'Splash ')
EXCLUDED_SUFFIXES = (
    ' Allergy', 'for Salad', 'for Steak', 'for Sand', 'for Taco',
    ' Catering', 'for Cali-Club', 'for Edge',
)


def normalize_name(value):
    """Normalize only case and whitespace; preserve punctuation and concept."""
    return ' '.join((value or '').split()).casefold()


def build_item_review(toast_items, menu_items, specialty_names):
    """Find concept-matched R365 items needing recipe/category setup.

    This review is independent of existing ID mappings and POS matches. Keep
    restaurant and Toast identities, and all R365 candidates for manual review.
    """
    menus = defaultdict(list)
    for row in menu_items:
        if normalize_name(row['name']):
            menus[normalize_name(row['name'])].append(row)
    excluded = {normalize_name(name) for name in specialty_names}
    report = []
    seen = set()
    for toast in toast_items:
        name = (toast['toast_name'] or '').strip()
        concept = (toast['concept'] or '').strip()
        if (toast['restaurant_id'] is None or toast['r365_guid'] is None
                or not name or not concept or normalize_name(name) in excluded
                or name.startswith(EXCLUDED_PREFIXES) or name.endswith(EXCLUDED_SUFFIXES)):
            continue
        for menu in menus[normalize_name(f'{concept} - {name}')]:
            missing = [field for field in ('recipe_id', 'category_1', 'category_2', 'category_3')
                       if menu.get(field) is None or not str(menu[field]).strip()]
            key = (toast['restaurant_id'], toast['toast_menu_item_id'], menu['id'])
            if not missing or key in seen:
                continue
            seen.add(key)
            row = {field: toast[field] for field in (
                'restaurant_id', 'toast_restaurant_id', 'toast_menu_item_id', 'toast_name', 'concept',
            )}
            row.update({field: menu.get(field) for field in (
                'recipe_id', 'is_recipe_assigned', 'category_1', 'category_2', 'category_3',
            )})
            row.update(r365_menu_item_id=menu['id'], r365_name=menu['name'],
                       is_active=menu.get('is_active', True), missing_fields='|'.join(missing))
            report.append(row)
    return sorted(report, key=lambda row: (
        normalize_name(row['concept']), normalize_name(row['toast_name']),
        str(row['restaurant_id']), str(row['toast_menu_item_id']), str(row['r365_menu_item_id']),
    ))


def write_review_reports(report_path, items_report_path, report, toast_items, menus, positions=()):
    """Export both reviews before any inserts; a file error prevents writes."""
    report_path, items_report_path = Path(report_path), Path(items_report_path)
    if report_path.resolve() == items_report_path.resolve():
        raise ValueError('--report and --items-report must use different paths')
    specialty_names = SPECIALTY_PATH.read_text(encoding='utf-8').splitlines()
    items = build_item_review(toast_items, menus, specialty_names)
    pos_by_menu = defaultdict(list)
    for pos in positions:
        pos_by_menu[normalize_name(pos['menu_item'])].append(pos)
    for item in items:
        candidates = pos_by_menu[normalize_name(item['r365_name'])]
        item['r365_pos_item_ids'] = '|'.join(str(p['pos_item_id']) for p in candidates)
        item['r365_pos_item_names'] = '|'.join(p.get('pos_item_name') or '' for p in candidates)
    for path, columns, rows in (
        (report_path, REPORT_COLUMNS, report),
        (items_report_path, ITEM_REVIEW_COLUMNS, items),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('w', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)
    return items


def print_missing_category_2(items):
    """Print each concept-prefixed R365 name once for manual categorization."""
    names = sorted({row['r365_name'] for row in items
                    if row.get('is_active', True) and not normalize_name(row['category_2'])},
                   key=normalize_name)
    print(f'R365 items missing category_2 ({len(names):,}):')
    for name in names:
        print(f'  {name}')


def build_mapping(toast_items, menu_items, pos_items, existing):
    menus = defaultdict(list)
    positions = defaultdict(list)
    for row in menu_items:
        if normalize_name(row['name']):
            menus[normalize_name(row['name'])].append(row)
    for row in pos_items:
        if normalize_name(row['menu_item']):
            positions[normalize_name(row['menu_item'])].append(row)
    saved = {(row['restaurant_id'], row['toast_menu_item_id']): row for row in existing}
    # Duplicate company assignments must not result in guessed restaurant mappings.
    toast_counts = Counter((row['toast_restaurant_id'], row['toast_menu_item_id'])
                           for row in toast_items)
    proposed, report = [], []
    for row in toast_items:
        result = {column: '' for column in REPORT_COLUMNS}
        result.update({key: row.get(key) for key in (
            'restaurant_id', 'toast_restaurant_id', 'toast_menu_item_id',
            'toast_name', 'concept',
        )})
        key = (row['restaurant_id'], row['toast_menu_item_id'])
        previous = saved.get(key)
        if previous:
            result['existing_menu_id'] = previous['r365_menu_item_id']
            result['existing_pos_id'] = previous['r365_pos_item_id']
        candidate = None
        if toast_counts[(row['toast_restaurant_id'], row['toast_menu_item_id'])] != 1:
            status = 'ambiguous_restaurant'
        elif row['restaurant_id'] is None or row['r365_guid'] is None:
            status = 'missing_restaurant_link'
        elif not normalize_name(row['concept']):
            status = 'missing_concept'
        elif not normalize_name(row['toast_name']):
            status = 'missing_toast_name'
        else:
            name = normalize_name(f"{row['concept'].strip()} - {row['toast_name'].strip()}")
            menu_candidates = menus[name]
            result['candidate_menu_ids'] = '|'.join(str(item['id']) for item in menu_candidates)
            if len(menu_candidates) != 1:
                status = 'unmatched_menu' if not menu_candidates else 'ambiguous_menu'
            else:
                menu = menu_candidates[0]
                result['r365_menu_item_id'] = menu['id']
                pos_candidates = positions[normalize_name(menu['name'])]
                result['candidate_pos_ids'] = '|'.join(str(item['pos_item_id']) for item in pos_candidates)
                if len(pos_candidates) != 1:
                    status = 'unmatched_pos' if not pos_candidates else 'ambiguous_pos'
                else:
                    result['r365_pos_item_id'] = pos_candidates[0]['pos_item_id']
                    candidate = (menu['id'], pos_candidates[0]['pos_item_id'])
                    status = 'matched'
        if previous:
            old = (previous['r365_menu_item_id'], previous['r365_pos_item_id'])
            status = ('existing_unchanged' if candidate == old else
                      'existing_conflict' if candidate is not None else 'existing_' + status)
        elif candidate is not None:
            proposed.append((row['restaurant_id'], row['toast_menu_item_id'], *candidate))
        result['status'] = status
        report.append(result)
    return proposed, report


def read_sources(db):
    db.execute('''
        SELECT restaurant.id AS restaurant_id, item.restaurant_id AS toast_restaurant_id,
               item.id AS toast_menu_item_id, item.name AS toast_name,
               restaurant.concept, restaurant.r365_guid
        FROM toast.menu_items AS item
        LEFT JOIN core.restaurants AS restaurant ON restaurant.toast_guid = item.restaurant_id
        ORDER BY item.restaurant_id, item.id, restaurant.id
    ''')
    toast_items = list(db.fetchall())
    # Configuration ingestion may lag behind sales. Use real item GUIDs, never
    # selection GUIDs, and exclude modifiers and voids. No date window: unresolved
    # items must remain visible even after they stop selling.
    db.execute('''
        SELECT DISTINCT restaurant.id AS restaurant_id, sale.restaurant_id AS toast_restaurant_id,
               sale.item_id AS toast_menu_item_id, sale.display_name AS toast_name,
               restaurant.concept, restaurant.r365_guid
        FROM toast.selections sale
        JOIN core.restaurants restaurant ON restaurant.toast_guid = sale.restaurant_id
        WHERE sale.parent_selection_id IS NULL AND sale.item_id IS NOT NULL
          AND sale.is_current AND NOT COALESCE(sale.voided, FALSE)
          AND NULLIF(BTRIM(sale.display_name), '') IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM toast.menu_items item
                          WHERE item.restaurant_id = sale.restaurant_id AND item.id = sale.item_id)
        ORDER BY toast_restaurant_id, toast_menu_item_id, toast_name, restaurant_id
    ''')
    toast_items.extend(db.fetchall())
    db.execute('''
        SELECT id, name, is_active, recipe_id, is_recipe_assigned, category_1, category_2, category_3
        FROM r365.menu_items ORDER BY id
    ''')
    menus = db.fetchall()
    db.execute('SELECT pos_item_id, pos_item_name, menu_item FROM r365.pos_items ORDER BY pos_item_id')
    positions = db.fetchall()
    db.execute("SELECT to_regclass('core.menu_item_mapping') AS mapping_table")
    exists = db.fetchone()['mapping_table'] is not None
    existing = []
    if exists:
        db.execute('''
            SELECT restaurant_id, toast_menu_item_id, r365_menu_item_id, r365_pos_item_id
            FROM core.menu_item_mapping
        ''')
        existing = db.fetchall()
    return toast_items, menus, positions, existing, exists


def write_mappings(db, rows):
    """Insert new matches only; never overwrite automatic or manual decisions."""
    inserted = 0
    # Batches give accurate insert counts, including conflicts from concurrent runs.
    for start in range(0, len(rows), 500):
        db.executemany('''
            INSERT INTO core.menu_item_mapping
                (restaurant_id, toast_menu_item_id, r365_menu_item_id, r365_pos_item_id,
                 match_method)
            VALUES %s
            ON CONFLICT (restaurant_id, toast_menu_item_id) DO NOTHING
            RETURNING restaurant_id
        ''', [(*row, 'concept_name') for row in rows[start:start + 500]], page_size=500)
        inserted += len(db.fetchall())
    return inserted


def source_warnings(db):
    """Freshness is observable, not assumed from a successful query."""
    db.execute("""
        SELECT restaurant.id, MAX(item.last_synced_at) AS synced_at,
               MAX(item.last_synced_at) < CURRENT_TIMESTAMP - INTERVAL '2 days' AS stale
        FROM core.restaurants restaurant
        LEFT JOIN toast.menu_items item ON item.restaurant_id = restaurant.toast_guid
        WHERE restaurant.active AND restaurant.toast_guid IS NOT NULL
        GROUP BY restaurant.id
    """)
    stale = [row for row in db.fetchall() if row['synced_at'] is None or row['stale']]
    if stale:
        return [f'Toast catalog is missing or over two days old at {len(stale)} active restaurants. '
                'Sales supplement sold items only; refresh upstream Toast configuration ingestion '
                'to discover unsold new items and catalog renames.']
    return []


def mapping_result(toast_items, menus, positions, report, item_review, inserted, *, dry_run=False,
                   warnings=()):
    """Separate actionable category work from recipe and identity diagnostics."""
    from dataclasses import replace
    from src.maintenance_registry import MENU_REPORT
    from src.maintenance_results import ModuleResult

    status_by_key = {(r['restaurant_id'], r['toast_menu_item_id']): r for r in report}
    groups = {}
    for item in item_review:
        if not item.get('is_active', True) or normalize_name(item['category_2']):
            continue
        status = status_by_key[(item['restaurant_id'], item['toast_menu_item_id'])]
        if 'ambiguous' in status['status'] or 'conflict' in status['status']:
            continue
        # Deduplicate restaurant copies while retaining distinct R365 targets and Toast names.
        key = (item['r365_menu_item_id'], normalize_name(item['toast_name']))
        groups.setdefault(key, item)
    rows = [(r['toast_name'], r['r365_name'], 'MISSING') for r in groups.values()]
    counts = Counter(row['status'] for row in report)
    categorized_no_recipe = {r['r365_menu_item_id'] for r in item_review
                              if normalize_name(r['category_2']) and not r['recipe_id']
                              and r.get('is_active', True)}
    findings = replace(MENU_REPORT, rows=rows, notes=[
        f'Toast items matched to R365 without Category 2: {len(rows):,}',
        'Full Toast/R365 identifiers and restaurant details are in the setup CSV.',
        *['WARNING: ' + warning for warning in warnings],
    ])
    if warnings and not rows:
        findings.empty_message = ('No Category 2 exceptions found in available data; '
                                  'catalog coverage is incomplete. See warnings.')
    return ModuleResult('menu-mapping', 'WARNING' if warnings else 'SUCCESS', metrics={
        'Toast identities inspected': len(toast_items),
        'Mappings inserted': inserted,
        'Mappings updated': 0,
        'Mappings unchanged': counts['existing_unchanged'],
        'New mapping candidates (preview)' if dry_run else 'Unique mapping candidates': counts['matched'],
        'Toast items without R365 menu match': sum(n for status, n in counts.items() if 'unmatched_menu' in status),
        'Categorized items without recipe (informational)': len(categorized_no_recipe),
        'Ambiguous or conflicting matches': sum(n for status, n in counts.items() if 'ambiguous' in status or 'conflict' in status),
        'Missing POS links': sum(n for status, n in counts.items() if 'unmatched_pos' in status),
    }, warnings=list(warnings), findings=[findings])
