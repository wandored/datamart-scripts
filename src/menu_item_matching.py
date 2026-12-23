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
        if row.get('is_active', True) and normalize_name(row['name']):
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
               restaurant.concept, restaurant.r365_guid,
               to_jsonb(restaurant)->>'name' AS restaurant_name
        FROM toast.menu_items AS item
        LEFT JOIN core.restaurants AS restaurant ON restaurant.toast_guid = item.restaurant_id
        ORDER BY item.restaurant_id, item.id, restaurant.id
    ''')
    toast_items = list(db.fetchall())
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
            SELECT m.restaurant_id, m.toast_menu_item_id, m.r365_menu_item_id, m.r365_pos_item_id,
                   r.toast_guid AS toast_restaurant_id, to_jsonb(r)->>'name' AS restaurant_name
            FROM core.menu_item_mapping m LEFT JOIN core.restaurants r ON r.id=m.restaurant_id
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
                'Refresh upstream Toast configuration ingestion before treating '
                'the catalog as complete.']
    return []


def mapping_result(toast_items, menus, positions, report, item_review, inserted, *, dry_run=False,
                   warnings=()):
    """Separate actionable category work from recipe and identity diagnostics."""
    from dataclasses import replace
    from src.maintenance_registry import MENU_REPORT
    from src.maintenance_results import ModuleResult

    groups = {}
    for item in item_review:
        if not item.get('is_active', True) or normalize_name(item['category_2']):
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


def observe_names(db, source_system, records, *, previous=None, dry_run=False):
    """Compare stable identities. A first observation is a baseline, never a rename.

    CSV callers supply the pre-upsert names under their table lock. Toast callers
    use our own observations, independent of ingestion's refreshed catalog.
    """
    db.execute('SELECT source_id, restaurant_key, name FROM core.menu_name_observations '
               'WHERE source_system=%s', (source_system,))
    saved = {(r['source_id'], r['restaurant_key']): r['name'] for r in db.fetchall()}
    if previous is not None:
        saved.update(previous)
    changes = []
    for source_id, restaurant_key, name in records:
        key = (str(source_id), str(restaurant_key or ''))
        if key in saved and saved[key] != name:
            change = dict(source_system=source_system, source_id=key[0], restaurant_key=key[1],
                          previous_name=saved[key], current_name=name, evidence='Observed stable identity')
            changes.append(change)
            if not dry_run:
                db.execute('''INSERT INTO core.menu_name_changes
                    (source_system,source_id,restaurant_key,previous_name,current_name,evidence)
                    VALUES (%(source_system)s,%(source_id)s,%(restaurant_key)s,
                            %(previous_name)s,%(current_name)s,%(evidence)s)''', change)
    if not dry_run:
        rows = [(source_system,str(identity),str(restaurant or ''),name)
                for identity,restaurant,name in records]
        rows = list(dict.fromkeys(rows))
        if rows:
            db.executemany('''INSERT INTO core.menu_name_observations
                (source_system,source_id,restaurant_key,name) VALUES %s
                ON CONFLICT (source_system,source_id,restaurant_key) DO UPDATE
                SET name=EXCLUDED.name, observed_at=clock_timestamp()''', rows, page_size=500)
    return changes


ACTION_COLUMNS = (
    'source_system', 'previous_name', 'current_name', 'recipe_status', 'category_2_status',
    'mapping_status', 'evidence', 'source_id', 'restaurant_id', 'restaurant_name',
    'toast_restaurant_id', 'toast_menu_item_id', 'r365_menu_item_id', 'r365_pos_item_id',
    'existing_menu_id', 'candidate_menu_ids', 'candidate_pos_ids',
)


def review_excluded(toast, specialty_names):
    name = (toast.get('toast_name') or '').strip()
    return (normalize_name(name) in {normalize_name(n) for n in specialty_names}
            or name.startswith(EXCLUDED_PREFIXES) or name.endswith(EXCLUDED_SUFFIXES))


def build_action_review(toast_items, menus, positions, existing, report, changes=(), specialty_names=()):
    """Review identity/name/setup independently; never mutate saved mappings."""
    menu_by_id = {str(m['id']): m for m in menus}
    pos_by_id = {str(p['pos_item_id']): p for p in positions}
    toast_by_key = {(t['restaurant_id'], t['toast_menu_item_id']): t for t in toast_items}
    saved = {(m['restaurant_id'], m['toast_menu_item_id']): m for m in existing}
    reports = {(r['restaurant_id'], r['toast_menu_item_id']): r for r in report}
    changes_by_key = defaultdict(list)
    for c in changes:
        changes_by_key[(c['source_system'], str(c['source_id']), str(c['restaurant_key']))].append(c)
    rows = []
    for key in dict.fromkeys([*toast_by_key, *saved]):
        toast = toast_by_key.get(key, {})
        if toast and review_excluded(toast, specialty_names):
            continue
        link = saved.get(key, {})
        match = reports.get(key, {})
        menu_id = link.get('r365_menu_item_id') or match.get('r365_menu_item_id')
        menu = menu_by_id.get(str(menu_id), {})
        pos_id = link.get('r365_pos_item_id') or match.get('r365_pos_item_id')
        status = match.get('status', 'mapped_toast_absent')
        if link and not menu:
            status = 'mapped_r365_absent'
        elif menu and not menu.get('is_active', True):
            status = 'mapped_r365_inactive' if link else 'inactive_candidate'
        elif link and str(pos_id) not in pos_by_id:
            status = 'mapped_pos_absent'
        recipe = recipe_review_status(menu)
        category = menu.get('category_2') if normalize_name(menu.get('category_2')) else 'MISSING'
        base = dict(source_system='Toast / R365', previous_name=None,
                    current_name=menu.get('name') or toast.get('toast_name'),
                    recipe_status=recipe, category_2_status=category, mapping_status=status,
                    evidence='Stable mapping reconciliation' if link else 'Menu setup review',
                    source_id=str(menu_id or key[1]), restaurant_id=key[0],
                    restaurant_name=toast.get('restaurant_name') or link.get('restaurant_name'),
                    toast_restaurant_id=toast.get('toast_restaurant_id') or link.get('toast_restaurant_id'), toast_menu_item_id=key[1],
                    r365_menu_item_id=menu_id, r365_pos_item_id=pos_id,
                    existing_menu_id=link.get('r365_menu_item_id'),
                    candidate_menu_ids=match.get('candidate_menu_ids'),
                    candidate_pos_ids=match.get('candidate_pos_ids'))
        if (status != 'existing_unchanged' or 'REVIEW' in recipe
                or category == 'MISSING'):
            rows.append(base)
        for candidate_id in (match.get('candidate_menu_ids') or '').split('|'):
            candidate = menu_by_id.get(candidate_id)
            if not candidate or candidate_id == str(menu_id):
                continue
            rows.append({**base, 'source_system': 'R365 menu',
                'source_id': candidate_id, 'r365_menu_item_id': candidate['id'],
                'current_name': candidate['name'], 'mapping_status': 'replacement_identity_review',
                'evidence': 'Name matches a different R365 UUID; existing mapping retained',
                'recipe_status': recipe_review_status(candidate),
                'category_2_status': candidate.get('category_2') if normalize_name(candidate.get('category_2')) else 'MISSING'})
        identities = [('Toast', str(key[1]), str(toast.get('toast_restaurant_id') or ''), toast.get('toast_name')),
                      ('R365 menu', str(menu_id), '', menu.get('name')),
                      ('R365 POS', str(pos_id), '', pos_by_id.get(str(pos_id), {}).get('pos_item_name'))]
        for system, identity, restaurant, name in identities:
            for change in changes_by_key[(system, identity, restaurant)]:
                if change['current_name'] == name:
                    rows.append({**base, **{k: change[k] for k in
                                ('source_system','source_id','previous_name','current_name','evidence')}})
    # A setup row alone must not hide a replacement candidate's old name.
    for change in changes:
        if change['source_system'] != 'R365 menu':
            continue
        menu = menu_by_id.get(str(change['source_id']))
        if not menu or change['current_name'] != menu['name']:
            continue
        if any(r['source_system'] == 'R365 menu' and str(r['source_id']) == str(change['source_id'])
               and r['previous_name'] == change['previous_name']
               and r['current_name'] == change['current_name'] for r in rows):
            continue
        templates = [r for r in rows if str(r['r365_menu_item_id']) == str(menu['id'])]
        if not templates:
            templates = [dict.fromkeys(ACTION_COLUMNS) | dict(
                r365_menu_item_id=menu['id'], recipe_status=recipe_review_status(menu),
                category_2_status=menu.get('category_2') or 'MISSING', mapping_status='no_current_toast_link')]
        rows.extend({**template, **change} for template in templates)
    # Full CSV preserves restaurant identities, console groups business findings below.
    unique = {}
    for row in rows:
        unique.setdefault(tuple(str(row.get(c)) for c in ACTION_COLUMNS), row)
    return list(unique.values())


def action_report(rows):
    """Show evidenced name changes; other identity/setup diagnostics stay in CSV."""
    from src.maintenance_results import Report
    grouped = {}
    for row in rows:
        if (not row.get('previous_name')
                or row['previous_name'] == row.get('current_name')):
            continue
        values = tuple(row.get(c) for c in ACTION_COLUMNS[:7])
        key = (str(row.get('r365_menu_item_id') or row.get('toast_menu_item_id')), *values)
        grouped.setdefault(key, values)
    return Report('menu-actions', 'MENU ITEM NAME CHANGES', ACTION_COLUMNS[:7],
                  list(grouped.values()), priority=1,
                  notes=['Mappings are preserved. Review the full identifiers and restaurant details in the CSV.'])


def read_name_changes(db):
    db.execute('''SELECT DISTINCT ON (source_system,source_id,restaurant_key)
                  source_system,source_id,restaurant_key,previous_name,current_name,evidence
                  FROM core.menu_name_changes
                  ORDER BY source_system,source_id,restaurant_key,detected_at DESC,change_id DESC''')
    return list(db.fetchall())


def historical_name_evidence(db):
    """Recover only recorded labels; differences are evidence for review, not guessed renames."""
    changes = []
    db.execute("SELECT to_regclass('reporting.weekly_menu_recipe_assignment') AS history")
    if db.fetchone()['history']:
        db.execute('''SELECT DISTINCT ON (a.r365_menu_item_id)
            'R365 menu' AS source_system, a.r365_menu_item_id::text AS source_id,
            '' AS restaurant_key, a.menu_name AS previous_name, m.name AS current_name,
            'Previously published R365 name' AS evidence
            FROM reporting.weekly_menu_recipe_assignment a
            JOIN reporting.weekly_cost_runs r ON r.run_id=a.run_id
            JOIN r365.menu_items m ON m.id=a.r365_menu_item_id
            WHERE a.menu_name IS DISTINCT FROM m.name AND r.execution_status='PUBLISHED'
            ORDER BY a.r365_menu_item_id,r.completed_at DESC''')
        changes.extend(db.fetchall())
    # Daily selection labels can differ from catalog labels for reasons other than a rename.
    # Label that evidence explicitly, retaining GUID + restaurant and never inferring an ID.
    db.execute("""SELECT 1 FROM information_schema.columns WHERE table_schema='toast'
                  AND table_name='selections' AND column_name='business_date'""")
    if db.fetchone():
        db.execute('''SELECT DISTINCT ON (t.restaurant_id,t.id)
            'Toast' AS source_system,t.id::text AS source_id,t.restaurant_id::text AS restaurant_key,
            s.display_name AS previous_name,t.name AS current_name,
            'Historical sales label differs; verify rename' AS evidence
            FROM toast.menu_items t JOIN toast.selections s
              ON s.restaurant_id=t.restaurant_id AND s.item_id=t.id
            WHERE s.business_date BETWEEN CURRENT_DATE - 30 AND CURRENT_DATE - 1
              AND s.display_name IS NOT NULL AND s.display_name <> t.name
              AND NOT EXISTS (SELECT FROM core.menu_name_observations o
                WHERE o.source_system='Toast' AND o.source_id=t.id::text
                  AND o.restaurant_key=t.restaurant_id::text)
            ORDER BY t.restaurant_id,t.id,s.business_date DESC,s.display_name''')
        changes.extend(db.fetchall())
    return changes


def recipe_review_status(menu):
    """An unassigned flag alone is not evidence of an intentional exception."""
    if menu.get('recipe_id'):
        return 'DISABLED / REVIEW' if menu.get('is_recipe_assigned') is False else 'ASSIGNED'
    if normalize_name(menu.get('category_2')) == 'gift card':
        return 'NOT REQUIRED'
    return 'MISSING / REVIEW'
