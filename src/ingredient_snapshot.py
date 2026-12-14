"""Plan V2 ingredient snapshots without guessing identities or merging lines."""

from collections import Counter, defaultdict
import secrets

import pandas as pd
from psycopg2 import sql

from db_utils.r365_csv_importers import INGREDIENT_COLUMNS
from src.r365_sync.writing import write_to_db

SOURCE_COLUMNS = tuple(INGREDIENT_COLUMNS.values())
LINE_COLUMNS = (*SOURCE_COLUMNS, 'recipe_id', 'item_id', 'item_type')


class SnapshotError(ValueError):
    """Safe operational validation message, without raw database errors."""


def build_plan(recipes, lines, old_recipes, purchases, old_lines, *, historical_names=(),
               allow_large_reduction=False):
    if not recipes or not lines:
        raise SnapshotError('Both complete CSV exports must be nonempty')
    if any(not row.get('name') or not row['name'].strip() for row in recipes):
        raise SnapshotError('Every recipe must have a name')
    if not purchases:
        raise SnapshotError('Purchase item reference table is empty; refresh reference ingestion')

    # Overlay exported recipes onto stored masters; absent masters are retained.
    masters = {('recipe', r['id']): r['name'] for r in old_recipes}
    masters.update({('recipe', r['id']): r['name'] for r in recipes})
    masters.update({('purchase_item', r['id']): r['name'] for r in purchases})
    names = defaultdict(set)
    for identity, name in masters.items():
        if name:
            names[name].add(identity)
    for row in old_recipes:
        names[row['name']].add(('recipe', row['id']))
    for row in historical_names:
        names[row['name']].add((row['item_type'], row['item_id']))
    for row in old_lines:
        if row.get('recipe_id'):
            names[row['recipe']].add(('recipe', row['recipe_id']))
        if row.get('item_id'):
            names[row['item']].add((row['item_type'], row['item_id']))

    counts = Counter({key: 0 for key in (
        'recipe_csv_rows', 'ingredient_csv_rows', 'recipe_rows_upserted',
        'ingredient_rows_before', 'ingredient_rows_after', 'new_ingredient_lines',
        'updated_ingredient_lines', 'removed_ingredient_lines', 'resolved_parent_recipes',
        'unresolved_parent_recipes', 'resolved_purchased_items', 'resolved_subrecipes',
        'unresolved_ingredients', 'ambiguous_identity_matches', 'repeated_source_lines',
    )})
    issues = []

    def resolve(name, parent=False):
        candidates = {identity for identity in names[name]
                      if not parent or identity[0] == 'recipe'}
        if len(candidates) != 1:
            return None, 'ambiguous' if candidates else 'unresolved'
        identity = next(iter(candidates))
        return (identity, 'resolved') if identity in masters else (None, 'unresolved')

    incoming = []
    for number, source in enumerate(lines, 2):
        row = dict(source)
        for field in ('recipe', 'item'):
            identity, status = resolve(row[field], field == 'recipe')
            if status != 'resolved':
                issues.append({'source_row': number, 'field': field, 'status': status})
                counts['ambiguous_identity_matches'] += status == 'ambiguous'
            if field == 'recipe':
                row['recipe_id'] = identity[1] if identity else None
                counts['resolved_parent_recipes' if identity else 'unresolved_parent_recipes'] += 1
            else:
                row['item_type'], row['item_id'] = identity if identity else (None, None)
                label = ('resolved_purchased_items' if identity[0] == 'purchase_item'
                         else 'resolved_subrecipes') if identity else 'unresolved_ingredients'
                counts[label] += 1
        incoming.append(row)

    def key(row):
        parent, _ = resolve(row['recipe'], True)
        item, _ = resolve(row['item'])
        return (parent or ('name', row['recipe']), item or ('name', row['item']))

    previous = defaultdict(list)
    for row in sorted(old_lines, key=lambda r: r['ingredient_line_id']):
        previous[key(row)].append(row)
    groups = defaultdict(list)
    for row in incoming:
        groups[key(row)].append(row)
    used = {r['ingredient_line_id'] for r in old_lines}
    if len(used) != len(old_lines):
        raise SnapshotError('Stored ingredient line IDs are not unique')
    staged, removed, new_ids = [], [], set()

    def retain(row, old):
        row['ingredient_line_id'] = old['ingredient_line_id']
        counts['updated_ingredient_lines'] += any(row.get(c) != old.get(c) for c in LINE_COLUMNS)
        staged.append(row)

    for group_key, group in groups.items():
        available = list(previous.pop(group_key, []))
        remaining = []
        for row in group:
            # Compare exported fields first; relationship backfills retain line IDs.
            exact = next((old for old in available
                          if all(row.get(c) == old.get(c) for c in SOURCE_COLUMNS)), None)
            if exact is not None:
                available.remove(exact)
                retain(row, exact)
            else:
                remaining.append(row)
        if remaining and available:
            if len(remaining) != 1 or len(available) != 1:
                raise SnapshotError('Ambiguous edited ingredient lines for the same parent/item; '
                                    'reconcile source line identity before importing')
            retain(remaining.pop(), available.pop())
        for row in remaining:
            # Provisional positive bigint for offline planning/plain-bigint tables.
            # Production identity values replace these during transactional staging.
            # Check ALL current IDs (including removals) and staged IDs.
            identity = 0
            while not identity or identity in used:
                identity = secrets.randbits(63)
            used.add(identity)
            new_ids.add(identity)
            row['ingredient_line_id'] = identity
            staged.append(row)
            counts['new_ingredient_lines'] += 1
        removed.extend(available)
    removed.extend(row for group in previous.values() for row in group)
    counts.update(recipe_csv_rows=len(recipes), ingredient_csv_rows=len(lines),
                  recipe_rows_upserted=len(recipes), ingredient_rows_before=len(old_lines),
                  ingredient_rows_after=len(staged), removed_ingredient_lines=len(removed))
    counts['repeated_source_lines'] = len(lines) - len({tuple(r.get(c) for c in SOURCE_COLUMNS) for r in lines})
    if not allow_large_reduction:
        for label, before, after in (('recipe', len(old_recipes), len(recipes)),
                                     ('ingredient', len(old_lines), len(lines))):
            if before and after < before * .8:
                raise SnapshotError(f'{label} count fell by more than 20%; verify complete exports '
                                    'before using --allow-large-reduction')
        if old_lines and len(removed) > len(old_lines) * .2:
            raise SnapshotError('Ingredient removals exceed 20%; verify complete exports '
                                'before using --allow-large-reduction')
    return dict(recipes=recipes, ingredients=staged, counts=dict(counts), issues=issues,
                new_ids=new_ids, previous_ids={r['ingredient_line_id'] for r in old_lines})


def read_state(db):
    state = {}
    for table in ('recipe_items', 'purchase_items', 'ingredients'):
        fields = sql.SQL('id, name' if table == 'purchase_items' else '*')
        db.execute(sql.SQL('SELECT {} FROM r365.{}').format(fields, sql.Identifier(table)))
        state[table] = [dict(row) for row in db.fetchall()]
    db.execute("SELECT to_regclass('r365.recipe_reference_names') AS history_table")
    state['historical_names'] = []
    if db.fetchone()['history_table']:
        db.execute('SELECT item_type, item_id, name FROM r365.recipe_reference_names')
        state['historical_names'] = [dict(row) for row in db.fetchall()]
    return state


def apply_plan(db, plan):
    # Production uses BY DEFAULT identity despite a NULL column_default. Keep
    # its sequence authoritative for new rows; plain bigint installations use
    # the explicitly allocated, collision-checked plan IDs instead.
    db.execute("SELECT pg_get_serial_sequence('r365.ingredients', 'ingredient_line_id') AS sequence")
    sequence = db.fetchone()['sequence']
    if sequence and plan['new_ids']:
        db.execute('SELECT nextval(%s::regclass) AS id FROM generate_series(1, %s)',
                   (sequence, len(plan['new_ids'])))
        generated = [r['id'] for r in db.fetchall()]
        if (len(set(generated)) != len(generated) or set(generated) & plan['previous_ids']
                or any(not 0 < value <= 2**63 - 1 for value in generated)):
            raise SnapshotError('Ingredient identity sequence overlaps stored IDs or exceeds bigint; '
                                'review the sequence before retrying')
        identities = iter(generated)
        for row in plan['ingredients']:
            if row['ingredient_line_id'] in plan['new_ids']:
                row['ingredient_line_id'] = next(identities)
    # LIKE copies production nullability and CHECK constraints, but no defaults,
    # indexes, grants or foreign keys. Staging adds its own line primary key.
    db.execute('CREATE TEMP TABLE ingredient_snapshot '
               '(LIKE r365.ingredients INCLUDING CONSTRAINTS) ON COMMIT DROP')
    db.execute('ALTER TABLE pg_temp.ingredient_snapshot ADD PRIMARY KEY (ingredient_line_id)')
    columns = ('ingredient_line_id', *LINE_COLUMNS)
    names = sql.SQL(', ').join(map(sql.Identifier, columns))
    db.executemany(sql.SQL('INSERT INTO pg_temp.ingredient_snapshot ({}) VALUES %s').format(
        names).as_string(db.conn), [tuple(row[c] for c in columns) for row in plan['ingredients']])
    # Only after every staged row has passed the production constraints:
    write_to_db(pd.DataFrame(plan['recipes'], dtype=object), 'recipe_items', 'r365', db=db)
    updates = sql.SQL(', ').join(sql.SQL('{} = EXCLUDED.{}').format(
        sql.Identifier(c), sql.Identifier(c)) for c in LINE_COLUMNS)
    db.execute(sql.SQL('INSERT INTO r365.ingredients ({}) SELECT {} FROM pg_temp.ingredient_snapshot '
                       'ON CONFLICT (ingredient_line_id) DO UPDATE SET {}').format(names, names, updates))
    db.execute('DELETE FROM r365.ingredients AS old WHERE NOT EXISTS '
               '(SELECT 1 FROM pg_temp.ingredient_snapshot AS staged '
               'WHERE staged.ingredient_line_id = old.ingredient_line_id)')
