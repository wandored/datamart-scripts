"""V2 recipe snapshot planning and transactional application.

Names resolve only through exact current names or previously proven UUID
associations. Repeated source lines are matched as a multiset, never deduplicated.
"""

from collections import Counter, defaultdict

import pandas as pd
from psycopg2 import sql

from db_utils.r365_csv_importers import INGREDIENT_COLUMNS
from src.r365_sync.writing import write_to_db


LINE_COLUMNS = (*INGREDIENT_COLUMNS.values(), 'recipe_id', 'item_id', 'item_type')


def name_index(rows, kind):
    index = defaultdict(set)
    for row in rows:
        if row.get('name'):
            index[row['name']].add((kind, row['id']))
    return index


def resolve(name, current, aliases, masters):
    candidates = current.get(name, set()) | aliases.get(name, set())
    if len(candidates) > 1:
        return None, 'ambiguous', candidates
    if not candidates:
        return None, 'unresolved', candidates
    identity = next(iter(candidates))
    if identity not in masters or not masters[identity]:
        return None, 'unresolved', candidates
    return identity, 'resolved', candidates


def build_plan(recipes, lines, old_recipes, purchases, old_lines, *, allow_large_reduction=False,
               historical_names=()):
    """Return a reviewable plan; blocking issues prevent all database changes."""
    if not recipes or not lines:
        raise ValueError('Complete recipe and ingredient snapshots must both be nonempty')
    if any(not row.get('name') or not row['name'].strip() for row in recipes):
        raise ValueError('Every recipe needs a nonblank name')
    if any(row.get('qty') is None for row in lines):
        raise ValueError('Every ingredient line needs a quantity')
    recipe_names = name_index(recipes, 'recipe')
    item_names = name_index(purchases, 'purchase_item')
    for name, ids in recipe_names.items():
        item_names[name].update(ids)
    parent_masters = {('recipe', row['id']): row['name'] for row in recipes}
    # Absent definitions remain inactive masters: keep their proven ingredient
    # identity when referenced, but never accept absent composition parents.
    masters = {('recipe', row['id']): row['name'] for row in old_recipes}
    masters.update(parent_masters)
    masters.update({('purchase_item', row['id']): row['name'] for row in purchases})
    parent_aliases = name_index(old_recipes, 'recipe')
    item_aliases = name_index(old_recipes, 'recipe')
    for row in historical_names:
        identity = (row['item_type'], row['item_id'])
        item_aliases[row['name']].add(identity)
        if row['item_type'] == 'recipe':
            parent_aliases[row['name']].add(identity)
    for row in old_lines:
        if row.get('recipe_id') is not None:
            parent_aliases[row['recipe']].add(('recipe', row['recipe_id']))
        if row.get('item_id') is not None and row.get('item_type') in ('purchase_item', 'recipe'):
            item_aliases[row['item']].add((row['item_type'], row['item_id']))
    for name, identities in parent_aliases.items():
        item_aliases[name].update(identities)

    issues, incoming = [], []
    for number, source in enumerate(lines, start=2):
        row = dict(source)
        for field, index, aliases in (
            ('recipe', recipe_names, parent_aliases), ('item', item_names, item_aliases),
        ):
            identity, status, candidates = resolve(
                source[field], index, aliases, parent_masters if field == 'recipe' else masters)
            if status != 'resolved':
                issues.append(dict(source_row=number, field=field, name=source[field],
                                   status=status, candidates=sorted(f'{kind}:{uid}' for kind, uid in candidates)))
            if field == 'recipe':
                row['recipe_id'] = identity[1] if identity else None
            else:
                row['item_type'], row['item_id'] = identity if identity else (None, None)
            if identity:
                row[field] = masters[identity]
        incoming.append(row)

    def line_key(row):
        parent = row.get('recipe_id') or row['recipe']
        item = ((row['item_type'], row['item_id']) if row.get('item_id') else row['item'])
        return parent, item

    previous = defaultdict(list)
    for number, stored in enumerate(old_lines):
        resolved = dict(stored)
        if not resolved.get('recipe_id'):
            identity, _, _ = resolve(stored['recipe'], recipe_names, parent_aliases, parent_masters)
            resolved['recipe_id'] = identity[1] if identity else None
        if not resolved.get('item_id'):
            identity, _, _ = resolve(stored['item'], item_names, item_aliases, masters)
            resolved['item_type'], resolved['item_id'] = identity if identity else (None, None)
        previous[line_key(resolved)].append((number, stored))

    # Match unchanged lines first so reordering duplicate source lines is a no-op.
    grouped = defaultdict(list)
    for row in incoming:
        grouped[line_key(row)].append(row)
    staged, changes = [], []
    counts = Counter({key: 0 for key in (
        'recipe_added', 'recipe_changed', 'recipe_unchanged', 'recipe_renamed', 'recipe_retired',
        'ingredient_added', 'ingredient_changed', 'ingredient_unchanged', 'ingredient_renamed',
        'ingredient_removed', 'unresolved', 'ambiguous',
    )})
    for key, group in grouped.items():
        available = list(previous.pop(key, []))
        matched, remaining = [], []
        for row in group:
            exact = next((entry for entry in available
                          if all(entry[1].get(c) == row.get(c) for c in LINE_COLUMNS)), None)
            if exact:
                available.remove(exact)
                matched.append((row, exact[1]))
            else:
                remaining.append(row)
        for row in remaining:
            same_uom = next((entry for entry in available if entry[1]['uofm'] == row['uofm']), None)
            entry = same_uom or (available[0] if available else None)
            if entry:
                available.remove(entry)
            matched.append((row, entry[1] if entry else None))
        previous[key] = available
        for row, old in matched:
            row['ingredient_line_id'] = old.get('ingredient_line_id') if old else None
            if old is None:
                status = 'added'
            elif all(old.get(c) == row.get(c) for c in LINE_COLUMNS):
                status = 'unchanged'
            else:
                status = 'changed'
            counts['ingredient_' + status] += 1
            if old and old['item'] != row['item']:
                counts['ingredient_renamed'] += 1
            if status != 'unchanged':
                changes.append(dict(action=status, recipe=row['recipe'], item=row['item'],
                                    old_item=old['item'] if old else None,
                                    ingredient_line_id=row['ingredient_line_id'],
                                    fields={c: dict(before=old.get(c) if old else None, after=row.get(c))
                                            for c in LINE_COLUMNS
                                            if (old.get(c) if old else None) != row.get(c)}))
            staged.append(row)
    removed = [row for entries in previous.values() for _, row in entries]
    counts['ingredient_removed'] = len(removed)
    changes.extend(dict(action='removed', recipe=row['recipe'], item=row['item'],
                        ingredient_line_id=row.get('ingredient_line_id')) for row in removed)
    old_by_id = {row['id']: row for row in old_recipes}
    new_ids = {row['id'] for row in recipes}
    retired = [row for row in old_recipes if row['id'] not in new_ids]
    for row in recipes:
        old = old_by_id.get(row['id'])
        status = ('added' if old is None else 'changed'
                  if any(old.get(c) != value for c, value in row.items()) else 'unchanged')
        counts['recipe_' + status] += 1
        if status != 'unchanged':
            changes.append(dict(action='recipe_' + status, recipe_id=row['id'], name=row['name']))
        if old and old['name'] != row['name']:
            counts['recipe_renamed'] += 1
            changes.append(dict(action='recipe_renamed', recipe_id=row['id'],
                                old_name=old['name'], name=row['name']))
    counts['recipe_retired'] = sum(row.get('active') is not False for row in retired)
    changes.extend(dict(action='recipe_retired', recipe_id=row['id'], name=row['name'])
                   for row in retired if row.get('active') is not False)
    counts['unresolved'] = sum(issue['status'] == 'unresolved' for issue in issues)
    counts['ambiguous'] = sum(issue['status'] == 'ambiguous' for issue in issues)
    blocking = []
    if any(issue['field'] == 'recipe' for issue in issues):
        blocking.append('Every ingredient parent must resolve to a recipe in the incoming recipe snapshot')
    if counts['ambiguous']:
        blocking.append('Ambiguous names or reassigned historical names require reconciliation')
    if not allow_large_reduction:
        before_recipes = sum(row.get('active') is not False or row['id'] in new_ids for row in old_recipes)
        for label, before, after in (('recipes', before_recipes, len(recipes)),
                                     ('ingredients', len(old_lines), len(lines))):
            if before and after < before * .8:
                blocking.append(f'{label}: source count reduction exceeds 20%; review complete exports')
        if old_lines and len(removed) > len(old_lines) * .2:
            blocking.append('Ingredient line removals exceed 20%; review identity resolution and complete exports')
    aliases = {(kind, uid, name) for name, identities in item_aliases.items()
               for kind, uid in identities}
    aliases.update((kind, uid, name) for (kind, uid), name in masters.items())
    return dict(recipes=recipes, ingredients=staged, removed=removed, retired=retired, aliases=aliases,
                counts=dict(counts), changes=changes, issues=issues, blocking=blocking)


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


def recipe_dependencies(db, retired):
    """Report references before retiring masters; never delete referenced masters."""
    ids = [row['id'] for row in retired]
    if not ids:
        return []
    db.execute('''
        SELECT ns.nspname AS schema, rel.relname AS table, att.attname AS column
        FROM pg_constraint con
        JOIN pg_class rel ON rel.oid = con.conrelid
        JOIN pg_namespace ns ON ns.oid = rel.relnamespace
        JOIN pg_attribute att ON att.attrelid = rel.oid AND att.attnum = ANY(con.conkey)
        WHERE con.contype = 'f' AND con.confrelid = 'r365.recipe_items'::regclass
          AND array_length(con.conkey, 1) = 1
    ''')
    references = {(row['schema'], row['table'], row['column']) for row in db.fetchall()}
    db.execute("SELECT to_regclass('r365.menu_items') AS menu_table")
    if db.fetchone()['menu_table']:
        references.add(('r365', 'menu_items', 'recipe_id'))
    dependencies = []
    for schema, table, column in sorted(references):
        db.execute(sql.SQL('SELECT {} AS recipe_id, COUNT(*) AS reference_count FROM {} '
                           'WHERE {} = ANY(%s::uuid[]) GROUP BY {}').format(
            sql.Identifier(column), sql.Identifier(schema, table), sql.Identifier(column),
            sql.Identifier(column)), (ids,))
        dependencies.extend(dict(table=f'{schema}.{table}', **dict(row)) for row in db.fetchall())
    return dependencies


def apply_plan(db, plan):
    """Apply a validated snapshot without replacing tables or dependent objects."""
    if plan['blocking']:
        raise ValueError('; '.join(plan['blocking']))
    db.execute('SELECT ingredient_line_id, recipe_id, item_id, item_type FROM r365.ingredients LIMIT 0')
    db.execute('CREATE TEMP TABLE ingredient_snapshot ON COMMIT DROP AS '
               'SELECT * FROM r365.ingredients WITH NO DATA')
    columns = ('ingredient_line_id', *LINE_COLUMNS)
    db.executemany(sql.SQL('INSERT INTO ingredient_snapshot ({}) VALUES %s').format(
        sql.SQL(', ').join(map(sql.Identifier, columns))).as_string(db.conn),
        [tuple(row.get(c) for c in columns) for row in plan['ingredients']])
    # Source frames were fully validated and staged before the first source write.
    write_to_db(pd.DataFrame(plan['recipes'], dtype=object), 'recipe_items', 'r365', db=db)
    db.execute('''
        DELETE FROM r365.ingredients AS stored
        WHERE NOT EXISTS (SELECT 1 FROM ingredient_snapshot AS staged
                          WHERE staged.ingredient_line_id = stored.ingredient_line_id)
    ''')
    names = sql.SQL(', ').join(map(sql.Identifier, LINE_COLUMNS))
    db.execute(sql.SQL('UPDATE r365.ingredients AS stored SET ({}) = ({}) '
                       'FROM ingredient_snapshot AS staged '
                       'WHERE stored.ingredient_line_id = staged.ingredient_line_id '
                       'AND ROW({}) IS DISTINCT FROM ROW({})').format(
        names, sql.SQL(', ').join(sql.SQL('staged.{}').format(sql.Identifier(c)) for c in LINE_COLUMNS),
        sql.SQL(', ').join(sql.SQL('stored.{}').format(sql.Identifier(c)) for c in LINE_COLUMNS),
        sql.SQL(', ').join(sql.SQL('staged.{}').format(sql.Identifier(c)) for c in LINE_COLUMNS)))
    db.execute(sql.SQL('INSERT INTO r365.ingredients ({}) SELECT {} FROM ingredient_snapshot '
                       'WHERE ingredient_line_id IS NULL').format(names, names))
    if plan['retired']:
        db.execute('UPDATE r365.recipe_items SET active = FALSE '
                   'WHERE id = ANY(%s::uuid[]) AND active IS DISTINCT FROM FALSE',
                   ([row['id'] for row in plan['retired']],))
    if plan['aliases']:
        db.executemany('INSERT INTO r365.recipe_reference_names (item_type, item_id, name) '
                       'VALUES %s ON CONFLICT DO NOTHING', sorted(plan['aliases']))
