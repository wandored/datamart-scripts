"""Report V2 recipe configuration exceptions without modifying R365 or the datamart."""

import argparse
import csv
import sys
from collections import Counter, defaultdict
from pathlib import Path

import psycopg2

from db_utils.dbconnect import DatabaseConnection
from db_utils.v2_config import ConfigurationError, load_database_parameters


QUERIES = (
    ('calculations', '''
        SELECT calculation_status, parent_recipe_id, parent_recipe_name,
               ingredient_id, ingredient_name, ingredient_type, ingredient_uom_id, ingredient_uom,
               affected_components, affected_recipes, affected_recipe_names
        FROM reporting.v_recipe_calculation_exceptions
    '''),
    ('conversions', '''
        SELECT recipe_id, recipe_name, item_id, item_name, inventory_uom_id, inventory_uom,
               inventory_conversion_valid, reporting_uom_id, reporting_uom,
               reporting_conversion_valid, ingredient_paths, item_calculation_valid, recipe_complete
        FROM r365.mv_recipe_item_quantities
        WHERE inventory_conversion_valid IS NOT TRUE OR reporting_conversion_valid IS NOT TRUE
    '''),
    ('definitions', '''
        SELECT recipe_id, recipe_name, ingredient_id, ingredient_name, ingredient_type,
               ingredient_uom_id, ingredient_uom, ingredient_quantity,
               recipe_resolved, ingredient_resolved, ingredient_uom_resolved,
               recipe_yield_uom_resolved, recipe_yield_valid, ingredient_yield_valid
        FROM r365.v_recipe_ingredients
        WHERE recipe_resolved IS NOT TRUE OR ingredient_resolved IS NOT TRUE
           OR ingredient_uom_resolved IS NOT TRUE OR recipe_yield_uom_resolved IS NOT TRUE
           OR recipe_yield_valid IS NOT TRUE OR ingredient_yield_valid IS NOT TRUE
           OR ingredient_quantity IS NULL
    '''),
    ('assignments', '''
        SELECT menu.recipe_id,
               COALESCE(recipe.name, NULLIF(menu.recipe, ''), '[unknown recipe]') AS recipe_name,
               recipe.id IS NULL AS missing_recipe_id,
               NOT EXISTS (SELECT 1 FROM r365.v_recipe_ingredients AS component
                           WHERE component.recipe_id = menu.recipe_id) AS missing_source_components,
               NOT EXISTS (SELECT 1 FROM r365.mv_recipe_components AS component
                           WHERE component.root_recipe_id = menu.recipe_id) AS missing_reporting_components,
               COUNT(*) AS assigned_menu_items,
               array_agg(DISTINCT menu.name ORDER BY menu.name) AS assigned_menu_names
        FROM r365.menu_items AS menu
        LEFT JOIN r365.recipe_items AS recipe ON recipe.id = menu.recipe_id
        WHERE menu.is_active IS TRUE
          AND (menu.is_recipe_assigned IS TRUE OR menu.recipe_id IS NOT NULL)
          AND (recipe.id IS NULL
               OR NOT EXISTS (SELECT 1 FROM r365.v_recipe_ingredients AS component
                              WHERE component.recipe_id = menu.recipe_id)
               OR NOT EXISTS (SELECT 1 FROM r365.mv_recipe_components AS component
                              WHERE component.root_recipe_id = menu.recipe_id))
        GROUP BY menu.recipe_id, recipe.id, COALESCE(recipe.name, NULLIF(menu.recipe, ''), '[unknown recipe]')
    '''),
    ('impacts', '''
        SELECT component.root_recipe_id, component.root_recipe_name,
               COUNT(*) AS affected_components
        FROM r365.mv_recipe_components AS component
        WHERE component.calculation_valid IS NOT TRUE
           OR EXISTS (SELECT 1 FROM r365.mv_recipe_item_quantities AS conversion
                      WHERE conversion.recipe_id = component.root_recipe_id
                        AND (conversion.inventory_conversion_valid IS NOT TRUE
                             OR conversion.reporting_conversion_valid IS NOT TRUE)
                        AND (conversion.item_id = component.ingredient_id
                             OR (conversion.item_id IS NULL AND component.ingredient_id IS NULL
                                 AND conversion.item_name IS NOT DISTINCT FROM component.ingredient_name)))
        GROUP BY component.root_recipe_id, component.root_recipe_name
    '''),
)
REPORT_COLUMNS = (
    'source', 'calculation_status', 'recipe_id', 'recipe_name', 'ingredient_id', 'ingredient_name',
    'ingredient_type', 'uom_id', 'uom', 'affected_recipes', 'affected_components',
    'source_lines', 'assigned_menu_items', 'issues', 'conversion_targets',
    'affected_recipe_names', 'assigned_menu_names',
)


def identity(uid, name):
    return ('id', str(uid)) if uid is not None else ('name', name or '[unknown]')


def component_key(row, *, parent=False):
    return (identity(row.get('parent_recipe_id' if parent else 'recipe_id'),
                     row.get('parent_recipe_name' if parent else 'recipe_name')),
            identity(row['ingredient_id'], row['ingredient_name']), row['ingredient_type'],
            identity(row['ingredient_uom_id'], row['ingredient_uom']))


def definition_issues(row):
    issues = set()
    if row['recipe_id'] is None or row['recipe_resolved'] is not True:
        issues.add('missing_recipe_id')
    else:
        if row['recipe_yield_valid'] is not True:
            issues.add('invalid_recipe_yield')
        if row['recipe_yield_uom_resolved'] is not True:
            issues.add('unresolved_recipe_yield_uom')
    if row['ingredient_id'] is None:
        issues.add('missing_ingredient_id')
    if row['ingredient_resolved'] is not True:
        issues.add('unresolved_ingredient_definition')
    if row['ingredient_uom_resolved'] is not True:
        issues.add('unresolved_ingredient_uom')
    if row['ingredient_yield_valid'] is not True:
        issues.add('invalid_ingredient_yield')
    if row['ingredient_quantity'] is None:
        issues.add('missing_ingredient_quantity')
    return issues


def group_row(source, status, **values):
    row = dict.fromkeys(REPORT_COLUMNS)
    row.update(source=source, calculation_status=status, affected_recipes=0, affected_components=0,
               source_lines=0, assigned_menu_items=0, issues=set(), conversion_targets=set(),
               affected_recipe_names=set(), assigned_menu_names=set())
    row.update(values)
    return row


def summarize(sources):
    """Consolidate causes; keep overlapping path/definition/assignment counts separate."""
    definitions = {}
    for row in sources['definitions']:
        key = component_key(row)
        entry = definitions.setdefault(key, dict(row=row, issues=set(), lines=0))
        entry['issues'].update(definition_issues(row))
        entry['lines'] += 1

    groups, linked = [], set()
    for row in sources['calculations']:
        group = group_row('calculation', row['calculation_status'],
                          recipe_id=row['parent_recipe_id'], recipe_name=row['parent_recipe_name'],
                          ingredient_id=row['ingredient_id'], ingredient_name=row['ingredient_name'],
                          ingredient_type=row['ingredient_type'], uom_id=row['ingredient_uom_id'],
                          uom=row['ingredient_uom'], affected_recipes=row['affected_recipes'],
                          affected_components=row['affected_components'],
                          affected_recipe_names=set(row['affected_recipe_names'] or []))
        key = component_key(row, parent=True)
        if row['calculation_status'] == 'invalid_ingredient' and key in definitions:
            group['issues'].update(definitions[key]['issues'])
            group['source_lines'] = definitions[key]['lines']
            linked.add(key)
        groups.append(group)
    for key, entry in definitions.items():
        if key in linked:
            continue
        row = entry['row']
        groups.append(group_row('definition', 'invalid_ingredient_definition',
                                recipe_id=row['recipe_id'], recipe_name=row['recipe_name'],
                                ingredient_id=row['ingredient_id'], ingredient_name=row['ingredient_name'],
                                ingredient_type=row['ingredient_type'], uom_id=row['ingredient_uom_id'],
                                uom=row['ingredient_uom'], issues=entry['issues'],
                                source_lines=entry['lines'], affected_recipes=int(row['recipe_id'] is not None),
                                affected_recipe_names={row['recipe_name']} if row['recipe_name'] else set()))

    conversions = {}
    for row in sources['conversions']:
        # Inventory and reporting conversions can share a target UofM. Count
        # that row's paths once for the target, while retaining both roles.
        targets = defaultdict(set)
        for role in ('inventory', 'reporting'):
            if row[f'{role}_conversion_valid'] is not True:
                targets[(row[f'{role}_uom_id'], row[f'{role}_uom'])].add(role)
        for (uom_id, uom), roles in targets.items():
            key = (identity(row['item_id'], row['item_name']), identity(uom_id, uom))
            group = conversions.setdefault(key, group_row(
                'conversion', 'conversion_failed', ingredient_id=row['item_id'],
                ingredient_name=row['item_name'],
                uom_id=uom_id, uom=uom, recipe_ids=set(), seen_paths=set()))
            group['conversion_targets'].update(roles)
            group['affected_recipe_names'].add(row['recipe_name'])
            if row['recipe_id'] is not None:
                group['recipe_ids'].add(row['recipe_id'])
            if row['item_calculation_valid'] is not True:
                group['issues'].add('upstream_calculation_invalid')
            if row['recipe_complete'] is not True:
                group['issues'].add('recipe_incomplete')
            path_key = (row['recipe_id'], row['item_id'])
            if path_key not in group['seen_paths']:
                group['affected_components'] += row['ingredient_paths']
                group['seen_paths'].add(path_key)
            group['affected_recipes'] = len(group['recipe_ids'])
    groups.extend(conversions.values())

    for row in sources['assignments']:
        issues = {field for field in ('missing_recipe_id', 'missing_source_components',
                                      'missing_reporting_components') if row[field]}
        status = ('missing_recipe_id' if row['missing_recipe_id'] else
                  'assigned_recipe_without_components' if row['missing_source_components'] else
                  'assigned_recipe_without_reporting_components')
        groups.append(group_row('assignment', status, recipe_id=row['recipe_id'], recipe_name=row['recipe_name'],
                                issues=issues, assigned_menu_items=row['assigned_menu_items'],
                                assigned_menu_names=set(row['assigned_menu_names'] or []),
                                affected_recipes=int(row['recipe_id'] is not None),
                                affected_recipe_names={row['recipe_name']}))

    recipe_ids, unknown_names = set(), set()
    for rows, id_field, name_field in (
        (sources['impacts'], 'root_recipe_id', 'root_recipe_name'),
        (sources['definitions'], 'recipe_id', 'recipe_name'),
        (sources['conversions'], 'recipe_id', 'recipe_name'),
        (sources['assignments'], 'recipe_id', 'recipe_name'),
    ):
        for row in rows:
            if row[id_field] is not None:
                recipe_ids.add(row[id_field])
            else:
                unknown_names.add(row[name_field] or '[unknown recipe]')
    source_order = {'assignment': 0, 'definition': 1, 'calculation': 2, 'conversion': 3}
    groups.sort(key=lambda row: (source_order[row['source']], row['calculation_status'], row['recipe_name'] or '',
                                 row['ingredient_name'] or '', row['uom'] or '', str(row['ingredient_id'])))
    return dict(groups=groups, affected_recipes=len(recipe_ids), unresolved_recipe_names=len(unknown_names),
                affected_components=sum(row['affected_components'] for row in sources['impacts']),
                definition_lines=len(sources['definitions']), assigned_recipe_groups=len(sources['assignments']))


def write_report(path, groups):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=REPORT_COLUMNS)
        writer.writeheader()
        for group in groups:
            row = {column: group[column] for column in REPORT_COLUMNS}
            for field in ('issues', 'conversion_targets', 'affected_recipe_names', 'assigned_menu_names'):
                row[field] = '|'.join(sorted(value for value in row[field] if value))
            writer.writerow(row)


def print_summary(summary, report_path, limit):
    if not summary['groups']:
        print('Recipe audit passed: no recipe configuration exceptions.')
        return
    print(f"Recipe audit: affected recipes={summary['affected_recipes']:,}; "
          f"unresolved recipe names={summary['unresolved_recipe_names']:,}; "
          f"affected reporting components={summary['affected_components']:,}.")
    print(f"Source definition exception lines={summary['definition_lines']:,}; "
          f"assigned recipe exception groups={summary['assigned_recipe_groups']:,}.")
    print(', '.join(f'{status}={count:,} groups' for status, count in
                    sorted(Counter(row['calculation_status'] for row in summary['groups']).items())))
    for row in summary['groups'][:limit]:
        names = sorted(name for name in row['affected_recipe_names'] if name)
        recipe = row['recipe_name'] or ', '.join(names[:2]) or '[unknown]'
        if not row['recipe_name'] and len(names) > 2:
            recipe += f" (+{len(names) - 2} more)"
        details = '|'.join(sorted(row['issues'])) or 'review R365 configuration'
        print(f"  {row['calculation_status']}: recipe={recipe}; "
              f"ingredient={row['ingredient_name'] or '-'}; UofM={row['uom'] or '-'}; "
              f"recipes={row['affected_recipes']:,}; components={row['affected_components']:,}; {details}")
    if len(summary['groups']) > limit:
        print(f"  {len(summary['groups']) - limit:,} additional groups in the report.")
    print(f'Recipe exception report: {report_path}')
    print('Correct configuration in R365, then rerun manual updates. No automatic corrections were made.')


def audit_recipes(*, dry_run=False, report_path=Path('output/v2_recipe_exceptions.csv'), limit=20):
    if dry_run:
        print('Recipe audit dry run: after refresh, read reporting.v_recipe_calculation_exceptions, '
              'conversion failures in r365.mv_recipe_item_quantities, source definition flags, and active menu assignments; '
              'report counts and configuration issues. No database connection opened.')
        return None
    parameters = load_database_parameters()
    with DatabaseConnection(connection_parameters=parameters) as db:
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        sources = {}
        for name, query in QUERIES:
            db.execute(query)
            sources[name] = [dict(row) for row in db.fetchall()]
    summary = summarize(sources)
    write_report(report_path, summary['groups'])
    print_summary(summary, report_path, limit)
    return summary


def run_module(options):
    from src.maintenance_results import ModuleResult
    summary = audit_recipes(dry_run=options.dry_run)
    if summary is None:
        return ModuleResult('audit-recipes', metrics={'Audit': 'preview only; no queries executed'})
    warnings = ['Recipe configuration findings are advisory; see output/v2_recipe_exceptions.csv.'] if summary['groups'] else []
    return ModuleResult('audit-recipes', 'WARNING' if warnings else 'SUCCESS',
                        metrics={key: value for key, value in summary.items() if key != 'groups'},
                        warnings=warnings)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true', help='Display the audit plan without database access')
    parser.add_argument('--report', type=Path, default=Path('output/v2_recipe_exceptions.csv'))
    parser.add_argument('--limit', type=int, default=20, help='Maximum groups printed; CSV always includes all groups')
    args = parser.parse_args(argv)
    if args.limit < 1:
        parser.error('--limit must be positive')
    try:
        audit_recipes(dry_run=args.dry_run, report_path=args.report, limit=args.limit)
    except ConfigurationError as error:
        print(f'Recipe audit configuration error: {error}', file=sys.stderr)
        return 1
    except (ConnectionError, psycopg2.Error, OSError) as error:
        print(f'Recipe audit could not complete ({type(error).__name__}, '
              f'SQLSTATE {getattr(error, "pgcode", None) or "unavailable"}); '
              'check V2 access, deployed reporting views, and report path.', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
