"""Daily manual V2 maintenance with independent transactions and prioritized findings."""

import argparse
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import datetime
import fcntl
import hashlib
import importlib
import io
import logging
import os
from pathlib import Path
import sys
import tempfile
import threading
from time import perf_counter

from src.maintenance_registry import REGISTRY
from src.maintenance_results import ModuleResult, RunOptions
from src.maintenance_monitoring import MaintenanceMonitor

PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Retained for callers inspecting the historical module list.
MODULES = tuple(s.module for s in REGISTRY if s.enabled)


def select_modules(registry, only=(), skip=(), *, budget_year=None, validate_schema=False):
    ids = {s.identifier for s in registry}
    unknown = (set(only) | set(skip)) - ids
    if unknown:
        raise ValueError('Unknown modules: ' + ', '.join(sorted(unknown)))
    if set(only) & set(skip):
        raise ValueError('--only and --skip overlap')
    specs = [replace(s, enabled=True) if s.identifier == 'budget-update' and budget_year else s
             for s in registry]
    if validate_schema:
        only = ('update-recipe-csvs',)
    selected = [s for s in specs if s.enabled and (not only or s.identifier in only)
                and s.identifier not in skip]
    selected_ids = {s.identifier for s in selected}
    if 'budget-update' in selected_ids:
        selected = [replace(s, dependencies=(*s.dependencies, 'budget-update'))
                    if s.identifier == 'refresh-reporting' else s for s in selected]
    for spec in selected:
        if any(next(s.order for s in selected if s.identifier == dep) >= spec.order
               for dep in spec.dependencies if dep in selected_ids):
            raise ValueError(f'{spec.identifier}: dependencies must execute earlier')
    if only and set(only) - selected_ids:
        raise ValueError('Requested module is disabled; budget-update requires --budget-year')
    if not selected:
        raise ValueError('No enabled modules selected')
    return sorted(selected, key=lambda s: s.order)


def execute_module(spec, options):
    """Capture module diagnostics, keeping progress visible even for long SQL calls."""
    started = perf_counter()
    output = sys.stdout
    done = threading.Event()
    def heartbeat():
        while not done.wait(15):
            print(f'    {spec.display_name}: still running ({perf_counter() - started:.0f}s)',
                  file=output, flush=True)
    thread = threading.Thread(target=heartbeat, daemon=True)
    logs = io.StringIO()
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    root.handlers = [logging.StreamHandler(logs)]
    root.setLevel(logging.INFO)
    thread.start()
    try:
        with redirect_stdout(logs), redirect_stderr(logs):
            module = importlib.import_module(spec.module)
            result = getattr(module, spec.entry_point)(options)
            if not isinstance(result, ModuleResult):
                raise TypeError('Module entry point must return ModuleResult')
            if result.status not in ('SUCCESS', 'WARNING', 'FAILED', 'SKIPPED'):
                raise ValueError('Invalid module status')
    except (Exception, SystemExit) as error:
        # Do not expose driver details, authentication data or arbitrary exception values.
        result = ModuleResult(spec.identifier, 'FAILED', errors=[
            f'{type(error).__name__} (SQLSTATE {getattr(error, "pgcode", None) or "unavailable"}): '
            'module could not complete. Check its inputs, V2 schema and access.'])
    finally:
        done.set()
        thread.join()
        root.handlers, root.level = handlers, level
    if result.status == 'SUCCESS' and result.warnings:
        result.status = 'WARNING'
    result.duration_seconds = perf_counter() - started
    if options.verbose and logs.getvalue():
        print(logs.getvalue(), end='')
    return result


def run_modules(specs, options, execute=None, *, monitoring=None):
    execute = execute or execute_module
    results = {}
    for index, spec in enumerate(specs, 1):
        print(f'[{index}/{len(specs)}] {spec.display_name}: starting', flush=True)
        blocked = [dep for dep in spec.dependencies
                   if dep not in results or results[dep].status not in ('SUCCESS', 'WARNING')]
        if blocked:
            result = ModuleResult(spec.identifier, 'SKIPPED', errors=[
                'Required upstream module did not complete: ' + ', '.join(blocked)],
                outcome_code='DEPENDENCY_BLOCKED')
        else:
            if monitoring is not None:
                monitoring.start_job(index)
            result = execute(spec, replace(options, previous_results=results.copy()))
        if monitoring is not None:
            monitoring.finish_job(index, result)
        results[spec.identifier] = result
        print(f'[{index}/{len(specs)}] {spec.display_name:<26} {result.status:<8} '
              f'{result.duration_seconds:.1f}s', flush=True)
    return results


def render_results(specs, results, elapsed, *, verbose=False):
    print('\n' + '=' * 70)
    reports = {report.key: (report, results.get(spec.identifier))
               for spec in specs for report in spec.reports}
    for spec in specs:
        for report in spec.reports:
            reports[report.key] = (report, results.get(spec.identifier))
    for result in results.values():
        for report in result.findings:
            reports[report.key] = (report, result)
    for report, result in sorted(reports.values(), key=lambda pair: pair[0].priority):
        available = (result and result.status in ('SUCCESS', 'WARNING')
                     and any(r.key == report.key for r in result.findings))
        if not available or not report.rows:
            continue
        print(report.title)
        for note in report.notes:
            print(note)
        if report.rows:
            print(' | '.join(report.columns))
            for row in report.rows:
                print(' | '.join(str(value if value is not None else '-') for value in row))
            if report.action:
                print(f'ACTION REQUIRED: {len(report.rows)} {report.action}')
        else:
            print(report.empty_message)
        print()
    for spec in specs:
        result = results[spec.identifier]
        if verbose or result.warnings or result.errors or result.status in ('FAILED', 'SKIPPED'):
            print(f'{spec.display_name.upper()} — {result.status}')
        for label, count in (result.metrics.items() if verbose else ()):
            print(f'  {label}: {count:,}' if isinstance(count, (int, float)) else f'  {label}: {count}')
        for warning in result.warnings:
            print(f'  WARNING: {warning}')
        for error in result.errors:
            print(f'  ERROR: {error}')
    failures = [(s, results[s.identifier]) for s in specs if results[s.identifier].status == 'FAILED']
    if failures:
        print('\n*** FAILURES ***')
        for spec, result in failures:
            print(f'{spec.display_name}: ' + '; '.join(result.errors or ['FAILED']))
    counts = Counter(r.status for r in results.values())
    print('\nEXECUTION SUMMARY')
    print('  ' + '; '.join(f'{status}={counts[status]}' for status in ('SUCCESS', 'WARNING', 'FAILED', 'SKIPPED')))
    print(f'  Total execution time: {elapsed:.1f}s')
    return int(any(r.status == 'FAILED' or r.errors for r in results.values()))


def workflow(args, specs):
    """Named workflows use only their own prerequisites."""
    by_id = {s.identifier: s for s in specs}
    selected = []
    inputs = []
    if args.recipe_update:
        inputs.append('update-recipe-csvs')
    if args.menu_item:
        inputs.extend(('update-menu-csvs', 'menu-mapping'))
    for key in inputs:
        deps = ('update-menu-csvs',) if key == 'menu-mapping' else ()
        selected.append(replace(by_id[key], dependencies=deps))
    if inputs or args.freeze:
        selected.append(replace(by_id['refresh-reporting'], dependencies=tuple(inputs)))
    if args.recipe_update or args.freeze:
        selected.append(by_id['weekly-recipe-costs'])
    if args.recipe_update:
        selected.append(by_id['audit-recipes'])
    return selected


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--validate-schema', action='store_true')
    mode.add_argument('--dry-run', action='store_true', help='Read-only previews; CSV validation does not import data')
    parser.add_argument('--budget-year')
    parser.add_argument('--allow-large-reduction', '--allow-recipe-reduction', action='store_true')
    parser.add_argument('--only', default='', help='Comma-separated module IDs; dependencies must be explicitly selected')
    parser.add_argument('--skip', default='', help='Comma-separated module IDs')
    parser.add_argument('--list-modules', action='store_true')
    parser.add_argument('--verbose', action='store_true')
    parser.add_argument('--menu-item', '--meuu-item', action='store_true',
                        help='Import menu/POS CSVs, review and update mappings, refresh reporting')
    parser.add_argument('--recipe-update', action='store_true',
                        help='Import recipes and ingredients, refresh, recalculate weekly costs and audit')
    parser.add_argument('--freeze', action='store_true',
                        help='Deprecated name: refresh and recalculate weekly costs after selected imports')
    parser.add_argument('--current-week', action='store_true')
    parser.add_argument('--year', type=int)
    parser.add_argument('--period', type=int, nargs='+')
    parser.add_argument('--week', type=int)
    args = parser.parse_args(argv)
    if args.current_week and args.year is not None:
        parser.error('--current-week cannot be combined with fiscal selectors')
    if (args.period or args.week is not None) and args.year is None:
        parser.error('--year is required for fiscal selectors')
    if args.week is not None and (not args.period or len(args.period) != 1):
        parser.error('--week requires exactly one --period')
    if args.freeze:
        print('WARNING: --freeze is deprecated; weekly costs are recalculated after imports and refresh.')
    named = args.menu_item or args.recipe_update or args.freeze
    if named and (args.only or args.skip or args.validate_schema or args.budget_year or args.list_modules):
        parser.error('Run named workflows separately from registry selection, schema or budget flags')
    if args.list_modules:
        for spec in sorted(REGISTRY, key=lambda s: s.order):
            print(f'{spec.identifier}: {spec.display_name}; order={spec.order}; '
                  f'enabled={spec.enabled}; requires={",".join(spec.dependencies) or "none"}')
        return 0
    try:
        specs = select_modules(REGISTRY, tuple(filter(None, args.only.split(','))),
                               tuple(filter(None, args.skip.split(','))),
                               budget_year=args.budget_year, validate_schema=args.validate_schema)
    except ValueError as error:
        parser.error(str(error))
    if named:
        specs = workflow(args, specs)
    options = RunOptions(args.dry_run, args.validate_schema, args.allow_large_reduction,
                         args.budget_year, args.verbose, current_week=args.current_week,
                         year=args.year, periods=tuple(args.period or ()), week=args.week)
    started = perf_counter()
    print('=' * 70 + '\nDATAMART V2 - DAILY MANUAL UPDATE\n' + '=' * 70)
    print(f'Started: {datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z}')
    key = hashlib.sha256(str(PROJECT_ROOT).encode()).hexdigest()[:16]
    lock_path = Path(tempfile.gettempdir()) / f'datamart-v2-maintenance-{key}.lock'
    monitoring = MaintenanceMonitor(
        specs,
        enabled=(os.environ.get('DATAMART_MAINTENANCE_MONITORING') == '1'
                 and not args.dry_run and not args.validate_schema))
    with monitoring.track():
        with lock_path.open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                monitoring.abort('failed', 'LOCK_UNAVAILABLE')
                print('Another daily maintenance run is active; menu report could not be generated.')
                return 1
            monitoring.start_run()
            try:
                results = run_modules(specs, options, monitoring=monitoring)
            except KeyboardInterrupt:
                monitoring.abort('interrupted', 'INTERRUPTED')
                print('Canceled. Earlier module transactions remain committed; report incomplete.')
                return 130
            status = render_results(specs, results, perf_counter() - started, verbose=args.verbose)
            if args.freeze and results['weekly-recipe-costs'].status == 'SKIPPED':
                status = 1
            monitoring.finish_run(status)
            return status


if __name__ == '__main__':
    raise SystemExit(main())
