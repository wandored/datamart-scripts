"""Execution order and reporting priority are separate configuration concerns."""

from dataclasses import dataclass

from src.maintenance_results import Report


MENU_REPORT = Report(
    'menu-categories', 'MENU ITEMS REQUIRING ATTENTION',
    ('Toast item', 'R365 menu item', 'Category 2'),
    empty_message='No menu items requiring Category 2 assignment.', priority=0,
    action='MENU ITEMS NEED CATEGORY 2 ASSIGNMENT',
)


@dataclass(frozen=True)
class ModuleSpec:
    identifier: str
    display_name: str
    module: str
    order: int
    dependencies: tuple = ()
    enabled: bool = True
    reports: tuple = ()
    entry_point: str = 'run_module'


REGISTRY = (
    # Frozen publication must precede source mutations: this is not current-recipe costing.
    ModuleSpec('weekly-recipe-costs', 'Weekly Recipe Costs', 'src.update_weekly_recipe_costs', 10),
    ModuleSpec('update-recipe-csvs', 'Recipe CSV Update', 'src.update_recipe_csvs', 20),
    ModuleSpec('update-menu-csvs', 'Menu CSV Update', 'src.update_menu_csvs', 30),
    ModuleSpec('update-inventory-templates', 'Inventory Template CSV Update',
               'src.update_inventory_templates', 35),
    ModuleSpec('menu-mapping', 'Menu Mapping', 'src.menu-mapping', 40,
               reports=(MENU_REPORT,)),
    ModuleSpec('budget-update', 'Budget Update', 'src.budget-update', 50, enabled=False),
    ModuleSpec('refresh-reporting', 'Reporting Refresh', 'src.refresh_reporting', 60,
               dependencies=('update-recipe-csvs', 'update-menu-csvs', 'menu-mapping')),
    ModuleSpec('audit-recipes', 'Recipe Audit', 'src.audit_recipes', 70,
               dependencies=('refresh-reporting',)),
)
