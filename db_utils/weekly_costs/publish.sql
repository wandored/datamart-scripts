, save_ingredients AS (
 INSERT INTO reporting.weekly_ingredient_cost
 (run_id, restaurant_id, item_id, item_name, reporting_uom_id, reporting_uom,
  fiscal_year, fiscal_period, fiscal_week, week_index, week_start, week_end,
  invoice_unit_cost, invoice_date, inventory_unit_cost, inventory_date, inventory_conflict,
  selected_unit_cost, cost_source, price_age_days, calculation_status)
 SELECT %(run_id)s, restaurant_id, item_id, item_name, reporting_uom_id, reporting_uom,
        %(year)s, %(period)s, %(week)s, %(week_index)s, %(week_start)s, %(week_end)s,
        invoice_unit_cost, invoice_date, inventory_unit_cost, inventory_date, inventory_conflict,
        selected_unit_cost, cost_source, price_age_days, calculation_status FROM ingredients
), save_recipes AS (
 INSERT INTO reporting.weekly_recipe_cost
 (run_id, restaurant_id, recipe_id, recipe_name, recipe_yield_uom_id, recipe_yield_uom,
  fiscal_year, fiscal_period, fiscal_week, week_index, week_start, week_end,
  ingredient_count, priced_ingredient_count, missing_ingredient_count, known_subtotal,
  recipe_cost, recipe_complete, calculation_status)
 SELECT %(run_id)s, restaurant_id, recipe_id, recipe_name, recipe_yield_uom_id, recipe_yield_uom,
        %(year)s, %(period)s, %(week)s, %(week_index)s, %(week_start)s, %(week_end)s,
        ingredient_count, priced_ingredient_count, missing_ingredient_count, known_subtotal,
        recipe_cost, recipe_complete, calculation_status FROM recipes
 RETURNING run_id
), save_lines AS (
 INSERT INTO reporting.weekly_recipe_ingredient_cost
 (run_id, restaurant_id, recipe_id, line_number, item_id, item_name, reporting_uom_id, reporting_uom,
  quantity_reporting, selected_unit_cost, extended_ingredient_cost, calculation_valid)
 SELECT %(run_id)s, restaurant_id, recipe_id,
        row_number() OVER (PARTITION BY restaurant_id, recipe_id ORDER BY item_id, reporting_uom_id, item_name),
        item_id, item_name, reporting_uom_id, reporting_uom,
        quantity_reporting, selected_unit_cost, extended_ingredient_cost, calculation_valid
 FROM extended_lines WHERE (SELECT COUNT(*) FROM save_recipes) >= 0
), save_assignments AS (
 INSERT INTO reporting.weekly_menu_recipe_assignment
 (run_id, restaurant_id, toast_menu_item_id, r365_menu_item_id, r365_pos_item_id,
  recipe_id, menu_name, menu_active)
 SELECT %(run_id)s, restaurant_id, toast_menu_item_id, r365_menu_item_id, r365_pos_item_id,
        recipe_id, menu_name, menu_active FROM assignments
)
