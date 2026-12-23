SELECT (SELECT COUNT(*) FROM restaurant_recipes) AS expected_recipe_records,
       (SELECT COUNT(*) FROM assignments) AS assignment_records,
       (SELECT COUNT(*) FROM restaurants) AS restaurants_processed,
       (SELECT COUNT(*) FROM ingredients) AS ingredient_records,
       COUNT(*) AS recipe_records,
       COUNT(*) FILTER (WHERE recipe_complete) AS complete_recipe_count,
       COUNT(*) FILTER (WHERE NOT recipe_complete) AS incomplete_recipe_count,
       (SELECT COUNT(*) FROM ingredients WHERE selected_unit_cost IS NULL) AS missing_price_count,
       (SELECT jsonb_object_agg(cost_source, n) FROM
           (SELECT cost_source, COUNT(*) AS n FROM ingredients GROUP BY cost_source) d)
           AS cost_source_distribution FROM recipes
