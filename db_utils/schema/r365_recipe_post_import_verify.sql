-- Execute only on DataMart-V2. Read-only; no refresh, repair or DDL.
BEGIN TRANSACTION READ ONLY;
SELECT count(*) AS recipe_rows FROM r365.recipe_items;
SELECT count(*) AS ingredient_rows,
       count(DISTINCT ingredient_line_id) AS unique_line_ids,
       count(*) FILTER (WHERE recipe_id IS NOT NULL) AS resolved_parent_recipes,
       count(*) FILTER (WHERE recipe_id IS NULL) AS unresolved_parent_recipes,
       count(*) FILTER (WHERE item_type = 'purchase_item') AS purchased_item_lines,
       count(*) FILTER (WHERE item_type = 'recipe') AS subrecipe_lines,
       count(*) FILTER (WHERE item_id IS NULL) AS unresolved_ingredients
FROM r365.ingredients;

-- Both invalid identity pairs and orphan UUID counts should be zero.
SELECT count(*) FILTER (WHERE (i.item_id IS NULL) <> (i.item_type IS NULL)
                       OR i.item_type NOT IN ('purchase_item', 'recipe')) AS invalid_item_pairs,
       count(*) FILTER (WHERE i.recipe_id IS NOT NULL AND r.id IS NULL) AS orphan_parents,
       count(*) FILTER (WHERE i.item_type = 'purchase_item' AND p.id IS NULL) AS orphan_purchases,
       count(*) FILTER (WHERE i.item_type = 'recipe' AND sub.id IS NULL) AS orphan_subrecipes
FROM r365.ingredients i
LEFT JOIN r365.recipe_items r ON r.id = i.recipe_id
LEFT JOIN r365.purchase_items p ON p.id = i.item_id
LEFT JOIN r365.recipe_items sub ON sub.id = i.item_id;

-- Review only: repeated lines are legitimate and must not be auto-deleted.
SELECT recipe, item, uofm, count(*) AS lines
FROM r365.ingredients GROUP BY recipe, item, uofm HAVING count(*) > 1;

SELECT column_name, data_type, is_nullable, column_default, is_identity, identity_generation
FROM information_schema.columns
WHERE table_schema = 'r365' AND table_name = 'ingredients'
ORDER BY ordinal_position;

SELECT viewname, md5(definition) AS definition_fingerprint
FROM pg_views WHERE schemaname = 'r365' AND viewname IN
('v_recipe_ingredients', 'v_inventory_count_details', 'v_item_equivalences', 'v_item_transfers', 'v_waste')
ORDER BY viewname;
SELECT * FROM r365.v_recipe_ingredients LIMIT 0;
SELECT * FROM r365.v_inventory_count_details LIMIT 0;
SELECT * FROM r365.v_item_equivalences LIMIT 0;
SELECT * FROM r365.v_item_transfers LIMIT 0;
SELECT * FROM r365.v_waste LIMIT 0;
ROLLBACK;
