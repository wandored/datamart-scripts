-- Emergency rollback ONLY. This restores the inspected pre-migration view.
-- It reintroduces name relationships and requires explicit operator review.
BEGIN;
CREATE OR REPLACE VIEW r365.v_recipe_ingredients AS
WITH unique_uom_names AS (
         SELECT lower(TRIM(BOTH FROM units_of_measure.name)) AS uom_name,
            min(units_of_measure.id::text)::uuid AS uom_id
           FROM r365.units_of_measure
          WHERE NULLIF(TRIM(BOTH FROM units_of_measure.name), ''::text) IS NOT NULL
          GROUP BY (lower(TRIM(BOTH FROM units_of_measure.name)))
         HAVING count(*) = 1
        ), unique_recipe_names AS (
         SELECT recipe_items.name,
            min(recipe_items.id::text)::uuid AS recipe_id
           FROM r365.recipe_items
          GROUP BY recipe_items.name
         HAVING count(*) = 1
        ), unique_purchase_item_names AS (
         SELECT purchase_items.name,
            min(purchase_items.id::text)::uuid AS item_id
           FROM r365.purchase_items
          GROUP BY purchase_items.name
         HAVING count(*) = 1
        )
 SELECT r.id AS recipe_id,
    i.recipe AS recipe_name,
    r.yield_qty AS recipe_yield_quantity,
    r.yield_uofm AS recipe_yield_uom,
    yu.uom_id AS recipe_yield_uom_id,
    i.item AS ingredient_name,
        CASE
            WHEN p.item_id IS NOT NULL AND pr.recipe_id IS NOT NULL THEN NULL::uuid
            ELSE COALESCE(p.item_id, pr.recipe_id)
        END AS ingredient_id,
        CASE
            WHEN p.item_id IS NOT NULL AND pr.recipe_id IS NOT NULL THEN 'ambiguous'::text
            WHEN p.item_id IS NOT NULL THEN 'purchase_item'::text
            WHEN pr.recipe_id IS NOT NULL THEN 'recipe'::text
            ELSE 'unresolved'::text
        END AS ingredient_type,
    i.qty AS ingredient_quantity,
    i.uofm AS ingredient_uom,
    iu.uom_id AS ingredient_uom_id,
    i.yield_percent AS ingredient_yield_percent,
    i.instructions,
    r.id IS NOT NULL AS recipe_resolved,
    (p.item_id IS NOT NULL) <> (pr.recipe_id IS NOT NULL) AS ingredient_resolved,
    iu.uom_id IS NOT NULL AS ingredient_uom_resolved,
    yu.uom_id IS NOT NULL AS recipe_yield_uom_resolved,
    COALESCE(r.yield_qty > 0::numeric, false) AS recipe_yield_valid,
    COALESCE(i.yield_percent > 0::numeric AND i.yield_percent <= 100::numeric, false) AS ingredient_yield_valid
   FROM r365.ingredients i
     LEFT JOIN unique_recipe_names rn ON rn.name = i.recipe
     LEFT JOIN r365.recipe_items r ON r.id = rn.recipe_id
     LEFT JOIN unique_purchase_item_names p ON p.name = i.item
     LEFT JOIN unique_recipe_names pr ON pr.name = i.item
     LEFT JOIN unique_uom_names iu ON iu.uom_name = lower(TRIM(BOTH FROM i.uofm))
     LEFT JOIN unique_uom_names yu ON yu.uom_name = lower(TRIM(BOTH FROM r.yield_uofm));
REFRESH MATERIALIZED VIEW r365.mv_recipe_components;
ANALYZE r365.mv_recipe_components;
COMMIT;
