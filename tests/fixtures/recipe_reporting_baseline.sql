-- Isolated test tables plus reporting definitions captured read-only from V2.
-- These fixtures are never executed against a configured production database.
CREATE TABLE r365.units_of_measure (
    id uuid PRIMARY KEY, name text, base_quantity double precision,
    base_uom_id uuid, measure_type integer
);
CREATE TABLE r365.test_equivalences (
    item_id uuid, uom_measure_type integer, base_uom_id uuid,
    measure_type text, equivalent_base_quantity double precision
);
CREATE VIEW r365.v_item_equivalences AS SELECT * FROM r365.test_equivalences;
CREATE OR REPLACE FUNCTION r365.convert_uom(p_item_id uuid, p_quantity double precision, p_from_uom_id uuid, p_to_uom_id uuid)
 RETURNS double precision
 LANGUAGE sql
 STABLE PARALLEL SAFE
AS $function$

    SELECT
        CASE
            -- Missing or invalid UofM definitions
            WHEN src.id IS NULL
              OR dst.id IS NULL
              OR src.base_quantity IS NULL
              OR dst.base_quantity IS NULL
              OR src.base_quantity <= 0
              OR dst.base_quantity <= 0
              OR src.base_uom_id IS NULL
              OR dst.base_uom_id IS NULL
              OR src.measure_type NOT IN (1, 2, 3)
              OR dst.measure_type NOT IN (1, 2, 3)
              OR src.measure_type IS NULL
              OR dst.measure_type IS NULL
            THEN NULL

            -- Identical UofM
            WHEN src.id = dst.id
            THEN p_quantity

            -- Same measurement type
            WHEN src.measure_type = dst.measure_type
             AND src.base_uom_id = dst.base_uom_id
            THEN
                p_quantity
                * src.base_quantity
                / NULLIF(dst.base_quantity, 0)

            -- Cross-measure conversion
            WHEN src.measure_type <> dst.measure_type
             AND src_eq.equivalent_base_quantity > 0
             AND dst_eq.equivalent_base_quantity > 0
            THEN
                p_quantity
                * src.base_quantity
                / NULLIF(
                    src_eq.equivalent_base_quantity, 0
                  )
                * dst_eq.equivalent_base_quantity
                / NULLIF(dst.base_quantity, 0)

            -- No valid conversion path
            ELSE NULL
        END

    FROM r365.units_of_measure src

    JOIN r365.units_of_measure dst
        ON dst.id = p_to_uom_id

    LEFT JOIN r365.v_item_equivalences src_eq
        ON src_eq.item_id = p_item_id
       AND src_eq.uom_measure_type = src.measure_type
       AND src_eq.base_uom_id = src.base_uom_id
       AND src_eq.measure_type =
            CASE src.measure_type
                WHEN 1 THEN 'Weight'
                WHEN 2 THEN 'Volume'
                WHEN 3 THEN 'Each'
            END

    LEFT JOIN r365.v_item_equivalences dst_eq
        ON dst_eq.item_id = p_item_id
       AND dst_eq.uom_measure_type = dst.measure_type
       AND dst_eq.base_uom_id = dst.base_uom_id
       AND dst_eq.measure_type =
            CASE dst.measure_type
                WHEN 1 THEN 'Weight'
                WHEN 2 THEN 'Volume'
                WHEN 3 THEN 'Each'
            END

    WHERE src.id = p_from_uom_id;

$function$
;
CREATE VIEW r365.v_recipe_ingredients AS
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
CREATE VIEW r365.v_recipe_components AS
 WITH RECURSIVE ingredients AS (
         SELECT i.recipe_id,
            i.recipe_name,
            i.recipe_yield_quantity,
            i.recipe_yield_uom,
            i.recipe_yield_uom_id,
            i.ingredient_name,
            i.ingredient_id,
            i.ingredient_type,
            i.ingredient_quantity,
            i.ingredient_uom,
            i.ingredient_uom_id,
            i.ingredient_yield_percent,
            i.instructions,
            i.recipe_resolved,
            i.ingredient_resolved,
            i.ingredient_uom_resolved,
            i.recipe_yield_uom_resolved,
            i.recipe_yield_valid,
            i.ingredient_yield_valid,
            i.recipe_resolved AND i.ingredient_resolved AND i.ingredient_uom_resolved AND i.recipe_yield_uom_resolved AND i.recipe_yield_valid AND i.ingredient_yield_valid AND i.ingredient_quantity IS NOT NULL AS line_valid
           FROM r365.v_recipe_ingredients i
          WHERE i.ingredient_name IS DISTINCT FROM 'BEV Tap Water'::text
        ), recipe_tree AS (
         SELECT i.recipe_id AS root_recipe_id,
            i.recipe_name AS root_recipe_name,
            i.recipe_yield_uom_id AS root_yield_uom_id,
            i.recipe_yield_uom AS root_yield_uom,
            i.recipe_id AS parent_recipe_id,
            i.recipe_name AS parent_recipe_name,
            i.ingredient_id,
            i.ingredient_name,
            i.ingredient_type,
            i.ingredient_uom_id,
            i.ingredient_uom,
            i.ingredient_yield_percent,
                CASE
                    WHEN i.line_valid THEN i.ingredient_quantity::double precision / NULLIF(i.recipe_yield_quantity::double precision, 0::double precision)
                    ELSE NULL::double precision
                END AS required_quantity,
            1 AS depth,
            ARRAY[i.recipe_id] AS recipe_path,
            COALESCE(i.ingredient_type = 'recipe'::text AND i.ingredient_id = i.recipe_id, false) AS is_circular,
            i.line_valid
           FROM ingredients i
          WHERE i.recipe_id IS NOT NULL
        UNION ALL
         SELECT t.root_recipe_id,
            t.root_recipe_name,
            t.root_yield_uom_id,
            t.root_yield_uom,
            i.recipe_id AS parent_recipe_id,
            i.recipe_name AS parent_recipe_name,
            i.ingredient_id,
            i.ingredient_name,
            i.ingredient_type,
            i.ingredient_uom_id,
            i.ingredient_uom,
            i.ingredient_yield_percent,
                CASE
                    WHEN i.line_valid THEN r365.convert_uom(t.ingredient_id, t.required_quantity, t.ingredient_uom_id, i.recipe_yield_uom_id) / NULLIF(i.recipe_yield_quantity::double precision, 0::double precision) * i.ingredient_quantity::double precision
                    ELSE NULL::double precision
                END AS required_quantity,
            t.depth + 1,
            t.recipe_path || i.recipe_id,
            COALESCE(i.ingredient_type = 'recipe'::text AND (i.ingredient_id = ANY ((t.recipe_path || i.recipe_id))), false) AS is_circular,
            i.line_valid
           FROM recipe_tree t
             JOIN ingredients i ON i.recipe_id = t.ingredient_id
          WHERE t.ingredient_type = 'recipe'::text AND t.line_valid IS TRUE AND t.required_quantity IS NOT NULL AND t.is_circular IS FALSE AND t.depth < 32
        ), classified AS (
         SELECT t.root_recipe_id,
            t.root_recipe_name,
            t.root_yield_uom_id,
            t.root_yield_uom,
            t.parent_recipe_id,
            t.parent_recipe_name,
            t.ingredient_id,
            t.ingredient_name,
            t.ingredient_type,
            t.ingredient_uom_id,
            t.ingredient_uom,
            t.ingredient_yield_percent,
            t.required_quantity,
            t.depth,
            t.recipe_path,
            t.is_circular,
            t.line_valid,
                CASE
                    WHEN t.is_circular THEN 'circular_recipe'::text
                    WHEN NOT t.line_valid THEN 'invalid_ingredient'::text
                    WHEN t.required_quantity IS NULL THEN 'conversion_failed'::text
                    WHEN t.ingredient_type = 'recipe'::text AND t.depth >= 32 THEN 'maximum_depth_exceeded'::text
                    WHEN t.ingredient_type = 'recipe'::text AND NOT (EXISTS ( SELECT 1
                       FROM ingredients i
                      WHERE i.recipe_id = t.ingredient_id)) THEN 'missing_recipe_ingredients'::text
                    WHEN t.ingredient_type = 'purchase_item'::text THEN 'valid'::text
                    WHEN t.ingredient_type = 'recipe'::text THEN 'expanded'::text
                    ELSE 'unresolved_ingredient'::text
                END AS calculation_status
           FROM recipe_tree t
        )
 SELECT root_recipe_id,
    root_recipe_name,
    root_yield_uom_id,
    root_yield_uom,
    parent_recipe_id,
    parent_recipe_name,
    ingredient_id,
    ingredient_name,
    ingredient_type,
    ingredient_uom_id,
    ingredient_uom,
    ingredient_yield_percent,
    required_quantity,
    depth,
    recipe_path,
    calculation_status,
    calculation_status = 'valid'::text AS calculation_valid
   FROM classified
  WHERE calculation_status <> 'expanded'::text;
CREATE MATERIALIZED VIEW r365.mv_recipe_components AS SELECT * FROM r365.v_recipe_components;
-- Minimal test-only downstream aggregate to verify refresh dependency order.
-- Production conversion definitions remain unchanged and are not recreated here.
CREATE MATERIALIZED VIEW r365.mv_recipe_item_quantities AS
SELECT root_recipe_id AS recipe_id, ingredient_id AS item_id,
       SUM(required_quantity) AS quantity
FROM r365.mv_recipe_components
GROUP BY root_recipe_id, ingredient_id;
