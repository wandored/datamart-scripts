-- DataMart-V2 only. Manual deployment; does not change conversion rules.
-- Inspect docs/weekly-recipe-costs.md before applying. No source data is changed.
BEGIN;
CREATE OR REPLACE FUNCTION r365.convert_uom(
    p_item_id uuid, p_quantity double precision, p_from_uom_id uuid, p_to_uom_id uuid
) RETURNS double precision
LANGUAGE sql STABLE PARALLEL SAFE
AS $function$
    SELECT CASE
        WHEN src.id IS NULL OR dst.id IS NULL
          OR src.base_quantity IS NULL OR dst.base_quantity IS NULL
          OR src.base_quantity <= 0 OR dst.base_quantity <= 0
          OR src.base_uom_id IS NULL OR dst.base_uom_id IS NULL
          OR src.measure_type NOT IN (1,2,3) OR dst.measure_type NOT IN (1,2,3)
          OR src.measure_type IS NULL OR dst.measure_type IS NULL
        THEN NULL
        WHEN src.id = dst.id THEN p_quantity
        WHEN src.measure_type = dst.measure_type AND src.base_uom_id = dst.base_uom_id
        THEN p_quantity * src.base_quantity / NULLIF(dst.base_quantity, 0)
        -- CASE evaluates this subquery only for an actual cross-measure conversion.
        -- The former outer LEFT JOINs evaluated both equivalence views for every call,
        -- including same-unit conversions in purchase and inventory reporting views.
        WHEN src.measure_type <> dst.measure_type THEN (
            SELECT CASE WHEN src_eq.equivalent_base_quantity > 0
                              AND dst_eq.equivalent_base_quantity > 0
                        THEN p_quantity * src.base_quantity
                             / NULLIF(src_eq.equivalent_base_quantity, 0)
                             * dst_eq.equivalent_base_quantity
                             / NULLIF(dst.base_quantity, 0)
                   END
            FROM r365.v_item_equivalences src_eq
            LEFT JOIN r365.v_item_equivalences dst_eq
              ON dst_eq.item_id = p_item_id
             AND dst_eq.uom_measure_type = dst.measure_type
             AND dst_eq.base_uom_id = dst.base_uom_id
             AND dst_eq.measure_type = CASE dst.measure_type
                 WHEN 1 THEN 'Weight' WHEN 2 THEN 'Volume' WHEN 3 THEN 'Each' END
            WHERE src_eq.item_id = p_item_id
              AND src_eq.uom_measure_type = src.measure_type
              AND src_eq.base_uom_id = src.base_uom_id
              AND src_eq.measure_type = CASE src.measure_type
                  WHEN 1 THEN 'Weight' WHEN 2 THEN 'Volume' WHEN 3 THEN 'Each' END
            -- A scalar SQL function historically returned the first result of its
            -- outer joins. Preserve that behavior if malformed duplicate equivalents exist.
            LIMIT 1
        )
        ELSE NULL
    END
    FROM r365.units_of_measure src
    JOIN r365.units_of_measure dst ON dst.id = p_to_uom_id
    WHERE src.id = p_from_uom_id;
$function$;
-- Existing tracked fingerprints include pg_get_functiondef(convert_uom).
-- The mandatory tracked refresh after deployment records the new definition.
COMMIT;
