WITH source AS (
 SELECT jsonb_build_object(
 'conversion_function', pg_get_functiondef('r365.convert_uom(uuid,double precision,uuid,uuid)'::regprocedure),
 'view_definitions', (SELECT jsonb_object_agg(n.nspname || '.' || c.relname, pg_get_viewdef(c.oid, true))
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE c.relkind IN ('v','m') AND (n.nspname || '.' || c.relname) IN
      ('r365.v_item_equivalences','r365.v_recipe_item_quantities','r365.v_recipe_components',
       'r365.v_recipe_ingredients','reporting.v_purchases','reporting.v_product_purchases_daily',
       'reporting.v_inventory_item_valuation')),
 'restaurants', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM (SELECT id, active, r365_guid FROM core.restaurants) t),'[]'),
 'locations', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM r365.locations t),'[]'),
 'recipes', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM r365.recipe_items t),'[]'),
 'ingredients', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY ingredient_line_id) FROM r365.ingredients t),'[]'),
 'quantities', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text)
                      FROM r365.mv_recipe_item_quantities t),'[]'),
 'components', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text)
                      FROM r365.mv_recipe_components t),'[]'),
 'equivalences', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text)
                        FROM r365.v_item_equivalences t),'[]'),
 'units', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM r365.units_of_measure t),'[]'),
 'menus', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY id) FROM r365.menu_items t),'[]'),
 'mappings', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY restaurant_id, toast_menu_item_id)
                    FROM core.menu_item_mapping t),'[]')) AS document
)
SELECT document, md5(document::text) AS fingerprint FROM source
