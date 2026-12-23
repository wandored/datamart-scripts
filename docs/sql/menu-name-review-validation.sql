-- Read-only DataMart-V2 checks after applying menu_name_review_migration.sql.
BEGIN READ ONLY;
SELECT source_system,count(*) AS baselines FROM core.menu_name_observations GROUP BY 1;
SELECT source_system,source_id,restaurant_key,previous_name,current_name,evidence,detected_at
FROM core.menu_name_changes ORDER BY detected_at DESC LIMIT 100;
-- Issue #33: display both saved and current name candidates without changing mapping.
SELECT r.id AS restaurant_id,r.name AS restaurant_name,t.id AS toast_guid,t.name AS toast_name,
       x.r365_menu_item_id AS saved_r365_id,old.name AS saved_r365_name,
       candidate.id AS candidate_r365_id,candidate.name AS candidate_name,
       candidate.recipe_id,candidate.is_recipe_assigned,candidate.category_2,
       x.r365_pos_item_id
FROM toast.menu_items t JOIN core.restaurants r ON r.toast_guid=t.restaurant_id
LEFT JOIN core.menu_item_mapping x ON x.restaurant_id=r.id AND x.toast_menu_item_id=t.id
LEFT JOIN r365.menu_items old ON old.id=x.r365_menu_item_id
LEFT JOIN r365.menu_items candidate ON lower(btrim(candidate.name))=lower(btrim(r.concept || ' - ' || t.name))
WHERE t.name ILIKE '%Tomahawk Steak%';
ROLLBACK;
