-- Apply once as reporting owner. Current rows are replaceable previews.
BEGIN;
CREATE TABLE reporting.current_ingredient_cost (
    LIKE reporting.weekly_ingredient_cost INCLUDING DEFAULTS,
    as_of_date date NOT NULL
);
CREATE UNIQUE INDEX current_ingredient_key ON reporting.current_ingredient_cost
(restaurant_id,item_id,reporting_uom_id) NULLS NOT DISTINCT;
CREATE TABLE reporting.current_recipe_cost (
    LIKE reporting.weekly_recipe_cost INCLUDING DEFAULTS,
    as_of_date date NOT NULL, PRIMARY KEY (restaurant_id,recipe_id)
);
-- run_id identifies the shared current batch only. No weekly FK or publication.
COMMIT;
