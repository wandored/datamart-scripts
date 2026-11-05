-- Apply to existing CSV tables while imports are stopped. No rows are removed.
-- R365 exports use US month/day/year and do not specify a timezone.
-- Invalid stored dates or dependent views block the change and roll it back.
BEGIN;
SET LOCAL DateStyle = 'ISO, MDY';

ALTER TABLE r365.recipe_items
    ALTER COLUMN created_on TYPE timestamp without time zone
        USING NULLIF(btrim(created_on::text), '')::timestamp without time zone,
    ALTER COLUMN modified_on TYPE timestamp without time zone
        USING NULLIF(btrim(modified_on::text), '')::timestamp without time zone;

ALTER TABLE r365.ingredients
    ALTER COLUMN created_on TYPE timestamp without time zone
        USING NULLIF(btrim(created_on::text), '')::timestamp without time zone,
    ALTER COLUMN modified_on TYPE timestamp without time zone
        USING NULLIF(btrim(modified_on::text), '')::timestamp without time zone;

ALTER TABLE r365.menu_items
    ALTER COLUMN created_on TYPE timestamp without time zone
        USING NULLIF(btrim(created_on::text), '')::timestamp without time zone,
    ALTER COLUMN modified_on TYPE timestamp without time zone
        USING NULLIF(btrim(modified_on::text), '')::timestamp without time zone;

ALTER TABLE r365.pos_items
    ALTER COLUMN created_on TYPE timestamp without time zone
        USING NULLIF(btrim(created_on::text), '')::timestamp without time zone,
    ALTER COLUMN modified_on TYPE timestamp without time zone
        USING NULLIF(btrim(modified_on::text), '')::timestamp without time zone;

COMMIT;
