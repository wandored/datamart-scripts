"""Print read-only SQL for a single restaurant. Save weekly UUID results for replay."""
import argparse
from datetime import date
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("store", "year", "period"):
        parser.add_argument(field, type=int)
    parser.add_argument("through", type=date.fromisoformat)
    parser.add_argument("weeks", type=int, nargs="+")
    parser.add_argument("--prefix", default="", help="Exact concept prefix including separator")
    args = parser.parse_args()
    path = Path(__file__).resolve().parents[1] / "specialty.txt"
    names = sorted({x.strip() for x in path.read_text(encoding="utf-8-sig").splitlines() if x.strip()})
    if not names:
        parser.error("Empty specialty list")
    def literal(value):
        return "E'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
    buttons = ", ".join(map(literal, names))
    prefix = literal(args.prefix)
    weeks = "ARRAY" + str(sorted(set(args.weeks)))
    print(f"""
WITH buttons AS MATERIALIZED (
 SELECT v.week,v.toast_menu_item_id AS id,v.menu_name,v.net_sales,
 coalesce(v.menu_name = ANY(ARRAY[{buttons}]) OR
 (length({prefix})>0 AND starts_with(v.menu_name,{prefix})
 AND substr(v.menu_name,length({prefix})+1) = ANY(ARRAY[{buttons}])),false) AS matched
 FROM reporting.v_menu_daily v
 WHERE v.restaurant_id={args.store} AND v.year={args.year} AND v.period={args.period}
 AND v.week=ANY({weeks}) AND v.business_date BETWEEN
 (SELECT min(c.date) FROM core.calendar c WHERE c.year={args.year}
  AND c.period={args.period} AND c.week=ANY({weeks}))
 AND DATE '{args.through}'
), ids AS (
 SELECT id FROM buttons WHERE id IS NOT NULL GROUP BY id HAVING bool_and(matched)
), filters AS (
 SELECT ARRAY(SELECT id FROM ids ORDER BY id) AS excluded
), audit AS (
 SELECT b.week,b.id,b.menu_name,sum(b.net_sales) AS sales,
 CASE WHEN b.id=ANY(f.excluded) THEN 'EXCLUDED' ELSE 'REVIEW' END AS decision
 FROM buttons b CROSS JOIN filters f WHERE b.matched
 GROUP BY b.week,b.id,b.menu_name,f.excluded
)
SELECT d.*, (SELECT jsonb_agg(a ORDER BY a.week,a.menu_name) FROM audit a)
 AS exclusion_audit
FROM filters f CROSS JOIN LATERAL reporting.menu_engineering_dashboard(
 {args.store},{args.year},{args.period},DATE '{args.through}',{weeks},f.excluded) d
WHERE d.row_kind IN ('CATEGORY','SUBTOTAL')
ORDER BY d.row_kind DESC,d.sales DESC;
""")


if __name__ == "__main__":
    main()
