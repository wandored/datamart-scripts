SELECT
	cc.year,
	cc.period,
	cc.week,
	cr.name AS restaurant,
	td.name AS dining_option,
	ts.display_name,
	sum(ts.quantity_sold) as orders,
	sum(ts.net_sales) as price,
	sum(ts.net_sales) as total
FROM toast.selections ts
JOIN core.calendar cc
	ON cc.date = ts.business_date
JOIN core.restaurants cr
	ON cr.toast_guid = ts.restaurant_id
JOIN toast.dining_options td
	ON td.id = ts.dining_option_id
    AND td.restaurant_id = ts.restaurant_id
WHERE ts.display_name LIKE '%Thanksgiving%'
	AND cc.year = 2026
	AND cc.period >= 10
	AND cc.week >= 1
GROUP BY cc.year, cc.period, cc.week, cr.name, td.name, ts.display_name, ts.business_date
ORDER BY cc.period, cc.week
