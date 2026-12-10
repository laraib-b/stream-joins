-- Light OLAP examples for the retail demo (not the project focus).

-- 1) revenue by store and month
select s.store_name, t.year_num, t.month_num, round(sum(f.revenue), 2) as revenue
from fact_sales f
join dim_store s on s.store_id = f.store_id
join dim_time t on t.time_id = f.time_id
group by s.store_name, t.year_num, t.month_num
order by t.year_num, t.month_num, revenue desc;

-- 2) top 5 products by revenue
select p.product_id, p.product_name, round(sum(f.revenue), 2) as revenue
from fact_sales f
join dim_product p on p.product_id = f.product_id
group by p.product_id, p.product_name
order by revenue desc
limit 5;

-- 3) weekend vs weekday revenue
select case when t.is_weekend = 1 then 'weekend' else 'weekday' end as day_type,
       round(sum(f.revenue), 2) as revenue
from fact_sales f
join dim_time t on t.time_id = f.time_id
group by t.is_weekend
order by day_type;

-- 4) revenue by customer city category and gender
select c.city_category, c.gender, round(sum(f.revenue), 2) as revenue
from fact_sales f
join dim_customer c on c.customer_id = f.customer_id
group by c.city_category, c.gender
order by c.city_category, c.gender;
