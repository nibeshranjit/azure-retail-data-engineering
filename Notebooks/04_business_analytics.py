# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT order_id) AS total_orders,
# MAGIC     COUNT(DISTINCT customer_id) AS total_customers,
# MAGIC     SUM(revenue_cad) AS total_revenue,
# MAGIC     SUM(cancelled_amount_cad) AS cancelled_amount,
# MAGIC     SUM(returned_amount_cad) AS returned_amount,
# MAGIC     SUM(CASE WHEN status = 'COMPLETED'
# MAGIC         THEN quantity ELSE 0 END) AS units_sold,
# MAGIC     ROUND(
# MAGIC         SUM(revenue_cad) /
# MAGIC         COUNT(DISTINCT CASE WHEN status = 'COMPLETED'
# MAGIC             THEN order_id END), 2
# MAGIC     ) AS average_order_value
# MAGIC FROM dbw_retail_nibesh11.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC     d.month_name,
# MAGIC     COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC     SUM(f.quantity) AS units_sold,
# MAGIC     SUM(f.revenue_cad) AS monthly_revenue
# MAGIC FROM dbw_retail_nibesh11.gold.fact_sales f
# MAGIC JOIN dbw_retail_nibesh11.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC WHERE f.status = 'COMPLETED'
# MAGIC GROUP BY d.year, d.month, d.month_name
# MAGIC ORDER BY d.year, d.month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC     SUM(f.quantity) AS units_sold,
# MAGIC     SUM(f.revenue_cad) AS total_revenue
# MAGIC FROM dbw_retail_nibesh11.gold.fact_sales f
# MAGIC JOIN dbw_retail_nibesh11.gold.dim_product p
# MAGIC     ON f.product_id = p.product_id
# MAGIC WHERE f.status = 'COMPLETED'
# MAGIC GROUP BY p.product_id, p.product_name, p.category
# MAGIC ORDER BY total_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     s.store_name,
# MAGIC     s.city,
# MAGIC     COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC     SUM(f.quantity) AS units_sold,
# MAGIC     SUM(f.revenue_cad) AS total_revenue,
# MAGIC     ROUND(
# MAGIC         SUM(f.revenue_cad) /
# MAGIC         COUNT(DISTINCT f.order_id), 2
# MAGIC     ) AS average_order_value
# MAGIC FROM dbw_retail_nibesh11.gold.fact_sales f
# MAGIC JOIN dbw_retail_nibesh11.gold.dim_store s
# MAGIC     ON f.store_id = s.store_id
# MAGIC WHERE f.status = 'COMPLETED'
# MAGIC GROUP BY s.store_id, s.store_name, s.city
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.category,
# MAGIC     SUM(f.quantity) AS units_sold,
# MAGIC     SUM(f.revenue_cad) AS total_revenue,
# MAGIC     ROUND(
# MAGIC         SUM(f.revenue_cad) * 100.0 /
# MAGIC         SUM(SUM(f.revenue_cad)) OVER (), 2
# MAGIC     ) AS revenue_percentage
# MAGIC FROM dbw_retail_nibesh11.gold.fact_sales f
# MAGIC JOIN dbw_retail_nibesh11.gold.dim_product p
# MAGIC     ON f.product_id = p.product_id
# MAGIC WHERE f.status = 'COMPLETED'
# MAGIC GROUP BY p.category
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH customer_sales AS (
# MAGIC     SELECT
# MAGIC         c.customer_id,
# MAGIC         c.customer_name,
# MAGIC         c.city,
# MAGIC         COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC         SUM(f.revenue_cad) AS total_spending
# MAGIC     FROM dbw_retail_nibesh11.gold.fact_sales f
# MAGIC     JOIN dbw_retail_nibesh11.gold.dim_customer c
# MAGIC         ON f.customer_id = c.customer_id
# MAGIC     WHERE f.status = 'COMPLETED'
# MAGIC     GROUP BY c.customer_id, c.customer_name, c.city
# MAGIC )
# MAGIC
# MAGIC SELECT *,
# MAGIC     RANK() OVER (
# MAGIC         ORDER BY total_spending DESC
# MAGIC     ) AS customer_rank
# MAGIC FROM customer_sales
# MAGIC ORDER BY customer_rank, customer_id
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH monthly_sales AS (
# MAGIC     SELECT
# MAGIC         d.year,
# MAGIC         d.month,
# MAGIC         d.month_name,
# MAGIC         SUM(f.revenue_cad) AS revenue
# MAGIC     FROM dbw_retail_nibesh11.gold.fact_sales f
# MAGIC     JOIN dbw_retail_nibesh11.gold.dim_date d
# MAGIC         ON f.date_key = d.date_key
# MAGIC     WHERE f.status = 'COMPLETED'
# MAGIC     GROUP BY d.year, d.month, d.month_name
# MAGIC ),
# MAGIC
# MAGIC previous_sales AS (
# MAGIC     SELECT *,
# MAGIC         LAG(revenue) OVER (
# MAGIC             ORDER BY year, month
# MAGIC         ) AS previous_month_revenue
# MAGIC     FROM monthly_sales
# MAGIC )
# MAGIC
# MAGIC SELECT *,
# MAGIC     ROUND(
# MAGIC         (revenue - previous_month_revenue) * 100.0 /
# MAGIC         NULLIF(previous_month_revenue, 0), 2
# MAGIC     ) AS growth_percentage
# MAGIC FROM previous_sales
# MAGIC ORDER BY year, month;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH order_summary AS (
# MAGIC     SELECT
# MAGIC         status,
# MAGIC         COUNT(DISTINCT order_id) AS total_orders,
# MAGIC         SUM(line_total_cad) AS order_value
# MAGIC     FROM dbw_retail_nibesh11.gold.fact_sales
# MAGIC     GROUP BY status
# MAGIC )
# MAGIC
# MAGIC SELECT *,
# MAGIC     ROUND(
# MAGIC         total_orders * 100.0 /
# MAGIC         SUM(total_orders) OVER (), 2
# MAGIC     ) AS order_percentage
# MAGIC FROM order_summary
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN d.is_weekend THEN 'Weekend'
# MAGIC         ELSE 'Weekday'
# MAGIC     END AS day_type,
# MAGIC     COUNT(DISTINCT d.full_date) AS sales_days,
# MAGIC     COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC     SUM(f.revenue_cad) AS total_revenue,
# MAGIC     ROUND(
# MAGIC         SUM(f.revenue_cad) /
# MAGIC         COUNT(DISTINCT d.full_date), 2
# MAGIC     ) AS avg_revenue_per_sales_day
# MAGIC FROM dbw_retail_nibesh11.gold.fact_sales f
# MAGIC JOIN dbw_retail_nibesh11.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC WHERE f.status = 'COMPLETED'
# MAGIC GROUP BY d.is_weekend
# MAGIC ORDER BY total_revenue DESC;