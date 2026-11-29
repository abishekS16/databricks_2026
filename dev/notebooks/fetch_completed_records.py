# Databricks notebook source
display(
    dbutils.fs.ls("/Volumes/workspace/schemaa/volumea")
)

# COMMAND ----------

from pyspark.sql import functions as F, SparkSession

spark = SparkSession.builder.appName('shipping_orders').getOrCreate()

df = spark.read.option('header', 'true').option('inferSchema', 'true').csv('/Volumes/workspace/schemaa/volumea/orders.csv')

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.show()

# COMMAND ----------

df.createOrReplaceTempView("orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from orders

# COMMAND ----------

# MAGIC %md
# MAGIC ## **sql**

# COMMAND ----------

# MAGIC %sql
# MAGIC with standard_orders as (
# MAGIC     select
# MAGIC     order_id,
# MAGIC     customer_id,
# MAGIC     amount,
# MAGIC     order_ts,
# MAGIC     status,
# MAGIC     row_number() over (partition by order_id order by updated_at desc) as latest_event
# MAGIC     from orders
# MAGIC )
# MAGIC select customer_id,order_ts as order_date, sum(amount) as total_revenue, count(*) as total_orders
# MAGIC from standard_orders
# MAGIC where status = 'COMPLETED' and latest_event=1
# MAGIC group by customer_id, order_ts
# MAGIC order by customer_id,order_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## **pyspark**

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import filter
window_spec = Window.partitionBy('order_id').orderBy(F.col('updated_at').desc())
standard_orders = df.withColumn("latest_event", F.row_number().over(window_spec))
filtered_orders = standard_orders.filter((F.col('latest_event') == 1) & (F.col('status')=='COMPLETED'))
result_orders = filtered_orders.groupBy(F.col('customer_id'),F.col('order_ts')).agg(F.sum('amount').alias('total_amount'), F.count('*').alias('total_orders')).orderBy(F.col('customer_id'),F.col('order_ts'))
result_orders.show()

# COMMAND ----------

result_orders.explain("formatted")