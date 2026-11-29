# Databricks notebook source
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("spark dataframes").getOrCreate()

df = spark.read.option('header', 'true').option('inferSchema', 'true').csv('/Volumes/workspace/schemaa/volumea/orders.csv')

# COMMAND ----------

df.printSchema()

# COMMAND ----------

display(df)
display(dbutils.fs.ls('/Volumes/workspace/schemaa/volumea/orders.csv'))
df.explain('formatted')

# COMMAND ----------

product_sales_df = spark.read.option('header','true').option('inferschema','true').csv('/Volumes/workspace/schemaa/volumea/product_sales.csv')
display(product_sales_df)

# COMMAND ----------

product_sales_df.createOrReplaceTempView('product_sales')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from product_sales

# COMMAND ----------

# MAGIC %sql
# MAGIC with total_revenue as (
# MAGIC     select
# MAGIC     product_id,
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     sum(quantity * price) as total_revenue
# MAGIC     from product_sales
# MAGIC     group by product_id,category, product_name
# MAGIC ),
# MAGIC rank as (
# MAGIC     select
# MAGIC     *,
# MAGIC     dense_rank() over (partition by category order by total_revenue desc) as rank
# MAGIC     from total_revenue
# MAGIC )
# MAGIC
# MAGIC select * from rank where rank <= 3
# MAGIC order by category, rank
# MAGIC

# COMMAND ----------

product_sales_df.show()

# COMMAND ----------

# DBTITLE 1,(Fix column reference for total_revenue)
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import col, dense_rank
product_revenue = product_sales_df.groupBy(F.col('category'),F.col('product_name'),F.col('product_id')).agg((F.sum(F.col('quantity')*F.col('price'))).alias('total_revenue'))

window_spec = Window.partitionBy('category').orderBy(F.col('total_revenue').desc())

rank = product_revenue.withColumn('rn', dense_rank().over(window_spec))

result = rank.filter(F.col('rn') <= 3).select('category','product_name','total_revenue','product_id',F.col('rn').alias('rank'))
result.show()

