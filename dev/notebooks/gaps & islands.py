# Databricks notebook source
display(
    dbutils.fs.ls('/Volumes/workspace/schemaa/volumea/')
)

# COMMAND ----------

from pyspark.sql import functions as F, SparkSession

spark = SparkSession.builder.appName('regular_customer').getOrCreate()

df = spark.read.option('header','true').option('inferSchema','true').csv('/Volumes/workspace/schemaa/volumea/customer_purchases.csv')
# df.explain('formatted')
display(df)


# COMMAND ----------

df.explain('formatted')

# COMMAND ----------

df.createOrReplaceTempView('customer_purchases')


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from customer_purchases

# COMMAND ----------

# MAGIC %sql
# MAGIC with cons_days as (
# MAGIC     select distinct customer_id,
# MAGIC     purchase_date,
# MAGIC     case when datediff(purchase_date, lag(purchase_date) over(partition by customer_id order by purchase_date))=1 then 1 else 0 end as flag
# MAGIC     from customer_purchases
# MAGIC ),
# MAGIC total as (
# MAGIC     select *,
# MAGIC     sum(flag) over (partition by customer_id order by purchase_date) as consecutive_days
# MAGIC     from cons_days
# MAGIC )
# MAGIC select max(purchase_date) as streak_end, min(purchase_date) as streak_start, customer_id, consecutive_days from total
# MAGIC group by customer_id, consecutive_days
# MAGIC order by consecutive_days desc

# COMMAND ----------

# MAGIC %sql
# MAGIC with daily_purchases as(
# MAGIC     select distinct customer_id,
# MAGIC     purchase_date
# MAGIC     from customer_purchases
# MAGIC ),
# MAGIC previous_dates as (
# MAGIC     select
# MAGIC         customer_id,
# MAGIC         purchase_date,
# MAGIC         lag(purchase_date) over(partition by customer_id order by purchase_date) as previous_date
# MAGIC         from daily_purchases
# MAGIC ),
# MAGIC streak_flags as (
# MAGIC     select *,
# MAGIC     case when
# MAGIC             previous_date is null
# MAGIC             or 
# MAGIC             datediff(purchase_date, previous_date) >1
# MAGIC             then 1
# MAGIC             else 0
# MAGIC             end as flag
# MAGIC             from previous_dates
# MAGIC ),
# MAGIC cumulative as (
# MAGIC     select *,
# MAGIC     sum(flag) over(partition by customer_id order by purchase_date) as cum_sum
# MAGIC     from streak_flags
# MAGIC )
# MAGIC select customer_id, min(purchase_date) as streak_start, max(purchase_date) as streak_end, count(*) as consecutive_days
# MAGIC from cumulative
# MAGIC group by customer_id, cum_sum
# MAGIC having count(*) >=3
# MAGIC order by consecutive_days
# MAGIC
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F, Window
from pyspark.sql.functions import col,lag,datediff

daily_purchases = (df.dropDuplicates(['customer_id','purchase_date']))

window_spec =Window.partitionBy('customer_id').orderBy(F.col('purchase_date'))
cons_days = daily_purchases.withColumn('previous_date', F.lag('purchase_date').over(window_spec))

streak = cons_days.withColumn(
    'flag',
        F.when(
            F.col('previous_date').isNull() | 
            (F.datediff(F.col('purchase_date'),F.col("previous_date"))>1),
            1).otherwise(0)
        )   

cumulative_window = Window.partitionBy('customer_id').orderBy(F.col('purchase_date')).rowsBetween(Window.unboundedPreceding, Window.currentRow)

cum_sum = streak.withColumn('island_id',
                                F.sum('flag').over(cumulative_window)
                            )

result_df = cum_sum.groupBy('customer_id', 'island_id').agg(F.count('*').alias('consecutive_days'),F.min('purchase_date').alias("streak_start"),F.max('purchase_date').alias('streak_end')).filter(F.col('consecutive_days')>=3).select("customer_id","streak_start","streak_end","consecutive_days").orderBy("customer_id","streak_start")

result_df.show()
                    