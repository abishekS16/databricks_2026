# Databricks notebook source
def read_file(file_path):
    extension = file_path.split(".")[-1].lower()
    if extension == "csv":
        df =(
            spark.read. \
                option('header','true') \
                .option('inferSchema','true') \
                 .csv(file_path)                                           
        )

    elif extension == "json":
        df = spark.read.json(file_path)

    elif extension == "parquet":
        df = spark.read.parquet(file_path)
    elif extension == "orc":
        df = spark.read        
    else:
        raise Exception("File type not supported")
    return df    

# COMMAND ----------

df = read_file("/Volumes/workspace/schemaa/volumea/bank_transactions.csv")

# COMMAND ----------

df.show()

# COMMAND ----------

df.createOrReplaceTempView("transactions")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC with average_amount as (
# MAGIC     select
# MAGIC     transaction_id,
# MAGIC     customer_id,
# MAGIC     transaction_date,
# MAGIC     amount,
# MAGIC     avg(amount)
# MAGIC      over 
# MAGIC      (partition by
# MAGIC       customer_id 
# MAGIC       order by
# MAGIC       transaction_date 
# MAGIC       rows between 3 preceding and 1 preceding) 
# MAGIC       as previous_3_averages,
# MAGIC       count(*) 
# MAGIC       over(
# MAGIC         partition by 
# MAGIC         customer_id
# MAGIC         order by 
# MAGIC         transaction_date
# MAGIC         rows between 3 preceding and 1 preceding
# MAGIC       ) as previous_3_count
# MAGIC       from transactions
# MAGIC       )
# MAGIC
# MAGIC       select customer_id,
# MAGIC       transaction_id,
# MAGIC       transaction_date,
# MAGIC       amount,
# MAGIC       previous_3_averages,
# MAGIC       previous_3_count,
# MAGIC       case 
# MAGIC       when 
# MAGIC       previous_3_count =3
# MAGIC       and amount > 3 * previous_3_averages
# MAGIC       then true 
# MAGIC       else false 
# MAGIC       end as is_suspicious
# MAGIC       from average_amount
# MAGIC       order by customer_id, transaction_date
# MAGIC

# COMMAND ----------

df.show()

# COMMAND ----------

from pyspark.sql import functions as F, Window
from pyspark.sql.functions import avg, count, col

window_spec = Window.partitionBy("customer_id").orderBy(F.col("transaction_date")).rowsBetween(-3, -1)

previous_values = df.withColumn("previous_3_averages", avg("amount").over(window_spec)) \
                    .withColumn("previous_3_count", count("*").over(window_spec))

final_df = previous_values.withColumn(
    "is_suspicious",
    F.when(
        (col("previous_3_count") == 3) & (col("amount") > 3 * col("previous_3_averages")),
        True
    ).otherwise(False)
).select("customer_id", "transaction_id", "transaction_date", "amount", "previous_3_averages",  "is_suspicious")

display(final_df)

# COMMAND ----------

final_df.show()