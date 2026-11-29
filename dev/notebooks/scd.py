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

df =read_file("/Volumes/workspace/schemaa/volumea/customer_changes.csv")

# COMMAND ----------

df.show()

# COMMAND ----------

df.createOrReplaceTempView("scd")


# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC with deduplicate as (
# MAGIC     select distinct
# MAGIC             customer_id,
# MAGIC             customer_name,
# MAGIC             city,
# MAGIC             segment,
# MAGIC             effective_date
# MAGIC             from scd
# MAGIC ),
# MAGIC   previous_records as(
# MAGIC             select *,
# MAGIC              lag(city) over(partition by customer_id order by effective_date) as previous_city,
# MAGIC              lag(segment) over(partition by customer_id order by effective_date) as previous_segment
# MAGIC              from 
# MAGIC              deduplicate
# MAGIC   ),
# MAGIC   streaks as (
# MAGIC     select *,
# MAGIC     case
# MAGIC         when
# MAGIC             previous_city is null and previous_segment is null 
# MAGIC             then 1
# MAGIC             when not (city <=> previous_city) 
# MAGIC             or not (segment<=> previous_segment)
# MAGIC             then 1
# MAGIC             else 0
# MAGIC             end as flag
# MAGIC             from previous_records
# MAGIC   ),
# MAGIC   changed_record as (
# MAGIC     select
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     city,
# MAGIC     segment,
# MAGIC     effective_date
# MAGIC     from streaks
# MAGIC     where flag =1
# MAGIC   ),
# MAGIC   validity as(
# MAGIC     select *,
# MAGIC         effective_date as valid_from,
# MAGIC         lead(effective_date) over(partition by customer_id order by effective_date) as valid_to
# MAGIC         from changed_record
# MAGIC   )
# MAGIC   select    
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     city,
# MAGIC     segment,
# MAGIC     valid_from,
# MAGIC     valid_to,
# MAGIC     case when valid_to is null then TRUE 
# MAGIC     else false end as is_current
# MAGIC     from validity
# MAGIC     order by customer_id, valid_from
# MAGIC