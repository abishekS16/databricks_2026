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

df = read_file("/Volumes/workspace/schemaa/volumea/customer_purchases.csv")
display(df)