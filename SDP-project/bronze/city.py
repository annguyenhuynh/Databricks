from pyspark import pipelines as dp
from pyspark.sql.functions import *

SOURCE_PATH = "s3://databricks-spd-data/city"

@dp.materialized_view (
    name="transportation.bronze.city",
    comment="Raw city data processing",
    table_properties= {
        "quality": "bronze",
        "layer": "bronze",
        "soure_format": "csv",
        "delta.enableChangeDataFeed":"true",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true"
    }

)
def city_bronze():
    df = spark.read.format("csv")\
      .option("header","true") \
      .option("inferSchema","true") \
      .option("mode", "PERMISSIVE") \
      .option("mergeSchema","true") \
      .option("columnNameOfCorruptedRecord", "_corrupted_record") \
      .load(SOURCE_PATH)

    df = df.withColumn("file_name", col("_metadata.file_path"))\
      .withColumn("ingest_datetime", current_timestamp())

    return df 