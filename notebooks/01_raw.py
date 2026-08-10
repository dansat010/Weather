# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Raw
# MAGIC Lands the source files into Delta tables with no filtering and no value transformation —
# MAGIC just what NOAA published, plus provenance columns (`_source_file`, `_ingested_at`).
# MAGIC
# MAGIC This first version does a full **overwrite** of both tables from the files currently sitting
# MAGIC in the volume, since we're building from a fixed set of already-downloaded files. When this
# MAGIC is extended to append newly-arriving files, `_source_file` is what lets a later version tell
# MAGIC "already ingested" apart from "new" without changing the rest of the pipeline.

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, input_file_name, trim
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

dbutils.widgets.text("catalog", "workspace", "Catalog name")
dbutils.widgets.text("schema", "default", "Schema name")
dbutils.widgets.text("raw_volume_path", "/Volumes/workspace/default/dg/Weather/Raw", "Raw volume path")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
raw_volume_path = dbutils.widgets.get("raw_volume_path")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Weather observations (`by_station` CSVs)
# MAGIC Long/EAV format: one row per station/date/element. Schema is applied explicitly rather
# MAGIC than inferred, since inference would need a full pass over ~325MB of CSVs to guess types
# MAGIC that are already documented in `readme-by_station.txt`.

# COMMAND ----------

observations_schema = StructType([
    StructField("ID", StringType(), False),
    StructField("DATE", StringType(), False),
    StructField("ELEMENT", StringType(), False),
    StructField("DATA_VALUE", IntegerType(), True),
    StructField("M_FLAG", StringType(), True),
    StructField("Q_FLAG", StringType(), True),
    StructField("S_FLAG", StringType(), True),
    StructField("OBS_TIME", StringType(), True),
])

raw_observations = (
    spark.read.csv(
        f"{raw_volume_path}/csv/by_station/*.csv",
        header=True,
        schema=observations_schema,
    )
    .withColumn("_source_file", input_file_name())
    .withColumn("_ingested_at", current_timestamp())
)

(
    raw_observations.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.weather_raw_observations")
)

print(f"{catalog}.{schema}.weather_raw_observations: {raw_observations.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stations metadata (`ghcnd-stations.txt`)
# MAGIC Fixed-width text, one row per station worldwide (not just the UK) — kept unfiltered here
# MAGIC since narrowing to "stations we actually have observations for" is itself a transformation,
# MAGIC which belongs in the cleansed layer, not raw. Column positions per `readme.txt` Section III.

# COMMAND ----------

stations_raw_text = spark.read.text(f"{raw_volume_path}/ghcnd-stations*.txt")

raw_stations = stations_raw_text.select(
    trim(col("value").substr(1, 11)).alias("ID"),
    trim(col("value").substr(13, 8)).alias("LATITUDE"),
    trim(col("value").substr(22, 9)).alias("LONGITUDE"),
    trim(col("value").substr(32, 6)).alias("ELEVATION"),
    trim(col("value").substr(39, 2)).alias("STATE"),
    trim(col("value").substr(42, 30)).alias("NAME"),
    trim(col("value").substr(73, 3)).alias("GSN_FLAG"),
    trim(col("value").substr(77, 3)).alias("HCN_CRN_FLAG"),
    trim(col("value").substr(81, 5)).alias("WMO_ID"),
).withColumn("_source_file", input_file_name()) \
 .withColumn("_ingested_at", current_timestamp())

(
    raw_stations.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.weather_raw_stations")
)

print(f"{catalog}.{schema}.weather_raw_stations: {raw_stations.count():,} rows")
