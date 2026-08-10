# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Cleansed
# MAGIC Filters to the 6 core elements, drops quality-failed readings, pivots long → wide
# MAGIC (one row per station/day), applies correct scaling, and types the station metadata.
# MAGIC
# MAGIC **Important:** `Q_FLAG` must be filtered *before* the pivot, not after. The flags apply
# MAGIC per element, not per station/day — a single day can have a clean TMAX and a rejected PRCP.
# MAGIC Filtering post-pivot would silently drop the whole day's TMAX just because PRCP failed.

# COMMAND ----------

from pyspark.sql.functions import col, first, to_date

dbutils.widgets.text("catalog", "workspace", "Catalog name")
dbutils.widgets.text("schema", "default", "Schema name")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

CORE_ELEMENTS = ["TMAX", "TMIN", "TAVG", "PRCP", "SNOW", "SNWD"]
TENTHS_ELEMENTS = {"TMAX", "TMIN", "TAVG", "PRCP"}  # divide by 10; SNOW/SNWD are already mm

# COMMAND ----------

# MAGIC %md
# MAGIC ## Weather observations

# COMMAND ----------

raw_observations = spark.table(f"{catalog}.{schema}.weather_raw_observations")

quality_passed = (
    raw_observations
    .filter(col("ELEMENT").isin(CORE_ELEMENTS))
    .filter((col("Q_FLAG").isNull()) | (col("Q_FLAG") == ""))
)

pivoted = (
    quality_passed
    .groupBy("ID", "DATE")
    .pivot("ELEMENT", CORE_ELEMENTS)
    .agg(first("DATA_VALUE"))
)

scaled = pivoted
for element in TENTHS_ELEMENTS:
    scaled = scaled.withColumn(element, col(element) / 10.0)

cleansed_observations = (
    scaled
    .withColumn("date", to_date(col("DATE"), "yyyyMMdd"))
    .select(
        col("ID").alias("station_id"),
        "date",
        col("TMAX").alias("tmax"),
        col("TMIN").alias("tmin"),
        col("TAVG").alias("tavg"),
        col("PRCP").alias("prcp"),
        col("SNOW").alias("snow"),
        col("SNWD").alias("snwd"),
    )
)

(
    cleansed_observations.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.weather_cleansed_observations")
)

print(f"{catalog}.{schema}.weather_cleansed_observations: {cleansed_observations.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stations
# MAGIC Scoped to stations that actually appear in the observations data, rather than a hardcoded
# MAGIC `ID LIKE 'UK%'` filter — that way this notebook doesn't need to change when the pipeline
# MAGIC is later pointed at more countries.

# COMMAND ----------

raw_stations = spark.table(f"{catalog}.{schema}.weather_raw_stations")
observed_station_ids = cleansed_observations.select("station_id").distinct()

cleansed_stations = (
    raw_stations
    .join(observed_station_ids, raw_stations.ID == observed_station_ids.station_id, "inner")
    .select(
        col("ID").alias("station_id"),
        col("NAME").alias("name"),
        col("LATITUDE").cast("double").alias("latitude"),
        col("LONGITUDE").cast("double").alias("longitude"),
        col("ELEVATION").cast("double").alias("elevation"),
    )
)

(
    cleansed_stations.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.weather_cleansed_stations")
)

print(f"{catalog}.{schema}.weather_cleansed_stations: {cleansed_stations.count():,} rows")
