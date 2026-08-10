# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Curated
# MAGIC Final star schema for BI: `weather_dim_station` + `weather_fact_weather_observations`.
# MAGIC This is what Power BI connects to via the SQL warehouse.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog name")
dbutils.widgets.text("schema", "default", "Schema name")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

dim_station = spark.table(f"{catalog}.{schema}.weather_cleansed_stations").select(
    "station_id", "name", "latitude", "longitude", "elevation"
)

(
    dim_station.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.weather_dim_station")
)

print(f"{catalog}.{schema}.weather_dim_station: {dim_station.count():,} rows")

# COMMAND ----------

fact_weather_observations = spark.table(f"{catalog}.{schema}.weather_cleansed_observations").select(
    "station_id", "date", "tmax", "tmin", "tavg", "prcp", "snow", "snwd"
)

(
    fact_weather_observations.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.weather_fact_weather_observations")
)

print(f"{catalog}.{schema}.weather_fact_weather_observations: {fact_weather_observations.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Informational key constraints
# MAGIC Not enforced (Delta/Unity Catalog constraints of this kind are informational only, used by
# MAGIC the query optimizer and by BI tools to infer relationships) — declared here to make the
# MAGIC star schema's grain explicit rather than something a reader has to infer from column names.

# COMMAND ----------

try:
    spark.sql(f"""
        ALTER TABLE {catalog}.{schema}.weather_dim_station
        ADD CONSTRAINT weather_dim_station_pk PRIMARY KEY (station_id)
    """)
    spark.sql(f"""
        ALTER TABLE {catalog}.{schema}.weather_fact_weather_observations
        ADD CONSTRAINT weather_fact_weather_observations_fk
        FOREIGN KEY (station_id) REFERENCES {catalog}.{schema}.weather_dim_station
    """)
    print("Key constraints added.")
except Exception as e:
    print(f"Skipping key constraints (not critical to the pipeline): {e}")
