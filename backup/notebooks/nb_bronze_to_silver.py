# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "<GUID>",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "<GUID>",
# META       "known_lakehouses": [
# META         {
# META           "id": "<GUID>"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import requests, pandas as pd
from pyspark.sql import functions as F
bronze = "abfss://<GUID>@onelake.dfs.fabric.microsoft.com/<GUID>/"
p = {"latitude": 40.71, "longitude": -74.01, "start_date": "2025-02-01", "end_date": "2025-02-28", "hourly": "temperature_2m,precipitation", "timezone": "America/New_York"}
r = requests.get("https://archive-api.open-meteo.com/v1/archive", params=p); r.raise_for_status()
w = spark.createDataFrame(pd.DataFrame(r.json()["hourly"])).withColumn("ingested_at", F.current_timestamp()).withColumn("source", F.lit("open-meteo-archive"))
w.write.format("delta").mode("overwrite").save(bronze + "Tables/dbo/bronze_weather")
print("weather rows:", w.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

raw = spark.read.format("delta").load(bronze + "Tables/dbo/bronze_trips")
clean = raw.withColumn("started_at", F.to_timestamp("started_at")).withColumn("ended_at", F.to_timestamp("ended_at")).withColumn("start_lat", F.col("start_lat").cast("double")).withColumn("start_lng", F.col("start_lng").cast("double")).withColumn("end_lat", F.col("end_lat").cast("double")).withColumn("end_lng", F.col("end_lng").cast("double")).dropna(subset=["ride_id", "started_at", "ended_at"]).filter(F.col("ended_at") >= F.col("started_at")).dropDuplicates(["ride_id"]).withColumn("trip_minutes", (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60).withColumn("trip_date", F.to_date("started_at"))
clean.write.format("delta").mode("overwrite").saveAsTable("silver_trips")
print("silver rows:", spark.table("silver_trips").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
