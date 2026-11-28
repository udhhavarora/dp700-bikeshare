# Fabric notebook nb_bronze_to_silver (default lakehouse: lh_silver). Verified: 672 weather rows, 2,031,257 silver rows.
# <WORKSPACE_ID> and <LH_BRONZE_ID> are placeholders for the real GUIDs (not stored in the repo).
import requests, pandas as pd
from pyspark.sql import functions as F
bronze = "abfss://<WORKSPACE_ID>@onelake.dfs.fabric.microsoft.com/<LH_BRONZE_ID>/"
p = {"latitude": 40.71, "longitude": -74.01, "start_date": "2025-02-01", "end_date": "2025-02-28", "hourly": "temperature_2m,precipitation", "timezone": "America/New_York"}
r = requests.get("https://archive-api.open-meteo.com/v1/archive", params=p); r.raise_for_status()
w = spark.createDataFrame(pd.DataFrame(r.json()["hourly"])).withColumn("ingested_at", F.current_timestamp()).withColumn("source", F.lit("open-meteo-archive"))
w.write.format("delta").mode("overwrite").save(bronze + "Tables/dbo/bronze_weather")
print("weather rows:", w.count())

raw = spark.read.format("delta").load(bronze + "Tables/dbo/bronze_trips")
clean = (raw.withColumn("started_at", F.to_timestamp("started_at")).withColumn("ended_at", F.to_timestamp("ended_at"))
    .withColumn("start_lat", F.col("start_lat").cast("double")).withColumn("start_lng", F.col("start_lng").cast("double"))
    .withColumn("end_lat", F.col("end_lat").cast("double")).withColumn("end_lng", F.col("end_lng").cast("double"))
    .dropna(subset=["ride_id", "started_at", "ended_at"]).filter(F.col("ended_at") >= F.col("started_at"))
    .dropDuplicates(["ride_id"])
    .withColumn("trip_minutes", (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60)
    .withColumn("trip_date", F.to_date("started_at")))
clean.write.format("delta").mode("overwrite").saveAsTable("silver_trips")
print("silver rows:", spark.table("silver_trips").count())
