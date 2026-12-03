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
# META         },
# META         {
# META           "id": "<GUID>"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

base = "abfss://<GUID>@onelake.dfs.fabric.microsoft.com/<GUID>/"
raw = spark.read.format("delta").load(base + "Tables/dbo/bronze_trips")
print(raw.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

clean = (
    raw
    .withColumn("started_at", F.to_timestamp("started_at"))
    .withColumn("ended_at", F.to_timestamp("ended_at"))
    .withColumn("start_lat", F.col("start_lat").cast("double"))
    .withColumn("start_lng", F.col("start_lng").cast("double"))
    .withColumn("end_lat", F.col("end_lat").cast("double"))
    .withColumn("end_lng", F.col("end_lng").cast("double"))
    .dropna(subset=["ride_id", "started_at", "ended_at"])
    .filter(F.col("ended_at") >= F.col("started_at"))
    .dropDuplicates(["ride_id"])
    .withColumn("trip_minutes",
        (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60)
    .withColumn("trip_date", F.to_date("started_at"))
)
print(clean.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

clean.write.format("delta").mode("overwrite").saveAsTable("silver_trips")
spark.sql("SELECT COUNT(*) AS n FROM silver_trips").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(raw.count(), raw.select("ride_id").distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable

target = DeltaTable.forName(spark, "silver_trips")
updates = clean.limit(1000)   # stand-in for a new batch

(target.alias("t")
    .merge(updates.alias("s"), "t.ride_id = s.ride_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

spark.sql("SELECT COUNT(*) AS n FROM silver_trips").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("DESCRIBE HISTORY silver_trips").select("version","operation","operationMetrics").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

stations = (
    clean.select(F.col("start_station_id").alias("station_id"),
                 F.col("start_station_name").alias("station_name"),
                 F.col("start_lat").alias("lat"),
                 F.col("start_lng").alias("lng"))
    .dropna(subset=["station_id"])
    .groupBy("station_id")
    .agg(F.first("station_name").alias("station_name"),
         F.avg("lat").alias("lat"), F.avg("lng").alias("lng"))
    .withColumn("valid_from", F.lit("2025-02-01").cast("date"))
    .withColumn("valid_to", F.lit(None).cast("date"))
    .withColumn("is_current", F.lit(True))
)
stations.write.format("delta").mode("overwrite").saveAsTable("dim_station_scd2")
print(stations.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable

dim = DeltaTable.forName(spark, "dim_station_scd2")
sid = stations.select("station_id").first()[0]   # pick one station to change

changes = stations.filter(F.col("station_id") == sid).withColumn("station_name", F.lit("RENAMED STATION"))

# 1) expire the current row
(dim.alias("t").merge(changes.alias("s"), "t.station_id = s.station_id AND t.is_current = true AND t.station_name <> s.station_name")
    .whenMatchedUpdate(set={"valid_to": F.lit("2025-03-01").cast("date"), "is_current": F.lit(False)})
    .execute())

# 2) insert the new current row
new_row = changes.withColumn("valid_from", F.lit("2025-03-01").cast("date"))
new_row.write.format("delta").mode("append").saveAsTable("dim_station_scd2")

spark.sql(f"SELECT * FROM dim_station_scd2 WHERE station_id = '{sid}' ORDER BY valid_from").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 1) Compact small files (also applies deletion vectors from the MERGE)
spark.sql("OPTIMIZE silver_trips")

# 2) See the file layout and history
spark.sql("DESCRIBE DETAIL silver_trips").select("numFiles","sizeInBytes").show()
spark.sql("DESCRIBE HISTORY silver_trips").select("version","operation").show()

# 3) Dry run first: lists files VACUUM would delete, deletes nothing
spark.sql("VACUUM silver_trips DRY RUN").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("VACUUM silver_trips")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT COUNT(*) AS n FROM bronze_weather").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
