-- Run in WH01 (lh_silver SQL endpoint added to the explorer). All four loads verified:
-- 2240 stations, 28 days, 672 weather hours, 2,031,257 trips.

CREATE TABLE dbo.dimStation (
    station_key INT NOT NULL, station_id VARCHAR(20) NOT NULL, station_name VARCHAR(200) NULL,
    lat FLOAT NULL, lng FLOAT NULL, zone VARCHAR(20) NULL);

INSERT INTO dbo.dimStation
SELECT ROW_NUMBER() OVER (ORDER BY s.station_id), s.station_id, s.station_name, s.lat, s.lng,
       CASE WHEN s.lng < -74.02 THEN 'NewJersey' WHEN s.lat >= 40.80 THEN 'Uptown'
            WHEN s.lat >= 40.74 THEN 'Midtown' ELSE 'Downtown' END
FROM (SELECT start_station_id AS station_id, MAX(start_station_name) AS station_name,
             AVG(start_lat) AS lat, AVG(start_lng) AS lng
      FROM lh_silver.dbo.silver_trips WHERE start_station_id IS NOT NULL
      GROUP BY start_station_id) s;

CREATE TABLE dbo.dimDate (
    date_key INT NOT NULL, full_date DATE NOT NULL, year_num INT NOT NULL, month_num INT NOT NULL,
    day_num INT NOT NULL, day_name VARCHAR(10) NOT NULL, is_weekend BIT NOT NULL);

INSERT INTO dbo.dimDate
SELECT DISTINCT YEAR(trip_date)*10000 + MONTH(trip_date)*100 + DAY(trip_date), trip_date,
       YEAR(trip_date), MONTH(trip_date), DAY(trip_date), DATENAME(WEEKDAY, trip_date),
       CASE WHEN DATENAME(WEEKDAY, trip_date) IN ('Saturday','Sunday') THEN 1 ELSE 0 END
FROM lh_silver.dbo.silver_trips;

CREATE TABLE dbo.dimWeather (
    weather_key INT NOT NULL, hour_ts DATETIME2(0) NOT NULL, temp_c FLOAT NULL, precip_mm FLOAT NULL);

INSERT INTO dbo.dimWeather
SELECT YEAR(t.ts)*1000000 + MONTH(t.ts)*10000 + DAY(t.ts)*100 + DATEPART(HOUR, t.ts),
       t.ts, t.temperature_2m, t.precipitation
FROM (SELECT CAST(REPLACE([time], 'T', ' ') AS DATETIME2(0)) AS ts, temperature_2m, precipitation
      FROM lh_silver.dbo.bronze_weather) t;   -- bronze_weather is a OneLake shortcut

CREATE TABLE dbo.factTrips AS
SELECT CAST(t.ride_id AS VARCHAR(32)) AS ride_id, CAST(t.rideable_type AS VARCHAR(20)) AS rideable_type,
       CAST(t.member_casual AS VARCHAR(10)) AS member_casual,
       YEAR(t.started_at)*10000 + MONTH(t.started_at)*100 + DAY(t.started_at) AS date_key,
       YEAR(t.started_at)*1000000 + MONTH(t.started_at)*10000 + DAY(t.started_at)*100
         + DATEPART(HOUR, t.started_at) AS weather_key,
       s.station_key AS start_station_key, e.station_key AS end_station_key,
       t.started_at, t.ended_at, t.trip_minutes
FROM lh_silver.dbo.silver_trips t
LEFT JOIN dbo.dimStation s ON s.station_id = t.start_station_id
LEFT JOIN dbo.dimStation e ON e.station_id = t.end_station_id;
