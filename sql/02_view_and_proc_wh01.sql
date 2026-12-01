-- NOT RUN YET. Next step: run in WH01, then EXEC the proc and check counts (expect 2031257).
CREATE VIEW dbo.vw_trips_report AS
SELECT d.full_date, d.day_name, d.is_weekend, s.station_name AS start_station, s.zone AS start_zone,
       f.member_casual, f.rideable_type, w.temp_c, w.precip_mm, f.trip_minutes
FROM dbo.factTrips f
JOIN dbo.dimDate d ON d.date_key = f.date_key
LEFT JOIN dbo.dimStation s ON s.station_key = f.start_station_key
LEFT JOIN dbo.dimWeather w ON w.weather_key = f.weather_key;
GO
CREATE PROCEDURE dbo.usp_load_factTrips AS
BEGIN
    TRUNCATE TABLE dbo.factTrips;
    INSERT INTO dbo.factTrips
    SELECT CAST(t.ride_id AS VARCHAR(32)), CAST(t.rideable_type AS VARCHAR(20)), CAST(t.member_casual AS VARCHAR(10)),
           YEAR(t.started_at)*10000 + MONTH(t.started_at)*100 + DAY(t.started_at),
           YEAR(t.started_at)*1000000 + MONTH(t.started_at)*10000 + DAY(t.started_at)*100 + DATEPART(HOUR, t.started_at),
           s.station_key, e.station_key, t.started_at, t.ended_at, t.trip_minutes
    FROM lh_silver.dbo.silver_trips t
    LEFT JOIN dbo.dimStation s ON s.station_id = t.start_station_id
    LEFT JOIN dbo.dimStation e ON e.station_id = t.end_station_id;
END;
