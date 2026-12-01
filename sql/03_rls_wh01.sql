-- RLS on dimStation by zone (run each statement as its own execution)
CREATE SCHEMA sec;

CREATE TABLE dbo.sec_user_zone (user_name VARCHAR(256), zone VARCHAR(50));
INSERT INTO dbo.sec_user_zone SELECT USER_NAME(), 'Midtown';

CREATE FUNCTION sec.fn_zone_filter(@zone AS VARCHAR(50))
RETURNS TABLE WITH SCHEMABINDING AS
RETURN SELECT 1 AS ok
       FROM dbo.sec_user_zone m
       WHERE m.user_name = USER_NAME() AND (m.zone = @zone OR m.zone = 'ALL');

CREATE SECURITY POLICY sec.zone_policy
ADD FILTER PREDICATE sec.fn_zone_filter(zone) ON dbo.dimStation
WITH (STATE = ON);

-- Verified: policy exists and is enabled; workspace Admin still sees all 4 zones (2,240 stations).

-- Dynamic data masking (verified via sys.masked_columns)
ALTER TABLE dbo.dimStation
ALTER COLUMN station_name ADD MASKED WITH (FUNCTION = 'partial(2, "XXXX", 0)');

-- CLS (verified via sys.database_permissions: 4 column grants for analyst)
CREATE ROLE analyst;
GRANT SELECT ON dbo.dimStation (station_key, station_id, station_name, zone) TO analyst;

-- OLS (verified via sys.database_permissions)
GRANT SELECT ON dbo.vw_trips_report TO analyst;
DENY SELECT ON dbo.factTrips TO analyst;
