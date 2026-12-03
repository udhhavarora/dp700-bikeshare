# DP-700 Project Tracker: Bike-Share & Weather Platform

Goal: finish the build and sit DP-700 before 31 Dec 2026.
Trial note: the Fabric trial lasts 60 days. Check the end date in Admin portal > Capacity settings > Trial before you start.

## Setup (do first, ~1 hour)
- [x] Start the Fabric trial (Account manager > Start trial). Note the expiry date: ~16 Jan 2027 (UI showed 49 days left on 28 Nov 2026; confirm exact date)
- [x] Create a GitHub repo `dp700-bikeshare` (for notebooks, SQL, pipeline JSON backups)
- [x] Create workspace `ws-dp700-dev` on the trial capacity (named `DP700` in practice)
- [x] Download Citi Bike sample CSVs (one or two months to start) (Feb 2025, 3 CSVs in ~/citibike-data/extracted)
- [x] Test Open-Meteo API call from a notebook (no key needed) (user confirmed)

## Week 1: Bronze and Silver (Lakehouse, Copy, notebooks, Delta)
- [x] Create Lakehouse `lh_bronze`, upload CSVs to Files (3 CSVs in Files/citibike/2025-02)
- [x] Copy activity in a pipeline: Files to Delta table (pl_bronze_ingest -> bronze_trips, 13 columns, 2,031,257 rows)
- [x] Notebook: pull weather JSON from Open-Meteo, write Delta table `bronze_weather` (672 rows, lh_bronze)
- [x] Create Lakehouse `lh_silver`; clean trips (dedupe, types, nulls) (silver_trips, 15 cols, 2,031,257 rows, none dropped)
- [x] Delta MERGE for upserts (silver_trips v1: 1000 updated, 0 inserted, per DESCRIBE HISTORY)
- [x] Station dimension as SCD Type 2 (valid_from, valid_to, is_current) (dim_station_scd2; station 7146.04 expired and re-inserted, shown in notebook output)
- [x] Run OPTIMIZE and VACUUM; note the retention setting (silver_trips: OPTIMIZE v2, 9 files -> 1; VACUUM ran with default 7-day / 168h retention)
- [x] Add a OneLake shortcut (e.g., from `lh_silver` to `lh_bronze`) (bronze_weather shortcut, passthrough identity, 672 rows)
- [x] Checkpoint: pipeline runs end to end without manual steps (pl_bronze_ingest: Copy + nb_bronze_to_silver, succeeded 29 Nov 2026 00:54)

## Week 2: Gold Warehouse (T-SQL, star schema, security)
- [x] Create Warehouse `wh_gold` (named `WH01` in practice)
- [x] Load dimStation, dimDate, dimWeather, factTrips (COPY INTO or cross-DB INSERT...SELECT) (WH01: 2240 stations, 28 days, 672 hours, 2,031,257 trips; user-reported counts)
- [x] Stored procedure for daily load; view for the reporting layer
- [ ] Security: create test users and workspace roles (Viewer, Contributor)
- [x] OLS: GRANT/DENY on a raw table for an "Analyst" role
- [x] CLS: column-level GRANT hiding one column
- [x] RLS: CREATE SECURITY POLICY with an inline predicate function (by borough)
- [x] Dynamic data masking on one column
- [ ] Checkpoint: test each role and confirm what it can and can't see

## Week 3: Real-time (Eventstream, Eventhouse, KQL, Activator)
- [x] Create Eventhouse `eh_rt` with a KQL database
- [x] Eventstream: sample data source to KQL database destination
- [x] Second Eventstream destination: Lakehouse (`lh_bronze`)
- [x] KQL: update policy from raw table to clean table
- [x] KQL: materialized view, station counts per 5 minutes
- [x] KQL: anomaly query (stations running empty)
- [x] Activator alert on the anomaly
- [ ] Checkpoint: alert fires on test data

## Week 4: Orchestration, monitoring, CI/CD, review
- [x] Data pipeline `pl_daily_master`: Copy, Notebook, Stored Procedure, Dataflow Gen2
- [x] Add If Condition, ForEach over month folders, retry settings, failure notification
- [x] Set a daily schedule
- [x] Monitor hub: find a failed activity and fix it
- [x] Capacity Metrics app: find the heaviest item (eh_rt Eventhouse, ~81% of CU; streaming left running)
- [x] Workspace monitoring on the Eventhouse
- [x] Git integration on workspace `DP700` (branch fabric-sync, folder fabric/; do not merge to main unscrubbed)
- [x] Deployment pipeline: dev > test > prod; fix one broken parameter
- [x] Full end-to-end run from a clean state
- [x] Semantic model on WH01 (factTrips plus dimensions): relationships, one simple report; note Direct Lake, default model, and where RLS lives
- [ ] Practice exam; log weak topics below

## Weak topics log
| Date | Topic | Gap | Fixed? |
|---|---|---|---|
| 2026-11-29 | Spark capacity (HTTP 430 TooManyRequestsForCapacity) | Two notebook activities or open sessions exhausted trial Spark capacity; fix: one notebook per pipeline step, stop idle sessions, or share a session tag | Yes |
| 2026-11-29 | Copy activity wildcard path | `*.csv` typed as a literal file name (`^*.csv`, PathNotFound); needs folder path or Wildcard file path option | Yes |
| 2026-11-29 | Lakehouse table paths in Spark | Cross-lakehouse names fail from a non-schema default lakehouse (REQUIRES_SINGLE_PART_NAMESPACE); use abfss path and `Tables/dbo/<table>` for schema-enabled lakehouses | Yes |
| 2026-12-01 | Fabric Warehouse principals | `CREATE USER ... FROM EXTERNAL PROVIDER` is not supported (Msg 22424); users come from Fabric Manage permissions or workspace roles. Guest Gmail could not sign in to the tenant, so impersonation tests were skipped | No |
| 2026-12-01 | RLS and workspace admins | Security policy was enabled on dimStation but a workspace Admin still saw all zones; need to confirm bypass rules for Admin/Member/Contributor vs Viewer | No |
| 2026-12-01 | Eventstream destination to KQL | Deleting the Transform operator left `kql_raw` with no data stream ("not configured or already deleted"); no table was created. Fix: delete and re-add the Eventhouse destination (direct ingestion), then create the table in its setup step | Yes |
| 2026-12-01 | KQL update policy schema match | Query output schema must match the target table exactly: `int + int` returned `long` (BadRequest, schema mismatch) so cast with `toint()`; `real(col)` is a literal, not a cast (use `toreal()`) | Yes |
| 2026-12-01 | Activator email action | Test action failed with `EmptyEmailPropertyForUser`: the email action needs a Mail value on the Entra user profile. Skipped; alert checkpoint left open | No |
| 2026-12-03 | Monitor hub failed activity | Deliberate bad path in `gm_month_folders` failed with `PathNotFound` (path does not exist); read via Output of the failed activity. Also `notify_failure` only fires on `df_weather_enrich` failure, not earlier steps | Yes |
| 2026-12-03 | Deployment pipeline | Deploy needed existing empty workspaces for Test/Prod (dropdown lists only existing ones); Monitoring items not deployable; notebook default-lakehouse rule is From (dev lh_silver) to To (test lh_silver) | Yes |
| 2026-12-03 | Direct Lake and RLS | Knew rows are hidden but not that Direct Lake on the SQL endpoint falls back to DirectQuery for tables with RLS (warning icon seen in model) | No |
| 2026-12-03 | Default vs custom semantic model | Could not explain the default model (auto-generated, little control) versus a custom model (chosen tables, relationships, measures, roles) | No |
| 2026-12-03 | Where to define RLS | Could not say warehouse RLS applies everywhere but causes DirectQuery fallback, while model RLS keeps Direct Lake but is bypassed by SQL access and workspace Contributor+ | No |

## Backup before trial ends
- [x] Export or commit all notebooks, SQL scripts, KQL queries, and pipeline definitions to GitHub (backup/ folder, scrubbed; act_bikes skipped)
