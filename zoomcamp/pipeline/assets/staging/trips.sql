/* @bruin

name: staging.trips
type: duckdb.sql
depends:
  - ingestion.trips
  - ingestion.payment_lookup
materialization:
  type: table
  strategy: time_interval
  incremental_key: pickup_datetime
  time_granularity: timestamp
columns:
  - name: trip_id
    type: INTEGER
    description: Unique identifier for each trip
    primary_key: true
    nullable: false
    checks:
      - name: not_null
  - name: passenger_count
    type: INTEGER
    description: Number of passengers in the trip
    checks:
      - name: non_negative
custom_checks:
  - name: unique_trip_id
    description: Ensure that trip_id is unique in the staging table
    query: |
      SELECT COUNT(*) FROM (
        SELECT trip_id
        FROM staging.trips
        GROUP BY trip_id
        HAVING COUNT(*) > 1
      )
    value: 0
@bruin */


-- TODO: Write the staging SELECT query.
--
-- Purpose of staging:
-- - Clean and normalize schema from ingestion
-- - Deduplicate records (important if ingestion uses append strategy)
-- - Enrich with lookup tables (JOINs)
-- - Filter invalid rows (null PKs, negative values, etc.)
--
-- Why filter by {{ start_datetime }} / {{ end_datetime }}?
-- When using `time_interval` strategy, Bruin:
--   1. DELETES rows where `incremental_key` falls within the run's time window
--   2. INSERTS the result of your query
-- Therefore, your query MUST filter to the same time window so only that subset is inserted.
-- If you don't filter, you'll insert ALL data but only delete the window's data = duplicates.

SELECT *
FROM ingestion.trips
WHERE pickup_datetime >= '{{ start_datetime }}'
  AND pickup_datetime < '{{ end_datetime }}'
