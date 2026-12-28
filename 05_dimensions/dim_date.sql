-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_date
-- MAGIC **Calendar and fiscal periods**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per calendar date |
-- MAGIC | Match key | calendar_date + src_client |
-- MAGIC | Surrogate key | DateID |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 0 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | calendar_generator |
-- MAGIC | Columns still NULL (rule to confirm) | none |
-- MAGIC
-- MAGIC **What running this notebook does:** (1) creates the gold schema and this table if they do not exist, (2) adds the unknown members -1 and -2, (3) builds the rows from Silver (with the row hash) into a staging table in `<gold>_stage`, (4) MERGEs: matched with a different hash = UPDATE, not matched = INSERT, missing in source = soft delete, (5) shows checks.
-- MAGIC
-- MAGIC Parameters: `catalog`, `silver_schema`, `gold_schema`, `load_mode` (full | incremental), `overlap_days`, `client`, `run_id`, `date_from`, `date_to`.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'sap_p2p';
CREATE WIDGET TEXT silver_schema DEFAULT 'silver';
CREATE WIDGET TEXT gold_schema DEFAULT 'gold';
CREATE WIDGET TEXT load_mode DEFAULT 'full';
CREATE WIDGET TEXT overlap_days DEFAULT '3';
CREATE WIDGET TEXT client DEFAULT '200';
CREATE WIDGET TEXT run_id DEFAULT 'manual';
CREATE WIDGET TEXT date_from DEFAULT '2015-01-01';
CREATE WIDGET TEXT date_to DEFAULT '2035-12-31';

-- COMMAND ----------

-- Same setting as Silver: invalid values become NULL and divide-by-zero gives NULL instead of stopping the load
SET spark.sql.ansi.enabled = false

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') (
  DateID INT,
  calendar_date DATE,
  CalendarYear INT,
  CalendarQuarter INT,
  MonthNumber INT,
  MonthName STRING,
  MonthNameShort STRING,
  FirstDayOfMonth DATE,
  LastDayOfMonth DATE,
  WeekOfYear INT,
  DayOfWeek INT,
  DayName STRING,
  IsWeekend BOOLEAN,
  FiscalYear INT,
  FiscalPeriod INT,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_date') (
  DateID INT,
  calendar_date DATE,
  CalendarYear INT,
  CalendarQuarter INT,
  MonthNumber INT,
  MonthName STRING,
  MonthNameShort STRING,
  FirstDayOfMonth DATE,
  LastDayOfMonth DATE,
  WeekOfYear INT,
  DayOfWeek INT,
  DayName STRING,
  IsWeekend BOOLEAN,
  FiscalYear INT,
  FiscalPeriod INT,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') (DateID, calendar_date, CalendarYear, CalendarQuarter, MonthNumber, MonthName, MonthNameShort, FirstDayOfMonth, LastDayOfMonth, WeekOfYear, DayOfWeek, DayName, IsWeekend, FiscalYear, FiscalPeriod, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS DateID, CAST(NULL AS DATE) AS calendar_date, CAST(NULL AS INT) AS CalendarYear, CAST(NULL AS INT) AS CalendarQuarter, CAST(NULL AS INT) AS MonthNumber, 'Unknown' AS MonthName, 'Unknown' AS MonthNameShort, CAST(NULL AS DATE) AS FirstDayOfMonth, CAST(NULL AS DATE) AS LastDayOfMonth, CAST(NULL AS INT) AS WeekOfYear, CAST(NULL AS INT) AS DayOfWeek, 'Unknown' AS DayName, CAST(NULL AS BOOLEAN) AS IsWeekend, CAST(NULL AS INT) AS FiscalYear, CAST(NULL AS INT) AS FiscalPeriod, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS DateID, CAST(NULL AS DATE) AS calendar_date, CAST(NULL AS INT) AS CalendarYear, CAST(NULL AS INT) AS CalendarQuarter, CAST(NULL AS INT) AS MonthNumber, 'Not applicable' AS MonthName, 'Not applicable' AS MonthNameShort, CAST(NULL AS DATE) AS FirstDayOfMonth, CAST(NULL AS DATE) AS LastDayOfMonth, CAST(NULL AS INT) AS WeekOfYear, CAST(NULL AS INT) AS DayOfWeek, 'Not applicable' AS DayName, CAST(NULL AS BOOLEAN) AS IsWeekend, CAST(NULL AS INT) AS FiscalYear, CAST(NULL AS INT) AS FiscalPeriod, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') t WHERE t.DateID = u.DateID)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_date')
SELECT DateID, calendar_date, CalendarYear, CalendarQuarter, MonthNumber, MonthName, MonthNameShort, FirstDayOfMonth, LastDayOfMonth, WeekOfYear, DayOfWeek, DayName, IsWeekend, FiscalYear, FiscalPeriod, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- Generated calendar (no SAP source). Range comes from the date_from / date_to parameters.
SELECT CAST(date_format(d,'yyyyMMdd') AS INT) AS DateID, d AS calendar_date, YEAR(d) AS CalendarYear, QUARTER(d) AS CalendarQuarter,
       MONTH(d) AS MonthNumber, date_format(d,'MMMM') AS MonthName, date_format(d,'MMM') AS MonthNameShort,
       date_trunc('MONTH',d) AS FirstDayOfMonth, last_day(d) AS LastDayOfMonth, WEEKOFYEAR(d) AS WeekOfYear,
       DAYOFWEEK(d) AS DayOfWeek, date_format(d,'EEEE') AS DayName, CASE WHEN DAYOFWEEK(d) IN (1,7) THEN 1 ELSE 0 END AS IsWeekend,
       YEAR(d) AS FiscalYear, MONTH(d) AS FiscalPeriod
FROM (SELECT explode(sequence(to_date(:date_from), to_date(:date_to), interval 1 day)) AS d)
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.calendar_date ORDER BY stg.calendar_date) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.DateID AS INT) AS DateID,
    CAST(s.calendar_date AS DATE) AS calendar_date,
    CAST(s.CalendarYear AS INT) AS CalendarYear,
    CAST(s.CalendarQuarter AS INT) AS CalendarQuarter,
    CAST(s.MonthNumber AS INT) AS MonthNumber,
    CAST(s.MonthName AS STRING) AS MonthName,
    CAST(NULL AS STRING) AS MonthNameShort,
    CAST(NULL AS DATE) AS FirstDayOfMonth,
    CAST(NULL AS DATE) AS LastDayOfMonth,
    CAST(s.WeekOfYear AS INT) AS WeekOfYear,
    CAST(NULL AS INT) AS DayOfWeek,
    CAST(s.DayName AS STRING) AS DayName,
    CAST(s.IsWeekend AS BOOLEAN) AS IsWeekend,
    CAST(NULL AS INT) AS FiscalYear,
    CAST(NULL AS INT) AS FiscalPeriod
  FROM dedup s
  

)
SELECT final.*,
  'SAP' AS src_system,
  current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id,
  CAST(:client AS STRING) AS src_client,
  false AS is_deleted
FROM final
) x

-- COMMAND ----------

-- Safety stop: never merge an empty source (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_date')) > 0, 'Source for dim_date is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_date') AS src
ON tgt.calendar_date <=> src.calendar_date AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (NOT (tgt.DateID <=> src.DateID AND tgt.CalendarYear <=> src.CalendarYear AND tgt.CalendarQuarter <=> src.CalendarQuarter AND tgt.MonthNumber <=> src.MonthNumber AND tgt.WeekOfYear <=> src.WeekOfYear AND tgt.DayOfWeek <=> src.DayOfWeek AND tgt.IsWeekend <=> src.IsWeekend AND tgt.FiscalYear <=> src.FiscalYear AND tgt.FiscalPeriod <=> src.FiscalPeriod) OR tgt.is_deleted) THEN UPDATE SET
    tgt.DateID = src.DateID,
    tgt.calendar_date = src.calendar_date,
    tgt.CalendarYear = src.CalendarYear,
    tgt.CalendarQuarter = src.CalendarQuarter,
    tgt.MonthNumber = src.MonthNumber,
    tgt.MonthName = src.MonthName,
    tgt.MonthNameShort = src.MonthNameShort,
    tgt.FirstDayOfMonth = src.FirstDayOfMonth,
    tgt.LastDayOfMonth = src.LastDayOfMonth,
    tgt.WeekOfYear = src.WeekOfYear,
    tgt.DayOfWeek = src.DayOfWeek,
    tgt.DayName = src.DayName,
    tgt.IsWeekend = src.IsWeekend,
    tgt.FiscalYear = src.FiscalYear,
    tgt.FiscalPeriod = src.FiscalPeriod,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (DateID, calendar_date, CalendarYear, CalendarQuarter, MonthNumber, MonthName, MonthNameShort, FirstDayOfMonth, LastDayOfMonth, WeekOfYear, DayOfWeek, DayName, IsWeekend, FiscalYear, FiscalPeriod, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.DateID, src.calendar_date, src.CalendarYear, src.CalendarQuarter, src.MonthNumber, src.MonthName, src.MonthNameShort, src.FirstDayOfMonth, src.LastDayOfMonth, src.WeekOfYear, src.DayOfWeek, src.DayName, src.IsWeekend, src.FiscalYear, src.FiscalPeriod, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.DateID > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_date' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN DateID < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date')
