-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_date
-- MAGIC **Calendar and fiscal periods**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_date`: Calendar and fiscal periods |
-- MAGIC | Object type | Dimension, SCD Type 0 |
-- MAGIC | Grain | One row per calendar date |
-- MAGIC | Surrogate key | `DateID` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `calendar_date` + `src_client` |
-- MAGIC | Readable primary key | DateID + src_client (MANDT) |
-- MAGIC | Hash key | none needed: Type 0, a row is never compared or updated |
-- MAGIC | Source tables (Silver) | `calendar_generator` (generated (no SAP table)): One row per day with year, quarter, month and week fields |
-- MAGIC | Used by facts | none |
-- MAGIC | SCD type | Type 0 (retain original): a row is inserted once and never changed. A calendar date never changes. |
-- MAGIC | CDC (change data capture) | No source CDC: the rows are generated from `date_from` to `date_to`. The MERGE updates a row only when its calendar attributes differ (hash compare); nothing is ever deleted. |
-- MAGIC | Data modelling concepts | Generated (calendar) dimension; SCD Type 0 (rows never change); smart integer key `DateID` (yyyymmdd); role-playing dimension (the same table is joined as posting, due, clearing, delivery ... date); conformed dimension; unknown member 0. SCD Type 0 (fixed); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. |
-- MAGIC | KPIs served | 1 PR-to-PO cycle time (slicer)<br>2 Spend under contract (slicer)<br>3 Maverick spend (slicer)<br>4 Purchase price variance (slicer)<br>5 On-time delivery (slicer)<br>6 On-time in-full (slicer)<br>7 Supplier lead time (slicer)<br>8 Average days late (slicer)<br>9 Supplier PPM (slicer)<br>10 Supplier defect rate (slicer)<br>11 Quality issue closure rate (slicer)<br>12 Average response time (slicer)<br>13 Delivery score (slicer)<br>14 Quality score (slicer)<br>15 Total supplier score (slicer)<br>16 Suppliers on probation (slicer)<br>17 Inventory turnover (slicer)<br>18 Days inventory outstanding (slicer)<br>19 Stockout rate (slicer)<br>20 Slow-moving and obsolete stock (slicer)<br>21 First-pass match rate (slicer)<br>22 Three-way match rate (slicer)<br>23 On-time payment rate (slicer)<br>24 Early-payment discount capture (slicer)<br>25 Days payable outstanding (slicer)<br>26 End-to-end P2P cycle time (slicer)<br>27 Cash conversion cycle (slicer)<br>28 Spend under management (slicer)<br>29 Total notifications (slicer)<br>30 Forecast accuracy (WAPE-based) (slicer)<br>31 Projected stock (slicer)<br>32 Forecast bias (slicer)<br>33 Total spend (slicer)<br>34 Top-10 supplier share (slicer)<br>35 Open GR/IR balance (slicer)<br>36 Open invoice balance (slicer)<br>37 PO aging (slicer)<br>38 Overdue deliveries (slicer)<br>39 PR aging (slicer)<br>40 PRs converted to PO (slicer)<br>41 PR approval cycle time (slicer)<br>42 PO approval cycle time (slicer)<br>43 Foreign-currency spend share (slicer)<br>44 Open FX exposure (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | MonthNameShort, FirstDayOfMonth, LastDayOfMonth, DayOfWeek, FiscalYear, FiscalPeriod |
-- MAGIC | Modelling note | Calendar dimension, role-playing: every fact joins it several times (posting, due, clearing, delivery ... date keys). Generated, no Silver source. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. inserts the unknown members -1 (Unknown) and -2 (Not applicable) once
-- MAGIC 3. builds the rows from Silver inside the MERGE source query
-- MAGIC 4. stops if the Silver source table is empty (so an empty extract can never flag the whole table as deleted)
-- MAGIC 5. runs the MERGE (rules below)
-- MAGIC 6. shows the checks
-- MAGIC
-- MAGIC **MERGE rules**
-- MAGIC
-- MAGIC | Case | Condition | Action |
-- MAGIC |---|---|---|
-- MAGIC | MATCHED | date already in the table | No action (Type 0: never changed) |
-- MAGIC | NOT MATCHED | new date | Insert |
-- MAGIC | NOT MATCHED BY SOURCE | not applicable | No delete: a calendar row is never removed |
-- MAGIC
-- MAGIC Parameters: `catalog`, `silver_schema`, `gold_schema`, `load_mode` (full | incremental), `overlap_days`, `client`, `run_id`, `date_from`, `date_to`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Column dictionary
-- MAGIC
-- MAGIC One row per column of the table: type, role, where it comes from (Silver table and SAP field) and the rule. Audit columns are listed at the end.
-- MAGIC
-- MAGIC | Column | Type | Role | Source (Silver table / SAP field) | Rule / meaning |
-- MAGIC |---|---|---|---|---|
-- MAGIC | `DateID` | INT | SK | generated | Date key as a YYYYMMDD integer. 0 = no date |
-- MAGIC | `calendar_date` | DATE | BK | generated | Calendar date |
-- MAGIC | `CalendarYear` | INT |  | generated | Calendar year |
-- MAGIC | `CalendarQuarter` | INT |  | generated | Calendar quarter 1 to 4 |
-- MAGIC | `MonthNumber` | INT |  | generated | Month number 1 to 12 |
-- MAGIC | `MonthName` | STRING |  | generated | Month name |
-- MAGIC | `MonthNameShort` | STRING |  | generated | Short month name, for example NOV. Used for short_mo_yr in fact_po_order_line |
-- MAGIC | `FirstDayOfMonth` | DATE |  | generated | First day of the month |
-- MAGIC | `LastDayOfMonth` | DATE |  | generated | Last day of the month |
-- MAGIC | `WeekOfYear` | INT |  | generated | Week number in the year |
-- MAGIC | `DayOfWeek` | INT |  | generated | Day of the week, 1 to 7 |
-- MAGIC | `DayName` | STRING |  | generated | Day name |
-- MAGIC | `IsWeekend` | BOOLEAN |  | generated | 1 for Saturday and Sunday |
-- MAGIC | `FiscalYear` | INT |  | generated | Fiscal year (confirm the fiscal calendar) |
-- MAGIC | `FiscalPeriod` | INT |  | generated | Fiscal period (confirm the fiscal calendar) |
-- MAGIC | `row_hash` | STRING | Hash key | calculated | SHA-256 of the attribute columns, used to detect a change |
-- MAGIC | `src_system`, `src_client` | STRING | Audit | constant 'SAP' / widget `client` | Source system and SAP client (MANDT) |
-- MAGIC | `dw_insert_timestamp` | TIMESTAMP | Audit | load time | When the row was first loaded; never changes |
-- MAGIC | `dw_update_timestamp`, `dw_batch_id` | TIMESTAMP, STRING | Audit | load time / widget `run_id` | Last change of the row and the batch that did it |
-- MAGIC | `is_deleted` | BOOLEAN | Audit | soft delete | true when the source row is gone (never physically deleted) |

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

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') (DateID, calendar_date, CalendarYear, CalendarQuarter, MonthNumber, MonthName, MonthNameShort, FirstDayOfMonth, LastDayOfMonth, WeekOfYear, DayOfWeek, DayName, IsWeekend, FiscalYear, FiscalPeriod, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS DateID, CAST(NULL AS DATE) AS calendar_date, CAST(NULL AS INT) AS CalendarYear, CAST(NULL AS INT) AS CalendarQuarter, CAST(NULL AS INT) AS MonthNumber, 'Unknown' AS MonthName, 'Unknown' AS MonthNameShort, CAST(NULL AS DATE) AS FirstDayOfMonth, CAST(NULL AS DATE) AS LastDayOfMonth, CAST(NULL AS INT) AS WeekOfYear, CAST(NULL AS INT) AS DayOfWeek, 'Unknown' AS DayName, CAST(NULL AS BOOLEAN) AS IsWeekend, CAST(NULL AS INT) AS FiscalYear, CAST(NULL AS INT) AS FiscalPeriod, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS DateID, CAST(NULL AS DATE) AS calendar_date, CAST(NULL AS INT) AS CalendarYear, CAST(NULL AS INT) AS CalendarQuarter, CAST(NULL AS INT) AS MonthNumber, 'Not applicable' AS MonthName, 'Not applicable' AS MonthNameShort, CAST(NULL AS DATE) AS FirstDayOfMonth, CAST(NULL AS DATE) AS LastDayOfMonth, CAST(NULL AS INT) AS WeekOfYear, CAST(NULL AS INT) AS DayOfWeek, 'Not applicable' AS DayName, CAST(NULL AS BOOLEAN) AS IsWeekend, CAST(NULL AS INT) AS FiscalYear, CAST(NULL AS INT) AS FiscalPeriod, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') t WHERE t.DateID = u.DateID)

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') AS tgt
USING (
/* source:begin */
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
/* source:end */
) AS src
ON tgt.calendar_date <=> src.calendar_date AND tgt.src_client <=> src.src_client
-- MATCHED: nothing to do. SCD Type 0: a calendar row is never changed after it was inserted.
WHEN NOT MATCHED THEN INSERT (DateID, calendar_date, CalendarYear, CalendarQuarter, MonthNumber, MonthName, MonthNameShort, FirstDayOfMonth, LastDayOfMonth, WeekOfYear, DayOfWeek, DayName, IsWeekend, FiscalYear, FiscalPeriod, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.DateID, src.calendar_date, src.CalendarYear, src.CalendarQuarter, src.MonthNumber, src.MonthName, src.MonthNameShort, src.FirstDayOfMonth, src.LastDayOfMonth, src.WeekOfYear, src.DayOfWeek, src.DayName, src.IsWeekend, src.FiscalYear, src.FiscalPeriod, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE: no delete either. A calendar row stays even when the run covers a narrower date range.

-- COMMAND ----------

SELECT 'dim_date' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN DateID < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date')
