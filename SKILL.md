---
name: snowflake-cortex-json-shredder
description: "Use this skill whenever the task involves Snowflake Cortex Code generating SQL to shred, flatten, or parse semi-structured data (VARIANT, JSON, AVRO, Parquet, ORC) stored in Snowflake. Triggers: any request to extract fields from a VARIANT column, create views or tables from JSON, flatten nested arrays into relational tables, identify entities and relationships in semi-structured data, validate shredded data against expected schemas, handle schema drift or evolution, or route malformed records to a dead letter queue. Also use when generating Snowflake Cortex prompts, COMPLETE tasks, or SQL generation tasks that involve PARSE_JSON, LATERAL FLATTEN, TRY_CAST, GET_PATH, or OBJECT_CONSTRUCT. Do NOT use for purely relational SQL with no semi-structured types involved."
license: MIT
---

# Snowflake Cortex Code — JSON Shredder Skill

## Overview

This skill enables Snowflake Cortex Code to perform **end-to-end semi-structured data engineering** entirely within Snowflake SQL. Given a table with a `VARIANT` column, Cortex Code will:

1. **Introspect** the JSON to discover entities, field paths, and data types
2. **Model relationships** between parent and child entities
3. **Generate shredding SQL** — `CREATE OR REPLACE VIEW` or `CREATE TABLE AS SELECT` for each entity
4. **Flatten arrays** correctly using `LATERAL FLATTEN` with fan-out patterns
5. **Validate** shredded output against expected row counts, nullability, and type constraints
6. **Manage schema evolution** by routing unexpected fields/structures to a dead letter queue (DLQ)

---

## Quick Reference

| Goal | Pattern to Use |
|---|---|
| Extract scalar field | `raw:field_name::VARCHAR` |
| Extract nested scalar | `raw:parent.child.field::FLOAT` |
| Flatten array of objects | `LATERAL FLATTEN(input => raw:array_field)` + `VALUE:sub_field` |
| Flatten array of primitives | `LATERAL FLATTEN(input => raw:tags) t` → `t.VALUE::VARCHAR` |
| Safe cast (nullable) | `TRY_CAST(raw:field::VARCHAR AS FLOAT)` |
| Check field exists | `raw:field IS NOT NULL` |
| Count array elements | `ARRAY_SIZE(raw:array_field)` |
| Handle empty arrays | `LATERAL FLATTEN(input => raw:items, OUTER => TRUE)` |
| Route bad rows to DLQ | `WHERE <validation_predicate> = FALSE` |
| Detect new/unknown keys | `OBJECT_KEYS(raw) EXCEPT known_keys_array` |

---

## CRITICAL Rules — Read Before Generating Any SQL

### Rule 1 — Always Use TRY_CAST for Nullable Fields
```sql
-- WRONG: will error if value is not numeric
raw:amount::FLOAT

-- CORRECT: returns NULL safely on bad cast
TRY_CAST(raw:amount::VARCHAR AS FLOAT)
```
Apply `TRY_CAST` to **any field that could be NULL, missing, or type-inconsistent** across rows.
Apply direct `::type` cast only for fields that are guaranteed present and typed (e.g. primary keys).

### Rule 2 — Always Use OUTER => TRUE for Arrays That May Be Empty
```sql
-- WRONG: rows with empty arrays silently disappear
LATERAL FLATTEN(input => raw:line_items)

-- CORRECT: parent row preserved even if array is [] or NULL
LATERAL FLATTEN(input => raw:line_items, OUTER => TRUE)
```
Empty arrays (`[]`) and `NULL` arrays both produce one row with `VALUE = NULL` when `OUTER => TRUE`.

### Rule 3 — Repeat Parent Keys on Every Flattened Row (Fan-Out Pattern)
Every child table view MUST carry the root entity's primary key so downstream JOINs work.
```sql
-- Always project the parent PK alongside flattened child fields
raw:invoice_id::VARCHAR      AS invoice_id,     -- parent FK
f.VALUE:line_no::INT         AS line_no,        -- child field
f.VALUE:sku::VARCHAR         AS sku
```

### Rule 4 — Never Lose Rows From the Source Table
Every shredding VIEW must be able to reconstruct the complete set of source rows.
Use `LEFT JOIN` or `OUTER => TRUE` — never an implicit INNER JOIN via FLATTEN.

### Rule 5 — Qualify Every Column Cast Explicitly
Do not leave any column as raw `VARIANT`. Cast everything, even if `::VARCHAR`.
Uncast VARIANT columns in views cause downstream type inference failures in tools like dbt, Tableau, and Fivetran.

### Rule 6 — Preserve snapshot/load metadata columns
Always carry through envelope columns from the staging table:
```sql
s.FEED_ID, s.SNAPSHOT_AT, s.LOADED_AT, s.SOURCE_FILE
```
These are essential for incremental processing and time-travel debugging.

---

## Step 1 — Entity Discovery

Before writing any SQL, Cortex Code must **identify entities and their relationships** from the JSON structure.

### Prompt Template for Entity Discovery
```
Given this JSON sample:
<paste representative JSON row>

Identify:
1. All top-level entities (objects that map to a table)
2. All array fields (each becomes a child table)
3. The primary key of each entity
4. Foreign key relationships between entities
5. All scalar fields with their inferred data types
6. Fields that are sometimes null or missing

Output as a structured entity-relationship list.
```

### Entity Classification Rules
| JSON Pattern | Entity Type | SQL Strategy |
|---|---|---|
| Root object | **Root entity** | One row per source row; direct field extraction |
| Nested object (non-array) | **Embedded entity** | Flatten inline into parent; or separate view with FK |
| Array of objects | **Child entity** | `LATERAL FLATTEN` → one row per array element |
| Array of primitives | **Attribute list** | `LATERAL FLATTEN` → one row per value (tag table pattern) |
| Deeply nested array-of-objects-containing-arrays | **Grandchild entity** | Double `LATERAL FLATTEN` — see Section 4 |
| Nullable object (`null` \| `{...}`) | **Optional embedded** | `TRY_CAST` all fields; check `IS NOT NULL` at object level |

### Sample Entity Map Output (Example: Invoice Feed)
```
ROOT         invoices           PK: invoice_id
  CHILD      invoices.line_items        FK: invoice_id  (array of objects)
  EMBEDDED   invoices.payment           FK: invoice_id  (nested object → inline)
  EMBEDDED   invoices.vendor            FK: invoice_id  (nested object → inline)
  ATTR_LIST  invoices.attachments       FK: invoice_id  (array of strings)
```

---

## Step 2 — Staging Table Setup

All raw JSON must land in a typed staging table before shredding.

### Canonical Staging Table DDL
```sql
CREATE TABLE IF NOT EXISTS RAW_FEED_STAGE (
    STAGE_ID        NUMBER AUTOINCREMENT PRIMARY KEY,
    FEED_ID         VARCHAR(100),
    SNAPSHOT_AT     TIMESTAMP_TZ,
    SOURCE_FILE     VARCHAR(500),
    LOADED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    LOAD_BATCH_ID   VARCHAR(100),
    RAW             VARIANT,
    -- Schema evolution tracking
    SCHEMA_HASH     VARCHAR(64),    -- SHA2 of OBJECT_KEYS(RAW) for drift detection
    IS_PROCESSED    BOOLEAN DEFAULT FALSE,
    PROCESSING_AT   TIMESTAMP_NTZ,
    DLQ_REASON      VARCHAR(2000)   -- populated if routed to DLQ
);
```

### Load via COPY INTO (File Format)
```sql
CREATE OR REPLACE FILE FORMAT FF_JSON_FEED
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = TRUE       -- if source is a JSON array
    STRIP_NULL_VALUES = FALSE       -- KEEP nulls — important for DLQ detection
    IGNORE_UTF8_ERRORS = FALSE
    NULL_IF = ()
    COMPRESSION = 'AUTO';

COPY INTO RAW_FEED_STAGE (FEED_ID, SOURCE_FILE, RAW)
FROM (
    SELECT
        $1:feed_id::VARCHAR,
        METADATA$FILENAME,
        $1
    FROM @MY_STAGE/feeds/
)
FILE_FORMAT = (FORMAT_NAME = 'FF_JSON_FEED')
ON_ERROR = 'CONTINUE';   -- never fail the whole batch; DLQ handles bad rows
```

---

## Step 3 — Shredding SQL Patterns

### Pattern A — Root Entity (flat / nested-object-only)
Use for: the top-level entity when it has no arrays to flatten.

```sql
CREATE OR REPLACE VIEW V_INVOICES AS
SELECT
    -- ── Staging envelope ──────────────────────────────────────────────────
    s.STAGE_ID,
    s.FEED_ID,
    s.SNAPSHOT_AT,
    s.LOADED_AT,
    s.SOURCE_FILE,

    -- ── Primary key ───────────────────────────────────────────────────────
    s.RAW:invoice_id::VARCHAR                               AS invoice_id,

    -- ── Scalar fields ─────────────────────────────────────────────────────
    TRY_CAST(s.RAW:issued_date::VARCHAR AS DATE)            AS issued_date,
    TRY_CAST(s.RAW:due_date::VARCHAR AS DATE)               AS due_date,
    s.RAW:vendor::VARCHAR                                   AS vendor,
    s.RAW:vendor_id::VARCHAR                                AS vendor_id,
    s.RAW:po_number::VARCHAR                                AS po_number,       -- nullable
    s.RAW:status::VARCHAR                                   AS status,
    TRY_CAST(s.RAW:total_amount::VARCHAR AS FLOAT)          AS total_amount,
    s.RAW:currency::VARCHAR                                 AS currency,
    s.RAW:payment_terms::VARCHAR                            AS payment_terms,
    s.RAW:notes::VARCHAR                                    AS notes,           -- nullable
    TRY_CAST(s.RAW:paid_date::VARCHAR AS DATE)              AS paid_date,       -- nullable

    -- ── Nested object (inline) ────────────────────────────────────────────
    s.RAW:payment:method::VARCHAR                           AS payment_method,
    TRY_CAST(s.RAW:payment:amount::VARCHAR AS FLOAT)        AS payment_amount,
    s.RAW:payment:currency::VARCHAR                         AS payment_currency,
    s.RAW:payment:authorized::BOOLEAN                       AS payment_authorized,

    -- ── Derived / computed ────────────────────────────────────────────────
    ARRAY_SIZE(s.RAW:line_items)                            AS line_item_count,
    ARRAY_SIZE(s.RAW:attachments)                           AS attachment_count,

    -- ── DLQ flag ──────────────────────────────────────────────────────────
    CASE
        WHEN s.RAW:invoice_id IS NULL          THEN TRUE
        WHEN s.RAW:status IS NULL              THEN TRUE
        WHEN s.RAW:total_amount IS NULL        THEN TRUE
        ELSE FALSE
    END                                                     AS _is_invalid

FROM RAW_FEED_STAGE s
WHERE s.DLQ_REASON IS NULL;    -- exclude already-quarantined rows
```

---

### Pattern B — Child Entity (array of objects)
Use for: `line_items`, `transactions`, `encounters`, `deals`, etc.

```sql
CREATE OR REPLACE VIEW V_INVOICE_LINE_ITEMS AS
SELECT
    -- ── Staging envelope ──────────────────────────────────────────────────
    s.STAGE_ID,
    s.FEED_ID,
    s.SNAPSHOT_AT,
    s.LOADED_AT,

    -- ── Parent FK — ALWAYS first ──────────────────────────────────────────
    s.RAW:invoice_id::VARCHAR                               AS invoice_id,

    -- ── Array position metadata ───────────────────────────────────────────
    f.INDEX                                                 AS array_index,     -- 0-based position

    -- ── Child entity fields ───────────────────────────────────────────────
    f.VALUE:line_no::INT                                    AS line_no,
    f.VALUE:sku::VARCHAR                                    AS sku,
    f.VALUE:description::VARCHAR                            AS description,
    TRY_CAST(f.VALUE:qty::VARCHAR AS FLOAT)                 AS qty,             -- FLOAT for fractional qty
    TRY_CAST(f.VALUE:unit_price::VARCHAR AS FLOAT)          AS unit_price,
    TRY_CAST(f.VALUE:discount_pct::VARCHAR AS FLOAT)        AS discount_pct,    -- nullable
    f.VALUE:tax_code::VARCHAR                               AS tax_code,
    f.VALUE:uom::VARCHAR                                    AS uom,

    -- ── Derived ───────────────────────────────────────────────────────────
    CASE
        WHEN f.VALUE IS NULL THEN NULL
        ELSE ROUND(
            TRY_CAST(f.VALUE:qty::VARCHAR AS FLOAT) *
            TRY_CAST(f.VALUE:unit_price::VARCHAR AS FLOAT) *
            (1 - COALESCE(TRY_CAST(f.VALUE:discount_pct::VARCHAR AS FLOAT), 0) / 100),
        2)
    END                                                     AS line_total,

    -- ── DLQ flag ──────────────────────────────────────────────────────────
    CASE
        WHEN f.VALUE IS NULL              THEN TRUE   -- OUTER flatten produced null
        WHEN f.VALUE:sku IS NULL          THEN TRUE
        WHEN f.VALUE:unit_price IS NULL   THEN TRUE
        ELSE FALSE
    END                                                     AS _is_invalid

FROM RAW_FEED_STAGE s,
LATERAL FLATTEN(input => s.RAW:line_items, OUTER => TRUE) f
WHERE s.DLQ_REASON IS NULL;
```

---

### Pattern C — Primitive Array (array of strings / numbers)
Use for: `tags`, `attachments`, `reporting_line`, `skills_tagged`, `regulatory_flags`, etc.

```sql
CREATE OR REPLACE VIEW V_INVOICE_ATTACHMENTS AS
SELECT
    s.STAGE_ID,
    s.FEED_ID,
    s.SNAPSHOT_AT,
    s.RAW:invoice_id::VARCHAR                               AS invoice_id,
    f.INDEX                                                 AS attachment_index,
    f.VALUE::VARCHAR                                        AS attachment_filename,
    -- Derived: file extension
    CASE
        WHEN f.VALUE::VARCHAR LIKE '%.pdf'  THEN 'pdf'
        WHEN f.VALUE::VARCHAR LIKE '%.xlsx' THEN 'xlsx'
        WHEN f.VALUE::VARCHAR LIKE '%.csv'  THEN 'csv'
        ELSE 'other'
    END                                                     AS file_extension,
    f.VALUE IS NULL                                         AS _is_invalid

FROM RAW_FEED_STAGE s,
LATERAL FLATTEN(input => s.RAW:attachments, OUTER => TRUE) f
WHERE s.DLQ_REASON IS NULL;
```

---

### Pattern D — Grandchild (nested array inside array element)
Use for: `readings[].sensors.custom_channels[]`, `encounters[].procedures[]`, `items[].tracking.events[]`

```sql
CREATE OR REPLACE VIEW V_DEVICE_READING_CHANNELS AS
SELECT
    s.STAGE_ID,
    s.FEED_ID,
    s.SNAPSHOT_AT,

    -- ── Grandparent FK ────────────────────────────────────────────────────
    s.RAW:device:device_id::VARCHAR                         AS device_id,

    -- ── Parent (reading) fields ───────────────────────────────────────────
    r.VALUE:reading_id::VARCHAR                             AS reading_id,
    TRY_CAST(r.VALUE:timestamp::VARCHAR AS TIMESTAMP_TZ)    AS reading_timestamp,
    r.VALUE:sequence_no::INT                                AS sequence_no,
    r.INDEX                                                 AS reading_index,

    -- ── Child (channel) fields ────────────────────────────────────────────
    c.INDEX                                                 AS channel_index,
    c.VALUE:channel_id::VARCHAR                             AS channel_id,
    c.VALUE:name::VARCHAR                                   AS channel_name,
    TRY_CAST(c.VALUE:value::VARCHAR AS FLOAT)               AS channel_value,
    c.VALUE:unit::VARCHAR                                   AS channel_unit,
    c.VALUE:in_range::BOOLEAN                               AS in_range,

    -- ── DLQ flag ──────────────────────────────────────────────────────────
    CASE
        WHEN r.VALUE IS NULL          THEN TRUE
        WHEN c.VALUE IS NULL          THEN FALSE  -- empty channel list is valid
        WHEN c.VALUE:channel_id IS NULL THEN TRUE
        ELSE FALSE
    END                                                     AS _is_invalid

FROM RAW_FEED_STAGE s,
LATERAL FLATTEN(input => s.RAW:device:readings, OUTER => TRUE)  r,
LATERAL FLATTEN(input => r.VALUE:sensors:custom_channels, OUTER => TRUE) c
WHERE s.DLQ_REASON IS NULL;
```

---

### Pattern E — Multi-Domain Snapshot Feed (tabs-based structure)
Use for: dashboard state feeds where each JSON has a `tabs{}` envelope with 10+ entities.

```sql
-- Each tab gets its own view; use the tab path as the root
CREATE OR REPLACE VIEW V_SNAP_SALES_DEALS AS
SELECT
    s.STAGE_ID,
    s.FEED_ID,
    s.SNAPSHOT_AT,
    s.LOADED_AT,

    -- ── Tab-level guard: skip if tab was null (partial load) ──────────────
    s.RAW:tabs:sales_pipeline IS NOT NULL                   AS tab_available,

    -- ── Summary fields (tab-level scalars) ────────────────────────────────
    TRY_CAST(s.RAW:tabs:sales_pipeline:summary:total_pipeline_value::VARCHAR AS FLOAT)  AS total_pipeline_value,
    s.RAW:tabs:sales_pipeline:summary:forecast_confidence::VARCHAR                      AS forecast_confidence,

    -- ── Deal-level fields (array flatten) ─────────────────────────────────
    d.VALUE:deal_id::VARCHAR                                AS deal_id,
    d.VALUE:account_name::VARCHAR                           AS account_name,
    d.VALUE:owner::VARCHAR                                  AS rep_name,
    d.VALUE:stage::VARCHAR                                  AS stage,
    TRY_CAST(d.VALUE:amount::VARCHAR AS FLOAT)              AS amount,
    TRY_CAST(d.VALUE:probability_pct::VARCHAR AS FLOAT)     AS probability_pct,
    TRY_CAST(d.VALUE:close_date::VARCHAR AS DATE)           AS close_date,
    d.VALUE:region::VARCHAR                                 AS region,
    d.VALUE:flags:at_risk::BOOLEAN                          AS flag_at_risk,
    d.VALUE:flags:multi_year::BOOLEAN                       AS flag_multi_year,

    CASE
        WHEN s.RAW:tabs:sales_pipeline IS NULL THEN TRUE
        WHEN d.VALUE:deal_id IS NULL           THEN TRUE
        ELSE FALSE
    END                                                     AS _is_invalid

FROM RAW_FEED_STAGE s,
LATERAL FLATTEN(
    input => s.RAW:tabs:sales_pipeline:deals,
    OUTER => TRUE
) d
WHERE s.DLQ_REASON IS NULL;
```

---

## Step 4 — Validation Framework

After shredding, validate outputs before promoting to curated/gold layer.

### 4.1 — Row Count Reconciliation
```sql
-- Every source row must produce at least one row in every root entity view
CREATE OR REPLACE VIEW V_VALIDATION_ROW_COUNTS AS
SELECT
    'RAW_FEED_STAGE'        AS layer,  COUNT(*)    AS row_count FROM RAW_FEED_STAGE
UNION ALL
SELECT 'V_INVOICES',                   COUNT(*)    FROM V_INVOICES
UNION ALL
SELECT 'V_INVOICE_LINE_ITEMS',         COUNT(*)    FROM V_INVOICE_LINE_ITEMS WHERE NOT _is_invalid
UNION ALL
SELECT 'V_INVOICE_ATTACHMENTS',        COUNT(*)    FROM V_INVOICE_ATTACHMENTS WHERE NOT _is_invalid;
```

### 4.2 — Null Rate Monitoring
```sql
-- Run after each load batch; alert if null rate exceeds threshold
CREATE OR REPLACE VIEW V_VALIDATION_NULL_RATES AS
SELECT
    'V_INVOICES'                        AS view_name,
    'invoice_id'                        AS column_name,
    COUNT(*)                            AS total_rows,
    SUM(CASE WHEN invoice_id IS NULL THEN 1 ELSE 0 END) AS null_count,
    ROUND(null_count / NULLIF(total_rows,0) * 100, 2)   AS null_pct,
    CASE WHEN null_pct > 0   THEN 'FAIL' ELSE 'PASS' END AS pk_null_check
FROM V_INVOICES
UNION ALL
SELECT 'V_INVOICES', 'total_amount',
    COUNT(*),
    SUM(CASE WHEN total_amount IS NULL THEN 1 ELSE 0 END),
    ROUND(SUM(CASE WHEN total_amount IS NULL THEN 1 ELSE 0 END) / NULLIF(COUNT(*),0) * 100, 2),
    CASE WHEN ROUND(SUM(CASE WHEN total_amount IS NULL THEN 1 ELSE 0 END) / NULLIF(COUNT(*),0) * 100, 2) > 5
         THEN 'WARN' ELSE 'PASS' END
FROM V_INVOICES;
```

### 4.3 — Type Conformance Check
```sql
-- Detect rows where TRY_CAST returned NULL because the value was non-castable
CREATE OR REPLACE VIEW V_VALIDATION_TYPE_ERRORS AS
SELECT
    s.STAGE_ID,
    s.SOURCE_FILE,
    s.SNAPSHOT_AT,
    'total_amount_not_numeric'              AS error_type,
    s.RAW:total_amount::VARCHAR             AS raw_value
FROM RAW_FEED_STAGE s
WHERE s.RAW:total_amount IS NOT NULL
  AND TRY_CAST(s.RAW:total_amount::VARCHAR AS FLOAT) IS NULL
UNION ALL
SELECT
    s.STAGE_ID, s.SOURCE_FILE, s.SNAPSHOT_AT,
    'issued_date_not_date',
    s.RAW:issued_date::VARCHAR
FROM RAW_FEED_STAGE s
WHERE s.RAW:issued_date IS NOT NULL
  AND TRY_CAST(s.RAW:issued_date::VARCHAR AS DATE) IS NULL;
```

### 4.4 — Referential Integrity Check
```sql
-- Every line item must have a matching parent invoice
CREATE OR REPLACE VIEW V_VALIDATION_REFERENTIAL_INTEGRITY AS
SELECT
    li.invoice_id,
    li.line_no,
    li.sku,
    'orphaned_line_item'        AS error_type
FROM V_INVOICE_LINE_ITEMS li
LEFT JOIN V_INVOICES inv ON inv.invoice_id = li.invoice_id
WHERE inv.invoice_id IS NULL
  AND li.invoice_id IS NOT NULL;
```

### 4.5 — Business Rule Validation
```sql
-- Domain-specific constraints
CREATE OR REPLACE VIEW V_VALIDATION_BUSINESS_RULES AS

-- Rule 1: total_amount must be >= 0
SELECT STAGE_ID, 'negative_total_amount' AS rule, total_amount::VARCHAR AS bad_value
FROM V_INVOICES WHERE total_amount < 0

UNION ALL

-- Rule 2: due_date must be >= issued_date
SELECT STAGE_ID, 'due_date_before_issued_date', due_date::VARCHAR
FROM V_INVOICES WHERE due_date < issued_date

UNION ALL

-- Rule 3: line item qty must be > 0
SELECT STAGE_ID, 'zero_or_negative_qty', qty::VARCHAR
FROM V_INVOICE_LINE_ITEMS WHERE qty <= 0

UNION ALL

-- Rule 4: paid invoices must have a paid_date
SELECT STAGE_ID, 'paid_invoice_missing_paid_date', status
FROM V_INVOICES WHERE status = 'paid' AND paid_date IS NULL

UNION ALL

-- Rule 5: status must be in allowed values
SELECT STAGE_ID, 'invalid_status_value', status
FROM V_INVOICES
WHERE status NOT IN ('draft','pending','approved','paid','disputed','voided','partially_paid','cancelled');
```

### 4.6 — Consolidated Validation Report
```sql
CREATE OR REPLACE VIEW V_VALIDATION_SUMMARY AS
SELECT
    CURRENT_TIMESTAMP()         AS checked_at,
    'row_count_invoices'        AS check_name,
    CASE WHEN COUNT(*) > 0 THEN 'PASS' ELSE 'FAIL' END AS result,
    COUNT(*)::VARCHAR           AS detail
FROM V_INVOICES
UNION ALL
SELECT CURRENT_TIMESTAMP(), 'type_errors_total',
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
    COUNT(*)::VARCHAR
FROM V_VALIDATION_TYPE_ERRORS
UNION ALL
SELECT CURRENT_TIMESTAMP(), 'referential_integrity',
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
    COUNT(*)::VARCHAR
FROM V_VALIDATION_REFERENTIAL_INTEGRITY
UNION ALL
SELECT CURRENT_TIMESTAMP(), 'business_rule_violations',
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'WARN' END,
    COUNT(*)::VARCHAR
FROM V_VALIDATION_BUSINESS_RULES;
```

---

## Step 5 — Dead Letter Queue (DLQ)

The DLQ captures three categories of bad records so **no data is silently dropped**.

| DLQ Category | What It Catches |
|---|---|
| **SCHEMA_DRIFT** | New top-level keys not present in the last known schema fingerprint |
| **VALIDATION_FAIL** | Rows where mandatory fields are null, types can't be cast, or business rules fail |
| **PARSE_ERROR** | RAW is NULL or not valid JSON (COPY INTO ON_ERROR='CONTINUE' rows) |

### 5.1 — DLQ Table
```sql
CREATE TABLE IF NOT EXISTS DLQ_FEED_RECORDS (
    DLQ_ID              NUMBER AUTOINCREMENT PRIMARY KEY,
    STAGE_ID            NUMBER,                             -- FK to RAW_FEED_STAGE
    FEED_ID             VARCHAR(100),
    SNAPSHOT_AT         TIMESTAMP_TZ,
    SOURCE_FILE         VARCHAR(500),
    LOADED_AT           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    DLQ_CATEGORY        VARCHAR(50),                        -- SCHEMA_DRIFT | VALIDATION_FAIL | PARSE_ERROR
    DLQ_REASON          VARCHAR(2000),                      -- human-readable description
    FAILED_RULE         VARCHAR(200),                       -- which rule/check triggered it
    EXPECTED_VALUE      VARCHAR(1000),                      -- what was expected
    ACTUAL_VALUE        VARCHAR(1000),                      -- what was found
    SCHEMA_FINGERPRINT  VARCHAR(64),                        -- SHA2 of OBJECT_KEYS at time of failure
    KNOWN_FINGERPRINT   VARCHAR(64),                        -- last known-good fingerprint
    RAW_SNAPSHOT        VARIANT,                            -- full original record for replay
    RETRY_COUNT         INT DEFAULT 0,
    LAST_RETRY_AT       TIMESTAMP_NTZ,
    IS_RESOLVED         BOOLEAN DEFAULT FALSE,
    RESOLVED_AT         TIMESTAMP_NTZ,
    RESOLVED_BY         VARCHAR(200),
    RESOLUTION_NOTES    VARCHAR(2000)
);
```

### 5.2 — Schema Fingerprint Registry
```sql
-- Stores the known-good schema fingerprint per entity
CREATE TABLE IF NOT EXISTS SCHEMA_REGISTRY (
    REGISTRY_ID         NUMBER AUTOINCREMENT PRIMARY KEY,
    ENTITY_NAME         VARCHAR(200),           -- e.g. 'invoice', 'tabs.sales_pipeline'
    JSON_PATH           VARCHAR(500),           -- root path in the VARIANT
    SCHEMA_VERSION      VARCHAR(50),            -- semver: '1.0.0', '1.1.0', '2.0.0'
    FINGERPRINT         VARCHAR(64),            -- SHA2(ARRAY_TO_STRING(OBJECT_KEYS(obj), ','))
    KNOWN_KEYS          ARRAY,                  -- array of expected top-level keys
    REQUIRED_KEYS       ARRAY,                  -- keys that must be present (non-nullable)
    REGISTERED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    REGISTERED_BY       VARCHAR(200),
    IS_ACTIVE           BOOLEAN DEFAULT TRUE,
    DEPRECATION_NOTES   VARCHAR(2000),
    CHANGE_SUMMARY      VARCHAR(2000)           -- what changed from prior version
);

-- Register a schema fingerprint (run once after first successful load)
INSERT INTO SCHEMA_REGISTRY (ENTITY_NAME, JSON_PATH, SCHEMA_VERSION, FINGERPRINT, KNOWN_KEYS, REQUIRED_KEYS, REGISTERED_BY)
SELECT
    'invoice',
    '$',
    '1.0.0',
    SHA2(ARRAY_TO_STRING(ARRAY_SORT(OBJECT_KEYS(RAW)), ',')),
    OBJECT_KEYS(RAW),
    ARRAY_CONSTRUCT('invoice_id','issued_date','vendor','status','total_amount','currency'),
    CURRENT_USER()
FROM RAW_FEED_STAGE
LIMIT 1;
```

### 5.3 — DLQ Population Stored Procedure
```sql
CREATE OR REPLACE PROCEDURE SP_ROUTE_TO_DLQ(BATCH_ID VARCHAR)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN

    -- ── 1. PARSE_ERROR: RAW is NULL ────────────────────────────────────────
    INSERT INTO DLQ_FEED_RECORDS
        (STAGE_ID, FEED_ID, SNAPSHOT_AT, SOURCE_FILE, DLQ_CATEGORY,
         DLQ_REASON, FAILED_RULE, RAW_SNAPSHOT, SCHEMA_FINGERPRINT)
    SELECT
        s.STAGE_ID, s.FEED_ID, s.SNAPSHOT_AT, s.SOURCE_FILE,
        'PARSE_ERROR',
        'RAW column is NULL — record failed JSON parsing during COPY INTO',
        'RAW_NOT_NULL',
        s.RAW,
        NULL
    FROM RAW_FEED_STAGE s
    WHERE s.LOAD_BATCH_ID = :BATCH_ID
      AND s.RAW IS NULL
      AND s.IS_PROCESSED = FALSE;

    -- ── 2. VALIDATION_FAIL: mandatory field nulls ──────────────────────────
    INSERT INTO DLQ_FEED_RECORDS
        (STAGE_ID, FEED_ID, SNAPSHOT_AT, SOURCE_FILE, DLQ_CATEGORY,
         DLQ_REASON, FAILED_RULE, ACTUAL_VALUE, RAW_SNAPSHOT, SCHEMA_FINGERPRINT)
    SELECT
        s.STAGE_ID, s.FEED_ID, s.SNAPSHOT_AT, s.SOURCE_FILE,
        'VALIDATION_FAIL',
        'Required field invoice_id is NULL or missing',
        'invoice_id_required',
        s.RAW:invoice_id::VARCHAR,
        s.RAW,
        SHA2(ARRAY_TO_STRING(ARRAY_SORT(OBJECT_KEYS(s.RAW)), ','))
    FROM RAW_FEED_STAGE s
    WHERE s.LOAD_BATCH_ID = :BATCH_ID
      AND s.RAW IS NOT NULL
      AND s.RAW:invoice_id IS NULL
      AND s.IS_PROCESSED = FALSE;

    -- ── 3. VALIDATION_FAIL: type cast failures ─────────────────────────────
    INSERT INTO DLQ_FEED_RECORDS
        (STAGE_ID, FEED_ID, SNAPSHOT_AT, SOURCE_FILE, DLQ_CATEGORY,
         DLQ_REASON, FAILED_RULE, EXPECTED_VALUE, ACTUAL_VALUE, RAW_SNAPSHOT)
    SELECT
        s.STAGE_ID, s.FEED_ID, s.SNAPSHOT_AT, s.SOURCE_FILE,
        'VALIDATION_FAIL',
        'Field total_amount cannot be cast to FLOAT — unexpected type or format',
        'total_amount_must_be_numeric',
        'FLOAT',
        s.RAW:total_amount::VARCHAR,
        s.RAW
    FROM RAW_FEED_STAGE s
    WHERE s.LOAD_BATCH_ID = :BATCH_ID
      AND s.RAW IS NOT NULL
      AND s.RAW:total_amount IS NOT NULL
      AND TRY_CAST(s.RAW:total_amount::VARCHAR AS FLOAT) IS NULL
      AND s.IS_PROCESSED = FALSE;

    -- ── 4. SCHEMA_DRIFT: unknown top-level keys detected ───────────────────
    INSERT INTO DLQ_FEED_RECORDS
        (STAGE_ID, FEED_ID, SNAPSHOT_AT, SOURCE_FILE, DLQ_CATEGORY,
         DLQ_REASON, FAILED_RULE, EXPECTED_VALUE, ACTUAL_VALUE,
         SCHEMA_FINGERPRINT, KNOWN_FINGERPRINT, RAW_SNAPSHOT)
    SELECT
        s.STAGE_ID, s.FEED_ID, s.SNAPSHOT_AT, s.SOURCE_FILE,
        'SCHEMA_DRIFT',
        'New or unexpected top-level keys detected — schema may have evolved',
        'schema_fingerprint_mismatch',
        r.FINGERPRINT,
        SHA2(ARRAY_TO_STRING(ARRAY_SORT(OBJECT_KEYS(s.RAW)), ',')),
        SHA2(ARRAY_TO_STRING(ARRAY_SORT(OBJECT_KEYS(s.RAW)), ',')),
        r.FINGERPRINT,
        s.RAW
    FROM RAW_FEED_STAGE s
    CROSS JOIN (
        SELECT FINGERPRINT FROM SCHEMA_REGISTRY
        WHERE ENTITY_NAME = 'invoice' AND IS_ACTIVE = TRUE
        ORDER BY REGISTERED_AT DESC LIMIT 1
    ) r
    WHERE s.LOAD_BATCH_ID = :BATCH_ID
      AND s.RAW IS NOT NULL
      AND SHA2(ARRAY_TO_STRING(ARRAY_SORT(OBJECT_KEYS(s.RAW)), ',')) != r.FINGERPRINT
      AND s.IS_PROCESSED = FALSE;

    -- ── 5. Mark processed rows ─────────────────────────────────────────────
    UPDATE RAW_FEED_STAGE
    SET IS_PROCESSED = TRUE,
        PROCESSING_AT = CURRENT_TIMESTAMP(),
        DLQ_REASON = (
            SELECT LISTAGG(DLQ_CATEGORY || ': ' || LEFT(DLQ_REASON, 100), ' | ')
            FROM DLQ_FEED_RECORDS
            WHERE STAGE_ID = RAW_FEED_STAGE.STAGE_ID
        )
    WHERE LOAD_BATCH_ID = :BATCH_ID;

    RETURN 'DLQ routing complete for batch: ' || :BATCH_ID;

END;
$$;
```

### 5.4 — DLQ Monitoring Views
```sql
-- Operational summary of DLQ health
CREATE OR REPLACE VIEW V_DLQ_SUMMARY AS
SELECT
    DLQ_CATEGORY,
    FAILED_RULE,
    COUNT(*)                                    AS record_count,
    COUNT(DISTINCT FEED_ID)                     AS affected_feeds,
    MIN(SNAPSHOT_AT)                            AS earliest_occurrence,
    MAX(SNAPSHOT_AT)                            AS latest_occurrence,
    SUM(CASE WHEN IS_RESOLVED THEN 1 ELSE 0 END) AS resolved_count,
    SUM(CASE WHEN NOT IS_RESOLVED THEN 1 ELSE 0 END) AS open_count,
    ROUND(open_count / NULLIF(record_count,0) * 100, 1) AS open_pct
FROM DLQ_FEED_RECORDS
GROUP BY 1, 2
ORDER BY open_count DESC;

-- Schema drift alert: new keys that keep appearing (candidates for schema promotion)
CREATE OR REPLACE VIEW V_DLQ_SCHEMA_DRIFT_CANDIDATES AS
SELECT
    ACTUAL_VALUE                                AS observed_fingerprint,
    COUNT(*)                                    AS occurrence_count,
    MIN(LOADED_AT)                              AS first_seen,
    MAX(LOADED_AT)                              AS last_seen,
    COUNT(DISTINCT DATE_TRUNC('day', LOADED_AT)) AS days_observed,
    CASE
        WHEN COUNT(*) >= 10 AND days_observed >= 3
        THEN 'PROMOTE_TO_SCHEMA'                -- recurring: update SCHEMA_REGISTRY
        WHEN COUNT(*) >= 3
        THEN 'MONITOR'
        ELSE 'NOISE'
    END                                         AS recommendation
FROM DLQ_FEED_RECORDS
WHERE DLQ_CATEGORY = 'SCHEMA_DRIFT'
  AND IS_RESOLVED = FALSE
GROUP BY 1
ORDER BY occurrence_count DESC;
```

---

## Step 6 — Schema Evolution Workflow

When `V_DLQ_SCHEMA_DRIFT_CANDIDATES` shows `PROMOTE_TO_SCHEMA`, follow this workflow.

### 6.1 — Inspect New Keys
```sql
-- What new keys are appearing in drifted records?
SELECT DISTINCT
    d.STAGE_ID,
    d.SNAPSHOT_AT,
    f.VALUE::VARCHAR                            AS new_key,
    r.KNOWN_KEYS
FROM DLQ_FEED_RECORDS d,
LATERAL FLATTEN(input => OBJECT_KEYS(d.RAW_SNAPSHOT)) f
LEFT JOIN SCHEMA_REGISTRY r ON r.ENTITY_NAME = 'invoice' AND r.IS_ACTIVE = TRUE
WHERE d.DLQ_CATEGORY = 'SCHEMA_DRIFT'
  AND NOT ARRAY_CONTAINS(f.VALUE, r.KNOWN_KEYS)
ORDER BY new_key;
```

### 6.2 — Register New Schema Version
```sql
-- After reviewing and approving new fields, register the new schema
INSERT INTO SCHEMA_REGISTRY
    (ENTITY_NAME, JSON_PATH, SCHEMA_VERSION, FINGERPRINT, KNOWN_KEYS, REQUIRED_KEYS, REGISTERED_BY, CHANGE_SUMMARY)
SELECT
    'invoice',
    '$',
    '1.1.0',                                    -- bump version
    SHA2(ARRAY_TO_STRING(ARRAY_SORT(OBJECT_KEYS(s.RAW)), ',')),
    OBJECT_KEYS(s.RAW),
    ARRAY_CONSTRUCT('invoice_id','issued_date','vendor','status','total_amount','currency'),
    CURRENT_USER(),
    'Added fields: payment_reference, exchange_rate (observed from 2025-03-01 batch)'
FROM DLQ_FEED_RECORDS d
JOIN RAW_FEED_STAGE s ON s.STAGE_ID = d.STAGE_ID
WHERE d.DLQ_CATEGORY = 'SCHEMA_DRIFT'
ORDER BY d.LOADED_AT DESC
LIMIT 1;

-- Deactivate old schema version
UPDATE SCHEMA_REGISTRY
SET IS_ACTIVE = FALSE,
    DEPRECATION_NOTES = 'Superseded by v1.1.0 on ' || CURRENT_DATE()::VARCHAR
WHERE ENTITY_NAME = 'invoice'
  AND SCHEMA_VERSION = '1.0.0';
```

### 6.3 — Add New Columns to Shredding View
```sql
-- Add the new fields to the existing view
CREATE OR REPLACE VIEW V_INVOICES AS
SELECT
    -- ... existing columns unchanged ...

    -- ── New fields from schema v1.1.0 ─────────────────────────────────────
    s.RAW:payment_reference::VARCHAR            AS payment_reference,   -- NEW
    TRY_CAST(s.RAW:exchange_rate::VARCHAR AS FLOAT) AS exchange_rate,   -- NEW

FROM RAW_FEED_STAGE s
WHERE s.DLQ_REASON IS NULL;
```

### 6.4 — Replay DLQ Records After Schema Promotion
```sql
-- Reprocess DLQ records that were only failing due to schema drift
-- (not validation failures) after the new schema is registered
UPDATE DLQ_FEED_RECORDS
SET IS_RESOLVED = TRUE,
    RESOLVED_AT = CURRENT_TIMESTAMP(),
    RESOLVED_BY = CURRENT_USER(),
    RESOLUTION_NOTES = 'Schema promoted to v1.1.0 — record is now valid. Re-ingested.'
WHERE DLQ_CATEGORY = 'SCHEMA_DRIFT'
  AND FAILED_RULE = 'schema_fingerprint_mismatch'
  AND IS_RESOLVED = FALSE
  AND ACTUAL_VALUE = (
      SELECT FINGERPRINT FROM SCHEMA_REGISTRY
      WHERE ENTITY_NAME = 'invoice' AND IS_ACTIVE = TRUE
      ORDER BY REGISTERED_AT DESC LIMIT 1
  );
```

---

## Step 7 — Cortex Code Prompt Templates

Use these exact prompt templates when invoking Cortex Code via Snowflake.

### Prompt: Full Shred Generation (L4 — Best Context)
```
You are a Snowflake SQL expert. Generate a complete set of CREATE OR REPLACE VIEW statements
to shred the VARIANT column RAW in the table RAW_FEED_STAGE.

TABLE DDL:
<paste DDL>

SAMPLE ROW (representative JSON):
<paste one full JSON record>

ENTITY MAP:
<paste entity-relationship list from Step 1>

FIELD LIST WITH TYPES AND NULLABILITY:
<paste annotated field list>

REQUIREMENTS:
1. One view per entity (root + each array = separate view)
2. Use TRY_CAST for all nullable fields
3. Use LATERAL FLATTEN with OUTER => TRUE for all arrays
4. Carry staging envelope columns (STAGE_ID, FEED_ID, SNAPSHOT_AT, LOADED_AT) on every view
5. Include parent FK on every child view
6. Include array INDEX as array_index column on every flattened view
7. Add a _is_invalid BOOLEAN column on every view with CASE logic for mandatory field nulls
8. Do NOT leave any column as VARIANT type — cast everything
9. Add a computed line_total or equivalent derived column where amounts exist
10. Handle the case where the array field itself is NULL (OUTER => TRUE handles this)

OUTPUT FORMAT:
- One SQL block per view
- Comment each section with -- ── Section Name ─────
- Views named: V_<ENTITY_NAME> for root, V_<PARENT>_<CHILD> for child tables
```

### Prompt: DLQ Rule Generation
```
Given this shredding view definition:
<paste view SQL>

Generate the INSERT INTO DLQ_FEED_RECORDS statement for this entity.
Include checks for:
1. Missing primary key
2. All mandatory fields listed here: <list fields>
3. All fields where TRY_CAST is used (detect cast failures)
4. Any business rule constraints: <list rules>

Use DLQ_CATEGORY values: PARSE_ERROR | VALIDATION_FAIL | SCHEMA_DRIFT
```

### Prompt: Schema Drift Detection
```
Given the SCHEMA_REGISTRY entry for entity '<name>':
KNOWN_KEYS: <array>
REQUIRED_KEYS: <array>

And this new JSON sample:
<paste new record>

1. List any NEW keys not in KNOWN_KEYS
2. List any REMOVED keys from KNOWN_KEYS
3. List any keys whose value type has changed
4. Recommend: BREAKING_CHANGE | ADDITIVE_CHANGE | NO_CHANGE
5. Generate the SCHEMA_REGISTRY INSERT for version bump if needed
6. Generate the updated CREATE OR REPLACE VIEW adding new fields
```

---

## Step 8 — Orchestration Task

Wire everything together with a Snowflake Task chain.

```sql
-- Root task: runs every 5 minutes, picks up new stage records
CREATE OR REPLACE TASK TASK_SHRED_FEED
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = '5 MINUTE'
    COMMENT   = 'Orchestrates JSON shredding pipeline end to end'
AS
CALL SP_ROUTE_TO_DLQ(
    (SELECT LISTAGG(DISTINCT LOAD_BATCH_ID, ',')
     FROM RAW_FEED_STAGE
     WHERE IS_PROCESSED = FALSE AND LOADED_AT >= DATEADD('minute', -10, CURRENT_TIMESTAMP()))
);

-- Child task: refresh curated tables from views (runs after root)
CREATE OR REPLACE TASK TASK_REFRESH_CURATED
    WAREHOUSE   = COMPUTE_WH
    AFTER       TASK_SHRED_FEED
AS
BEGIN
    -- Merge valid shredded data into curated tables
    INSERT INTO CURATED_INVOICES
    SELECT * FROM V_INVOICES
    WHERE _is_invalid = FALSE
      AND STAGE_ID NOT IN (SELECT STAGE_ID FROM CURATED_INVOICES);

    INSERT INTO CURATED_LINE_ITEMS
    SELECT * FROM V_INVOICE_LINE_ITEMS
    WHERE _is_invalid = FALSE
      AND STAGE_ID NOT IN (SELECT STAGE_ID FROM CURATED_LINE_ITEMS);
END;

ALTER TASK TASK_REFRESH_CURATED RESUME;
ALTER TASK TASK_SHRED_FEED RESUME;
```

---

## Step 9 — Testing Checklist

Run this checklist against every generated shredding view before promoting to production.

```sql
-- ✅ Test 1: Source row count preserved (no silent drops)
SELECT
    (SELECT COUNT(*) FROM RAW_FEED_STAGE)                   AS source_rows,
    (SELECT COUNT(DISTINCT STAGE_ID) FROM V_INVOICES)        AS shredded_root_rows,
    source_rows = shredded_root_rows                         AS test_pass;

-- ✅ Test 2: No uncast VARIANT columns in any view
-- Run this for each view — should return 0 rows
SELECT COLUMN_NAME
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME = 'V_INVOICES'
  AND DATA_TYPE = 'VARIANT'
  AND COLUMN_NAME NOT IN ('RAW');   -- RAW on staging only

-- ✅ Test 3: Child row count is >= parent row count (fan-out check)
SELECT
    (SELECT COUNT(DISTINCT invoice_id) FROM V_INVOICES)     AS parent_ids,
    (SELECT COUNT(DISTINCT invoice_id) FROM V_INVOICE_LINE_ITEMS) AS child_parent_ids,
    parent_ids = child_parent_ids                           AS referential_integrity_pass;

-- ✅ Test 4: Empty array invoices still appear in line items view
SELECT COUNT(*)
FROM V_INVOICE_LINE_ITEMS
WHERE invoice_id IN (
    SELECT invoice_id FROM V_INVOICES WHERE line_item_count = 0
);
-- Expected: same count as invoices with empty arrays (OUTER => TRUE working)

-- ✅ Test 5: DLQ has no unreviewed SCHEMA_DRIFT older than 24h
SELECT COUNT(*) AS aged_schema_drifts
FROM DLQ_FEED_RECORDS
WHERE DLQ_CATEGORY = 'SCHEMA_DRIFT'
  AND IS_RESOLVED = FALSE
  AND LOADED_AT < DATEADD('hour', -24, CURRENT_TIMESTAMP());
-- Expected: 0

-- ✅ Test 6: Validation summary shows all PASS
SELECT * FROM V_VALIDATION_SUMMARY WHERE result != 'PASS';
-- Expected: 0 rows
```

---

## Common Errors & Fixes

| Error | Cause | Fix |
|---|---|---|
| `NULL` rows disappearing from child view | `FLATTEN` without `OUTER => TRUE` | Add `OUTER => TRUE` |
| `TRY_CAST` returns NULL unexpectedly | Number stored as string with currency symbol e.g. `"$1,200"` | Pre-clean: `REGEXP_REPLACE(raw:amount::VARCHAR, '[^0-9.]', '')` then cast |
| `OBJECT_KEYS()` returns empty | Field is an array, not an object | Use `ARRAY_SIZE()` instead; guard with `TYPEOF(raw:field) = 'OBJECT'` |
| Double fan-out on grandchild | Two FLATTEN clauses multiply incorrectly | Ensure each FLATTEN references `previous_flatten.VALUE`, not `s.RAW` again |
| Schema fingerprint always drifts | Key order non-deterministic | Always use `ARRAY_SORT(OBJECT_KEYS(...))` before SHA2 |
| Duplicate rows after re-load | No dedup on STAGE_ID in curated INSERT | Add `WHERE STAGE_ID NOT IN (SELECT STAGE_ID FROM curated_table)` |
| VARIANT column in Tableau shows `[object]` | Column left as VARIANT | Cast to `::VARCHAR` or appropriate type in the view |
| `COPY INTO` rejects entire file | `ON_ERROR = ABORT_STATEMENT` (default) | Change to `ON_ERROR = 'CONTINUE'` + DLQ catches parse errors |

---

## Naming Conventions

| Object Type | Convention | Example |
|---|---|---|
| Staging table | `RAW_<DOMAIN>_STAGE` | `RAW_FEED_STAGE` |
| Shredding view (root) | `V_<ENTITY>` | `V_INVOICES` |
| Shredding view (child) | `V_<PARENT>_<CHILD>` | `V_INVOICE_LINE_ITEMS` |
| Validation view | `V_VALIDATION_<CHECK>` | `V_VALIDATION_NULL_RATES` |
| DLQ table | `DLQ_<DOMAIN>_RECORDS` | `DLQ_FEED_RECORDS` |
| Schema registry | `SCHEMA_REGISTRY` | (shared across domains) |
| Stored procedure | `SP_<ACTION>_<TARGET>` | `SP_ROUTE_TO_DLQ` |
| Task | `TASK_<ACTION>_<TARGET>` | `TASK_SHRED_FEED` |
| Curated table | `CURATED_<ENTITY>` | `CURATED_INVOICES` |
| File format | `FF_<FORMAT>_<DOMAIN>` | `FF_JSON_FEED` |
