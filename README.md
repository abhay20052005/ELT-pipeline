# Health-Connect

This is an ELT pipeline which has been made by using dbt + Snowflake which migrates through Synthetic Synthea Patient Data into an analytics platform which has been governed and all the workflow is connected through cloud platforms. It builds a **Master Patient View** where relational databases are connected in this order and it also enforces a **PII masking layer** with consistent **HASHED ID** and is designed in an **IDEMPOTENT** manner.

## 1. Architecture & Lineage

The pipeline follows a staging → transform → serve → secure flow. Each `.sql`
file is a single, modular dbt model that depends on upstream models via
`{{ ref() }}`, producing a clear, auditable lineage graph.

```
                 ┌────────────────────────────────────────────┐
  Raw CSVs  ───► │ data.sql  (load: PATIENT, ENCOUNTER,         │
 (Synthea)       │           OBSERVATION, CONDITION)            │
                 └────────────────────────────────────────────┘
                                    │
        ┌───────────────────────────┼───────────────────────────┐
        ▼                           ▼                           ▼
  firsttable (patient)      secondtable (encounter)      thirdtable (condition)
        │                           │                           │
        ├───────────────┐           │           ┌───────────────┤
        ▼               ▼           ▼           ▼               ▼
   latest (latest   cummulative_cost (cumulative encounter costs)
   condition)            │
        │                │
        └──────┬─────────┘
               ▼
            output  (Master Patient View: patient + latest condition + costs)
               │
               ▼
            hashed  (SHA2 hashed ID + analytical columns, PII removed)
               │
               ▼
            masking (SECURE view + masking policy + DATA_SCIENTIST role)
```

**Why this structure?**
- **Modularity:** Each transform lives in its own model, so a change to one step
  (e.g. cost logic) never risks breaking unrelated logic. This is the opposite of
  a single monolithic script and makes the code maintainable and testable.
- **Lineage:** Using `{{ ref() }}` lets dbt build a dependency DAG, run models in
  the correct order, and visualize how data flows end-to-end.

## Task 1 — Complex Joins (Master Patient View)

From the data we were given four files PATIENTS , ENCOUNTERS , CONDITIONS , OBSERVATIONS and we have joined them in complex form in order to get our desired output

### Most recent medical condition
We use a window function rather than a `GROUP BY` + `MAX(date)` subquery:

```sql
ROW_NUMBER() OVER (PARTITION BY PATIENT ORDER BY "START" DESC) AS rn
... WHERE rn = 1
```

**Why `ROW_NUMBER()`?** 

It guarantees exactly **one** row per patient (the latest condition record) even if multiple conditions have the same date, preventing duplicate patient records in the final output.

### Cumulative cost of historical encounters

```sql
SUM(TOTAL_CLAIM_COST)                      AS cumulative_total_cost,
SUM(PAYER_COVERAGE)                        AS cumulative_payer_coverage,
SUM(TOTAL_CLAIM_COST) - SUM(PAYER_COVERAGE) AS cumulative_out_of_pocket
```

**Why these columns?**

`TOTAL_CLAIM_COST` represents the total medical cost for all patient encounters, `PAYER_COVERAGE` represents the amount paid by the insurance provider, and the difference shows how much the patient paid from their own pocket.

### Why LEFT JOIN (not INNER)

The Master Patient View uses `LEFT JOIN` from `PATIENT`:

```sql
FROM patient AS p
LEFT JOIN latest_condition  AS lc ON p.ID = lc.PATIENT
LEFT JOIN encounter_costs   AS ec ON p.ID = ec.PATIENT
```

**Why?**

Every patient should be included in the master view, even if they do not yet have any condition records or encounter records. Using an `INNER JOIN` would exclude such patients and result in an incomplete patient list.


## Task 2 — Security / PII Anonymization

This task is solved with two layers that include `hashed.sql` and `masking.sql`

### Layer A — The Hashed ID (`hashed.sql`)
```sql
SHA2(PATIENT_ID, 256) AS HASHED_ID
```

**Why hashing, and why SHA2-256?**

* **Always gives the same result:** The same patient ID will always generate the same hash value. This allows researchers to connect a patient's records from different tables without seeing the actual patient ID.
* **Cannot be converted back:** The hash is a one-way value, which means the original patient ID cannot be recovered from it. This helps protect patient privacy.
* **Very secure:** SHA-256 creates unique hash values, making it extremely unlikely that two different patients will get the same hash.
* **Why use a hash instead of removing the ID completely?** Researchers still need a way to link a patient's records across different datasets. The hashed ID provides a consistent identifier while keeping the patient's real identity hidden.


### Layer B — Masking Policy + Role (`masking.sql`)
```sql
CREATE MASKING POLICY pii_string_mask AS (val STRING) RETURNS STRING ->
  CASE WHEN CURRENT_ROLE() IN ('ACCOUNTADMIN') THEN val ELSE 'MASKED' END;

ALTER TABLE PATIENT MODIFY COLUMN "FIRST"  SET MASKING POLICY pii_string_mask;
ALTER TABLE PATIENT MODIFY COLUMN "LAST"   SET MASKING POLICY pii_string_mask;
ALTER TABLE PATIENT MODIFY COLUMN SSN      SET MASKING POLICY pii_string_mask;
ALTER TABLE PATIENT MODIFY COLUMN ADDRESS  SET MASKING POLICY pii_string_mask;
```

**Why a masking policy and not just "don't select the columns?**

* **Protection at the database level:** The masking policy is applied directly to the sensitive columns. Even if someone accesses the original patient table, fields such as Name, SSN, and Address will appear as `MASKED`.
* **More secure than hiding columns in a view:** If sensitive columns are simply removed from a view, users with access to the underlying table can still see them. A masking policy protects the data even when the table is accessed directly.
* **Access based on user role:** The `CURRENT_ROLE()` function checks the user's role before showing data.
* **Different users see different data:** Admin users can see the actual values when needed, while data scientists and other users only see the masked versions of the sensitive information.


**Why a dedicated `DATA_SCIENTIST` role + SECURE view?**

* Data scientists can access only the `RESEARCH_VIEW`, which contains the hashed patient ID and other data needed for analysis, but does not contain any personal information such as Name, SSN, or Address.
* The view is created as a `SECURE VIEW`, which hides the underlying SQL code and table structure from users.
* This provides an extra layer of security and prevents users from understanding how the sensitive data is stored.
* The setup can be easily tested by switching to the `DATA_SCIENTIST` role and checking that no personal or sensitive patient information is visible.



## Task 3 — Schema Evolution & Idempotency

In data.sql we have all these queries mentioned and I have extracted all of this from there explaining in detail all my error handlings how i have handled them

### Idempotent table creation

**What does this means :** Re-running the pipeline must never drop or error on existing tables.

```sql
CREATE TABLE IF NOT EXISTS PATIENT ( ... );
```
**How?** 
makes DDL safe to run repeatedly.

### Idempotent loading (the "partitioning"/reload strategy)

```sql
TRUNCATE TABLE IF EXISTS PATIENT;
COPY INTO PATIENT FROM ... ;
```
**How** 

* This project uses a **full refresh** approach because it is simple and ensures correct results.
* Before loading new data, the existing data is removed using `TRUNCATE`, so every run starts with a clean table.
* This guarantees that the output is the **same every time the pipeline runs**.
* It also prevents problems such as duplicate records or incorrect data caused by loading the same file multiple times.
* Without truncating the table first, running `COPY INTO` again could load the same data twice and create duplicates.
* For very large datasets, an incremental load or `MERGE` strategy would be more efficient.
* For this project and data size, a full refresh provides the best balance between **accuracy, simplicity, and reliability**.


### Graceful handling of new fields (e.g. "Vaccination Status")
```sql
ALTER TABLE PATIENT SET ENABLE_SCHEMA_EVOLUTION = TRUE;

COPY INTO PATIENT FROM ...
  MATCH_BY_COLUMN_NAME = 'CASE_INSENSITIVE'
  ON_ERROR = 'CONTINUE';
```
**How?**

* `ENABLE_SCHEMA_EVOLUTION = TRUE` — If a new column is added to the source file in the future, Snowflake automatically adds it to the table and continues loading the data.
* `MATCH_BY_COLUMN_NAME = 'CASE_INSENSITIVE'` — Snowflake matches data using column names instead of column positions, so changes in column order or letter case do not cause problems.
* `ON_ERROR = 'CONTINUE'` + `ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE` — If some rows have errors or the number of columns changes, Snowflake skips the problematic records and continues loading the remaining data instead of stopping the entire load process.


### Dead Letter Queue

```sql
CREATE TABLE IF NOT EXISTS LOAD_ERRORS ( TABLE_NAME, FILE_NAME, ROW_NUMBER, ERROR_MESSAGE, LOGGED_AT );

INSERT INTO LOAD_ERRORS
SELECT 'PATIENT', FILE, LINE, ERROR
FROM TABLE(VALIDATE(PATIENT, JOB_ID => '_last'));
```
**How?** 

From this sql query we have extracted the logic that `ON_ERROR = 'CONTINUE'` skips bad rows but it will lose them silently. 
`VALIDATE()` function catches every rejected queue and store it in logs.
`LOAD_ERRORS` table is a **Dead Letter Queue** in order to store failed records and can be reviewed and reprocessed rather than just deleting.


## File Reference

| File | Purpose |
|------|---------|
| `data.sql` | Load all the data and creates tables if doesn't exist |
| `firsttable.sql` | Patient details selected value model|
| `secondtable.sql` | Encounter selected value model |
| `thirdtable.sql` | Condition selected value model |
| `cummulative_cost.sql` | Cumulative encounter costs for every patient | combines (firsttable and secondtable ) |
| `latestcondition.sql` | Most recent condition of every patient | combines (firsttable and thirdtable) |
| `output.sql` | gives output for every patient and its cumulative cost and latest condition |
| `hashed.sql` | Applies hashing on output so that data scientist can't see |
| `masking.sql` | Masking Policy is applied on hashed so that datascient can't recover SSN , Name and address |



## How to Run


```bash

# save this file as a folder named
#   dbt_workspace

# This will load our data for analysis and if it is already there it will show us 
# Run this in snowflake

data.sql

# Run this command in order to run and store all the analytical views 
# Run this in command prompt 

dbt run 


```


## Why dbt + Snowflake SQL

The dataset has a lot of connected data and is quite large. Using **dbt with Snowflake SQL** is a good choice because it makes data transformation easy, shows how data is connected through lineage, allows testing, and provides security features like access control and data protection.

