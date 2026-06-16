WITH patient AS (
    SELECT 
        ID,
        "FIRST",
        "LAST",
        SSN,
        "ADDRESS",
        GENDER,
        CITY,
        "STATE",
        ZIP,
        HEALTHCARE_EXPENSES,
        HEALTHCARE_COVERAGE
    FROM
        {{ ref('firsttable') }}
),
condition AS (
    SELECT 
        PATIENT,
        "START",
        "DESCRIPTION",
        ROW_NUMBER() OVER (PARTITION BY PATIENT
                           ORDER BY "START" DESC) AS rn
    FROM 
        {{ ref('thirdtable') }}
)
SELECT
    p.ID,
    p."FIRST",
    p."LAST",
    p.SSN,
    p.ADDRESS,
    p.GENDER,
    p.CITY,
    p.STATE,
    p.ZIP,
    p.HEALTHCARE_EXPENSES,
    p.HEALTHCARE_COVERAGE,
    c.DESCRIPTION AS LATEST_CONDITION
FROM patient AS p
LEFT JOIN condition AS c
    ON p.ID = c.PATIENT AND c.rn = 1
