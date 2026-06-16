WITH patient_details AS (
    SELECT 
        ID,
        "FIRST",
        "LAST",
        SSN,
        ADDRESS,
        GENDER,
        CITY,
        STATE,
        ZIP,
        HEALTHCARE_EXPENSES,
        HEALTHCARE_COVERAGE
    FROM
        {{ ref('firsttable') }}
),
encounter_costs AS (
    SELECT
        PATIENT,
        SUM(TOTAL_CLAIM_COST) AS cumulative_total_cost,
        SUM(PAYER_COVERAGE) AS cumulative_payer_coverage,
        SUM(TOTAL_CLAIM_COST) - SUM(PAYER_COVERAGE) AS cumulative_out_of_pocket
    FROM 
        {{ ref('secondtable') }}
    GROUP BY PATIENT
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
    p.HEALTHCARE_EXPENSES - p.HEALTHCARE_COVERAGE AS difference,
    ec.cumulative_total_cost,
    ec.cumulative_payer_coverage,
    ec.cumulative_out_of_pocket
FROM patient_details AS p
LEFT JOIN encounter_costs AS ec
    ON p.ID = ec.PATIENT
