SELECT
    he.ID AS PATIENT_ID,
    he."FIRST" || ' ' || he."LAST" AS PATIENT_NAME,
    he.SSN,
    he.ADDRESS,
    he.GENDER,
    he.CITY,
    he.STATE,
    he.ZIP,
    he.HEALTHCARE_EXPENSES,
    he.HEALTHCARE_COVERAGE,
    he.difference,
    he.cumulative_total_cost,
    he.cumulative_payer_coverage,
    he.cumulative_out_of_pocket,
    lc.LATEST_CONDITION
FROM {{ ref('cummulative_cost') }} AS he
LEFT JOIN {{ ref('latest') }} AS lc
    ON he.ID = lc.ID
