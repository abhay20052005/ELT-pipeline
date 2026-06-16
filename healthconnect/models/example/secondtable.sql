WITH encounter_cte AS (
    SELECT
        PATIENT,
        TOTAL_CLAIM_COST,
        PAYER_COVERAGE
    FROM 
        ABHAY.PUBLIC.ENCOUNTER
)
SELECT * FROM encounter_cte