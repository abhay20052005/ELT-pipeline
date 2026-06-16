WITH hashed_ AS (
    SELECT
        SHA2(PATIENT_ID, 256) AS HASHED_ID,
        cumulative_total_cost,
        cumulative_payer_coverage,
        cumulative_out_of_pocket,
        difference,
        LATEST_CONDITION
    FROM {{ ref('output') }}
)
SELECT *
FROM hashed_
