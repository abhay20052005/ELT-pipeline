WITH condition_details AS (
    SELECT 
        PATIENT,
        "START",
        DESCRIPTION
    FROM 
        ABHAY.PUBLIC.CONDITION
)
SELECT *
FROM condition_details
