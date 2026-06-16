WITH patient_details AS (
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
        ABHAY.PUBLIC.PATIENT
)
SELECT *
FROM patient_details
