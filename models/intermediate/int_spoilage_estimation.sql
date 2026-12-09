<<<<<<< HEAD
{{ config(materialized='view') }}

SELECT
    *,
    TARGET_TEMP_C + 5
        AS SPOILAGE_THRESHOLD_C,
    CASE
        WHEN PULP_TEMP_C >= TARGET_TEMP_C + 5
            THEN 0

        WHEN TEMP_CHANGE_RATE_C_PER_HOUR > 0
            THEN
                (
                    (TARGET_TEMP_C + 5) - PULP_TEMP_C
                )
                /
                TEMP_CHANGE_RATE_C_PER_HOUR
        ELSE NULL
    END AS ESTIMATED_TIME_TO_SPOIL_HOURS

FROM {{ ref('int_temperature_trends') }}




























=======
{{ config(materialized='view') }}

SELECT
    *,
    TARGET_TEMP_C + 5
        AS SPOILAGE_THRESHOLD_C,
    CASE
        WHEN PULP_TEMP_C >= TARGET_TEMP_C + 5
            THEN 0

        WHEN TEMP_CHANGE_RATE_C_PER_HOUR > 0
            THEN
                (
                    (TARGET_TEMP_C + 5) - PULP_TEMP_C
                )
                /
                TEMP_CHANGE_RATE_C_PER_HOUR
        ELSE NULL
    END AS ESTIMATED_TIME_TO_SPOIL_HOURS

FROM {{ ref('int_temperature_trends') }}




























>>>>>>> 748726a (arbitrage risk ananlysis datashboard)
