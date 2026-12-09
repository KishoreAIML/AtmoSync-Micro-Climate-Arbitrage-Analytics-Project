<<<<<<< HEAD
{{ config(materialized='view') }}

SELECT
    *,

    ESTIMATED_TIME_TO_SPOIL_HOURS
        - ESTIMATED_TRAVEL_TIME_HOURS
        AS SPOILAGE_SAFETY_MARGIN_HOURS,

    CASE

        WHEN PULP_TEMP_C >= SPOILAGE_THRESHOLD_C
            THEN 'CRITICAL'

        WHEN ESTIMATED_TIME_TO_SPOIL_HOURS
             <= ESTIMATED_TRAVEL_TIME_HOURS
            THEN 'HIGH'

        WHEN TEMPERATURE_DRIFT_FLAG = TRUE
            THEN 'MEDIUM'

        ELSE 'LOW'

    END AS SPOILAGE_RISK

=======
{{ config(materialized='view') }}

SELECT
    *,

    ESTIMATED_TIME_TO_SPOIL_HOURS
        - ESTIMATED_TRAVEL_TIME_HOURS
        AS SPOILAGE_SAFETY_MARGIN_HOURS,

    CASE

        WHEN PULP_TEMP_C >= SPOILAGE_THRESHOLD_C
            THEN 'CRITICAL'

        WHEN ESTIMATED_TIME_TO_SPOIL_HOURS
             <= ESTIMATED_TRAVEL_TIME_HOURS
            THEN 'HIGH'

        WHEN TEMPERATURE_DRIFT_FLAG = TRUE
            THEN 'MEDIUM'

        ELSE 'LOW'

    END AS SPOILAGE_RISK

>>>>>>> 748726a (arbitrage risk ananlysis datashboard)
FROM {{ ref('int_market_travel_time') }}