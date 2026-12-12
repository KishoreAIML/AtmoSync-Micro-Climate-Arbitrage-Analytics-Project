<<<<<<< HEAD
{{ config(materialized='table') }}

SELECT
    *,

    CASE

        WHEN SPOILAGE_RISK = 'CRITICAL'
            THEN 'URGENT DIVERSION'

        WHEN SPOILAGE_SAFETY_MARGIN_HOURS < 0
            THEN 'DIVERSION REQUIRED'

        WHEN SPOILAGE_SAFETY_MARGIN_HOURS <= 2
            THEN 'HIGH PRIORITY'

        WHEN SPOILAGE_SAFETY_MARGIN_HOURS <= 6
            THEN 'MONITOR'

        ELSE 'SAFE DELIVERY'

    END AS ARBITRAGE_RECOMMENDATION

=======
{{ config(materialized='table') }}

SELECT
    *,

    CASE

        WHEN SPOILAGE_RISK = 'CRITICAL'
            THEN 'URGENT DIVERSION'

        WHEN SPOILAGE_SAFETY_MARGIN_HOURS < 0
            THEN 'DIVERSION REQUIRED'

        WHEN SPOILAGE_SAFETY_MARGIN_HOURS <= 2
            THEN 'HIGH PRIORITY'

        WHEN SPOILAGE_SAFETY_MARGIN_HOURS <= 6
            THEN 'MONITOR'

        ELSE 'SAFE DELIVERY'

    END AS ARBITRAGE_RECOMMENDATION

>>>>>>> 748726a (arbitrage risk ananlysis datashboard)
FROM {{ ref('int_spoilage_risk') }}