{{ config(materialized='view') }}

SELECT
    *,
    DISTANCE_TO_MARKET_KM / 40.0
        AS ESTIMATED_TRAVEL_TIME_HOURS
FROM {{ ref('int_market_distance') }}
