<<<<<<< HEAD
{{ config(materialized='view') }}

SELECT
    *,
    DISTANCE_TO_MARKET_KM / 40.0
        AS ESTIMATED_TRAVEL_TIME_HOURS

=======
{{ config(materialized='view') }}

SELECT
    *,
    DISTANCE_TO_MARKET_KM / 40.0
        AS ESTIMATED_TRAVEL_TIME_HOURS

>>>>>>> 748726a (arbitrage risk ananlysis datashboard)
FROM {{ ref('int_market_distance') }}