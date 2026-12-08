
{{ config(materialized='table') }}

SELECT
    *
FROM {{ ref('int_spoilage_arbitrage') }}