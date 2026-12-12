<<<<<<< HEAD

{{ config(materialized='table') }}

SELECT
    *
=======

{{ config(materialized='table') }}

SELECT
    *
>>>>>>> 748726a (arbitrage risk ananlysis datashboard)
FROM {{ ref('int_spoilage_arbitrage') }}