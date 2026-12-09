<<<<<<< HEAD
{{ config(materialized='view') }}

WITH temperature_history AS (

    SELECT
        *,
        LAG(PULP_TEMP_C) OVER (
            PARTITION BY CONTAINER_ID
            ORDER BY TIMESTAMP
        ) AS PREVIOUS_PULP_TEMP_C,

        LAG(TIMESTAMP) OVER (
            PARTITION BY CONTAINER_ID
            ORDER BY TIMESTAMP
        ) AS PREVIOUS_TIMESTAMP

    FROM {{ ref('stg_container_events') }}
)

SELECT
    *,
    CASE
        WHEN PREVIOUS_TIMESTAMP IS NULL
            THEN NULL

        WHEN TIMESTAMP = PREVIOUS_TIMESTAMP
            THEN NULL

        ELSE
            (
                PULP_TEMP_C - PREVIOUS_PULP_TEMP_C
            )
            /
            NULLIF(
                DATEDIFF(
                    SECOND,
                    PREVIOUS_TIMESTAMP,
                    TIMESTAMP
                ) / 3600.0,
                0
            )
    END AS TEMP_CHANGE_RATE_C_PER_HOUR
=======
{{ config(materialized='view') }}

WITH temperature_history AS (

    SELECT
        *,
        LAG(PULP_TEMP_C) OVER (
            PARTITION BY CONTAINER_ID
            ORDER BY TIMESTAMP
        ) AS PREVIOUS_PULP_TEMP_C,

        LAG(TIMESTAMP) OVER (
            PARTITION BY CONTAINER_ID
            ORDER BY TIMESTAMP
        ) AS PREVIOUS_TIMESTAMP

    FROM {{ ref('stg_container_events') }}
)

SELECT
    *,
    CASE
        WHEN PREVIOUS_TIMESTAMP IS NULL
            THEN NULL

        WHEN TIMESTAMP = PREVIOUS_TIMESTAMP
            THEN NULL

        ELSE
            (
                PULP_TEMP_C - PREVIOUS_PULP_TEMP_C
            )
            /
            NULLIF(
                DATEDIFF(
                    SECOND,
                    PREVIOUS_TIMESTAMP,
                    TIMESTAMP
                ) / 3600.0,
                0
            )
    END AS TEMP_CHANGE_RATE_C_PER_HOUR
>>>>>>> 748726a (arbitrage risk ananlysis datashboard)
FROM temperature_history