
{{ config(materialized='view') }}

WITH temperature_history AS (

    SELECT
        EVENT_ID,
        CONTAINER_ID,
        TIMESTAMP,
        CARGO_NAME,
        PULP_TEMP_C,
        TARGET_TEMP_C,
        LAG(PULP_TEMP_C) OVER (
            PARTITION BY CONTAINER_ID
            ORDER BY TIMESTAMP, EVENT_ID
        ) AS PREVIOUS_PULP_TEMP_C,

        LAG(TIMESTAMP) OVER (
            PARTITION BY CONTAINER_ID
            ORDER BY TIMESTAMP, EVENT_ID
        ) AS PREVIOUS_TIMESTAMP

    FROM {{ ref('stg_container_events') }}

)

SELECT
    EVENT_ID,
    CONTAINER_ID,
    TIMESTAMP,
    CARGO_NAME,
    PULP_TEMP_C,
    TARGET_TEMP_C,
    PREVIOUS_PULP_TEMP_C,
    PREVIOUS_TIMESTAMP,

    PULP_TEMP_C - PREVIOUS_PULP_TEMP_C
        AS TEMP_CHANGE_C,

    CASE
        WHEN PREVIOUS_TIMESTAMP IS NULL THEN NULL

        WHEN DATEDIFF(
            SECOND,
            PREVIOUS_TIMESTAMP,
            TIMESTAMP
        ) = 0 THEN NULL

        ELSE
            (PULP_TEMP_C - PREVIOUS_PULP_TEMP_C)
            /
            NULLIF(
                DATEDIFF(
                    SECOND,
                    PREVIOUS_TIMESTAMP,
                    TIMESTAMP
                ) / 3600.0,
                0
            )
    END AS TEMP_CHANGE_RATE_C_PER_HOUR,

    CASE
        WHEN PULP_TEMP_C > TARGET_TEMP_C THEN TRUE
        ELSE FALSE
    END AS TEMPERATURE_DRIFT_FLAG

FROM temperature_history