<<<<<<< HEAD
{{ config(materialized='view') }}

SELECT
    *,

    6371 * 2 * ASIN(
        SQRT(

            POWER(
                SIN(
                    RADIANS(
                        DEST_LAT - LATITUDE
                    ) / 2
                ),
                2
            )

            +

            COS(RADIANS(LATITUDE))
            *

            COS(RADIANS(DEST_LAT))
            *
            POWER(
                SIN(
                    RADIANS(
                        DEST_LON - LONGITUDE
                    ) / 2
                ),
                2
            )
        )
    ) AS DISTANCE_TO_MARKET_KM

FROM {{ ref('int_spoilage_estimation') }}


=======
{{ config(materialized='view') }}

SELECT
    *,

    6371 * 2 * ASIN(
        SQRT(

            POWER(
                SIN(
                    RADIANS(
                        DEST_LAT - LATITUDE
                    ) / 2
                ),
                2
            )

            +

            COS(RADIANS(LATITUDE))
            *

            COS(RADIANS(DEST_LAT))
            *
            POWER(
                SIN(
                    RADIANS(
                        DEST_LON - LONGITUDE
                    ) / 2
                ),
                2
            )
        )
    ) AS DISTANCE_TO_MARKET_KM

FROM {{ ref('int_spoilage_estimation') }}


>>>>>>> 748726a (arbitrage risk ananlysis datashboard)
