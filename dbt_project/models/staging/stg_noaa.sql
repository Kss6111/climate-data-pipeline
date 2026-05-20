with source as (
    select * from {{ source('raw', 'RAW_NOAA') }}
)

select
    cast(date as date) as date,
    cast(temperature_max as float) as temperature_max_c,
    cast(temperature_min as float) as temperature_min_c,
    cast(precipitation as float) as precipitation_mm,
    cast(wind_speed as float) as wind_speed_m_s,
    cast(snow as float) as snow_mm,
    cast(source as varchar) as source,
    cast(raw_file_name as varchar) as raw_file_name,
    cast(ingested_at_utc as timestamp_ntz) as ingested_at_utc
from source
qualify row_number() over (partition by date order by ingested_at_utc desc) = 1
