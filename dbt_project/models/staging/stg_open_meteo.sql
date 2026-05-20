with source as (
    select * from {{ source('raw', 'RAW_OPEN_METEO') }}
)

select
    cast(date as date) as date,
    cast(temperature_2m_max as float) as temperature_max_c,
    cast(temperature_2m_min as float) as temperature_min_c,
    cast(precipitation_sum as float) as precipitation_mm,
    cast(soil_moisture_0_to_7cm as float) as soil_moisture_0_to_7cm,
    cast(et0_fao_evapotranspiration as float) as evapotranspiration_mm,
    cast(shortwave_radiation_sum as float) as solar_radiation_mj_m2,
    cast(source as varchar) as source,
    cast(raw_file_name as varchar) as raw_file_name,
    cast(ingested_at_utc as timestamp_ntz) as ingested_at_utc
from source
where temperature_2m_max is not null
  and temperature_2m_min is not null
qualify row_number() over (partition by date order by ingested_at_utc desc) = 1
