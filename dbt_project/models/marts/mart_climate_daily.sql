with base as (
    select * from {{ ref('int_climate_unified') }}
),

flagged as (
    select
        date,
        unified_temperature_max_c as temperature_max_c,
        unified_temperature_min_c as temperature_min_c,
        unified_precipitation_mm as precipitation_mm,
        soil_moisture_0_to_7cm,
        coalesce(open_meteo_solar_radiation_mj_m2, nasa_power_solar_radiation_kwh_m2 * 3.6) as solar_radiation_mj_m2,
        evapotranspiration_mm,
        wind_speed_m_s,
        avg((unified_temperature_max_c + unified_temperature_min_c) / 2)
            over (order by date rows between 6 preceding and current row) as rolling_7d_avg_temperature_c,
        avg(unified_precipitation_mm)
            over (order by date rows between 6 preceding and current row) as rolling_7d_avg_precipitation_mm,
        unified_temperature_max_c > 35 as extreme_heat_flag,
        unified_temperature_min_c < 0 as extreme_cold_flag,
        unified_precipitation_mm > 25 as extreme_precipitation_flag,
        source_completeness_score,
        temperature_max_disagreement_flag,
        temperature_min_disagreement_flag,
        open_meteo_temperature_max_c,
        nasa_power_temperature_max_c,
        noaa_temperature_max_c,
        open_meteo_temperature_min_c,
        nasa_power_temperature_min_c,
        noaa_temperature_min_c,
        open_meteo_precipitation_mm,
        nasa_power_precipitation_mm,
        noaa_precipitation_mm
    from base
),

events as (
    select
        *,
        max(
            case
                when extreme_heat_flag or extreme_cold_flag or extreme_precipitation_flag then date
            end
        ) over (order by date rows between unbounded preceding and current row) as last_extreme_event_date
    from flagged
)

select
    *,
    datediff(day, last_extreme_event_date, date) as days_since_last_extreme_event
from events
