with base as (
    select
        *,
        (temperature_max_c + temperature_min_c) / 2 as temperature_mean_c
    from {{ ref('mart_climate_daily') }}
),

features as (
    select
        date,
        temperature_max_c,
        temperature_min_c,
        temperature_mean_c,
        precipitation_mm,
        soil_moisture_0_to_7cm,
        solar_radiation_mj_m2,
        evapotranspiration_mm,
        wind_speed_m_s,
        greatest(temperature_mean_c - 10, 0) as growing_degree_days_base_10c,
        temperature_max_c >= 35 as heat_stress_flag,
        temperature_min_c <= 0 as cold_stress_flag,
        precipitation_mm = 0 as dry_day_flag,
        precipitation_mm >= 10 as wet_day_flag,
        avg(temperature_mean_c) over (
            order by date rows between 6 preceding and current row
        ) as rolling_7d_temperature_mean_c,
        avg(temperature_mean_c) over (
            order by date rows between 13 preceding and current row
        ) as rolling_14d_temperature_mean_c,
        sum(precipitation_mm) over (
            order by date rows between 6 preceding and current row
        ) as rolling_7d_precipitation_mm,
        sum(precipitation_mm) over (
            order by date rows between 13 preceding and current row
        ) as rolling_14d_precipitation_mm,
        avg(soil_moisture_0_to_7cm) over (
            order by date rows between 6 preceding and current row
        ) as rolling_7d_soil_moisture_0_to_7cm,
        sum(greatest(temperature_mean_c - 10, 0)) over (
            order by date rows between 6 preceding and current row
        ) as rolling_7d_growing_degree_days_base_10c,
        avg(precipitation_mm) over (
            order by date rows between 29 preceding and 1 preceding
        ) as trailing_30d_avg_precipitation_mm
    from base
),

spell_groups as (
    select
        *,
        sum(iff(dry_day_flag, 0, 1)) over (order by date) as dry_spell_group,
        sum(iff(wet_day_flag, 0, 1)) over (order by date) as wet_spell_group
    from features
)

select
    date,
    temperature_max_c,
    temperature_min_c,
    temperature_mean_c,
    precipitation_mm,
    soil_moisture_0_to_7cm,
    solar_radiation_mj_m2,
    evapotranspiration_mm,
    wind_speed_m_s,
    growing_degree_days_base_10c,
    heat_stress_flag,
    cold_stress_flag,
    dry_day_flag,
    wet_day_flag,
    rolling_7d_temperature_mean_c,
    rolling_14d_temperature_mean_c,
    rolling_7d_precipitation_mm,
    rolling_14d_precipitation_mm,
    rolling_7d_soil_moisture_0_to_7cm,
    rolling_7d_growing_degree_days_base_10c,
    precipitation_mm - trailing_30d_avg_precipitation_mm as precipitation_anomaly_vs_30d_mm,
    iff(
        dry_day_flag,
        row_number() over (partition by dry_spell_group order by date),
        0
    ) as dry_spell_length_days,
    iff(
        wet_day_flag,
        row_number() over (partition by wet_spell_group order by date),
        0
    ) as wet_spell_length_days
from spell_groups
