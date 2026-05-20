with common_dates as (
    select om.date
    from {{ ref('stg_open_meteo') }} om
    inner join {{ ref('stg_nasa_power') }} np on om.date = np.date
    inner join {{ ref('stg_noaa') }} noaa on om.date = noaa.date
),

joined as (
    select
        d.date,

        om.temperature_max_c as open_meteo_temperature_max_c,
        np.temperature_max_c as nasa_power_temperature_max_c,
        noaa.temperature_max_c as noaa_temperature_max_c,

        om.temperature_min_c as open_meteo_temperature_min_c,
        np.temperature_min_c as nasa_power_temperature_min_c,
        noaa.temperature_min_c as noaa_temperature_min_c,

        om.precipitation_mm as open_meteo_precipitation_mm,
        np.precipitation_mm as nasa_power_precipitation_mm,
        noaa.precipitation_mm as noaa_precipitation_mm,

        om.soil_moisture_0_to_7cm,
        om.evapotranspiration_mm,
        om.solar_radiation_mj_m2 as open_meteo_solar_radiation_mj_m2,
        np.solar_radiation_kwh_m2 as nasa_power_solar_radiation_kwh_m2,
        np.relative_humidity_pct,
        coalesce(np.wind_speed_m_s, noaa.wind_speed_m_s) as wind_speed_m_s,
        noaa.snow_mm,

        iff(om.date is not null, 1, 0)
            + iff(np.date is not null, 1, 0)
            + iff(noaa.date is not null, 1, 0) as source_completeness_score
    from common_dates d
    inner join {{ ref('stg_open_meteo') }} om on d.date = om.date
    inner join {{ ref('stg_nasa_power') }} np on d.date = np.date
    inner join {{ ref('stg_noaa') }} noaa on d.date = noaa.date
),

reconciled as (
    select
        *,
        (
            coalesce(open_meteo_temperature_max_c, 0)
            + coalesce(nasa_power_temperature_max_c, 0)
            + coalesce(noaa_temperature_max_c, 0)
        ) / nullif(
            iff(open_meteo_temperature_max_c is not null, 1, 0)
            + iff(nasa_power_temperature_max_c is not null, 1, 0)
            + iff(noaa_temperature_max_c is not null, 1, 0),
            0
        ) as unified_temperature_max_c,

        (
            coalesce(open_meteo_temperature_min_c, 0)
            + coalesce(nasa_power_temperature_min_c, 0)
            + coalesce(noaa_temperature_min_c, 0)
        ) / nullif(
            iff(open_meteo_temperature_min_c is not null, 1, 0)
            + iff(nasa_power_temperature_min_c is not null, 1, 0)
            + iff(noaa_temperature_min_c is not null, 1, 0),
            0
        ) as unified_temperature_min_c,

        (
            coalesce(open_meteo_precipitation_mm, 0)
            + coalesce(nasa_power_precipitation_mm, 0)
            + coalesce(noaa_precipitation_mm, 0)
        ) / nullif(
            iff(open_meteo_precipitation_mm is not null, 1, 0)
            + iff(nasa_power_precipitation_mm is not null, 1, 0)
            + iff(noaa_precipitation_mm is not null, 1, 0),
            0
        ) as unified_precipitation_mm
    from joined
)

select
    *,
    greatest(
        coalesce(open_meteo_temperature_max_c, -999),
        coalesce(nasa_power_temperature_max_c, -999),
        coalesce(noaa_temperature_max_c, -999)
    ) - least(
        coalesce(open_meteo_temperature_max_c, 999),
        coalesce(nasa_power_temperature_max_c, 999),
        coalesce(noaa_temperature_max_c, 999)
    ) > 2 as temperature_max_disagreement_flag,
    greatest(
        coalesce(open_meteo_temperature_min_c, -999),
        coalesce(nasa_power_temperature_min_c, -999),
        coalesce(noaa_temperature_min_c, -999)
    ) - least(
        coalesce(open_meteo_temperature_min_c, 999),
        coalesce(nasa_power_temperature_min_c, 999),
        coalesce(noaa_temperature_min_c, 999)
    ) > 2 as temperature_min_disagreement_flag
from reconciled
