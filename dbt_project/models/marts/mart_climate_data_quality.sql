with source_profiles as (
    select
        'open_meteo' as source_name,
        min(date) as min_date,
        max(date) as max_date,
        count(*) as row_count,
        count_if(temperature_max_c is null) as null_temperature_max_count,
        count_if(temperature_min_c is null) as null_temperature_min_count,
        count_if(precipitation_mm is null) as null_precipitation_count
    from {{ ref('stg_open_meteo') }}

    union all

    select
        'nasa_power' as source_name,
        min(date) as min_date,
        max(date) as max_date,
        count(*) as row_count,
        count_if(temperature_max_c is null) as null_temperature_max_count,
        count_if(temperature_min_c is null) as null_temperature_min_count,
        count_if(precipitation_mm is null) as null_precipitation_count
    from {{ ref('stg_nasa_power') }}

    union all

    select
        'noaa' as source_name,
        min(date) as min_date,
        max(date) as max_date,
        count(*) as row_count,
        count_if(temperature_max_c is null) as null_temperature_max_count,
        count_if(temperature_min_c is null) as null_temperature_min_count,
        count_if(precipitation_mm is null) as null_precipitation_count
    from {{ ref('stg_noaa') }}
),

mart_profile as (
    select
        min(date) as common_window_start,
        max(date) as common_window_end,
        count(*) as common_window_days,
        count_if(source_completeness_score = 3) as complete_three_source_days,
        count_if(temperature_max_disagreement_flag) as temperature_max_disagreement_days,
        count_if(temperature_min_disagreement_flag) as temperature_min_disagreement_days,
        count_if(soil_moisture_0_to_7cm is not null) as soil_moisture_available_days
    from {{ ref('mart_climate_daily') }}
)

select
    sp.source_name,
    sp.min_date,
    sp.max_date,
    sp.row_count,
    greatest(datediff(day, sp.max_date, mp.common_window_end), 0) as source_lag_days_vs_common_window_end,
    greatest(datediff(day, mp.common_window_end, sp.max_date), 0) as unused_newer_days_beyond_common_window,
    sp.null_temperature_max_count,
    sp.null_temperature_min_count,
    sp.null_precipitation_count,
    mp.common_window_start,
    mp.common_window_end,
    mp.common_window_days,
    mp.complete_three_source_days,
    round(mp.complete_three_source_days / nullif(mp.common_window_days, 0), 4) as completeness_rate,
    mp.temperature_max_disagreement_days,
    mp.temperature_min_disagreement_days,
    mp.soil_moisture_available_days,
    round(mp.soil_moisture_available_days / nullif(mp.common_window_days, 0), 4) as soil_moisture_availability_rate
from source_profiles sp
cross join mart_profile mp
