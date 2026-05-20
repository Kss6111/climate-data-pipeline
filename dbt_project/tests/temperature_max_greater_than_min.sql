select *
from {{ ref('mart_climate_daily') }}
where temperature_max_c <= temperature_min_c
