select *
from {{ ref('mart_climate_daily') }}
where precipitation_mm < 0
