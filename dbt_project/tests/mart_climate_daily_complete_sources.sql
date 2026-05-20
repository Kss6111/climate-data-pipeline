select *
from {{ ref('mart_climate_daily') }}
where source_completeness_score <> 3
