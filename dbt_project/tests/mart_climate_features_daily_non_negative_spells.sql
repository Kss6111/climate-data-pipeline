select *
from {{ ref('mart_climate_features_daily') }}
where dry_spell_length_days < 0
   or wet_spell_length_days < 0
   or growing_degree_days_base_10c < 0
