-- Every department, class and location, keyed (dimension_type, value).

select
  id                                         as external_id,
  dimension_type,
  coalesce(nullif(trim(fullname), ''), name) as name,
  id                                         as value
from {{ ref('stg_ns_segments') }}
