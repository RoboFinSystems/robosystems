-- The entity the books belong to: the chosen subsidiary, or the top-level
-- one. An account without OneWorld has none, and the entity keeps its name.

with subsidiaries as (
  select * from {{ ref('stg_ns_subsidiaries') }}
  where not is_elimination
)

select
  id,
  name                                       as company_name,
  cast(null as varchar)                      as legal_name,
  cast(null as varchar)                      as address_line1,
  cast(null as varchar)                      as city,
  cast(null as varchar)                      as state,
  cast(null as varchar)                      as postal_code,
  country,
  cast(null as varchar)                      as phone,
  cast(null as varchar)                      as website
from subsidiaries
{% if var('subsidiary_id', '') %}
where id = '{{ var("subsidiary_id") }}'
{% else %}
where parent_id is null
{% endif %}
order by id
limit 1
