select
  id,
  name,
  fullname as full_name,
  nullif(parent, '') as parent_id,
  country,
  coalesce(iselimination, 'F') = 'T' as is_elimination,
  currency_symbol
from {{ ns_raw('raw_subsidiaries') }}
