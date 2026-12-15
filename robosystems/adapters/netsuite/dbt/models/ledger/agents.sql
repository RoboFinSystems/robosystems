-- Agents mart in the loader's shape (the QuickBooks columns). NetSuite has
-- no address or tax id in the extract, and no per-record version counter.

select
  id,
  agent_type,
  name,
  legal_name,
  email,
  phone,
  '{}'                       as address,
  cast(null as varchar)      as tax_id,
  is_1099_recipient,
  is_active,
  cast(null as varchar)      as sync_token
from {{ ref('stg_ns_parties') }}
