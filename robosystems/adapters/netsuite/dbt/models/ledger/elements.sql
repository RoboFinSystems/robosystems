-- The chart of accounts as ledger elements. Statistical and non-posting
-- accounts carry no GL amount and are left out. A summary account cannot
-- be posted to, so it loads as a placeholder.

with accounts as (
  select * from {{ ref('stg_ns_accounts') }}
)

select
  a.id                                           as external_id,
  'netsuite'                                     as external_source,
  coalesce(a.acct_number, a.full_name)           as code,
  a.name,
  a.full_name                                    as description,
  a.classification,
  a.account_type                                 as sub_classification,
  {{ normal_balance('a.classification') }}       as balance_type,
  a.parent_id                                    as external_parent_id,
  a.depth,
  coalesce(a.acct_number, a.full_name)           as path,
  'USD'                                          as currency,
  a.is_active,
  a.is_summary                                   as is_placeholder,
  json_object(
    'account_type', a.account_type,
    'account_type_name', a.account_type_name,
    'account_number', a.acct_number
  )                                              as metadata
from accounts a
where a.classification is not null
