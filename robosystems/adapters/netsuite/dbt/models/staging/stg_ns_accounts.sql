-- The chart of accounts, with each account's type and classification.
-- ``fullname`` is the hierarchy ("Parent : Child"); its last segment is
-- the account's own name.

with accounts as (
  select * from {{ ns_raw('raw_accounts') }}
),
account_types as (
  select * from {{ ns_raw('raw_account_types') }}
)

select
  a.id,
  nullif(trim(a.acctnumber), '') as acct_number,
  a.fullname as full_name,
  trim(string_split(a.fullname, ' : ')[-1]) as name,
  a.accttype as account_type,
  t.longname as account_type_name,
  {{ ns_classification('a.accttype') }} as classification,
  nullif(a.parent, '') as parent_id,
  len(string_split(a.fullname, ' : ')) - 1 as depth,
  coalesce(a.issummary, 'F') = 'T' as is_summary,
  coalesce(a.isinactive, 'F') <> 'T' as is_active,
  a.description,
  a.externalid as netsuite_external_id
from accounts a
left join account_types t on t.id = a.accttype
