{# Every ledger table's external_id is present and unique. #}

with all_ids as (
  select external_id, 'elements' as table_name from {{ ref('elements') }}
  union all
  select external_id, 'transactions' from {{ ref('transactions') }}
  union all
  select external_id, 'entries' from {{ ref('entries') }}
)

select table_name, external_id, 'null_external_id' as violation
from all_ids
where external_id is null
union all
select table_name, external_id, 'duplicate_external_id'
from all_ids
group by table_name, external_id
having count(*) > 1
