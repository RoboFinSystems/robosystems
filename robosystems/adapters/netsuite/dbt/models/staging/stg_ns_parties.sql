-- Customers, vendors and employees in the shape of the agents mart. Their
-- internal ids share the entity record's id space, so one id names one
-- party. That party can be both a customer and a vendor (a sandbox has
-- some): it is kept once, as a customer before a vendor before an employee.

with customers as (
  select *, 'customer' as agent_type, 1 as role_rank, 'F' as is1099eligible
  from {{ ns_raw('raw_customers') }}
),
vendors as (
  select *, 'vendor' as agent_type, 2 as role_rank from {{ ns_raw('raw_vendors') }}
),
employees as (
  select
    *,
    'employee' as agent_type,
    3 as role_rank,
    null as companyname,
    'T' as isperson,
    'F' as is1099eligible
  from {{ ns_raw('raw_employees') }}
),
parties as (
  select id, agent_type, entityid, companyname, firstname, lastname, email, phone,
    is1099eligible, isinactive, role_rank
  from customers
  union all
  select id, agent_type, entityid, companyname, firstname, lastname, email, phone,
    is1099eligible, isinactive, role_rank
  from vendors
  union all
  select id, agent_type, entityid, companyname, firstname, lastname, email, phone,
    is1099eligible, isinactive, role_rank
  from employees
)

select
  id,
  agent_type,
  coalesce(
    nullif(trim(companyname), ''),
    nullif(trim(concat_ws(' ', firstname, lastname)), ''),
    entityid
  ) as name,
  nullif(trim(companyname), '') as legal_name,
  nullif(trim(email), '') as email,
  nullif(trim(phone), '') as phone,
  coalesce(is1099eligible, 'F') = 'T' as is_1099_recipient,
  coalesce(isinactive, 'F') <> 'T' as is_active
from parties
qualify row_number() over (partition by id order by role_rank) = 1
