{% macro ns_classification(account_type_expr) %}
{#
  NetSuite account type (the internal ids Oracle documents for the account
  record's type field) to the ledger's classification. Statistical and
  non-posting accounts carry no GL amount and map to NULL.
#}
case {{ account_type_expr }}
  when 'Bank' then 'asset'
  when 'AcctRec' then 'asset'
  when 'OthCurrAsset' then 'asset'
  when 'FixedAsset' then 'asset'
  when 'OthAsset' then 'asset'
  when 'DeferExpense' then 'asset'
  when 'UnbilledRec' then 'asset'
  when 'AcctPay' then 'liability'
  when 'CredCard' then 'liability'
  when 'OthCurrLiab' then 'liability'
  when 'LongTermLiab' then 'liability'
  when 'DeferRevenue' then 'liability'
  when 'Equity' then 'equity'
  when 'Income' then 'revenue'
  when 'OthIncome' then 'revenue'
  when 'COGS' then 'expense'
  when 'Expense' then 'expense'
  when 'OthExpense' then 'expense'
  else null
end
{% endmacro %}
