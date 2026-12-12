{% macro normal_balance(classification_expr) %}
{#- Debit normal: asset, expense. Credit normal: liability, equity, revenue. -#}
case {{ classification_expr }}
  when 'asset' then 'debit'
  when 'expense' then 'debit'
  else 'credit'
end
{%- endmacro %}
