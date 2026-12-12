-- Departments, classes and locations, as the dimensions a line is tagged with.

select 'department' as dimension_type, * from {{ ns_raw('raw_departments') }}
union all
select 'class' as dimension_type, * from {{ ns_raw('raw_classes') }}
union all
select 'location' as dimension_type, * from {{ ns_raw('raw_locations') }}
