-- Analytics and core schemas must never contain a raw email column.
select table_schema, table_name, column_name
from information_schema.columns
where table_schema in ('core', 'analytics') and lower(column_name) like '%email%' and column_name <> 'email_hash'
