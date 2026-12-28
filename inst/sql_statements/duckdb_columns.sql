SELECT database_name AS catalog,
       schema_name AS schema,
       table_name AS table,
       column_name AS field,
       data_type AS type

  FROM duckdb_columns()

 WHERE database_name <> 'system'
    OR schema_name IN ('information_schema', 'pg_catalog')

 ORDER BY database_name, schema_name, table_name, column_index;
