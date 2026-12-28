SELECT database_name AS catalog,
       schema_name AS schema,
       table_name AS table,
       UNNEST(constraint_column_names) AS field

  FROM duckdb_constraints()

 WHERE constraint_type = 'PRIMARY KEY'

 ORDER BY database_name, schema_name, table_name, UNNEST(constraint_column_indexes);
