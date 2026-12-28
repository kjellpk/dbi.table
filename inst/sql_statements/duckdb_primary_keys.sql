SELECT catalog,
       schema,
       "table",
       field

  FROM (
       SELECT database_name AS catalog,
              schema_name AS schema,
              table_name AS table,
              UNNEST(constraint_column_names) AS field,
              generate_subscripts(constraint_column_names, 1) AS key_index

         FROM duckdb_constraints()

        WHERE constraint_type = 'PRIMARY KEY'
       ) AS pk

 ORDER BY catalog, schema, "table", key_index;
