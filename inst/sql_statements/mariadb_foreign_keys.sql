SELECT constraint_name AS foreign_key_name,
       table_catalog AS table_catalog,
       table_schema AS table_schema,
       table_name AS table_name,
       column_name AS field_name,
       table_catalog AS ref_table_catalog,
       referenced_table_schema AS ref_table_schema,
       referenced_table_name AS ref_table_name,
       referenced_column_name AS ref_field_name

  FROM information_schema.key_column_usage

 WHERE referenced_table_name IS NOT NULL

 ORDER BY table_catalog,
          table_schema,
          table_name,
          constraint_name,
          ordinal_position;
