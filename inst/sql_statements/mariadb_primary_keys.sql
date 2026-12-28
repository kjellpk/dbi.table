SELECT table_catalog AS catalog,
       table_schema AS `schema`,
       table_name AS `table`,
       column_name AS field

  FROM information_schema.key_column_usage

 WHERE constraint_name = 'PRIMARY'

 ORDER BY table_catalog,
          table_schema,
          table_name,
          ordinal_position;
