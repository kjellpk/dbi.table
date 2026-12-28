SELECT table_catalog AS catalog,
       table_schema AS `schema`,
       table_name AS `table`,
       column_name AS field,
       column_type AS type

  FROM information_schema.columns

  JOIN information_schema.tables
 USING (table_catalog, table_schema, table_name)

 WHERE table_type <> 'SEQUENCE'
   AND FIND_IN_SET('select', privileges) > 0

 ORDER BY table_catalog,
          table_schema,
          table_name,
          ordinal_position;
