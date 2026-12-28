SELECT current_database() AS catalog,
       pg_namespace.nspname AS schema,
       pg_class.relname AS table,
       pg_attribute.attname AS field,
       format_type(pg_attribute.atttypid, pg_attribute.atttypmod) AS type

  FROM pg_catalog.pg_attribute

  JOIN pg_catalog.pg_class
    ON pg_class.oid = pg_attribute.attrelid

  JOIN pg_catalog.pg_namespace
    ON pg_namespace.oid = pg_class.relnamespace

 WHERE pg_class.relkind IN ('r', 'p', 'v', 'm', 'f')
   AND pg_attribute.attnum > 0
   AND NOT pg_attribute.attisdropped
   AND NOT pg_is_other_temp_schema(pg_namespace.oid)
   AND has_schema_privilege(pg_namespace.oid, 'USAGE')
   AND has_table_privilege(pg_class.oid, 'SELECT')

 ORDER BY current_database(),
          pg_namespace.nspname,
          pg_class.relname,
          pg_attribute.attnum;
