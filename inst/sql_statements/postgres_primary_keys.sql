SELECT current_database() AS catalog,
       pg_namespace.nspname AS schema,
       pg_class.relname AS table,
       pg_attribute.attname AS field

  FROM pg_catalog.pg_constraint

  JOIN pg_catalog.pg_class
    ON pg_class.oid = pg_constraint.conrelid

  JOIN pg_catalog.pg_namespace
    ON pg_namespace.oid = pg_class.relnamespace

 CROSS JOIN UNNEST(pg_constraint.conkey) WITH ORDINALITY AS k(attnum, key_index)

  JOIN pg_catalog.pg_attribute AS pg_attribute
    ON pg_attribute.attrelid = pg_class.oid
   AND pg_attribute.attnum = k.attnum

 WHERE pg_constraint.contype = 'p'
   AND NOT pg_is_other_temp_schema(pg_namespace.oid)
   AND has_schema_privilege(pg_namespace.oid, 'USAGE')
   AND has_table_privilege(pg_class.oid, 'SELECT')

 ORDER BY pg_namespace.nspname, pg_class.relname, k.key_index;
