SELECT fk.conname AS foreign_key_name,
       current_database() AS table_catalog,
       n.nspname AS table_schema,
       c.relname AS table_name,
       a.attname AS field_name,
       current_database() AS ref_table_catalog,
       rn.nspname AS ref_table_schema,
       rc.relname AS ref_table_name,
       ra.attname AS ref_field_name

  FROM pg_catalog.pg_constraint AS fk

  JOIN pg_catalog.pg_class AS c
    ON c.oid = fk.conrelid

  JOIN pg_catalog.pg_namespace AS n
    ON n.oid = c.relnamespace

  JOIN pg_catalog.pg_class AS rc
    ON rc.oid = fk.confrelid

  JOIN pg_catalog.pg_namespace AS rn
    ON rn.oid = rc.relnamespace

 CROSS JOIN UNNEST(fk.conkey, fk.confkey)
       WITH ORDINALITY AS k(attnum, ref_attnum, key_index)

  JOIN pg_catalog.pg_attribute AS a
    ON a.attrelid = c.oid
   AND a.attnum = k.attnum

  JOIN pg_catalog.pg_attribute AS ra
    ON ra.attrelid = rc.oid
   AND ra.attnum = k.ref_attnum

 WHERE fk.contype = 'f'
   AND NOT pg_is_other_temp_schema(n.oid)
   AND has_schema_privilege(n.oid, 'USAGE')
   AND has_schema_privilege(rn.oid, 'USAGE')
   AND has_table_privilege(c.oid, 'SELECT')
   AND has_table_privilege(rc.oid, 'SELECT')

 ORDER BY n.nspname, c.relname, fk.conname, k.key_index;
