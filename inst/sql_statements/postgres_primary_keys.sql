SELECT current_database() AS catalog,
       n.nspname AS schema,
       c.relname AS table,
       a.attname AS field

  FROM pg_catalog.pg_constraint AS pk

  JOIN pg_catalog.pg_class AS c
    ON c.oid = pk.conrelid

  JOIN pg_catalog.pg_namespace AS n
    ON n.oid = c.relnamespace

 CROSS JOIN UNNEST(pk.conkey)
       WITH ORDINALITY AS k(attnum, key_index)

  JOIN pg_catalog.pg_attribute AS a
    ON a.attrelid = c.oid
   AND a.attnum = k.attnum

 WHERE pk.contype = 'p'

 ORDER BY n.nspname, c.relname, k.key_index;
