SELECT fk.constraint_name AS foreign_key_name,
       fk.table_catalog,
       fk.table_schema,
       fk.table_name,
       fk.column_name AS field_name,
       pk.table_catalog AS ref_table_catalog,
       pk.table_schema AS ref_table_schema,
       pk.table_name AS ref_table_name,
       pk.column_name AS ref_field_name

  FROM information_schema.referential_constraints AS rc

  JOIN information_schema.key_column_usage AS fk
 USING (constraint_catalog, constraint_schema, constraint_name)

  JOIN information_schema.key_column_usage AS pk
    ON pk.constraint_catalog = rc.unique_constraint_catalog
   AND pk.constraint_schema = rc.unique_constraint_schema
   AND pk.constraint_name = rc.unique_constraint_name
   AND pk.ordinal_position = fk.position_in_unique_constraint

 ORDER BY fk.table_catalog,
          fk.table_schema,
          fk.table_name,
          fk.constraint_name,
          fk.ordinal_position;
