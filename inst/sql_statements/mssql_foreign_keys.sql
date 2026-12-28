SELECT OBJECT_NAME(constraint_object_id) AS foreign_key_name,
       DB_NAME() AS table_catalog,
       OBJECT_SCHEMA_NAME(parent_object_id) AS table_schema,
       OBJECT_NAME(parent_object_id) AS table_name,
       COL_NAME(parent_object_id, parent_column_id) AS field_name,
       DB_NAME() AS ref_table_catalog,
       OBJECT_SCHEMA_NAME(referenced_object_id) AS ref_table_schema,
       OBJECT_NAME(referenced_object_id) AS ref_table_name,
       COL_NAME(referenced_object_id, referenced_column_id) AS ref_field_name

  FROM sys.foreign_key_columns

 ORDER BY table_catalog,
          table_schema,
          table_name,
          foreign_key_name,
          constraint_column_id;
