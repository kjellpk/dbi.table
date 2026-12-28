SELECT name AS field,
       type AS type

  FROM pragma_table_info(?, ?)

 ORDER BY cid;
