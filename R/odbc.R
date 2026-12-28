#' @rawNamespace S3method(catalog_objects,OdbcConnection,catalog_objects_odbc)
catalog_objects_odbc <- function(catalog, ...) {
  conn <- dbi_connection(catalog)
  info <- DBI::dbGetInfo(conn)

  schema <- data.frame(v = 1L)[, -1L]
  list_objects_call <- as.call(list(odbc::odbcListObjects, connection = conn))

  if (isTRUE(info$supports.catalogs)) {
    catalogs <- odbc::odbcListObjects(conn)
    catalogs <- catalogs[catalogs$type == "catalog", "name"]
    if (info$dbname %in% catalogs) {
      list_objects_call$catalog <- schema$catalog <- info$dbname
    }
  }

  res <- eval(list_objects_call)
  schema_names <- res[res$type == "schema", "name"]

  if (length(schema_names)) {
    schema <- cbind(schema, schema = schema_names)

    schemas <- lapply(schema_names, function(u, list_objects_call) {
      list_objects_call$schema <- u
      x <- eval(list_objects_call)
      x <- x[x$type %in% c("view", "table"), , drop = FALSE]
      if (nrow(x)) x$schema <- u
      x
    }, list_objects_call = list_objects_call)

    schemas <- do.call(rbind, schemas)
    schema <- merge(schema, schemas, by = "schema")
    schema <- schema[, intersect(c("catalog", "schema", "name"), names(schema))]
    names(schema)[[length(schema)]] <- "table"
  } else {
    tables <- res[res$type %in% c("view", "table"), "name"]
    schema <- cbind(schema, table = tables)
  }

  ids <- apply(schema, 1L, DBI::Id)
  names(ids) <- vapply(ids, id_name, "", conn = catalog)

  fields_fun <- function(conn, id) {
    cl <- list(odbc::odbcListColumns, connection = dbi_connection(conn))
    fields <- eval(as.call(c(cl, as.list(id@name))))
    names(fields) <- c("field", "type")
    fields
  }

  list(ids = ids, fields_fun = fields_fun)
}



#' @rawNamespace S3method(dbi_connection_package,OdbcConnection,dbi_connection_package_odbc)
dbi_connection_package_odbc <- function(conn) {
  paste0("odbc:", DBI::dbGetInfo(conn)$dbms.name)
}
