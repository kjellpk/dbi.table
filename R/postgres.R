#' @rawNamespace S3method(catalog_objects,PqConnection,catalog_objects_PqConnection)
catalog_objects_PqConnection <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("postgres_columns"))
}



#' @rawNamespace S3method(catalog_primary_keys,PqConnection,catalog_primary_keys_PqConnection)
catalog_primary_keys_PqConnection <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("postgres_primary_keys"))
}



#' @rawNamespace S3method(catalog_foreign_keys,PqConnection,catalog_foreign_keys_PqConnection)
catalog_foreign_keys_PqConnection <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("postgres_foreign_keys"))
}



#' @rawNamespace S3method(default_schema,PqConnection,default_schema_postgres)
default_schema_postgres <- function(conn) {
  DBI::dbGetQuery(conn, "SELECT CURRENT_SCHEMA()")[[1L]]
}
