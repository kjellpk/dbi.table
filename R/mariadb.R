#' @rawNamespace S3method(catalog_objects,MariaDBConnection,catalog_objects_MariaDBConnection)
catalog_objects_MariaDBConnection <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("mariadb_columns"))
}



#' @rawNamespace S3method(catalog_primary_keys,MariaDBConnection,catalog_primary_keys_MariaDBConnection)
catalog_primary_keys_MariaDBConnection <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("mariadb_primary_keys"))
}



#' @rawNamespace S3method(catalog_foreign_keys,MariaDBConnection,catalog_foreign_keys_MariaDBConnection)
catalog_foreign_keys_MariaDBConnection <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("mariadb_foreign_keys"))
}
