
#' @rawNamespace S3method(catalog_primary_keys,"Microsoft SQL Server",catalog_primary_keys_mssql)
catalog_primary_keys_mssql <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("mssql_primary_keys"))
}



#' @rawNamespace S3method(catalog_foreign_keys,"Microsoft SQL Server",catalog_foreign_keys_mssql)
catalog_foreign_keys_mssql <- function(catalog, ...) {
  DBI::dbGetQuery(catalog, sql_statement("mssql_foreign_keys"))
}



#' @rawNamespace S3method(default_schema,"Microsoft SQL Server",default_schema_Microsoft_SQL_Server)
default_schema_Microsoft_SQL_Server <- function(conn) {
  DBI::dbGetQuery(conn, "SELECT SCHEMA_NAME()")[[1L]]
}
