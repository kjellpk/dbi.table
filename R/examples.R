#' @name example_databases
#'
#' @title Example Databases
#'
#' @description These zero-argument functions return connections to the example
#'              databases included in the \pkg{dbi.table} package.
#'
#' @param Driver
#'   a character string specifying the ODBC SQLite driver name.
#'
#' @return
#'   a \code{\link[DBI:DBIConnection-class]{DBIConnection}} object, as
#'   returned by \code{\link[DBI]{dbConnect}}.
#'
#' @export
chinook.sqlite <- function() {
  if (!requireNamespace("RSQLite", quietly = TRUE)) {
    stop("the \"RSQLite\" package must be installed to use 'chinook.sqlite'",
         call. = FALSE)
  }

  conn <- DBI::dbConnect(RSQLite::SQLite(),
                         temp_db_path("chinook.sqlite"))

  load_chinook_database(conn)
}



#' @rdname example_databases
#'
#' @export
chinook.duckdb <- function() {
  if (!requireNamespace("duckdb", quietly = TRUE)) {
    stop("the \"duckdb\" package must be installed to use 'chinook.duckdb'",
         call. = FALSE)
  }

  suppressMessages({
    conn <- DBI::dbConnect(duckdb::duckdb(),
                           temp_db_path("chinook.duckdb"))
  })

  load_chinook_database(conn, schema_name = "main")
}



#' @rdname example_databases
#'
#' @export
chinook.odbc <- function(Driver = "SQLite3") {
  if (!requireNamespace("odbc", quietly = TRUE)) {
    stop("the \"odbc\" package must be installed to use 'chinook.odbc'",
         call. = FALSE)
  }

  if (!(Driver %in% odbc::odbcListDrivers()$name)) {
    stop("SQLite driver ", sQuote(Driver), " not found", call. = FALSE)
  }

  suppressMessages({
    conn <- DBI::dbConnect(
      drv = odbc::odbc(),
      Driver = Driver,
      Database = temp_db_path("chinook.sqlite")
    )
  })

  load_chinook_database(conn)
}



temp_db_path <- function(db_file_name) {
  if (!dir.create(tmp_path <- tempfile("ex"))) {
    stop("could not create directory ", tmp_path)
  }

  file.path(tmp_path, db_file_name)
}



load_chinook_database <- function(conn, schema_name = "") {
  chinook_dir <- file.path(system.file(package = "dbi.table"),
                           "example_files",
                           "chinook_export")

  chinook_schema <- file.path(chinook_dir, "schema.sql")

  chinook_sql <- readLines(chinook_schema)

  if (nchar(schema_name)) {
    schema_name_dot <- paste0(schema_name, ".")
  } else {
    schema_name_dot <- schema_name
  }

  chinook_sql <- gsub("__SCHEMA__", schema_name_dot, chinook_sql, fixed = TRUE)

  for (statement in chinook_sql[nchar(chinook_sql) > 0L]) {
    DBI::dbExecute(conn, statement)
  }

  chinook_tables <- c("Artist", "Employee", "Genre", "MediaType", "Playlist",
                      "Album", "Customer", "Invoice", "Track", "InvoiceLine",
                      "PlaylistTrack")

  for (tab in chinook_tables) {
    x <- utils::read.csv(file.path(chinook_dir, paste0(tolower(tab), ".csv")))
    id <- if (nchar(schema_name)) DBI::Id(schema = schema_name, table = tab) else DBI::Id(table = tab)
    DBI::dbAppendTable(conn, id, x)
  }

  conn
}
