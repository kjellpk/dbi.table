conn <- DBI::dbConnect(
  odbc::odbc(),
  Driver   = "ODBC Driver 18 for SQL Server",
  Server   = "127.0.0.1,1433",
  UID      = "SA",
  PWD      = "YourStrong@Passw0rd",
  Encrypt  = "yes",
  TrustServerCertificate = "yes"
)

DBI::dbExecute(conn, "USE [master];")
DBI::dbExecute(conn, "CREATE DATABASE [chinook];")
DBI::dbExecute(conn, "USE [chinook];")
conn <- dbi.table:::load_chinook_database(conn)
DBI::dbDisconnect(conn)



conn <- DBI::dbConnect(
  RMariaDB::MariaDB(),
  host = "127.0.0.1",
  port = 3306,
  user = "root",
  password = "YourStrong@Passw0rd"
)

DBI::dbExecute(conn, "SET SESSION sql_mode = CONCAT(@@sql_mode, ',ANSI_QUOTES');")
DBI::dbExecute(conn, "CREATE DATABASE chinook;")
DBI::dbExecute(conn, "USE chinook;")
conn <- dbi.table:::load_chinook_database(conn, "chinook")
DBI::dbDisconnect(conn)



conn <- DBI::dbConnect(
  RPostgres::Postgres(),
  host = "127.0.0.1",
  port = 5432,
  user = "postgres",
  password =  "YourStrong@Passw0rd"
)

DBI::dbExecute(conn, "CREATE DATABASE posty;")
DBI::dbDisconnect(conn)

conn <- DBI::dbConnect(
  RPostgres::Postgres(),
  host = "127.0.0.1",
  port = 5432,
  dbname = "posty",
  user = "postgres",
  password =  "YourStrong@Passw0rd"
)

DBI::dbExecute(conn, "CREATE SCHEMA chinook;")
conn <- dbi.table:::load_chinook_database(conn, "chinook")
DBI::dbDisconnect(conn)
