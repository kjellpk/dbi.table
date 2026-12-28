# start container
if (system2("container", c("system", "status")) != 0L) {
  system2("container", c("system", "start"))
}

# start SQL Server
system2("container", c("run",
  "--name", "test_dbi_table_mssql",
  "--detach",
  "--arch", "amd64",
  "--memory", "2G",
  "--rm",
  "--env", "ACCEPT_EULA=Y",
  "--env ", "MSSQL_SA_PASSWORD=YourStrong@Passw0rd",
  "--publish", "127.0.0.1:1433:1433",
  "mcr.microsoft.com/mssql/server:2022-latest"))

# start MariaDB
system2("container", c("run",
  "--name", "test_dbi_table_mariadb",
  "--detach",
  "--memory", "2G",
  "--rm",
  "--env", "MARIADB_ROOT_PASSWORD=YourStrong@Passw0rd",
  "--publish", "127.0.0.1:3306:3306",
  "docker.io/library/mariadb:11.8"))

# start Postgres
system2("container", c("run",
  "--name", "test_dbi_table_postgres",
  "--detach",
  "--rm",
  "--env", "POSTGRES_PASSWORD=YourStrong@Passw0rd",
  "--publish", "127.0.0.1:5432:5432",
  "docker.io/library/postgres:18"))
