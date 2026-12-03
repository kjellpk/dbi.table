#' See SQL
#'
#' @description See a \code{\link{dbi.table}}'s underlying SQL query.
#'
#' @param x
#'   a \code{dbi.table}.
#'
#' @param n
#'   a single integer value. When nonnegative, limits the number of rows
#'   returned by the query to \code{n}.
#'
#' @param strict
#'   a logical value. If \code{TRUE} and \code{x} has a key, the key is
#'   appended to the ORDER BY clause.
#'
#' @return
#'   a character string with S3 class 'csql' that contains the
#'   \code{dbi.table}'s underlying SQL query.
#'
#' @export
csql <- function(x, n = getOption("dbitable.max.fetch", 10000L),
                 strict = FALSE) {
  s <- write_select_query(x, n, isTRUE(strict))
  class(s) <- "csql"
  s
}



#' @export
print.csql <- function(x, ...) {
  cat(paste0(x, "\n"))
  invisible(x)
}
