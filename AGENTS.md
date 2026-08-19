# AGENTS.md

## Cursor Cloud specific instructions

This repository is a single **R script**, `cb.R`, that builds convertible-bond
indices. It pulls raw data from a proprietary **Wind** financial database over
ODBC (`odbcConnect("v-wind", ...)`) and writes results to
`cbond/update/index.csv` (relative to the working directory; the `cbond/update`
directory must exist first).

### Language / toolchain
- Language: **R** (installed: 4.3.3). Run scripts with `Rscript cb.R`.
- Required R packages: `RODBC`, `matlab`, `readxl` (installed into
  `/usr/local/lib/R/site-library`, which has been made writable by `ubuntu` so
  package installs do not need `sudo`).
- `RODBC` links against **unixODBC** (system packages `unixodbc`,
  `unixodbc-dev`), which is installed in the base image.

### Lint / syntax check
- There is no test suite or linter configured. Use the R parser as a syntax
  check: `Rscript -e 'parse("cb.R")'`. A clean parse means the script is valid.

### Running the app — important caveat
- `cb.R` **cannot run end-to-end in the cloud VM**: line 4 connects to the Wind
  ODBC DSN `v-wind`, an external, licensed database that is not reachable here.
  `odbcConnect("v-wind", ...)` returns handle `-1` (DSN not found) in this
  environment; every subsequent `sqlQuery` will therefore fail. This is an
  external-access limitation, not a setup bug.
- To exercise the **core index-computation logic** without the database, mock
  the input matrices (`par`, `price20`, `int`, `ratio`, `YTM`, `month`, `ld`,
  `li`) and run the index loops (`cb.R` lines ~170-366), then
  `write.table(...)` to `cbond/update/index.csv`. This validates the R/matrix
  toolchain independently of Wind.
- The script writes to `cbond/update/index.csv`; create that directory before
  running, or the final `write.table` fails.
