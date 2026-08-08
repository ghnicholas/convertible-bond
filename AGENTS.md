# AGENTS.md

## Cursor Cloud specific instructions

### What this is
Single-file R project. `cb.R` is a batch analytics script that builds Chinese
convertible-bond (可转债) indices: it connects to a Wind market-data database over
ODBC, pulls bond/price/valuation data, computes several indices, and writes
`cbond/update/index.csv`. There is no web app, API, or long-running service, and
no test suite or lint config in this branch.

### Toolchain (installed by the update script)
- R (`Rscript`) 4.3.x + `r-base-dev`.
- System `unixodbc`/`unixodbc-dev` (required to build/load the `RODBC` package).
- R packages: `RODBC`, `matlab` (provides `find()`/`sum()` used by the script),
  `readxl`.

### Run / check commands
- Syntax check (fast, no DB needed): `Rscript -e 'invisible(parse("cb.R"))'`
- Run for real: `Rscript cb.R` — but see the DB caveat below.

### Important caveats (non-obvious)
- **Proprietary DB required for a real run.** `cb.R` line 4 calls
  `odbcConnect("v-wind", ...)` with hardcoded credentials against a licensed Wind
  SQL Server. That DSN/DB is **not available** in the cloud VM, so a true
  end-to-end run cannot reach the data source here.
- **To exercise the index logic without the DB**, define `odbcConnect` and
  `sqlQuery` in the global environment (they shadow the ones from
  `library(RODBC)`) so they return synthetic data, then `source("cb.R")`. This
  runs the actual index-construction code and writes `index.csv`. The queried
  tables are `CBondDescription`, `AIndexEODPrices`, `CCBondIssuance`,
  `CBondAmount`, `CBondPrices`, `CCBondValuation`, `CBondPayment`; `trade_dt` /
  date columns are numeric `YYYYMMDD`.
- **Output dir must exist first.** The final `write.table(..., "cbond/update/index.csv")`
  does not create directories — `mkdir -p cbond/update` before running or it fails.
- The synthetic calendar must contain a month boundary at its 2nd trading day:
  the rebalance loop only defines its `temp` signal on a month change, so the
  first loop iteration errors if `date[1]` and `date[2]` share a month.
- `library(matlab)` intentionally masks `base::sum` and `stats::reshape`; this is
  expected, not a bug.
- Analysis window is hardcoded (`start <- '20011231'`, `end <- '20190920'`).
