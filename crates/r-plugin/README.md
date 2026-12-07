# fastsas

Read SAS7BDAT files into R, using the
[`sas7bdat`](https://docs.rs/sas7bdat) Rust reader through
[extendr](https://extendr.rs/). Results match haven's column types.

```r
library(fastsas)
df <- read_sas7bdat("data.sas7bdat")
df <- read_sas7bdat("data.sas7bdat", catalog = "formats.sas7bcat")
df <- read_sas7bdat("data.sas7bdat", categorical = TRUE)
```

`read_sas()` is an alias, but haven also exports `read_sas()`, so the package
attached last wins. Use `read_sas7bdat()` or `fastsas::read_sas()`.

## Installation

The package is not on CRAN. [R-universe](https://tkragholm.r-universe.dev)
builds it as a binary package for Windows, macOS and Linux:

```r
install.packages(
  "fastsas",
  repos = c("https://tkragholm.r-universe.dev", "https://cloud.r-project.org")
)
```

To build it from a clone of the repository instead, you need R and a Rust
toolchain (`cargo`, `rustc` 1.89 or later):

```sh
R CMD INSTALL --no-staged-install crates/r-plugin
```

## What you get

A tibble with these column types:

| SAS column | R type |
|---|---|
| numeric | `double` |
| character | `character` (UTF-8) |
| date format | `Date` |
| datetime format | `POSIXct` (UTC), with fractional seconds |
| time format | `hms` |

- Missing values become `NA`. Special missing values (`.A` to `.Z`, `._`)
  become `haven::tagged_na()`, on numeric and temporal columns.
- Variable labels are set as each column's `label` attribute, as haven does.
- With a `.sas7bcat` catalog, passed as `catalog` or placed next to the data
  file with the same name, labelled columns are `haven_labelled` vectors.
- `categorical = TRUE` returns unlabelled character columns as `factor`. On a
  file with 2,574 character columns this read 2.6 times faster and used about
  a third less memory; see [benchmarks](https://github.com/tkragholm/sas7bdat-parser-rs/blob/main/benchmarks/README.md). Columns
  with many distinct values stay `character`.

## Where results differ from haven

- **Deleted rows.** SAS marks a deleted row instead of removing it. fastsas
  drops those rows, and so does haven from 2.6.0. Earlier haven versions return
  them.
- **Formats.** A column's SAS format is its `format.sas` attribute, as in haven
  up to 2.5.5. From 2.6.0, haven keeps it in `haven::meta()` instead.
- **Western encodings.** Files declaring ISO-8859-1 are decoded as
  Windows-1252. The two differ only on bytes 0x80 to 0x9F, which SAS files
  written on Windows use for curly quotes, dashes and the euro sign.
- **Integer overrides.** Columns read as `Int64` are returned as `double`.

## Options

- `io_backend`: `"auto"` (the default) memory-maps local files and reads
  network shares sequentially. Only Windows can tell the two apart, so on other
  systems pass `io_backend = "buffered"` for files on a share.
- `threads`: the number of decode threads (default: all cores).
- `col_select`, `skip`, `n_max`: columns by name or position, and a range of
  rows, as in haven. Unselected columns are not decoded.
- `encoding`: read the text in another encoding than the file declares, for
  files whose header is wrong; `strict = TRUE` fails on bytes that do not
  decode instead of replacing them.
- `temporal_as_numbers = TRUE`: dates, datetimes and times as the numbers SAS
  stores, days or seconds from 1 January 1960, rather than `Date`, `POSIXct`
  and `hms`.

`sas_info()` gives a file's row count, encoding, table name and a data frame of
its columns with their labels and formats, without reading any rows.

## Errors

Every error has the class `fastsas_error` and one saying whose problem it is:
`fastsas_error_argument`, `fastsas_error_io` (the file could not be read),
`fastsas_error_format` (not a readable SAS7BDAT file), `fastsas_error_decode`
(text that does not decode, with `strict = TRUE`), `fastsas_error_unsupported`
or `fastsas_error_internal`. A loop over many files can catch one kind:

```r
dfs <- lapply(files, function(f) {
  tryCatch(read_sas7bdat(f), fastsas_error_format = function(e) NULL)
})
```

## Development

`src/rust/Cargo.toml` depends on `sas7bdat` by version, so a package built
with `R CMD build` takes the core from crates.io. Inside the repository,
`src/.cargo/config.toml` points it at the working tree instead; cargo only
finds that file when run from `src/` or below, which the Makevars does.
`.Rbuildignore` keeps the redirect out of the tarball.

```sh
R CMD build crates/r-plugin
R CMD check --no-manual fastsas_*.tar.gz
```
