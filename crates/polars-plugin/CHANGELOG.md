# Changelog

All notable changes to the `sas7bdat-polars` Python package. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.10.6] - 2026-12-07

### Changed

- Columns with the formats `B8601DX`, `B8601LX`, `E8601DX` and `E8601LX` are read as datetimes. They were read as plain numbers.

### Fixed

- Wide tables whose metadata fills a page to the end are read correctly. The first row came from the metadata, and every row after it was shifted by one. SAS can write such files, and so can haven 2.6.0 and pyreadstat 1.3.8.
- Rows compressed with `COMPRESS=CHAR` that hold more than 8,255 bytes of text without repeats can be read. They failed with a compression error.

Built with sas7bdat 0.10.5.

## [0.10.5] - 2026-11-26

### Fixed

- Count a sample's distinct values exactly, which 32-bit targets build.

Built with sas7bdat 0.10.4.

## [0.10.4] - 2026-11-15

### Changed

- The type stubs list `__all__` and mark `ArrowStream` and `BatchIterator` as final, as the module does.
- The Linux ARM64 wheel is built and tested on ARM.

Built with sas7bdat 0.10.3. Reading is unchanged.
