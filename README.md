# zarr-dump

Inspect local Zarr v2/v3, NetCDF, Parquet, CSV, and TSV data from the command line. Dump metadata and coordinates, check CF conventions, and export array slices or table plots.

[Documentation](https://www.sgreen.au/zarr-dump/) · [Downloads](https://github.com/greensh16/zarr-dump/releases/latest) · [Changelog](CHANGELOG.md)

## Install

Download a Linux x86-64 or macOS Apple Silicon binary from [GitHub Releases](https://github.com/greensh16/zarr-dump/releases/latest). To install from source with Rust 1.88 or newer, run these commands.

```bash
git clone https://github.com/greensh16/zarr-dump.git
cd zarr-dump
cargo install --path . --locked
```

## Quick start

```bash
zarr-dump observations.nc -c
zarr-dump cf-check climate.zarr
zarr-dump stations.csv --plot longitude,latitude --output stations.png
zarr-dump climate.zarr --plot temperature --plot-dims lat,lon \
  --slice time=0:12 --fps 5 --output animation.gif
```

See the [CLI reference](https://www.sgreen.au/zarr-dump/#reference) for the full set of options.

## Development

```bash
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

The [release workflow](.github/workflows/release-binaries.yml) builds downloadable archives on version tags, release-preparation branches named `codex/release-*`, and manual runs.

## License

[MIT](LICENSE)
