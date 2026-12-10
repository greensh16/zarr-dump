# hpc-inspect

**Inspect and plot scientific datasets from the terminal.**

Read metadata and coordinates from local Zarr v2/v3, NetCDF, Parquet, CSV, and TSV data. Check CF conventions and export array slices or table plots.

[Documentation](https://www.sgreen.au/hpc-inspect/) · [Downloads](https://github.com/greensh16/hpc-inspect/releases/latest) · [Changelog](CHANGELOG.md)

## Install

Download a Linux x86-64 or macOS Apple Silicon binary from [GitHub Releases](https://github.com/greensh16/hpc-inspect/releases/latest). The v2.1.0 binaries use the `zarr-dump` command and accept the same arguments shown below. To install from source with Rust 1.88 or newer, run these commands.

```bash
git clone https://github.com/greensh16/hpc-inspect.git
cd hpc-inspect
cargo install --path . --locked
```

Source installs and new release archives include both `hpc-inspect` and `zarr-dump`. Existing scripts can keep using `zarr-dump`.

## Quick start

```bash
hpc-inspect observations.nc -c
hpc-inspect cf-check climate.zarr
hpc-inspect stations.csv --plot longitude,latitude --output stations.png
hpc-inspect climate.zarr --plot temperature --plot-dims lat,lon \
  --slice time=0:12 --fps 5 --output animation.gif
```

See the [CLI reference](https://www.sgreen.au/hpc-inspect/#reference) for the full set of options.

## Development

```bash
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

The [release workflow](.github/workflows/release-binaries.yml) builds downloadable archives on version tags, release-preparation branches named `codex/release-*`, and manual runs.

## License

[MIT](LICENSE)
