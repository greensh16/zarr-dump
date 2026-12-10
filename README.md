# zarr-dump

A CLI tool for inspecting local Zarr v2/v3 stores, NetCDF, Parquet, CSV, and TSV files. Zarr and NetCDF metadata use a header format similar to `ncdump -h`.

[Read the documentation on GitHub Pages](https://www.sgreen.au/zarr-dump/).

It also includes CF-focused tooling aimed at climate/ocean/atmosphere/land datasets: a `cf-check` subcommand and a `// CF summary:` section in the default output.

## Features

- **NetCDF-style metadata output** (dimensions, variables, attributes)
- **NetCDF files** with dimensions, variables, attributes, and nested groups
- **Parquet files** with the nested schema, row count, row groups, and file metadata
- **CSV and TSV files** with the column count and names from the first record
- **Zarr v2 and v3 support**
  - Reads consolidated metadata when present (`.zmetadata` for v2, or `consolidated_metadata` in v3 `zarr.json`)
  - Falls back to hierarchical scanning when consolidated metadata isn’t available
- **Dimension inference** (from `_ARRAY_DIMENSIONS` / `dimension_names`) and **unlimited dimension detection**
- **CF conventions tooling**
  - **CF summary** in the default dump output:
    - Detects axes (T/Z/Y/X) and works with both rectilinear and curvilinear grids (e.g. 2D `lat(y,x)` / `lon(y,x)` referenced via `coordinates`)
    - Suggests plot dims and slice dims
    - Lists candidate data variables (excluding coordinate-like variables)
  - **`cf-check` subcommand** with metadata + light-touch coordinate checks (exits non-zero if any errors are found)
- **Coordinate data display** (`-c/--coordinate-data`, like `ncdump -c`) for 1D Zarr and NetCDF coordinate variables
- **2D slice plotting** in an interactive window (viridis colormap)
  - `zarr-dump STORE --plot VAR --plot-dims dim_y,dim_x --slice dim=index ...`
  - Optional in-window navigation for non-plotted dimensions
- **Optional colored Zarr output** (`--no-color` to disable)

## Installation

Prebuilt binaries for Linux x86-64 and macOS Apple Silicon are available from [GitHub Releases](https://github.com/greensh16/zarr-dump/releases). To build the source for v2.1.0, use Rust 1.88 or newer.

```bash
git clone --branch v2.1.0 https://github.com/greensh16/zarr-dump.git
cd zarr-dump
cargo build --release --locked
```

Install locally (optional):

```bash
cargo install --path . --locked
```

## Usage

### Dump metadata (default mode)

```bash
# Inspect a Zarr store
zarr-dump /path/to/zarr/store

# Disable colored output
zarr-dump /path/to/zarr/store --no-color

# Include coordinate variable values (like ncdump -c)
zarr-dump /path/to/zarr/store -c
```

The Zarr dump includes:
- `dimensions:`
- `variables:`
- `// global attributes:`
- `// CF summary:`
- optional `data:` (when `-c/--coordinate-data` is set)

### Inspect a data file

```bash
zarr-dump observations.nc
zarr-dump measurements.parquet
zarr-dump stations.csv
zarr-dump stations.tsv
zarr-dump stations.txt --format tsv
```

NetCDF supports classic CDF-1, 64-bit offset CDF-2, 64-bit data CDF-5, and HDF5-backed NetCDF-4. Binary formats are detected by their signatures or usual extensions. CSV and TSV use their extensions to select the delimiter, and expect a UTF-8 header record. Use `--format netcdf|parquet|csv|tsv` to select a file reader explicitly.

NetCDF files also support coordinate dumps, CF checks, and numeric 2D slice plots.

```bash
zarr-dump observations.nc -c
zarr-dump cf-check observations.nc
zarr-dump observations.nc --plot /ocean/temperature --plot-dims y,x --slice time=0
```

Use a group-qualified variable path such as `/ocean/temperature` for a NetCDF variable inside a group. Coordinate dumps show stored values. NetCDF plots and CF range checks use decoded values, including scale and offset, and mask missing values.

Parquet inspection reads the footer metadata. CSV and TSV inspection reads the header record.

### Plot table columns

```bash
zarr-dump measurements.parquet --plot depth,temperature
zarr-dump stations.csv --plot longitude,latitude
zarr-dump stations.tsv --plot 'time,"temperature, C"'
```

The first numeric column goes on the x-axis and the second goes on the y-axis. Use the same names shown in the metadata dump, including dotted paths such as `location.depth` for scalar fields in Parquet structs. Quote column names that contain commas, as in the TSV example.

The scatter plot skips rows with missing or non-finite values on either axis. It shows up to 100,000 uniformly sampled points when there are more valid rows, and reports the counts in the terminal. Press Esc or Q to close the plot window.

### CF checks

```bash
# Check a Zarr store or NetCDF file (exits non-zero if any ERRORs are present)
zarr-dump cf-check /path/to/zarr/store
zarr-dump cf-check observations.nc
```

Checks include (high level):
- `Conventions`/`conventions` presence and CF-like content
- Zarr dimension name list validation (`_ARRAY_DIMENSIONS` / `dimension_names`)
- Coordinate-variable checks (units type, bounds references, sampled monotonicity where readable)
- Time/vertical/lat/lon semantics checks (e.g. CF-style time units, calendar values, `positive`, lat/lon ranges)
- Reference attribute checks (`coordinates`, `ancillary_variables`, `cell_measures`, `cell_methods`, `grid_mapping`, `formula_terms`)
- Auxiliary 2D lat/lon detection and validation (including whether they’re referenced via `coordinates`)

### Plot a 2D slice

```bash
# Plot a 2D slice of a variable (requires exactly 2 plotted dims)
# Provide --slice for every remaining dimension not included in --plot-dims.
zarr-dump /path/to/zarr/store \
  --plot temperature \
  --plot-dims y,x \
  --slice time=0
```

If the variable has extra dimensions (beyond the two plotted dims), the viewer supports interactive navigation:

- Tab: next dimension
- ←/→ or ↑/↓: ±1 (Shift = ×10)
- PgUp/PgDn: ±10 (Shift = ×100)
- Home/End: min/max
- Esc/q: quit

Notes:
- Array slice plots use `--plot-dims` and `--slice` to select dimensions and indices.
- `-c/--coordinate-data` is not supported together with `--plot`.

### Save a plot as PNG

Add `--output PATH` to save the plot without opening a window.

```bash
zarr-dump climate.zarr --plot temperature --plot-dims y,x --slice time=0 --output slice.png
zarr-dump observations.nc --plot /ocean/temperature --plot-dims y,x --slice time=0 --output ocean.png
zarr-dump measurements.parquet --plot depth,temperature --output profile.png
zarr-dump stations.csv --plot longitude,latitude --output stations.png
```

Array PNGs label each axis with numeric coordinate values and units when available. They use dimension coordinates first, then referenced coordinates that give one value per cell along that axis in the selected slice. An axis uses zero-based cell indices if its coordinates are unavailable, unreadable, or vary along both plotted dimensions. Ticks stay at cell centers, so irregular coordinates preserve the original cell layout.

The Viridis color bar shows the color scale and the variable's units when available. Small slices are enlarged by whole cells for readability. Non-finite values appear in black. Packed Zarr variables display stored values on the color bar. NetCDF plots use decoded values.

Table PNGs export a scatter chart with axis labels. The output directory must exist. Saving replaces an existing output file after the PNG has been encoded.

### Use a fixed color scale

Set `--vmin` and `--vmax` to the same values for each Zarr or NetCDF slice you want to compare.

```bash
zarr-dump climate.zarr --plot temperature --plot-dims y,x --slice time=0 --vmin 270 --vmax 310 --output time0.png
zarr-dump climate.zarr --plot temperature --plot-dims y,x --slice time=1 --vmin 270 --vmax 310 --output time1.png
```

Values outside the limits use the nearest endpoint color. Each omitted limit is chosen from the slice automatically, and interactive navigation keeps any supplied limits fixed.

### Export a range of slices

With `--output`, Zarr and NetCDF plots accept a zero-based range such as `--slice time=0:12`. This command saves indices 0 through 11 as `frame_0.png` through `frame_11.png`, all using the same color limits.

```bash
zarr-dump climate.zarr --plot temperature --plot-dims y,x --slice time=0:12 \
  --vmin 270 --vmax 310 --output frame.png
```

Use `--slice dim=index` for any remaining dimension you want to hold fixed. If you specify multiple ranges, the command exports every combination and appends the indices in the order you supplied the ranges.

### Animate a range of slices

Use a `.gif` output path with a Zarr or NetCDF slice range to save one looping animation. The frames retain their coordinate axes, slice indices, and color bar.

```bash
zarr-dump climate.zarr --plot temperature --plot-dims y,x --slice time=0:12 \
  --vmin 270 --vmax 310 --fps 5 --output animation.gif
```

`--fps` sets the frame rate and defaults to 10. GIF frame delays use 0.01-second increments, with rounding spread across frames to keep the average rate close to the requested value. Every frame shares a color scale. The exporter calculates any omitted color limit from the finite values across all selected slices.

## Example output (abridged)

```text
Opening Zarr store: ./climate_data/
zarr store {
dimensions:
    lat = 180 ;
    lon = 360 ;
    time = 365 ;
variables:
    float temperature(time, lat, lon) ;
        temperature:standard_name = "air_temperature" ;
        temperature:units = "K" ;
// global attributes:
    :Conventions = "CF-1.8" ;
// CF summary:
    // Conventions: CF-1.8
    // Axes:
    //   T: time (dims 'time')
    //   Y: lat (dims 'lat')
    //   X: lon (dims 'lon')
    // Suggested plot dims: lat,lon
    // Suggested slice dims: time
    // Candidate data variables: temperature
}
```

## Supported Zarr Features

- Zarr v2 and v3 specifications
- **v2**: consolidated metadata (`.zmetadata`) and hierarchical metadata (`.zarray`, `.zattrs`, `.zgroup`)
- **v3**: `zarr.json` at the root and per-array `zarr.json`
- Array and global attributes
- Nested groups
- Common primitive dtypes (e.g. int/float/bool/strings) and dtype display
- Compression/filter metadata reporting

## Limitations

- Local filesystem inputs only (no S3/HTTP/GCS)
- Data inspection is intentionally limited:
  - `-c/--coordinate-data` reads and prints 1D coordinate variable values
  - `--plot` reads and displays a numeric 2D slice
  - `--plot X_COLUMN,Y_COLUMN` reads and displays numeric table columns
- Complex/structured dtypes have limited support (especially for data reading)

## Architecture

Core modules:

- `src/main.rs`: CLI and formatting (`NetCdfFormatter`)
- `src/file.rs`: format detection and metadata readers for local files
- `src/netcdf.rs`: NetCDF headers, coordinate values, and hyperslab reads
- `src/tabular.rs`: column selection and numeric data reads for scatter plots
- `src/store.rs`: metadata loading (consolidated + hierarchical fallback) and data reads used by `-c`/plotting
- `src/metadata.rs`: internal metadata structures and dimension inference
- `src/cf.rs`: CF summary + `cf-check` implementation
- `src/plot.rs` and `src/visualize.rs`: 2D slice plotting + navigation

## Development

```bash
# Run tests
cargo test

# Format
cargo fmt

# Lint
cargo clippy -- -D warnings
```

## License

MIT License - see LICENSE file for details.
