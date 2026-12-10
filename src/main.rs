mod cf;
mod file;
mod netcdf;
mod plot_axes;
mod tabular;
mod visualize;

use anyhow::Context;
use clap::{Parser, Subcommand};
use file::FileFormat;
use metadata::{AttributeValue, Variable, ZarrMetadata};
use std::collections::HashMap;
use std::fs;
use std::io::ErrorKind;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process;
use store::ZarrStore;
use zarr_dump::{metadata, plot, store};

type ReadSubset<'a> = dyn Fn(&Variable, &[Range<u64>]) -> anyhow::Result<Vec<f64>> + 'a;

#[derive(Clone, Copy)]
pub(crate) enum ArrayFormat {
    Zarr,
    Netcdf,
}

#[derive(Subcommand)]
enum Command {
    /// Check CF conventions (metadata + light-touch coordinate checks)
    CfCheck {
        /// Path to a Zarr store or NetCDF file
        path: PathBuf,
    },
}

#[derive(Parser)]
#[command(name = env!("CARGO_BIN_NAME"))]
#[command(version)]
#[command(
    about = "Inspect and plot scientific datasets from the terminal.",
    long_about = "Inspect and plot scientific datasets from the terminal.\n\nSupports Zarr, NetCDF, Parquet, CSV, and TSV."
)]
#[command(arg_required_else_help = true)]
#[command(subcommand_precedence_over_arg = true)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,

    /// Path to a Zarr store directory or a supported data file
    #[arg(value_name = "PATH")]
    path: Option<PathBuf>,

    /// Select a file format explicitly (default: detect from signature or extension)
    #[arg(long, global = true, value_enum)]
    format: Option<FileFormat>,

    /// Disable colored output
    #[arg(long)]
    no_color: bool,

    /// Show coordinate values from Zarr or NetCDF (like ncdump -c)
    #[arg(short = 'c', long = "coordinate-data")]
    coordinate_data: bool,

    /// Plot an array variable (VAR) or two table columns (X_COLUMN,Y_COLUMN)
    #[arg(long, value_name = "VAR_OR_COLUMNS")]
    plot: Option<String>,

    /// Save PNGs or an animated GIF without opening a window
    #[arg(long, value_name = "PATH", requires = "plot")]
    output: Option<PathBuf>,

    /// Frames per second for GIF output (default: 10)
    #[arg(
        long,
        value_name = "RATE",
        requires = "output",
        allow_negative_numbers = true
    )]
    fps: Option<f64>,

    /// Lower color limit for Zarr and NetCDF plots (default: slice minimum)
    #[arg(
        long,
        value_name = "VALUE",
        requires = "plot",
        allow_negative_numbers = true
    )]
    vmin: Option<f64>,

    /// Upper color limit for Zarr and NetCDF plots (default: slice maximum)
    #[arg(
        long,
        value_name = "VALUE",
        requires = "plot",
        allow_negative_numbers = true
    )]
    vmax: Option<f64>,

    /// Dimensions to plot, formatted as 'dim_y,dim_x'
    #[arg(long, value_name = "DIM_Y,DIM_X", requires = "plot")]
    plot_dims: Option<String>,

    /// Select a fixed index or, with --output, a start:end range with an exclusive end
    #[arg(long, value_name = "DIM=INDEX_OR_RANGE", requires = "plot")]
    slice: Vec<String>,
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {}", e);

        // Print the error chain for better context
        for cause in e.chain().skip(1) {
            eprintln!("  Caused by: {}", cause);
        }

        process::exit(1);
    }
}

async fn run() -> anyhow::Result<()> {
    let args = Args::parse();

    let (path, cf_check) = match &args.command {
        Some(Command::CfCheck { path }) => (path.as_path(), true),
        None => (
            args.path
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("Missing input path"))?,
            false,
        ),
    };

    let input = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            anyhow::bail!("Input path '{}' does not exist.", path.display());
        }
        Err(err) => {
            return Err(err).with_context(|| format!("Failed to access '{}'", path.display()));
        }
    };

    anyhow::ensure!(
        args.plot.is_none() || !args.coordinate_data,
        "--coordinate-data (-c) is not supported with --plot. Run the commands separately."
    );
    let has_color_limits = args.vmin.is_some() || args.vmax.is_some();
    anyhow::ensure!(
        !cf_check || !has_color_limits,
        "--vmin and --vmax are only supported for array plots."
    );
    anyhow::ensure!(
        !cf_check || args.output.is_none(),
        "--output is only supported for plots."
    );
    let gif_output = args.output.as_deref().is_some_and(is_gif_output);
    anyhow::ensure!(
        args.fps.is_none() || gif_output,
        "--fps requires a .gif output path."
    );

    if input.is_file() {
        let format = args.format.map_or_else(|| FileFormat::detect(path), Ok)?;
        if matches!(format, FileFormat::Netcdf) {
            if cf_check || args.plot.is_some() {
                let file = netcdf::open(path)?;
                let metadata = netcdf::inspection_metadata(&file)?;
                let read_subset = |variable: &Variable, ranges: &[Range<u64>]| {
                    netcdf::read_subset(&file, variable, ranges)
                };
                return match args.plot.as_deref() {
                    Some(plot_var) if !cf_check => plot_variable(
                        &args,
                        path,
                        plot_var,
                        &metadata,
                        ArrayFormat::Netcdf,
                        &read_subset,
                    ),
                    _ => print_cf_check(&metadata, ArrayFormat::Netcdf, &read_subset),
                };
            }
        } else {
            anyhow::ensure!(!cf_check, "cf-check requires a Zarr store or NetCDF file.");
            anyhow::ensure!(
                !args.coordinate_data,
                "--coordinate-data requires a Zarr store or NetCDF file."
            );
            if let Some(columns) = &args.plot {
                anyhow::ensure!(
                    !gif_output,
                    "GIF output is only supported for Zarr and NetCDF slice ranges."
                );
                anyhow::ensure!(
                    !has_color_limits,
                    "--vmin and --vmax are only supported for Zarr and NetCDF plots."
                );
                anyhow::ensure!(
                    args.plot_dims.is_none() && args.slice.is_empty(),
                    "Table plots use --plot X_COLUMN,Y_COLUMN. --plot-dims and --slice apply to array plots."
                );
                if let Some(output) = &args.output {
                    ensure_separate_output(path, output)?;
                }
                return tabular::plot_file(format, path, columns, args.output.as_deref());
            }
        }
        return format.dump(path, args.coordinate_data);
    }

    anyhow::ensure!(
        input.is_dir(),
        "'{}' must be a regular file or a Zarr store directory.",
        path.display()
    );
    anyhow::ensure!(
        args.format.is_none(),
        "--format applies to file inputs. Pass the Zarr store directory without --format."
    );

    println!("Opening Zarr store: {}", path.display());

    // Create and load Zarr store
    let store = ZarrStore::new(path)?;
    let metadata = store
        .load_metadata()
        .await
        .with_context(|| format!("Failed to load Zarr store from '{}'", path.display()))?;

    let read_subset =
        |variable: &Variable, ranges: &[Range<u64>]| store.read_array_subset_f64(variable, ranges);
    if cf_check {
        print_cf_check(&metadata, ArrayFormat::Zarr, &read_subset)
    } else if let Some(plot_var) = &args.plot {
        plot_variable(
            &args,
            path,
            plot_var,
            &metadata,
            ArrayFormat::Zarr,
            &read_subset,
        )
    } else {
        print_metadata_summary(&metadata, args.no_color, args.coordinate_data, &store).await
    }
}

fn print_cf_check(
    metadata: &ZarrMetadata,
    format: ArrayFormat,
    read_subset: &ReadSubset<'_>,
) -> anyhow::Result<()> {
    let report = cf::cf_check(metadata, format, read_subset);
    report.print();
    anyhow::ensure!(!report.has_errors(), "CF check failed");
    Ok(())
}

fn plot_variable(
    args: &Args,
    input: &Path,
    plot_var: &str,
    metadata: &ZarrMetadata,
    format: ArrayFormat,
    read_subset: &ReadSubset<'_>,
) -> anyhow::Result<()> {
    let color_limits = visualize::ColorLimits::new(args.vmin, args.vmax)?;
    let plot_dims = args
        .plot_dims
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("--plot-dims is required when using --plot"))?;
    let (dim_y, dim_x) = plot::parse_plot_dims(plot_dims)?;
    let mut slices = HashMap::new();
    let mut slice_ranges = Vec::new();
    for (dim, index) in plot::parse_slice_arguments(&args.slice)? {
        match index {
            plot::SliceIndex::Single(index) => {
                slices.insert(dim, index);
            }
            plot::SliceIndex::Range(range) => {
                // Validate the largest selected index before writing any frames.
                slices.insert(dim.clone(), range.end - 1);
                slice_ranges.push((dim, range));
            }
        }
    }
    anyhow::ensure!(
        slice_ranges.is_empty() || args.output.is_some(),
        "A --slice range requires --output PATH."
    );

    let variables = &metadata.variables;
    let requested = plot_var.trim();
    let var_key = if variables.contains_key("")
        && (requested == "/" || requested.eq_ignore_ascii_case("root"))
    {
        ""
    } else {
        requested.trim_start_matches('/')
    };
    let variable = variables.get(var_key).ok_or_else(|| {
        let mut keys: Vec<&String> = variables.keys().collect();
        keys.sort();
        let shown = keys.len().min(20);
        let preview = keys
            .into_iter()
            .take(shown)
            .map(|k| if k.is_empty() { "root" } else { k.as_str() })
            .collect::<Vec<_>>()
            .join(", ");

        anyhow::anyhow!(
            "Variable '{}' not found in store. Available variables (first {}): {}",
            plot_var,
            shown,
            preview
        )
    })?;

    let select = |slices: &HashMap<String, u64>| {
        plot::build_plot_selection(variable, &dim_y, &dim_x, slices)
    };
    let selection = select(&slices)?;
    let read = |selection: &plot::PlotSelection| {
        read_subset(variable, &selection.ranges)
            .with_context(|| format!("Failed to read data for variable '{}'", plot_var))
    };
    let view = |selection: &plot::PlotSelection| visualize::ImageView {
        width: selection.width,
        height: selection.height,
        stride_y: selection.stride_y,
        stride_x: selection.stride_x,
    };
    if let Some(output) = &args.output {
        let name = if var_key.is_empty() {
            variable.name.as_str()
        } else {
            var_key
        };
        let value_label = colorbar_label(variable, format);
        let labels = |selection: &plot::PlotSelection, slices: &HashMap<String, u64>| {
            let fixed: Vec<_> = variable
                .dimensions
                .iter()
                .filter_map(|dim| {
                    slices
                        .get(&dim.name)
                        .map(|index| format!("{}={index}", dim.name))
                })
                .collect();
            let title = if fixed.is_empty() {
                name.to_owned()
            } else {
                format!("{name} ({})", fixed.join(", "))
            };
            let axes = plot_axes::for_slice(metadata, variable, selection, format, read_subset);
            (title, axes)
        };
        if is_gif_output(output) {
            anyhow::ensure!(
                !slice_ranges.is_empty(),
                "GIF output requires a --slice range."
            );
            ensure_separate_output(input, output)?;
            let frames = slice_combinations(slices, &slice_ranges).map(move |slices| {
                let selection = select(&slices)?;
                let (title, axes) = labels(&selection, &slices);
                Ok(visualize::AnimationFrame {
                    title,
                    axes,
                    read: move || read(&selection),
                })
            });
            return visualize::save_viridis_animation(
                output,
                args.fps.unwrap_or(10.0),
                view(&selection),
                &value_label,
                color_limits,
                frames,
            );
        }

        let save =
            |output: &Path, selection: &plot::PlotSelection, slices: &HashMap<String, u64>| {
                ensure_separate_output(input, output)?;
                let data = read(selection)?;
                let (title, axes) = labels(selection, slices);
                visualize::save_viridis_image(
                    output,
                    &data,
                    view(selection),
                    &title,
                    &axes,
                    &value_label,
                    color_limits,
                )
            };
        if slice_ranges.is_empty() {
            return save(output, &selection, &slices);
        }

        for slices in slice_combinations(slices, &slice_ranges) {
            let frame =
                indexed_output_path(output, slice_ranges.iter().map(|(dim, _)| slices[dim]))?;
            save(&frame, &select(&slices)?, &slices)
                .with_context(|| format!("Failed to export '{}'", frame.display()))?;
        }
        return Ok(());
    }

    let data = read(&selection)?;
    let view = view(&selection);
    let title_base = format!(
        "{}: {},{}",
        if var_key.is_empty() { "root" } else { plot_var },
        selection.dim_y_name,
        selection.dim_x_name
    );

    let mut nav_dims = Vec::new();
    for (i, dim) in variable.dimensions.iter().enumerate() {
        if dim.name == dim_y || dim.name == dim_x {
            continue;
        }

        let idx = *slices
            .get(&dim.name)
            .expect("slice indices should be validated by build_plot_selection");
        let size = variable.shape[i];
        if size == 0 {
            return Err(anyhow::anyhow!(
                "Dimension '{}' has length 0 in variable '{}' (cannot navigate).",
                dim.name,
                variable.name
            ));
        }

        nav_dims.push(visualize::SliceDimension {
            name: dim.name.clone(),
            index: idx,
            max: size - 1,
        });
    }

    if nav_dims.is_empty() {
        visualize::show_viridis_image(&title_base, &data, view, color_limits)?;
    } else {
        println!(
            "Navigation: Tab=next dim, ←/→ or ↑/↓=±1 (Shift=×10), PgUp/PgDn=±10 (Shift=×100), Home/End=min/max, Esc/q=quit"
        );
        visualize::show_viridis_image_with_navigation(
            &title_base,
            data,
            view,
            nav_dims,
            color_limits,
            |dims| {
                let slices: HashMap<String, u64> =
                    dims.iter().map(|d| (d.name.clone(), d.index)).collect();
                let selection = plot::build_plot_selection(variable, &dim_y, &dim_x, &slices)?;
                read_subset(variable, &selection.ranges)
            },
        )?;
    }

    Ok(())
}

fn slice_combinations(
    mut slices: HashMap<String, u64>,
    ranges: &[(String, Range<u64>)],
) -> impl Iterator<Item = HashMap<String, u64>> + Clone + '_ {
    for (dim, range) in ranges {
        slices.insert(dim.clone(), range.start);
    }
    let mut finished = false;
    std::iter::from_fn(move || {
        if finished {
            return None;
        }
        let current = slices.clone();
        // Advance the last range first and carry into earlier ranges as needed.
        for (dim, range) in ranges.iter().rev() {
            let index = slices.get_mut(dim).expect("ranged dimension is present");
            *index += 1;
            if *index < range.end {
                return Some(current);
            }
            *index = range.start;
        }
        finished = true;
        Some(current)
    })
}

fn is_gif_output(path: &Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("gif"))
}

fn ensure_separate_output(input: &Path, output: &Path) -> anyhow::Result<()> {
    if let Ok(target) = fs::canonicalize(output) {
        let source = fs::canonicalize(input)
            .with_context(|| format!("Failed to resolve '{}'", input.display()))?;
        anyhow::ensure!(
            source != target,
            "--output must differ from the input path."
        );
    }
    Ok(())
}

fn indexed_output_path(
    output: &Path,
    indices: impl Iterator<Item = u64>,
) -> anyhow::Result<PathBuf> {
    let stem = if output
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("png"))
    {
        output.file_stem()
    } else {
        output.file_name()
    };
    let mut name = stem
        .context("--output must include a filename.")?
        .to_os_string();
    for index in indices {
        name.push(format!("_{index}"));
    }
    name.push(".png");
    Ok(output.with_file_name(name))
}

fn colorbar_label(variable: &Variable, format: ArrayFormat) -> String {
    if matches!(format, ArrayFormat::Zarr)
        && ["scale_factor", "add_offset"]
            .iter()
            .any(|key| variable.attributes.contains_key(*key))
    {
        return "Stored value".into();
    }
    match variable.attributes.get("units") {
        Some(AttributeValue::String(units)) if !units.trim().is_empty() => {
            format!("Value ({})", units.trim())
        }
        _ => "Value".into(),
    }
}

async fn print_metadata_summary(
    metadata: &ZarrMetadata,
    no_color: bool,
    coordinate_data: bool,
    store: &ZarrStore,
) -> anyhow::Result<()> {
    let formatter = NetCdfFormatter::new(!no_color);
    formatter
        .print_header(metadata, coordinate_data, store)
        .await?;
    Ok(())
}

/// NetCDF-style header formatter with color support
struct NetCdfFormatter {
    use_color: bool,
}

impl NetCdfFormatter {
    fn new(use_color: bool) -> Self {
        Self { use_color }
    }

    async fn print_header(
        &self,
        metadata: &ZarrMetadata,
        coordinate_data: bool,
        store: &ZarrStore,
    ) -> anyhow::Result<()> {
        let store_name = "store"; // Could be extracted from path if needed

        // Header
        println!(
            "{} {} {{",
            self.colorize("zarr", "34"),    // Blue for keyword
            self.colorize(store_name, "1")  // Bold for store name
        );

        // Dimensions section
        self.print_dimensions(metadata);

        // Variables section
        self.print_variables(metadata);

        // Global attributes section
        self.print_global_attributes(metadata);

        // CF summary section
        self.print_cf_summary(metadata);

        // Coordinate data section (if requested)
        if coordinate_data {
            self.print_coordinate_data(metadata, store).await?;
        }

        // Closing brace
        println!("}}");
        Ok(())
    }

    fn print_dimensions(&self, metadata: &ZarrMetadata) {
        if metadata.dimensions.is_empty() {
            return;
        }

        println!("{}", self.colorize("dimensions:", "32")); // Green for section headers

        let mut sorted_dims: Vec<_> = metadata.dimensions.iter().collect();
        sorted_dims.sort_by_key(|(name, _)| name.as_str());

        for (name, dim_info) in sorted_dims {
            if dim_info.is_unlimited {
                println!(
                    "    {} = {} ; {}",
                    self.colorize(name, "36"), // Cyan for dimension names
                    self.colorize("UNLIMITED", "33"), // Yellow for UNLIMITED
                    self.colorize(&format!("// ({} currently)", dim_info.max_length), "90") // Gray for comments
                );
            } else {
                println!(
                    "    {} = {} ;",
                    self.colorize(name, "36"), // Cyan for dimension names
                    self.colorize(&format!("{}", dim_info.max_length), "33")  // Yellow for values
                );
            }
        }
    }

    fn print_variables(&self, metadata: &ZarrMetadata) {
        if metadata.variables.is_empty() {
            return;
        }

        println!("{}", self.colorize("variables:", "32")); // Green for section headers

        let mut sorted_vars: Vec<_> = metadata.variables.iter().collect();
        sorted_vars.sort_by_key(|(path, _)| path.as_str());

        for (path, variable) in sorted_vars.iter() {
            // Variable declaration line
            let var_name = if path.is_empty() {
                "root"
            } else {
                &variable.name
            };
            let dims_str = self.format_variable_dimensions(&variable.dimensions);

            println!(
                "    {} {}({}) ;",
                self.colorize(&self.map_dtype_to_netcdf(&variable.dtype), "35"), // Magenta for data types
                self.colorize(var_name, "36"), // Cyan for variable names
                dims_str
            );

            // Variable attributes
            self.print_variable_attributes(var_name, &variable.attributes);
        }
    }

    fn print_variable_attributes(
        &self,
        var_name: &str,
        attributes: &std::collections::HashMap<String, AttributeValue>,
    ) {
        let mut sorted_attrs: Vec<_> = attributes.iter().collect();
        sorted_attrs.sort_by_key(|(key, _)| key.as_str());

        for (key, value) in sorted_attrs {
            let formatted_value = self.format_attribute_value(value);
            println!(
                "        {}:{} = {} ;",
                self.colorize(var_name, "36"), // Cyan for variable name
                self.colorize(key, "33"),      // Yellow for attribute name
                formatted_value
            );
        }
    }

    fn print_global_attributes(&self, metadata: &ZarrMetadata) {
        if metadata.global_attributes.is_empty() {
            return;
        }

        println!("{}", self.colorize("// global attributes:", "90")); // Gray for comments

        let mut sorted_attrs: Vec<_> = metadata.global_attributes.iter().collect();
        sorted_attrs.sort_by_key(|(key, _)| key.as_str());

        for (key, value) in sorted_attrs {
            let formatted_value = self.format_attribute_value(value);
            println!(
                "    :{} = {} ;",
                self.colorize(key, "33"), // Yellow for attribute name
                formatted_value
            );
        }
    }

    fn print_cf_summary(&self, metadata: &ZarrMetadata) {
        let summary = cf::cf_summary(metadata);

        println!("{}", self.colorize("// CF summary:", "90"));

        match &summary.conventions {
            Some(s) => println!("    // Conventions: {}", self.colorize(s, "31")),
            None => println!("    // Conventions: <missing>"),
        }

        if summary.axes.is_empty() {
            println!("    // Axes: <none detected>");
        } else {
            println!("    // Axes:");
            for axis in &summary.axes {
                let dims_str = if axis.dims.is_empty() {
                    "<none>".to_string()
                } else {
                    axis.dims
                        .iter()
                        .map(|d| self.colorize(d, "36"))
                        .collect::<Vec<_>>()
                        .join(",")
                };

                println!(
                    "    //   {}: {} (dims '{}')",
                    self.colorize(&axis.axis.to_string(), "33"),
                    self.colorize(&axis.coord_var, "36"),
                    dims_str
                );
            }
        }

        if let Some((dim_y, dim_x)) = &summary.suggested_plot_dims {
            println!(
                "    // Suggested plot dims: {},{}",
                self.colorize(dim_y, "36"),
                self.colorize(dim_x, "36")
            );
        }

        if !summary.suggested_slice_dims.is_empty() {
            println!(
                "    // Suggested slice dims: {}",
                summary
                    .suggested_slice_dims
                    .iter()
                    .map(|d| self.colorize(d, "36"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }

        if !summary.candidate_data_vars.is_empty() {
            println!(
                "    // Candidate data variables: {}",
                summary
                    .candidate_data_vars
                    .iter()
                    .map(|v| self.colorize(v, "36"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
    }

    fn format_variable_dimensions(&self, dimensions: &[metadata::Dimension]) -> String {
        let dim_names: Vec<String> = dimensions
            .iter()
            .map(|d| {
                self.colorize(&d.name, "36") // Cyan for dimension names
            })
            .collect();
        dim_names.join(", ")
    }

    fn format_attribute_value(&self, value: &AttributeValue) -> String {
        match value {
            AttributeValue::String(s) => {
                // Handle string quoting and escaping
                let escaped = s.replace('\"', "\\\"").replace('\n', "\\n");
                self.colorize(&format!("\"{}\"", escaped), "31") // Red for strings
            }
            AttributeValue::Number(n) => {
                self.colorize(&format!("{}", n), "33") // Yellow for numbers
            }
            AttributeValue::Integer(i) => {
                self.colorize(&format!("{}", i), "33") // Yellow for numbers
            }
            AttributeValue::Boolean(b) => {
                self.colorize(&format!("{}", b), "35") // Magenta for booleans
            }
            AttributeValue::Array(arr) => {
                let elements: Vec<String> = arr
                    .iter()
                    .take(5) // Limit array display
                    .map(|v| self.format_attribute_value(v))
                    .collect();
                let array_str = if arr.len() > 5 {
                    format!("[{}, ...]", elements.join(", "))
                } else {
                    format!("[{}]", elements.join(", "))
                };
                self.colorize(&array_str, "37") // White for arrays
            }
            AttributeValue::Object(_) => {
                self.colorize("{...}", "37") // White for objects
            }
            AttributeValue::Null => {
                self.colorize("null", "90") // Gray for null
            }
        }
    }

    fn map_dtype_to_netcdf(&self, dtype: &str) -> String {
        // Map Zarr dtypes to NetCDF-like types
        match dtype {
            s if s.starts_with("|S") || s.starts_with("|U") || s == "<U1" => "char".to_string(),
            "<i1" | ">i1" | "|i1" => "byte".to_string(),
            "<i2" | ">i2" => "short".to_string(),
            "<i4" | ">i4" => "int".to_string(),
            "<i8" | ">i8" => "int64".to_string(),
            "<u1" | ">u1" | "|u1" => "ubyte".to_string(),
            "<u2" | ">u2" => "ushort".to_string(),
            "<u4" | ">u4" => "uint".to_string(),
            "<u8" | ">u8" => "uint64".to_string(),
            "<f4" | ">f4" => "float".to_string(),
            "<f8" | ">f8" => "double".to_string(),
            "<c8" | ">c8" => "complex64".to_string(),
            "<c16" | ">c16" => "complex128".to_string(),
            "?" => "bool".to_string(),
            other => other.to_string(), // Fallback to original
        }
    }

    async fn print_coordinate_data(
        &self,
        metadata: &ZarrMetadata,
        store: &ZarrStore,
    ) -> anyhow::Result<()> {
        let mut coordinate_vars = cf::find_coordinate_variables(metadata);
        coordinate_vars.sort_by_key(|(path, _)| *path);

        if coordinate_vars.is_empty() {
            return Ok(());
        }

        println!("{}", self.colorize("data:", "32")); // Green for section header
        println!();

        // Read and display coordinate data
        for (_, var) in coordinate_vars {
            match store.read_coordinate_data(var).await {
                Ok(data) => {
                    let formatted_data = self.format_coordinate_values(&data);
                    println!(" {} = {} ;", self.colorize(&var.name, "36"), formatted_data);
                    println!(); // Add blank line between variables
                }
                Err(e) => {
                    // If we can't read the data, show an error message but continue
                    println!(
                        " {} = {} ;",
                        self.colorize(&var.name, "36"),
                        self.colorize(&format!("<error reading data: {}>", e), "31")
                    );
                }
            }
        }

        Ok(())
    }

    fn format_coordinate_values(&self, data: &[f64]) -> String {
        const MAX_VALUES_PER_LINE: usize = 8;
        const LINE_WIDTH: usize = 76;

        if data.is_empty() {
            return self.colorize("<no data>", "90");
        }

        let mut lines = Vec::new();
        let mut current_line = String::new();
        let mut values_on_line = 0;

        for (i, &value) in data.iter().enumerate() {
            let formatted_val = if value.fract() == 0.0 && value.abs() < 1e10 {
                format!("{}", value as i64)
            } else if value.abs() >= 1e6 || (value.abs() < 1e-3 && value != 0.0) {
                format!("{:e}", value)
            } else {
                format!("{}", value)
            };

            let val_str = if i == data.len() - 1 {
                // Last value, no comma
                formatted_val
            } else {
                format!("{}, ", formatted_val)
            };

            // Check if adding this value would exceed line width or max values per line
            if (values_on_line >= MAX_VALUES_PER_LINE
                || (current_line.len() + val_str.len()) > LINE_WIDTH)
                && !current_line.is_empty()
            {
                lines.push(current_line.trim_end_matches(", ").to_string());
                current_line = String::new();
                values_on_line = 0;
            }

            current_line.push_str(&val_str);
            values_on_line += 1;
        }

        // Add the remaining line
        if !current_line.is_empty() {
            lines.push(current_line.trim_end_matches(", ").to_string());
        }

        // Join lines with proper indentation (like ncdump)
        if lines.len() == 1 {
            self.colorize(&lines[0], "33") // Yellow for values
        } else {
            let first_line = self.colorize(&lines[0], "33");
            let remaining_lines: Vec<String> = lines[1..]
                .iter()
                .map(|line| format!("    {}", self.colorize(line, "33")))
                .collect();

            if remaining_lines.is_empty() {
                first_line
            } else {
                format!("{}, \n{}", first_line, remaining_lines.join(", \n"))
            }
        }
    }

    fn colorize(&self, text: &str, color_code: &str) -> String {
        if self.use_color {
            format!("\x1b[{}m{}\x1b[0m", color_code, text)
        } else {
            text.to_string()
        }
    }
}
