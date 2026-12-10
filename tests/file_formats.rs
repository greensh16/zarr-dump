use parquet::data_type::{ByteArray, ByteArrayType, DoubleType, Int32Type};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::{self, File};
use std::io::BufReader;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;
use tempfile::TempDir;

fn command() -> Command {
    Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
}

fn stdout(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn stderr(output: Output) -> String {
    assert!(!output.status.success());
    String::from_utf8(output.stderr).unwrap()
}

#[test]
fn legacy_command_preserves_its_version_output_and_accepts_the_same_arguments() {
    let binaries = [
        (env!("CARGO_BIN_EXE_hpc-inspect"), "hpc-inspect"),
        (env!("CARGO_BIN_EXE_zarr-dump"), "zarr-dump"),
    ];
    for (binary, name) in binaries {
        let version = stdout(Command::new(binary).arg("--version").output().unwrap());
        assert_eq!(
            version.trim(),
            format!("{name} {}", env!("CARGO_PKG_VERSION"))
        );
    }

    let temp = TempDir::new().unwrap();
    let input = temp.path().join("observations.nc");
    fs::write(&input, include_bytes!("fixtures/classic.nc")).unwrap();
    let [primary, legacy] = binaries
        .map(|(binary, _)| stdout(Command::new(binary).arg(&input).arg("-c").output().unwrap()));
    assert_eq!(primary, legacy);
}

#[test]
fn detects_classic_netcdf_variants_without_extensions() {
    let temp = TempDir::new().unwrap();
    // Produced from classic.cdl with ncgen -3, -6, and -5.
    let fixtures: &[(&str, &[u8])] = &[
        ("CDF-1", include_bytes!("fixtures/classic.nc")),
        ("CDF-2", include_bytes!("fixtures/offset64.nc")),
        ("CDF-5", include_bytes!("fixtures/cdf5.nc")),
    ];
    for (format, bytes) in fixtures {
        let path = temp.path().join(format);
        fs::write(&path, bytes).unwrap();
        let output = stdout(command().arg(path).output().unwrap());
        assert!(output.contains(format), "{output}");
        assert!(
            output.contains("time = UNLIMITED ; // (2 currently)"),
            "{output}"
        );
        assert!(
            output.contains("float temperature(time, station) ;"),
            "{output}"
        );
        assert!(output.contains(r#"temperature:units = "K""#), "{output}");
        assert!(
            output.contains(r#":title = "Station observations""#),
            "{output}"
        );
    }
}

#[test]
fn prints_netcdf4_groups_and_typed_attributes() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("model.nc");
    // Produced from grouped.cdl with ncgen -4.
    fs::write(&path, include_bytes!("fixtures/grouped.nc")).unwrap();
    let output = stdout(command().arg(&path).output().unwrap());
    assert!(output.contains("NetCDF-4"), "{output}");
    assert!(output.contains(r#":title = "Model output""#), "{output}");
    let (_, ocean) = output.split_once("group: ocean {").unwrap();
    assert!(ocean.contains("x = 3 ;"), "{ocean}");
    assert!(ocean.contains("double salinity(time, x) ;"), "{ocean}");
    assert!(ocean.contains(r#":description = "Ocean grid""#), "{ocean}");
    assert!(
        ocean.contains(":large_integer = 18446744073709551615 ;"),
        "{ocean}"
    );
}

fn create_parquet(path: &Path) {
    let schema = parse_message_type(
        "message stations {
            REQUIRED INT32 id;
            REQUIRED DOUBLE temperature;
            OPTIONAL group station {
                REQUIRED BYTE_ARRAY name (UTF8);
            }
        }",
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_created_by("hpc-inspect test".into())
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "dataset".into(),
            Some("stations".into()),
        )]))
        .build();
    let mut writer = SerializedFileWriter::new(
        File::create(path).unwrap(),
        Arc::new(schema),
        Arc::new(props),
    )
    .unwrap();
    let mut group = writer.next_row_group().unwrap();

    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int32Type>()
        .write_batch(&[1, 2], None, None)
        .unwrap();
    column.close().unwrap();

    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<DoubleType>()
        .write_batch(&[13.5, 19.0], None, None)
        .unwrap();
    column.close().unwrap();

    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<ByteArrayType>()
        .write_batch(&[ByteArray::from("north")], Some(&[1, 0]), None)
        .unwrap();
    column.close().unwrap();

    group.close().unwrap();
    writer.close().unwrap();
}

#[test]
fn prints_parquet_footer_metadata_and_nested_schema() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("table");
    create_parquet(&path);

    let output = stdout(command().arg(path).output().unwrap());
    assert!(output.contains("parquet {"), "{output}");
    assert!(output.contains("rows: 2"), "{output}");
    assert!(output.contains("row groups: 1"), "{output}");
    assert!(output.contains("leaf columns: 3"), "{output}");
    assert!(output.contains(r#""dataset" = "stations""#), "{output}");
    assert!(output.contains("REQUIRED INT32 id;"), "{output}");
    assert!(output.contains("OPTIONAL group station"), "{output}");
    assert!(output.contains("name (UTF8)"), "{output}");
}

#[test]
fn reads_quoted_delimited_headers_and_supports_format_override() {
    let temp = TempDir::new().unwrap();
    let csv = temp.path().join("table.CSV");
    fs::write(&csv, "PAR1,\"station,name\",value\r\n1,\"A, B\",2\r\n").unwrap();
    let output = stdout(command().arg(csv).output().unwrap());
    assert!(output.contains("CSV {"), "{output}");
    assert!(output.contains("columns: 3"), "{output}");
    assert!(output.contains(r#"2: "station,name""#), "{output}");

    let tsv_content = "id\t\"station\tname\"\n1\tNorth\n";
    let tsv = temp.path().join("table.tsv");
    let extensionless = temp.path().join("text-data");
    fs::write(&tsv, tsv_content).unwrap();
    fs::write(&extensionless, tsv_content).unwrap();
    let output = stdout(command().arg(tsv).output().unwrap());
    assert!(output.contains("TSV {"), "{output}");
    assert!(output.contains(r#"2: "station\tname""#), "{output}");
    let overridden = stdout(
        command()
            .arg(extensionless)
            .args(["--format", "tsv"])
            .output()
            .unwrap(),
    );
    assert_eq!(output, overridden);
}

#[test]
fn reports_unknown_formats_invalid_metadata_and_unsupported_options() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("unknown.bin");
    fs::write(&path, b"unknown").unwrap();
    let error = stderr(command().arg(path).output().unwrap());
    assert!(error.contains("Unrecognized file format"), "{error}");

    let path = temp.path().join("damaged.parquet");
    fs::write(&path, b"PAR1").unwrap();
    let error = stderr(command().arg(&path).output().unwrap());
    assert!(error.contains("Failed to read Parquet footer"), "{error}");

    let error = stderr(command().arg(&path).arg("-c").output().unwrap());
    assert!(
        error.contains("requires a Zarr store or NetCDF file"),
        "{error}"
    );
    let error = stderr(
        command()
            .arg(&path)
            .args(["--plot", "x,y"])
            .output()
            .unwrap(),
    );
    assert!(error.contains("Failed to read Parquet footer"), "{error}");
    let error = stderr(command().arg("cf-check").arg(&path).output().unwrap());
    assert!(
        error.contains("cf-check requires a Zarr store or NetCDF file"),
        "{error}"
    );
}

#[test]
fn validates_table_plot_columns_and_options_before_opening_a_window() {
    let temp = TempDir::new().unwrap();
    let csv = temp.path().join("points.csv");
    fs::write(&csv, "x,y\n1,\nNaN,2\n").unwrap();

    for (args, expected) in [
        (
            &["--plot", "x"][..],
            "Column plots require --plot X_COLUMN,Y_COLUMN",
        ),
        (
            &["--plot", "x,height"],
            r#"Column "height" not found. Available columns: "x", "y""#,
        ),
        (
            &["--plot", "x,y", "--plot-dims", "y,x"],
            "Table plots use --plot X_COLUMN,Y_COLUMN",
        ),
        (&["--plot", "x,y"], "No rows have finite numeric values"),
    ] {
        let error = stderr(command().arg(&csv).args(args).output().unwrap());
        assert!(error.contains(expected), "{error}");
    }

    let parquet = temp.path().join("points.parquet");
    create_parquet(&parquet);
    let error = stderr(
        command()
            .arg(parquet)
            .args(["--plot", "id,station.name"])
            .output()
            .unwrap(),
    );
    assert!(
        error.contains(r#"Column "station.name" must be a scalar numeric Parquet column"#),
        "{error}"
    );
}

#[test]
fn dumps_classic_and_grouped_netcdf_coordinate_values() {
    let temp = TempDir::new().unwrap();
    let classic = temp.path().join("classic.nc");
    fs::write(&classic, include_bytes!("fixtures/classic.nc")).unwrap();
    let output = stdout(command().arg(classic).arg("-c").output().unwrap());
    assert!(output.contains("time = 0, 1 ;"), "{output}");
    assert!(!output.contains("temperature = "), "{output}");

    let grouped = temp.path().join("grouped.nc");
    fs::write(&grouped, include_bytes!("fixtures/grouped.nc")).unwrap();
    let output = stdout(command().arg(grouped).arg("-c").output().unwrap());
    let (_, ocean) = output.split_once("group: ocean {").unwrap();
    assert!(ocean.contains("x = 0, 0, 2 ;"), "{ocean}");
    assert!(
        ocean.contains("observation = 9007199254740993, 9007199254740995 ;"),
        "{ocean}"
    );
    assert!(!ocean.contains("salinity = "), "{ocean}");
}

#[test]
fn cf_check_handles_netcdf_coordinates_and_group_references() {
    let temp = TempDir::new().unwrap();
    let classic = temp.path().join("observations.nc");
    let grouped = temp.path().join("model.nc");
    fs::write(&classic, include_bytes!("fixtures/classic.nc")).unwrap();
    fs::write(&grouped, include_bytes!("fixtures/grouped.nc")).unwrap();
    for path in [&classic, &grouped] {
        let output = stdout(command().arg("cf-check").arg(path).output().unwrap());
        assert!(output.contains("Conventions = 'CF-1.8'"), "{output}");
        assert!(
            output.contains("Time coordinate 'time' appears monotonic increasing"),
            "{output}"
        );
        assert!(!output.contains("_ARRAY_DIMENSIONS"), "{output}");
        assert!(!output.contains("was not found"), "{output}");
        assert!(output.contains("0 errors"), "{output}");
        if path == &grouped {
            assert!(
                output.contains("Coordinate 'x' is not monotonic"),
                "{output}"
            );
        }
    }
}

#[test]
fn netcdf_plot_cli_resolves_grouped_variables_and_validates_slices() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("model.nc");
    fs::write(&path, include_bytes!("fixtures/grouped.nc")).unwrap();
    let error = stderr(
        command()
            .arg(&path)
            .args(["--plot", "/ocean/packed", "--plot-dims", "y,x"])
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("Missing --slice for dimensions: time"),
        "{error}"
    );
    let error = stderr(
        command()
            .arg(path)
            .args([
                "--plot",
                "/ocean/packed",
                "--plot-dims",
                "y,x",
                "--slice",
                "time=2",
            ])
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("Index 2 out of bounds for dimension 'time'"),
        "{error}"
    );
}

fn read_png(path: &Path, width: u32, height: u32) -> Vec<u8> {
    let file = File::open(path).unwrap();
    let mut reader = png::Decoder::new(BufReader::new(file)).read_info().unwrap();
    let mut pixels = vec![0; reader.output_buffer_size().unwrap()];
    let info = reader.next_frame(&mut pixels).unwrap();
    assert_eq!((info.width, info.height), (width, height));
    assert_eq!(info.color_type, png::ColorType::Rgb);
    pixels
}

fn rgb_at(pixels: &[u8], width: usize, x: usize, y: usize) -> &[u8] {
    let offset = (y * width + x) * 3;
    &pixels[offset..offset + 3]
}

fn viridis_rgb(position: f64) -> [u8; 3] {
    let color = colorous::VIRIDIS.eval_continuous(position);
    [color.r, color.g, color.b]
}

fn headless_command() -> Command {
    let mut cli = command();
    cli.env_remove("DISPLAY")
        .env_remove("WAYLAND_DISPLAY")
        .env_remove("WAYLAND_SOCKET");
    cli
}

#[test]
fn exports_a_transposed_zarr_slice_as_png() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("grid.zarr");
    fs::create_dir(&root).unwrap();
    fs::write(
        root.join(".zarray"),
        r#"{"zarr_format":2,"shape":[2,3],"chunks":[2,3],"dtype":"<f4","compressor":null,"fill_value":0,"order":"C","filters":null}"#,
    )
    .unwrap();
    fs::write(
        root.join(".zattrs"),
        r#"{"_ARRAY_DIMENSIONS":["y","x"],"units":"K"}"#,
    )
    .unwrap();
    let chunk: Vec<_> = [0.0_f32, 1.0, 2.0, 3.0, 4.0, 5.0]
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect();
    fs::write(root.join("0.0"), chunk).unwrap();

    let path = temp.path().join("grid.png");
    let report = stdout(
        headless_command()
            .arg(&root)
            .args(["--plot", "/", "--plot-dims", "x,y", "--output"])
            .arg(&path)
            .output()
            .unwrap(),
    );
    assert!(report.contains("Saved plot to"), "{report}");
    let pixels = read_png(&path, 738, 434);
    for (index, value) in [0.0, 3.0, 1.0, 4.0, 2.0, 5.0].into_iter().enumerate() {
        let x = 88 + (index % 2) * 210 + 105;
        let y = 62 + (index / 2) * 100 + 50;
        assert_eq!(rgb_at(&pixels, 738, x, y), viridis_rgb(value / 5.0));
    }
    assert_eq!(rgb_at(&pixels, 738, 554, 62), viridis_rgb(1.0));
    assert_eq!(rgb_at(&pixels, 738, 554, 361), viridis_rgb(0.0));

    stdout(
        headless_command()
            .arg(root)
            .args([
                "--plot",
                "/",
                "--plot-dims",
                "x,y",
                "--vmin",
                "-1e0",
                "--vmax",
                "3",
                "--output",
            ])
            .arg(&path)
            .output()
            .unwrap(),
    );
    let pixels = read_png(&path, 738, 434);
    assert_eq!(rgb_at(&pixels, 738, 193, 112), viridis_rgb(0.25));
    assert_eq!(rgb_at(&pixels, 738, 403, 312), viridis_rgb(1.0));
}

#[test]
fn exports_the_selected_netcdf_slice_and_masks_fill_values() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("model.nc");
    let output = temp.path().join("model.png");
    fs::write(&input, include_bytes!("fixtures/grouped.nc")).unwrap();
    let report = stdout(
        headless_command()
            .arg(input)
            .args([
                "--plot",
                "/ocean/packed",
                "--plot-dims",
                "y,x",
                "--slice",
                "time=1",
                "--output",
            ])
            .arg(&output)
            .output()
            .unwrap(),
    );
    assert!(report.contains("Saved plot to"), "{report}");
    let pixels = read_png(&output, 738, 434);
    assert_eq!(rgb_at(&pixels, 738, 298, 137), &[0, 0, 0]);
    assert_eq!(rgb_at(&pixels, 738, 158, 137), viridis_rgb(0.0));
    assert_eq!(rgb_at(&pixels, 738, 438, 287), viridis_rgb(1.0));
    assert_eq!(rgb_at(&pixels, 738, 554, 62), viridis_rgb(1.0));
    assert_eq!(rgb_at(&pixels, 738, 554, 361), viridis_rgb(0.0));
}

#[test]
fn netcdf_time_range_exports_pngs_with_identical_fixed_color_bars() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("model.nc");
    let output = temp.path().join("model.png");
    fs::write(&input, include_bytes!("fixtures/grouped.nc")).unwrap();
    stdout(
        headless_command()
            .arg(&input)
            .args([
                "--plot",
                "/ocean/packed",
                "--plot-dims",
                "y,x",
                "--slice",
                "time=0:2",
                "--vmin",
                "13",
                "--vmax",
                "20",
                "--output",
            ])
            .arg(&output)
            .output()
            .unwrap(),
    );
    let first = read_png(&temp.path().join("model_0.png"), 738, 434);
    let second = read_png(&temp.path().join("model_1.png"), 738, 434);
    assert!(!output.exists());
    assert!(!temp.path().join("model_2.png").exists());
    assert_eq!(rgb_at(&first, 738, 158, 137), viridis_rgb(0.0));
    assert_eq!(rgb_at(&first, 738, 438, 287), viridis_rgb(3.0 / 7.0));
    assert_eq!(rgb_at(&second, 738, 158, 137), viridis_rgb(4.0 / 7.0));
    assert_eq!(rgb_at(&second, 738, 298, 137), &[0, 0, 0]);
    assert_eq!(rgb_at(&second, 738, 438, 287), viridis_rgb(1.0));
    for y in 36..362 {
        let start = (y * 738 + 540) * 3;
        let end = (y + 1) * 738 * 3;
        assert_eq!(first[start..end], second[start..end], "Color bar row {y}");
    }
}

fn create_zarr_frame_grid(root: &Path) {
    fs::create_dir(root).unwrap();
    fs::write(
        root.join(".zarray"),
        r#"{"zarr_format":2,"shape":[3,2,2,3],"chunks":[3,2,2,3],"dtype":"<f4","compressor":null,"fill_value":0,"order":"C","filters":null}"#,
    )
    .unwrap();
    fs::write(
        root.join(".zattrs"),
        r#"{"_ARRAY_DIMENSIONS":["time","level","y","x"],"units":"K"}"#,
    )
    .unwrap();
    let chunk: Vec<_> = (0..36)
        .flat_map(|value| (value as f32).to_le_bytes())
        .collect();
    fs::write(root.join("0.0.0.0"), chunk).unwrap();
}

#[test]
fn zarr_slice_ranges_export_each_combination_with_its_actual_indices() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("grid.zarr");
    create_zarr_frame_grid(&root);
    stdout(
        headless_command()
            .arg(&root)
            .args([
                "--plot",
                "/",
                "--plot-dims",
                "y,x",
                "--slice",
                "level=0:2",
                "--slice",
                "time=1:3",
                "--vmin",
                "0",
                "--vmax",
                "35",
                "--output",
            ])
            .arg(temp.path().join("grid batch"))
            .output()
            .unwrap(),
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 5);
    for level in 0..2 {
        for time in 1..3 {
            let path = temp.path().join(format!("grid batch_{level}_{time}.png"));
            let pixels = read_png(&path, 738, 434);
            let first_value = (time * 12 + level * 6) as f64;
            assert_eq!(
                rgb_at(&pixels, 738, 158, 137),
                viridis_rgb(first_value / 35.0)
            );
        }
    }
}

fn read_gif_frames(path: &Path, size: (u16, u16), delays: &[u16]) -> Vec<Vec<u8>> {
    let mut options = gif::DecodeOptions::new();
    options.set_color_output(gif::ColorOutput::RGBA);
    let mut decoder = options.read_info(File::open(path).unwrap()).unwrap();
    assert_eq!((decoder.width(), decoder.height()), size);
    let mut frames = Vec::new();
    while let Some(frame) = decoder.read_next_frame().unwrap() {
        assert_eq!((frame.width, frame.height), size);
        assert_eq!(Some(&frame.delay), delays.get(frames.len()));
        assert!(frame.palette.is_none());
        frames.push(
            frame
                .buffer
                .as_chunks::<4>()
                .0
                .iter()
                .flat_map(|&[r, g, b, _]| [r, g, b])
                .collect(),
        );
    }
    assert_eq!(frames.len(), delays.len());
    assert_eq!(decoder.repeat(), gif::Repeat::Infinite);
    frames
}

#[test]
fn netcdf_slice_range_exports_one_gif_with_fixed_limits_and_frame_rate() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("model.nc");
    let output = temp.path().join("animation.gif");
    fs::write(&input, include_bytes!("fixtures/grouped.nc")).unwrap();
    stdout(
        headless_command()
            .arg(&input)
            .args([
                "--plot",
                "/ocean/packed",
                "--plot-dims",
                "y,x",
                "--slice",
                "time=0:2",
                "--vmin",
                "13",
                "--vmax",
                "20",
                "--fps",
                "6",
                "--output",
            ])
            .arg(&output)
            .output()
            .unwrap(),
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 2);

    let frames = read_gif_frames(&output, (738, 434), &[17, 16]);
    let [first, second] = frames.as_slice() else {
        panic!("Expected two GIF frames");
    };
    assert_eq!(rgb_at(first, 738, 158, 137), viridis_rgb(0.0));
    assert_eq!(rgb_at(second, 738, 298, 137), &[0, 0, 0]);
    assert_eq!(rgb_at(second, 738, 438, 287), viridis_rgb(1.0));
    for y in 36..362 {
        let start = (y * 738 + 540) * 3;
        let end = (y + 1) * 738 * 3;
        assert_eq!(first[start..end], second[start..end], "Color bar row {y}");
    }
}

#[test]
fn zarr_animation_uses_global_limits_for_a_range_with_a_fixed_dimension() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("grid.zarr");
    let output = temp.path().join("animation.GIF");
    create_zarr_frame_grid(&root);
    stdout(
        headless_command()
            .arg(&root)
            .args([
                "--plot",
                "/",
                "--plot-dims",
                "y,x",
                "--slice",
                "time=1:3",
                "--slice",
                "level=1",
                "--output",
            ])
            .arg(&output)
            .output()
            .unwrap(),
    );

    let frames = read_gif_frames(&output, (738, 434), &[10, 10]);
    let [first, second] = frames.as_slice() else {
        panic!("Expected two GIF frames");
    };
    assert_eq!(rgb_at(first, 738, 158, 137), viridis_rgb(0.0));
    assert_eq!(rgb_at(second, 738, 438, 287), viridis_rgb(1.0));
    for (&actual, expected) in rgb_at(second, 738, 158, 137)
        .iter()
        .zip(viridis_rgb(12.0 / 17.0))
    {
        assert!(actual.abs_diff(expected) <= 4);
    }
}

#[test]
fn validates_gif_output_options_before_writing() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("model.nc");
    let output = temp.path().join("animation.gif");
    fs::write(&input, include_bytes!("fixtures/grouped.nc")).unwrap();
    let export = |slice| {
        let mut cli = headless_command();
        cli.arg(&input).args([
            "--plot",
            "/ocean/packed",
            "--plot-dims",
            "y,x",
            "--slice",
            slice,
            "--output",
        ]);
        cli
    };
    let error = stderr(export("time=0").arg(&output).output().unwrap());
    assert!(
        error.contains("GIF output requires a --slice range"),
        "{error}"
    );
    let error = stderr(
        export("time=0:2")
            .arg(temp.path().join("frame.png"))
            .args(["--fps", "5"])
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("--fps requires a .gif output path"),
        "{error}"
    );
    for rate in ["NaN", "0", "101"] {
        let error = stderr(
            export("time=0:2")
                .arg(&output)
                .args(["--fps", rate])
                .output()
                .unwrap(),
        );
        assert!(
            error.contains("--fps must be greater than 0 and at most 100"),
            "{error}"
        );
    }
    let csv = temp.path().join("table.csv");
    fs::write(&csv, "x,y\n1,2\n").unwrap();
    let error = stderr(
        headless_command()
            .arg(&csv)
            .args(["--plot", "x,y", "--output"])
            .arg(&output)
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("GIF output is only supported for Zarr and NetCDF slice ranges"),
        "{error}"
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 2);
}

#[test]
fn slice_ranges_require_output_and_validate_bounds_before_writing() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("model_0.png");
    let output = temp.path().join("model.png");
    let data = include_bytes!("fixtures/grouped.nc");
    fs::write(&input, data).unwrap();
    let export = |slice| {
        let mut command = headless_command();
        command.arg(&input).args([
            "--plot",
            "/ocean/packed",
            "--plot-dims",
            "y,x",
            "--slice",
            slice,
        ]);
        command
    };
    let error = stderr(export("time=0:2").output().unwrap());
    assert!(
        error.contains("A --slice range requires --output PATH"),
        "{error}"
    );

    let error = stderr(
        export("time=0:3")
            .arg("--output")
            .arg(temp.path().join("series.png"))
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("Index 2 out of bounds for dimension 'time'"),
        "{error}"
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);

    let error = stderr(
        export("time=0:2")
            .arg("--output")
            .arg(&output)
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("--output must differ from the input path"),
        "{error}"
    );
    assert_eq!(fs::read(&input).unwrap(), data);
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
}

#[test]
fn rejects_invalid_color_limits_and_color_limits_for_table_plots() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("model.nc");
    fs::write(&input, include_bytes!("fixtures/grouped.nc")).unwrap();

    for (limits, expected) in [
        (&["--vmin", "NaN"][..], "--vmin must be finite"),
        (&["--vmax", "inf"], "--vmax must be finite"),
        (
            &["--vmin", "3", "--vmax", "2"],
            "--vmin must be less than --vmax",
        ),
        (
            &["--vmin", "2", "--vmax", "2"],
            "--vmin must be less than --vmax",
        ),
    ] {
        let error = stderr(
            headless_command()
                .arg(&input)
                .args([
                    "--plot",
                    "/ocean/packed",
                    "--plot-dims",
                    "y,x",
                    "--slice",
                    "time=1",
                ])
                .args(limits)
                .output()
                .unwrap(),
        );
        assert!(error.contains(expected), "{error}");
    }

    let csv = temp.path().join("table.csv");
    fs::write(&csv, "x,y\n1,2\n").unwrap();
    let error = stderr(
        headless_command()
            .arg(csv)
            .args(["--plot", "x,y", "--vmin", "0"])
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("--vmin and --vmax are only supported for Zarr and NetCDF plots"),
        "{error}"
    );
}

#[test]
fn exports_parquet_and_csv_scatter_plots_without_a_display() {
    let temp = TempDir::new().unwrap();
    create_parquet(&temp.path().join("table.parquet"));
    fs::write(
        temp.path().join("table.csv"),
        "id,temperature\n1,13.5\n2,19\n",
    )
    .unwrap();

    for (input, output) in [
        ("table.parquet", "parquet.png"),
        ("table.csv", "csv plot.png"),
    ] {
        let report = stdout(
            headless_command()
                .current_dir(temp.path())
                .args([input, "--plot", "id,temperature", "--output", output])
                .output()
                .unwrap(),
        );
        assert!(report.contains("Saved plot to"), "{report}");
        let pixels = read_png(&temp.path().join(output), 1000, 650);
        assert!(
            pixels
                .as_chunks::<3>()
                .0
                .iter()
                .any(|&[red, _, blue]| red < 80 && blue > 130)
        );
    }
}

#[test]
fn png_export_requires_plotting_and_protects_the_input_file() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.csv");
    let output = temp.path().join("output.png");
    let data = "x,y\n1,2\n";
    fs::write(&input, data).unwrap();

    let error = stderr(
        headless_command()
            .arg(&input)
            .arg("--output")
            .arg(&output)
            .output()
            .unwrap(),
    );
    assert!(error.contains("--plot"), "{error}");
    assert!(!output.exists());

    let error = stderr(
        headless_command()
            .arg(&input)
            .args(["--plot", "x,y", "--output"])
            .arg(&input)
            .output()
            .unwrap(),
    );
    assert!(
        error.contains("--output must differ from the input path"),
        "{error}"
    );
    assert_eq!(fs::read_to_string(&input).unwrap(), data);
}

#[test]
fn png_export_replaces_an_existing_output_and_cleans_up_after_failure() {
    let temp = TempDir::new().unwrap();
    let input = temp.path().join("input.csv");
    let output = temp.path().join("plot.png");
    let directory = temp.path().join("directory.png");
    fs::write(&input, "x,y\n1,2\n").unwrap();
    fs::write(&output, b"old plot").unwrap();
    fs::create_dir(&directory).unwrap();

    let export = |path: &Path| {
        headless_command()
            .arg(&input)
            .args(["--plot", "x,y", "--output"])
            .arg(path)
            .output()
            .unwrap()
    };
    let error = stderr(export(&directory));
    assert!(error.contains("Failed to save plot"), "{error}");
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 3);

    stdout(export(&output));
    read_png(&output, 1000, 650);
}
