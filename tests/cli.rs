use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::process::Command;
use tempfile::TempDir;

/// Helper function to create a sample Zarr store for testing
fn create_sample_store(temp_dir: &Path) -> std::io::Result<()> {
    // Create .zgroup for root
    let zgroup_content = r#"{"zarr_format": 2}"#;
    fs::write(temp_dir.join(".zgroup"), zgroup_content)?;

    // Create .zattrs for root (global attributes)
    let zattrs_content = r#"{
        "title": "Sample Climate Dataset",
        "institution": "Test University",
        "source": "hpc-inspect integration test",
        "history": "Created for testing"
    }"#;
    fs::write(temp_dir.join(".zattrs"), zattrs_content)?;

    // Create temperature variable
    fs::create_dir_all(temp_dir.join("temperature"))?;

    let temp_zarray = r#"{
        "zarr_format": 2,
        "shape": [365, 180, 360],
        "chunks": [1, 180, 360],
        "dtype": "<f4",
        "compressor": {"id": "zlib", "level": 1},
        "fill_value": -9999.0,
        "order": "C",
        "filters": null
    }"#;
    fs::write(temp_dir.join("temperature").join(".zarray"), temp_zarray)?;

    let temp_zattrs = r#"{
        "long_name": "Air Temperature",
        "units": "degrees_C",
        "standard_name": "air_temperature",
        "_ARRAY_DIMENSIONS": ["time", "lat", "lon"]
    }"#;
    fs::write(temp_dir.join("temperature").join(".zattrs"), temp_zattrs)?;

    // Create pressure variable with different dimensions
    fs::create_dir_all(temp_dir.join("pressure"))?;

    let pressure_zarray = r#"{
        "zarr_format": 2,
        "shape": [365, 50, 180, 360],
        "chunks": [1, 50, 180, 360],
        "dtype": "<f4",
        "compressor": {"id": "blosc", "cname": "zstd", "clevel": 3, "shuffle": 1},
        "fill_value": null,
        "order": "C",
        "filters": null
    }"#;
    fs::write(temp_dir.join("pressure").join(".zarray"), pressure_zarray)?;

    let pressure_zattrs = r#"{
        "long_name": "Atmospheric Pressure",
        "units": "hPa",
        "standard_name": "air_pressure",
        "_ARRAY_DIMENSIONS": ["time", "level", "lat", "lon"]
    }"#;
    fs::write(temp_dir.join("pressure").join(".zattrs"), pressure_zattrs)?;

    // Create a variable with unlimited dimension
    fs::create_dir_all(temp_dir.join("unlimited_var"))?;

    let unlimited_zarray = r#"{
        "zarr_format": 2,
        "shape": [0, 100],
        "chunks": [1, 100],
        "dtype": "<f8",
        "compressor": null,
        "fill_value": null,
        "order": "C",
        "filters": null
    }"#;
    fs::write(
        temp_dir.join("unlimited_var").join(".zarray"),
        unlimited_zarray,
    )?;

    let unlimited_zattrs = r#"{
        "long_name": "Unlimited Variable",
        "units": "dimensionless",
        "_ARRAY_DIMENSIONS": ["record", "x"]
    }"#;
    fs::write(
        temp_dir.join("unlimited_var").join(".zattrs"),
        unlimited_zattrs,
    )?;

    Ok(())
}

/// Helper function to create a consolidated metadata store
fn create_consolidated_store(temp_dir: &Path) -> std::io::Result<()> {
    let consolidated_metadata = r#"{
        "zarr_consolidated_format": 1,
        "metadata": {
            ".zattrs": {
                "title": "Consolidated Sample Dataset",
                "creation_date": "2024-01-01"
            },
            ".zgroup": {
                "zarr_format": 2
            },
            "data/.zarray": {
                "zarr_format": 2,
                "shape": [100, 200],
                "chunks": [10, 20],
                "dtype": "<i4",
                "compressor": {"id": "zstd", "level": 3},
                "fill_value": 0,
                "order": "C",
                "filters": null
            },
            "data/.zattrs": {
                "long_name": "Sample Data Array",
                "units": "counts",
                "_ARRAY_DIMENSIONS": ["y", "x"]
            }
        }
    }"#;
    fs::write(temp_dir.join(".zmetadata"), consolidated_metadata)?;

    Ok(())
}

#[test]
fn test_cli_with_hierarchical_store() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    // Create sample store
    create_sample_store(store_path).expect("Failed to create sample store");

    // Run the binary
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(store_path.to_str().unwrap())
        .arg("--no-color")
        .output()
        .expect("Failed to execute hpc-inspect");

    // Check that the command succeeded
    assert!(
        output.status.success(),
        "Command failed with status: {:?}\nStderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);

    // Verify key output components (allowing whitespace variance)
    let lines: Vec<&str> = stdout.lines().collect();

    // Check for NetCDF-style header
    assert!(
        lines
            .iter()
            .any(|line| line.contains("zarr") && line.contains("store")),
        "Missing zarr store header"
    );

    // Check for dimensions section
    assert!(
        lines.iter().any(|line| line.trim() == "dimensions:"),
        "Missing dimensions section"
    );

    // Check for specific dimensions
    assert!(
        lines
            .iter()
            .any(|line| line.contains("time") && line.contains("365")),
        "Missing time dimension"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains("lat") && line.contains("180")),
        "Missing lat dimension"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains("lon") && line.contains("360")),
        "Missing lon dimension"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains("level") && line.contains("50")),
        "Missing level dimension"
    );

    // Check for unlimited dimension
    assert!(
        lines
            .iter()
            .any(|line| line.contains("record") && line.contains("UNLIMITED")),
        "Missing unlimited dimension"
    );

    // Check for variables section
    assert!(
        lines.iter().any(|line| line.trim() == "variables:"),
        "Missing variables section"
    );

    // Check for specific variables
    assert!(
        lines
            .iter()
            .any(|line| line.contains("temperature(time, lat, lon)")),
        "Missing temperature variable"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains("pressure(time, level, lat, lon)")),
        "Missing pressure variable"
    );

    // Check for global attributes
    assert!(
        lines.iter().any(|line| line.contains("global attributes")),
        "Missing global attributes section"
    );
    assert!(
        lines.iter().any(|line| line.contains("title")),
        "Missing title attribute"
    );
}

#[test]
fn test_cli_with_consolidated_store() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    // Create consolidated store
    create_consolidated_store(store_path).expect("Failed to create consolidated store");

    // Run the binary
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(store_path.to_str().unwrap())
        .arg("--no-color")
        .output()
        .expect("Failed to execute hpc-inspect");

    // Check that the command succeeded
    assert!(
        output.status.success(),
        "Command failed with status: {:?}\nStderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);

    // Check for consolidated metadata loading message
    assert!(
        stdout.contains("Loaded consolidated metadata"),
        "Should indicate consolidated metadata was loaded"
    );

    // Check basic structure
    let lines: Vec<&str> = stdout.lines().collect();
    assert!(
        lines.iter().any(|line| line.contains("zarr store")),
        "Missing zarr header"
    );
    assert!(
        lines.iter().any(|line| line.contains("dimensions:")),
        "Missing dimensions section"
    );
    assert!(
        lines.iter().any(|line| line.contains("variables:")),
        "Missing variables section"
    );
}

#[test]
fn test_cli_cf_check() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    create_sample_store(store_path).expect("Failed to create sample store");

    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg("cf-check")
        .arg(store_path.to_str().unwrap())
        .output()
        .expect("Failed to execute hpc-inspect cf-check");

    assert!(
        output.status.success(),
        "cf-check failed with status: {:?}\nStderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("cf-check"), "Missing cf-check header");
    assert!(stdout.contains("Summary:"), "Missing cf-check summary");
}

#[test]
fn test_cli_with_nonexistent_path() {
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg("/nonexistent/path")
        .output()
        .expect("Failed to execute hpc-inspect");

    // Should fail with non-zero exit code
    assert!(!output.status.success());

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("does not exist"),
        "Should report that path doesn't exist"
    );
}

#[test]
fn test_cli_with_invalid_zarr_store() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    // Create an empty directory (not a valid Zarr store)
    // No .zarray, .zgroup, or .zmetadata files

    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(store_path.to_str().unwrap())
        .output()
        .expect("Failed to execute hpc-inspect");

    // Should fail with non-zero exit code
    assert!(!output.status.success());

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("No Zarr arrays or groups found"),
        "Should report invalid Zarr store"
    );
}

#[test]
fn test_cli_color_output() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    create_sample_store(store_path).expect("Failed to create sample store");

    // Run without --no-color flag
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(store_path.to_str().unwrap())
        .output()
        .expect("Failed to execute hpc-inspect");

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);

    // Should contain ANSI escape codes for colors
    assert!(
        stdout.contains("\x1b["),
        "Should contain ANSI color codes when color is enabled"
    );
}

#[test]
fn test_cli_no_color_output() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    create_sample_store(store_path).expect("Failed to create sample store");

    // Run with --no-color flag
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(store_path.to_str().unwrap())
        .arg("--no-color")
        .output()
        .expect("Failed to execute hpc-inspect");

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);

    // Should not contain ANSI escape codes
    assert!(
        !stdout.contains("\x1b["),
        "Should not contain ANSI color codes when --no-color is used"
    );
}

#[test]
fn test_cli_variable_attributes() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    create_sample_store(store_path).expect("Failed to create sample store");

    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(store_path.to_str().unwrap())
        .arg("--no-color")
        .output()
        .expect("Failed to execute hpc-inspect");

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();

    // Check for variable attributes
    assert!(
        lines
            .iter()
            .any(|line| line.contains("temperature:long_name")),
        "Missing temperature long_name attribute"
    );
    assert!(
        lines.iter().any(|line| line.contains("pressure:units")),
        "Missing pressure units attribute"
    );
    assert!(
        lines.iter().any(|line| line.contains("degrees_C")),
        "Missing temperature units value"
    );
}

#[test]
fn test_dimension_inference_integration() {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let store_path = temp_dir.path();

    // Create a more complex store to test dimension inference
    let zgroup_content = r#"{"zarr_format": 2}"#;
    fs::write(store_path.join(".zgroup"), zgroup_content).expect("Failed to write .zgroup");

    // Create two variables sharing a dimension with different sizes
    fs::create_dir_all(store_path.join("var1")).expect("Failed to create var1 dir");
    let var1_zarray = r#"{
        "zarr_format": 2,
        "shape": [100, 50],
        "chunks": [10, 50],
        "dtype": "<f4",
        "compressor": null,
        "fill_value": null,
        "order": "C",
        "filters": null
    }"#;
    fs::write(store_path.join("var1").join(".zarray"), var1_zarray)
        .expect("Failed to write var1 .zarray");

    let var1_zattrs = r#"{
        "_ARRAY_DIMENSIONS": ["time", "x"]
    }"#;
    fs::write(store_path.join("var1").join(".zattrs"), var1_zattrs)
        .expect("Failed to write var1 .zattrs");

    fs::create_dir_all(store_path.join("var2")).expect("Failed to create var2 dir");
    let var2_zarray = r#"{
        "zarr_format": 2,
        "shape": [200, 50],
        "chunks": [20, 50],
        "dtype": "<f4",
        "compressor": null,
        "fill_value": null,
        "order": "C", 
        "filters": null
    }"#;
    fs::write(store_path.join("var2").join(".zarray"), var2_zarray)
        .expect("Failed to write var2 .zarray");

    let var2_zattrs = r#"{
        "_ARRAY_DIMENSIONS": ["time", "x"]
    }"#;
    fs::write(store_path.join("var2").join(".zattrs"), var2_zattrs)
        .expect("Failed to write var2 .zattrs");

    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(store_path.to_str().unwrap())
        .arg("--no-color")
        .output()
        .expect("Failed to execute hpc-inspect");

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();

    // Time dimension should be detected as unlimited (different sizes: 100 vs 200)
    assert!(
        lines
            .iter()
            .any(|line| line.contains("time") && line.contains("UNLIMITED")),
        "Time dimension should be detected as unlimited"
    );

    // x dimension should not be unlimited (same size: 50)
    assert!(
        lines
            .iter()
            .any(|line| line.contains("x = 50") && !line.contains("UNLIMITED")),
        "x dimension should not be unlimited"
    );
}

fn write_json(root: &Path, key: &str, value: &Value) {
    let path = root.join(key);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn dump(root: &Path, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg(root)
        .arg("--no-color")
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn cf_report(root: &Path) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-inspect"))
        .arg("cf-check")
        .arg(root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn v3_array(shape: &[u64], dimension_names: Value) -> Value {
    json!({
        "zarr_format": 3,
        "node_type": "array",
        "shape": shape,
        "data_type": "float64",
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": shape}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": 0.0,
        "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
        "dimension_names": dimension_names,
    })
}

fn v2_array(length: u64, chunk_length: u64, dtype: &str) -> Value {
    json!({
        "zarr_format": 2,
        "shape": [length],
        "chunks": [chunk_length],
        "dtype": dtype,
        "fill_value": -9999,
        "compressor": null,
        "filters": null,
        "order": "C",
    })
}

#[tokio::test]
async fn v3_root_array_preserves_unnamed_axis_and_exposes_data() {
    let temp_dir = TempDir::new().unwrap();
    let root = temp_dir.path();
    let mut array = v3_array(&[2, 3], json!([null, "x"]));
    array["attributes"] = json!({"units": "K"});
    write_json(root, "zarr.json", &array);
    fs::create_dir_all(root.join("c/0")).unwrap();
    let bytes: Vec<_> = [1.0_f64, 2.0, 3.0, 4.0, 5.0, 6.0]
        .into_iter()
        .flat_map(f64::to_le_bytes)
        .collect();
    fs::write(root.join("c/0/0"), bytes).unwrap();

    let stdout = dump(root, &[]);
    assert!(stdout.contains("dim_0 = 2 ;"), "{stdout}");
    assert!(stdout.contains("x = 3 ;"), "{stdout}");
    assert!(stdout.contains("double root(dim_0, x) ;"), "{stdout}");
    assert!(stdout.contains(r#"root:units = "K""#), "{stdout}");

    let report = cf_report(root);
    assert!(!report.contains("contains invalid entries"), "{report}");

    // The plot entry point uses the same key and subset reader for root arrays.
    let store = zarr_dump::ZarrStore::new(root).unwrap();
    let metadata = store.load_metadata().await.unwrap();
    let variable = &metadata.variables[""];
    let selection = zarr_dump::plot::build_plot_selection(
        variable,
        "dim_0",
        "x",
        &std::collections::HashMap::new(),
    )
    .unwrap();
    assert_eq!(
        store
            .read_array_subset_f64(variable, &selection.ranges)
            .unwrap(),
        [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    );
}

#[test]
fn v3_nested_groups_work_with_hierarchical_and_consolidated_metadata() {
    let temp_dir = TempDir::new().unwrap();
    let root = temp_dir.path();
    let group = json!({"zarr_format": 3, "node_type": "group"});
    let ocean = json!({"zarr_format": 3, "node_type": "group", "attributes": {"region": "ocean"}});
    let temperature = v3_array(&[2, 3], json!(["y", "x"]));
    let c = v3_array(&[4], json!(["z"]));
    write_json(root, "zarr.json", &group);
    write_json(root, "ocean/zarr.json", &ocean);
    write_json(root, "ocean/temperature/zarr.json", &temperature);
    write_json(root, "c/zarr.json", &c);

    let check_dump = |root| {
        let stdout = dump(root, &[]);
        assert!(stdout.contains("double temperature(y, x) ;"), "{stdout}");
        assert!(stdout.contains("double c(z) ;"), "{stdout}");
        assert!(stdout.contains("ocean/temperature"), "{stdout}");
    };
    check_dump(root);

    let consolidated_dir = TempDir::new().unwrap();
    let consolidated_root = consolidated_dir.path();
    let mut consolidated = group;
    consolidated["consolidated_metadata"] = json!({
        "kind": "inline",
        "must_understand": false,
        "metadata": {"ocean": ocean, "ocean/temperature": temperature, "c": c},
    });
    write_json(consolidated_root, "zarr.json", &consolidated);
    check_dump(consolidated_root);
}

#[test]
fn unnamed_axes_keep_independent_lengths_and_avoid_explicit_names() {
    let temp_dir = TempDir::new().unwrap();
    let root = temp_dir.path();
    write_json(root, ".zgroup", &json!({"zarr_format": 2}));
    write_json(root, "pressure/.zarray", &v2_array(5, 5, "<f8"));
    write_json(root, "temperature/.zarray", &v2_array(3, 3, "<f8"));
    write_json(root, "explicit/.zarray", &v2_array(9, 9, "<f8"));
    write_json(
        root,
        "explicit/.zattrs",
        &json!({"_ARRAY_DIMENSIONS": ["dim_0"]}),
    );

    let stdout = dump(root, &[]);
    assert!(stdout.contains("dim_0 = 9 ;"), "{stdout}");
    assert!(stdout.contains("dim_0_2 = 5 ;"), "{stdout}");
    assert!(stdout.contains("dim_0_3 = 3 ;"), "{stdout}");
    assert!(stdout.contains("double pressure(dim_0_2) ;"), "{stdout}");
    assert!(stdout.contains("double temperature(dim_0_3) ;"), "{stdout}");
    assert!(!stdout.contains("UNLIMITED"), "{stdout}");
}

#[test]
fn empty_v2_root_group_is_a_valid_store() {
    let temp_dir = TempDir::new().unwrap();
    let root = temp_dir.path();
    write_json(root, ".zgroup", &json!({"zarr_format": 2}));
    write_json(root, ".zattrs", &json!({"title": "Empty group"}));
    let stdout = dump(root, &[]);
    assert!(stdout.contains(r#":title = "Empty group""#), "{stdout}");
}

#[test]
fn coordinate_dump_uses_typed_reads_and_excludes_noncoordinates() {
    let temp_dir = TempDir::new().unwrap();
    let root = temp_dir.path();
    let x = v2_array(4, 2, "<i2");
    let y = v2_array(3, 3, ">i4");
    let temperature = v2_array(4, 4, "<f8");
    let x_attrs = json!({"_ARRAY_DIMENSIONS": ["x"], "units": "m"});
    let y_attrs = json!({"_ARRAY_DIMENSIONS": ["y"], "units": "m"});
    let temperature_attrs = json!({"_ARRAY_DIMENSIONS": ["x"], "units": "K"});
    let group = json!({"zarr_format": 2});
    let attrs = json!({"Conventions": "CF-1.8"});
    write_json(root, ".zgroup", &group);
    write_json(root, ".zattrs", &attrs);
    write_json(root, "x/.zarray", &x);
    write_json(root, "y/.zarray", &y);
    write_json(root, "temperature/.zarray", &temperature);
    write_json(root, "x/.zattrs", &x_attrs);
    write_json(root, "y/.zattrs", &y_attrs);
    write_json(root, "temperature/.zattrs", &temperature_attrs);
    let x_first: Vec<_> = [0_i16, 0].into_iter().flat_map(i16::to_le_bytes).collect();
    let x_last: Vec<_> = [1_i16, 2].into_iter().flat_map(i16::to_le_bytes).collect();
    let y_chunk: Vec<_> = [-3_i32, 2, 513]
        .into_iter()
        .flat_map(i32::to_be_bytes)
        .collect();
    fs::write(root.join("x/0"), x_first).unwrap();
    fs::write(root.join("x/1"), x_last).unwrap();
    fs::write(root.join("y/0"), y_chunk).unwrap();

    let check_dump = || {
        let stdout = dump(root, &["-c"]);
        let (_, data) = stdout.split_once("data:\n").unwrap();
        assert!(data.contains("x = 0, 0, 1, 2 ;"), "{data}");
        assert!(data.contains("y = -3, 2, 513 ;"), "{data}");
        assert!(!data.contains("temperature ="), "{data}");
    };
    check_dump();

    let report = cf_report(root);
    assert!(
        report.contains("Coordinate 'x' is not monotonic"),
        "{report}"
    );
    assert!(
        report.contains("Coordinate 'y' appears monotonic increasing"),
        "{report}"
    );

    write_json(
        root,
        ".zmetadata",
        &json!({
            "zarr_consolidated_format": 1,
            "metadata": {
                ".zgroup": group, ".zattrs": attrs,
                "x/.zarray": x, "x/.zattrs": x_attrs,
                "y/.zarray": y, "y/.zattrs": y_attrs,
                "temperature/.zarray": temperature, "temperature/.zattrs": temperature_attrs,
            }
        }),
    );
    fs::remove_file(root.join("x/.zarray")).unwrap();
    fs::remove_file(root.join("y/.zarray")).unwrap();
    check_dump();
}

#[test]
fn cf_check_uses_the_v3_fill_value_for_unwritten_chunks() {
    let temp_dir = TempDir::new().unwrap();
    let root = temp_dir.path();
    write_json(
        root,
        "zarr.json",
        &json!({
            "zarr_format": 3, "node_type": "group", "attributes": {"Conventions": "CF-1.8"},
        }),
    );
    let mut latitude = v3_array(&[2, 4], json!(["y", "x"]));
    latitude["data_type"] = json!("float32");
    latitude["chunk_grid"]["configuration"]["chunk_shape"] = json!([2, 2]);
    latitude["fill_value"] = json!(-9999.1);
    latitude["attributes"] = json!({"units": "degrees_north", "standard_name": "latitude"});
    write_json(root, "lat/zarr.json", &latitude);
    let mut temperature = v3_array(&[2, 4], json!(["y", "x"]));
    temperature["attributes"] = json!({"coordinates": "lat"});
    write_json(root, "temperature/zarr.json", &temperature);

    fs::create_dir_all(root.join("lat/c/0")).unwrap();
    let write_lat_chunk = |latitude: f32| {
        let bytes: Vec<_> = [45.0, 60.0, 40.0, latitude]
            .into_iter()
            .flat_map(f32::to_le_bytes)
            .collect();
        fs::write(root.join("lat/c/0/0"), bytes).unwrap();
    };
    write_lat_chunk(65.0);
    let report = cf_report(root);
    assert!(
        !report.contains("Skipping Latitude range check"),
        "{report}"
    );
    assert!(!report.contains("looks out of bounds"), "{report}");

    write_lat_chunk(95.0);
    let report = cf_report(root);
    assert!(
        report.contains("sample range [40.000000, 95.000000]"),
        "{report}"
    );
}
