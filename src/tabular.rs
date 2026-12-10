use crate::{file::FileFormat, visualize};
use anyhow::{Context, Result, bail, ensure};
use parquet::basic::{ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::{Field, Row};
use parquet::schema::types::{ColumnDescriptor, Type, TypePtr};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

const MAX_POINTS: usize = 100_000;

struct ScatterData {
    points: Vec<(f64, f64)>,
    valid_rows: usize,
    skipped_rows: usize,
    rng: fastrand::Rng,
}

impl ScatterData {
    fn new() -> Self {
        Self {
            points: Vec::new(),
            valid_rows: 0,
            skipped_rows: 0,
            rng: fastrand::Rng::with_seed(0),
        }
    }

    fn add_row(&mut self, x: Option<f64>, y: Option<f64>) {
        let (Some(x), Some(y)) = (x.filter(|v| v.is_finite()), y.filter(|v| v.is_finite())) else {
            self.skipped_rows += 1;
            return;
        };
        self.valid_rows += 1;
        if self.points.len() < MAX_POINTS {
            self.points.push((x, y));
        } else {
            // Reservoir sampling gives every valid row the same chance of being shown.
            let index = self.rng.usize(..self.valid_rows);
            if index < MAX_POINTS {
                self.points[index] = (x, y);
            }
        }
    }
}

pub(crate) fn plot_file(
    format: FileFormat,
    path: &Path,
    selection: &str,
    output: Option<&Path>,
) -> Result<()> {
    let [x, y] = parse_columns(selection)?;
    let data = match format {
        FileFormat::Parquet => read_parquet(path, [&x, &y]),
        FileFormat::Csv => read_delimited(path, b',', [&x, &y]),
        FileFormat::Tsv => read_delimited(path, b'\t', [&x, &y]),
        FileFormat::Netcdf => bail!("Column plots require a Parquet, CSV, or TSV file."),
    }
    .with_context(|| format!("Failed to read plot columns from '{}'", path.display()))?;

    ensure!(
        !data.points.is_empty(),
        "No rows have finite numeric values in both {x:?} and {y:?}."
    );
    println!(
        "Plotting {} of {} valid rows ({:?} on x, {:?} on y, {} skipped).",
        data.points.len(),
        data.valid_rows,
        x,
        y,
        data.skipped_rows
    );
    let title = format!("{y} vs {x}");
    visualize::plot_scatter(&title, [&x, &y], &data.points, output)
}

fn parse_columns(selection: &str) -> Result<[String; 2]> {
    // Use CSV quoting so headers containing a comma can also be selected.
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_reader(selection.as_bytes());
    let mut records = reader.records();
    if let Some(record) = records.next().transpose()?
        && record.len() == 2
        && record.iter().all(|name| !name.trim().is_empty())
        && records.next().is_none()
    {
        return Ok([record[0].to_owned(), record[1].to_owned()]);
    }
    bail!("Column plots require --plot X_COLUMN,Y_COLUMN.");
}

fn find_column(names: &[&str], requested: &str) -> Result<usize> {
    let mut exact = names
        .iter()
        .enumerate()
        .filter(|(_, name)| **name == requested);
    let mut trimmed = names
        .iter()
        .enumerate()
        .filter(|(_, name)| **name == requested.trim());
    let (found, remaining) = match exact.next() {
        Some(found) => (Some(found), exact.next()),
        None => (trimmed.next(), trimmed.next()),
    };
    ensure!(
        remaining.is_none(),
        "Column name {requested:?} is ambiguous."
    );
    if let Some((index, _)) = found {
        return Ok(index);
    }

    let preview = names
        .iter()
        .take(12)
        .map(|name| format!("{name:?}"))
        .collect::<Vec<_>>();
    let suffix = if names.len() > preview.len() {
        ", ..."
    } else {
        ""
    };
    bail!(
        "Column {requested:?} not found. Available columns: {}{suffix}",
        preview.join(", ")
    );
}

fn read_delimited(path: &Path, delimiter: u8, columns: [&str; 2]) -> Result<ScatterData> {
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .from_path(path)?;
    let headers: Vec<_> = reader.headers()?.iter().collect();
    let x = find_column(&headers, columns[0])?;
    let y = find_column(&headers, columns[1])?;
    let mut data = ScatterData::new();
    let mut row = csv::ByteRecord::new();
    while reader.read_byte_record(&mut row)? {
        let line = row.position().map_or(0, csv::Position::line);
        let parse = |index, name: &str| -> Result<Option<f64>> {
            let value = std::str::from_utf8(&row[index])
                .with_context(|| format!("Line {line}, column {name:?} is not UTF-8"))?
                .trim();
            if value.is_empty() {
                return Ok(None);
            }
            let value = value.parse().with_context(|| {
                format!("Line {line}, column {name:?} contains a non-numeric value: {value:?}")
            })?;
            Ok(Some(value))
        };
        data.add_row(parse(x, columns[0])?, parse(y, columns[1])?);
    }
    Ok(data)
}

fn read_parquet(path: &Path, columns: [&str; 2]) -> Result<ScatterData> {
    let reader =
        SerializedFileReader::new(File::open(path)?).context("Failed to read Parquet footer")?;
    let metadata = reader.metadata().file_metadata();
    let schema = metadata.schema_descr();
    let names: Vec<_> = schema
        .columns()
        .iter()
        .map(|col| col.path().string())
        .collect();
    let name_refs: Vec<_> = names.iter().map(String::as_str).collect();
    let x = schema.column(find_column(&name_refs, columns[0])?);
    let y = schema.column(find_column(&name_refs, columns[1])?);
    for column in [&x, &y] {
        ensure!(
            column.max_rep_level() == 0 && is_numeric(column),
            "Column {} must be a scalar numeric Parquet column.",
            column.path()
        );
    }

    let paths = [x.path().parts(), y.path().parts()];
    let projection = project_fields(metadata.schema(), &paths);
    let mut data = ScatterData::new();
    for row in reader.get_row_iter(Some(projection))? {
        let row = row.context("Failed to decode selected Parquet columns")?;
        data.add_row(
            parquet_number(&row, paths[0])?,
            parquet_number(&row, paths[1])?,
        );
    }
    Ok(data)
}

fn is_numeric(column: &ColumnDescriptor) -> bool {
    match column.logical_type_ref() {
        Some(LogicalType::Integer(_) | LogicalType::Decimal(_) | LogicalType::Float16) => true,
        Some(_) => false,
        None => match column.converted_type() {
            ConvertedType::NONE => matches!(
                column.physical_type(),
                PhysicalType::INT32
                    | PhysicalType::INT64
                    | PhysicalType::FLOAT
                    | PhysicalType::DOUBLE
            ),
            ConvertedType::DECIMAL
            | ConvertedType::INT_8
            | ConvertedType::INT_16
            | ConvertedType::INT_32
            | ConvertedType::INT_64
            | ConvertedType::UINT_8
            | ConvertedType::UINT_16
            | ConvertedType::UINT_32
            | ConvertedType::UINT_64 => true,
            _ => false,
        },
    }
}

fn project_fields(schema: &Type, paths: &[&[String]]) -> Type {
    let Type::GroupType { basic_info, fields } = schema else {
        return schema.clone();
    };
    let fields: Vec<TypePtr> = fields
        .iter()
        .filter_map(|field| {
            let selected: Vec<_> = paths
                .iter()
                .filter_map(|path| {
                    let (head, tail) = path.split_first()?;
                    (head == field.name()).then_some(tail)
                })
                .collect();
            (!selected.is_empty()).then(|| Arc::new(project_fields(field, &selected)))
        })
        .collect();
    Type::GroupType {
        basic_info: basic_info.clone(),
        fields,
    }
}

fn parquet_number(row: &Row, path: &[String]) -> Result<Option<f64>> {
    let (name, tail) = path.split_first().context("Empty Parquet column path")?;
    let (_, field) = row
        .get_column_iter()
        .find(|(column, _)| *column == name)
        .with_context(|| format!("Projected Parquet column {name:?} is missing"))?;
    let value = match field {
        Field::Group(nested) => return parquet_number(nested, tail),
        Field::Null => return Ok(None),
        Field::Byte(value) => f64::from(*value),
        Field::Short(value) => f64::from(*value),
        Field::Int(value) => f64::from(*value),
        Field::Long(value) => *value as f64,
        Field::UByte(value) => f64::from(*value),
        Field::UShort(value) => f64::from(*value),
        Field::UInt(value) => f64::from(*value),
        Field::ULong(value) => *value as f64,
        Field::Float16(value) => f64::from(*value),
        Field::Float(value) => f64::from(*value),
        Field::Double(value) => *value,
        Field::Decimal(value) => {
            let (&first, rest) = value
                .data()
                .split_first()
                .context("Empty Parquet decimal")?;
            let unscaled = rest.iter().fold(f64::from(first as i8), |acc, &byte| {
                acc * 256.0 + f64::from(byte)
            });
            unscaled / 10f64.powi(value.scale())
        }
        _ => bail!("Parquet column {name:?} is not numeric."),
    };
    Ok(Some(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::Compression;
    use parquet::data_type::{DoubleType, Int32Type, Int64Type};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn csv_selects_quoted_headers_in_axis_order_and_skips_incomplete_pairs() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("points.csv");
        fs::write(
            &path,
            "\"station, x\",temperature,comment\n1,20,first\n2,,missing\n3,NaN,nonfinite\n4,-5,last\n",
        )
        .unwrap();
        let [x, y] = parse_columns("temperature,\"station, x\"").unwrap();
        let data = read_delimited(&path, b',', [&x, &y]).unwrap();
        assert_eq!(data.points, [(20.0, 1.0), (-5.0, 4.0)]);
        assert_eq!((data.valid_rows, data.skipped_rows), (2, 2));
    }

    #[test]
    fn csv_reports_a_non_numeric_value_in_a_selected_column() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("points.csv");
        fs::write(&path, "x,y\n1,bad\n").unwrap();
        let error = read_delimited(&path, b',', ["x", "y"]).err().unwrap();
        assert!(error.to_string().contains("Line 2, column \"y\""));
        assert!(error.to_string().contains("\"bad\""));
    }

    #[test]
    fn parquet_reads_projected_numeric_columns_across_compressed_row_groups() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("points.parquet");
        let schema = parse_message_type(
            "message points {
                REQUIRED DOUBLE time;
                OPTIONAL group location {
                    REQUIRED INT64 value (DECIMAL(12, 2));
                    REQUIRED INT32 unused;
                }
            }",
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = SerializedFileWriter::new(
            File::create(&path).unwrap(),
            Arc::new(schema),
            Arc::new(properties),
        )
        .unwrap();

        for start in [0.0, 3.0] {
            let mut group = writer.next_row_group().unwrap();
            let mut time = group.next_column().unwrap().unwrap();
            time.typed::<DoubleType>()
                .write_batch(&[start, start + 1.0, start + 2.0], None, None)
                .unwrap();
            time.close().unwrap();

            let mut value = group.next_column().unwrap().unwrap();
            value
                .typed::<Int64Type>()
                .write_batch(&[1005, -575], Some(&[1, 0, 1]), None)
                .unwrap();
            value.close().unwrap();

            let mut unused = group.next_column().unwrap().unwrap();
            unused
                .typed::<Int32Type>()
                .write_batch(&[100, 200], Some(&[1, 0, 1]), None)
                .unwrap();
            unused.close().unwrap();
            group.close().unwrap();
        }
        writer.close().unwrap();

        let data = read_parquet(&path, ["location.value", "time"]).unwrap();
        assert_eq!(
            data.points,
            [(10.05, 0.0), (-5.75, 2.0), (10.05, 3.0), (-5.75, 5.0)]
        );
        assert_eq!((data.valid_rows, data.skipped_rows), (4, 2));
    }

    #[test]
    fn large_tables_keep_a_bounded_sample_and_count_all_rows() {
        let mut data = ScatterData::new();
        for index in 0..MAX_POINTS + 1000 {
            data.add_row(Some(index as f64), Some(0.0));
        }
        assert_eq!(data.valid_rows, MAX_POINTS + 1000);
        assert_eq!(data.points.len(), MAX_POINTS);
        assert!(data.points.iter().any(|&(x, _)| x >= MAX_POINTS as f64));
    }
}
