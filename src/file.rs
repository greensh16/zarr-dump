use crate::netcdf;
use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::schema::printer::print_schema;
use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::Path;

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum FileFormat {
    Netcdf,
    Parquet,
    Csv,
    Tsv,
}

impl FileFormat {
    pub(crate) fn detect(path: &Path) -> Result<Self> {
        let extension = path
            .extension()
            .and_then(|value| value.to_str())
            .map(str::to_ascii_lowercase);
        match extension.as_deref() {
            Some("csv") => return Ok(Self::Csv),
            Some("tsv") => return Ok(Self::Tsv),
            _ => {}
        }

        let mut prefix = Vec::with_capacity(8);
        File::open(path)
            .and_then(|file| file.take(8).read_to_end(&mut prefix))
            .with_context(|| format!("Failed to read the signature of '{}'", path.display()))?;

        match prefix.as_slice() {
            [b'C', b'D', b'F', 1 | 2 | 5, ..] | b"\x89HDF\r\n\x1a\n" => {
                return Ok(Self::Netcdf);
            }
            [b'P', b'A', b'R', b'1' | b'E', ..] => return Ok(Self::Parquet),
            _ => {}
        }

        match extension.as_deref() {
            Some("nc" | "nc3" | "nc4" | "cdf" | "netcdf") => Ok(Self::Netcdf),
            Some("parquet" | "pq") => Ok(Self::Parquet),
            _ => bail!(
                "Unrecognized file format for '{}'. Use --format netcdf, parquet, csv, or tsv to select a reader.",
                path.display()
            ),
        }
    }

    pub(crate) fn dump(self, path: &Path, coordinate_data: bool) -> Result<()> {
        let mut output = BufWriter::new(io::stdout().lock());
        match self {
            Self::Netcdf => netcdf::dump(path, coordinate_data, &mut output),
            Self::Parquet => dump_parquet(path, &mut output),
            Self::Csv => dump_delimited(path, b',', "CSV", &mut output),
            Self::Tsv => dump_delimited(path, b'\t', "TSV", &mut output),
        }
        .with_context(|| format!("Failed to inspect '{}'", path.display()))?;
        output.flush()?;
        Ok(())
    }
}

fn dump_parquet(path: &Path, output: &mut impl Write) -> Result<()> {
    let file = File::open(path)?;
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .context("Failed to read Parquet footer")?;
    let file_metadata = metadata.file_metadata();
    writeln!(output, "parquet {{")?;
    writeln!(output, "    version: {}", file_metadata.version())?;
    writeln!(output, "    rows: {}", file_metadata.num_rows())?;
    writeln!(output, "    row groups: {}", metadata.num_row_groups())?;
    writeln!(
        output,
        "    leaf columns: {}",
        file_metadata.schema_descr().num_columns()
    )?;
    if let Some(writer) = file_metadata.created_by() {
        writeln!(output, "    created by: {writer:?}")?;
    }
    if let Some(entries) = file_metadata.key_value_metadata() {
        for entry in entries {
            let key = &entry.key;
            match &entry.value {
                Some(value) => {
                    let mut chars = value.chars();
                    let mut preview: String = chars.by_ref().take(160).collect();
                    if chars.next().is_some() {
                        preview.push_str("...");
                    }
                    writeln!(output, "    {key:?} = {preview:?}")?;
                }
                None => writeln!(output, "    {key:?} = null")?,
            }
        }
    }
    writeln!(output, "    schema:")?;
    print_schema(output, file_metadata.schema());
    writeln!(output, "}}")?;
    Ok(())
}

fn dump_delimited(path: &Path, delimiter: u8, label: &str, output: &mut impl Write) -> Result<()> {
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .from_path(path)?;
    let headers = reader
        .headers()
        .context("Failed to read the UTF-8 header record")?;
    writeln!(output, "{label} {{")?;
    writeln!(output, "    columns: {}", headers.len())?;
    for (index, name) in headers.iter().enumerate() {
        writeln!(output, "    {}: {name:?}", index + 1)?;
    }
    writeln!(output, "}}")?;
    Ok(())
}
