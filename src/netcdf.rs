use crate::metadata::{AttributeValue, Dimension, DimensionInfo, Variable, ZarrMetadata};
use anyhow::{Context, Result};
use netcdf_core::{
    NC_FILL_DOUBLE, NC_FILL_FLOAT, NC_FILL_INT, NC_FILL_INT64, NC_FILL_SHORT, NC_FILL_UBYTE,
    NC_FILL_UINT, NC_FILL_UINT64, NC_FILL_USHORT,
};
use netcdf_reader::masked::MaskParams;
use netcdf_reader::unpack::{SignParams, UnpackParams};
use netcdf_reader::{
    NcAttrValue, NcAttribute, NcDimension, NcFile, NcFormat, NcGroup, NcReadable, NcSliceInfo,
    NcSliceInfoElem, NcType,
};
use std::collections::HashMap;
use std::fmt::{Debug, Display};
use std::io::{self, Write};
use std::ops::Range;
use std::path::Path;

pub(crate) fn open(path: &Path) -> Result<NcFile> {
    NcFile::open(path).with_context(|| format!("Failed to open NetCDF file '{}'", path.display()))
}

pub(crate) fn dump(path: &Path, coordinate_data: bool, output: &mut impl Write) -> Result<()> {
    let file = open(path)?;
    let root = file
        .root_group()
        .context("Failed to read NetCDF metadata")?;
    let version = match file.format() {
        NcFormat::Classic => "NetCDF classic (CDF-1)",
        NcFormat::Offset64 => "NetCDF 64-bit offset (CDF-2)",
        NcFormat::Cdf5 => "NetCDF 64-bit data (CDF-5)",
        NcFormat::Nc4 => "NetCDF-4 / HDF5",
        NcFormat::Nc4Classic => "NetCDF-4 classic model",
    };

    writeln!(output, "netcdf {{ // {version}")?;
    write_netcdf_group(root, "", output, 0, coordinate_data.then_some(&file))?;
    writeln!(output, "}}")?;
    Ok(())
}

fn write_netcdf_group(
    group: &NcGroup,
    path: &str,
    output: &mut impl Write,
    depth: usize,
    coordinates: Option<&NcFile>,
) -> io::Result<()> {
    let padding = "    ".repeat(depth + 1);
    if !group.dimensions.is_empty() {
        let heading = if depth == 0 {
            "dimensions"
        } else {
            "dimensions in scope"
        };
        writeln!(output, "{padding}{heading}:")?;
        for dim in &group.dimensions {
            if dim.is_unlimited {
                writeln!(
                    output,
                    "{padding}    {} = UNLIMITED ; // ({} currently)",
                    dim.name, dim.size
                )?;
            } else {
                writeln!(output, "{padding}    {} = {} ;", dim.name, dim.size)?;
            }
        }
    }

    if !group.variables.is_empty() {
        writeln!(output, "{padding}variables:")?;
        for var in &group.variables {
            let dtype = netcdf_type_name(var.dtype());
            let dimensions: Vec<_> = var
                .dimensions()
                .iter()
                .map(|dim| dim.name.as_str())
                .collect();
            if dimensions.is_empty() {
                writeln!(output, "{padding}    {dtype} {} ;", var.name())?;
            } else {
                writeln!(
                    output,
                    "{padding}    {dtype} {}({}) ;",
                    var.name(),
                    dimensions.join(", ")
                )?;
            }
            for attribute in var.attributes() {
                writeln!(
                    output,
                    "{padding}        {}:{} = {} ;",
                    var.name(),
                    attribute.name,
                    netcdf_attribute(&attribute.value)
                )?;
            }
        }
    }

    if !group.attributes.is_empty() {
        let scope = if depth == 0 { "global" } else { "group" };
        writeln!(output, "{padding}// {scope} attributes:")?;
        for attribute in &group.attributes {
            writeln!(
                output,
                "{padding}    :{} = {} ;",
                attribute.name,
                netcdf_attribute(&attribute.value)
            )?;
        }
    }

    if let Some(file) = coordinates {
        let mut variables = group.coordinate_variables().peekable();
        if variables.peek().is_some() {
            writeln!(output, "{padding}data:")?;
            for variable in variables {
                let name = variable.name();
                let variable_path = child_path(path, name);
                let prefix = format!("{padding}    {name} =");
                write_coordinate(file, variable.dtype(), &variable_path, &prefix, output)?;
            }
        }
    }

    for child in &group.groups {
        writeln!(output, "{padding}group: {} {{", child.name)?;
        write_netcdf_group(
            child,
            &child_path(path, &child.name),
            output,
            depth + 1,
            coordinates,
        )?;
        writeln!(output, "{padding}}}")?;
    }
    Ok(())
}

fn netcdf_type_name(dtype: &NcType) -> &'static str {
    match dtype {
        NcType::Byte => "byte",
        NcType::Char => "char",
        NcType::Short => "short",
        NcType::Int => "int",
        NcType::Float => "float",
        NcType::Double => "double",
        NcType::UByte => "ubyte",
        NcType::UShort => "ushort",
        NcType::UInt => "uint",
        NcType::Int64 => "int64",
        NcType::UInt64 => "uint64",
        NcType::String => "string",
        NcType::Enum { .. } => "enum",
        NcType::Compound { .. } => "compound",
        NcType::Opaque { .. } => "opaque",
        NcType::Array { .. } => "array",
        NcType::VLen { .. } => "vlen",
    }
}

fn netcdf_attribute(value: &NcAttrValue) -> String {
    match value {
        NcAttrValue::Bytes(values) => attribute_values(values),
        NcAttrValue::Chars(value) => format!("{value:?}"),
        NcAttrValue::Shorts(values) => attribute_values(values),
        NcAttrValue::Ints(values) => attribute_values(values),
        NcAttrValue::Floats(values) => attribute_values(values),
        NcAttrValue::Doubles(values) => attribute_values(values),
        NcAttrValue::UBytes(values) => attribute_values(values),
        NcAttrValue::UShorts(values) => attribute_values(values),
        NcAttrValue::UInts(values) => attribute_values(values),
        NcAttrValue::Int64s(values) => attribute_values(values),
        NcAttrValue::UInt64s(values) => attribute_values(values),
        NcAttrValue::Strings(values) => attribute_values(values),
        NcAttrValue::UserDefined { dtype, values } => {
            format!("{} ({})", netcdf_type_name(dtype), attribute_values(values))
        }
    }
}

fn attribute_values(values: &[impl Debug]) -> String {
    match values {
        [single] => format!("{single:?}"),
        [first, second, third, fourth, fifth, _, ..] => {
            format!("[{first:?}, {second:?}, {third:?}, {fourth:?}, {fifth:?}, ...]")
        }
        _ => format!("{values:?}"),
    }
}

fn write_coordinate(
    file: &NcFile,
    dtype: &NcType,
    path: &str,
    prefix: &str,
    output: &mut impl Write,
) -> io::Result<()> {
    match dtype {
        NcType::Byte => write_numeric_coordinate::<i8>(file, path, prefix, output),
        NcType::Short => write_numeric_coordinate::<i16>(file, path, prefix, output),
        NcType::Int => write_numeric_coordinate::<i32>(file, path, prefix, output),
        NcType::Int64 => write_numeric_coordinate::<i64>(file, path, prefix, output),
        NcType::UByte => write_numeric_coordinate::<u8>(file, path, prefix, output),
        NcType::UShort => write_numeric_coordinate::<u16>(file, path, prefix, output),
        NcType::UInt => write_numeric_coordinate::<u32>(file, path, prefix, output),
        NcType::UInt64 => write_numeric_coordinate::<u64>(file, path, prefix, output),
        NcType::Float => write_numeric_coordinate::<f32>(file, path, prefix, output),
        NcType::Double => write_numeric_coordinate::<f64>(file, path, prefix, output),
        NcType::Char | NcType::String => match file.read_variable_as_strings(path) {
            Ok(values) => write_coordinate_values(
                output,
                prefix,
                values.iter().map(|value| format!("{value:?}")),
            ),
            Err(err) => writeln!(output, "{prefix} <error reading data: {err}> ;"),
        },
        _ => writeln!(
            output,
            "{prefix} <unsupported coordinate type: {}> ;",
            netcdf_type_name(dtype)
        ),
    }
}

fn write_numeric_coordinate<T: NcReadable + Display>(
    file: &NcFile,
    path: &str,
    prefix: &str,
    output: &mut impl Write,
) -> io::Result<()> {
    match file.read_variable::<T>(path) {
        Ok(values) => write_coordinate_values(output, prefix, values.iter()),
        Err(err) => writeln!(output, "{prefix} <error reading data: {err}> ;"),
    }
}

fn write_coordinate_values(
    output: &mut impl Write,
    prefix: &str,
    values: impl IntoIterator<Item = impl Display>,
) -> io::Result<()> {
    let mut values = values.into_iter();
    let Some(first) = values.next() else {
        return writeln!(output, "{prefix} <no data> ;");
    };
    write!(output, "{prefix} {first}")?;
    for (index, value) in values.enumerate() {
        if (index + 1) % 8 == 0 {
            writeln!(output, ",")?;
            write!(output, "{:width$}{value}", "", width = prefix.len() + 1)?;
        } else {
            write!(output, ", {value}")?;
        }
    }
    writeln!(output, " ;")
}

pub(crate) fn inspection_metadata(file: &NcFile) -> Result<ZarrMetadata> {
    let root = file
        .root_group()
        .context("Failed to read NetCDF metadata")?;
    let mut metadata = ZarrMetadata::new();
    metadata.global_attributes = convert_attributes(&root.attributes);
    collect_group_metadata(root, "", &mut metadata);
    Ok(metadata)
}

fn collect_group_metadata(group: &NcGroup, path: &str, metadata: &mut ZarrMetadata) {
    for dim in &group.dimensions {
        record_dimension(&mut metadata.dimensions, dim);
    }
    for variable in &group.variables {
        let path = child_path(path, variable.name());
        let dimensions: Vec<_> = variable
            .dimensions()
            .iter()
            .map(|dim| Dimension {
                name: dim.name.clone(),
                size: dim.size,
                is_unlimited: dim.is_unlimited,
            })
            .collect();
        for dim in variable.dimensions() {
            record_dimension(&mut metadata.dimensions, dim)
                .appearances
                .push((path.clone(), dim.size));
        }
        metadata.variables.insert(
            path.clone(),
            Variable {
                name: variable.name().to_owned(),
                path,
                dtype: netcdf_type_name(variable.dtype()).to_owned(),
                shape: variable.shape(),
                chunks: Vec::new(),
                compressor: None,
                fill_value: None,
                order: "C".to_owned(),
                filters: Vec::new(),
                attributes: convert_attributes(variable.attributes()),
                dimensions,
            },
        );
    }
    for child in &group.groups {
        collect_group_metadata(child, &child_path(path, &child.name), metadata);
    }
}

fn record_dimension<'a>(
    dimensions: &'a mut HashMap<String, DimensionInfo>,
    dim: &NcDimension,
) -> &'a mut DimensionInfo {
    let info = dimensions
        .entry(dim.name.clone())
        .or_insert_with(|| DimensionInfo {
            name: dim.name.clone(),
            max_length: dim.size,
            is_unlimited: dim.is_unlimited,
            appearances: Vec::new(),
        });
    info.max_length = info.max_length.max(dim.size);
    info.is_unlimited |= dim.is_unlimited;
    info
}

fn convert_attributes(attributes: &[NcAttribute]) -> HashMap<String, AttributeValue> {
    attributes
        .iter()
        .filter_map(|attribute| {
            let value = match &attribute.value {
                NcAttrValue::Chars(text) => AttributeValue::String(text.clone()),
                NcAttrValue::Strings(strings) => match strings.as_slice() {
                    [text] => AttributeValue::String(text.clone()),
                    _ => AttributeValue::Array(
                        strings
                            .iter()
                            .cloned()
                            .map(AttributeValue::String)
                            .collect(),
                    ),
                },
                numeric => {
                    let values = numeric.as_f64_vec()?;
                    match values.as_slice() {
                        [value] => AttributeValue::Number(*value),
                        _ => AttributeValue::Array(
                            values.into_iter().map(AttributeValue::Number).collect(),
                        ),
                    }
                }
            };
            Some((attribute.name.clone(), value))
        })
        .collect()
}

fn child_path(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_owned()
    } else {
        format!("{parent}/{name}")
    }
}

/// Read a hyperslab in axis order and decode its stored numeric values.
pub(crate) fn read_subset(
    file: &NcFile,
    variable: &Variable,
    ranges: &[Range<u64>],
) -> Result<Vec<f64>> {
    let path = &variable.path;
    let variable = file.variable(path)?;
    let selection = NcSliceInfo {
        selections: ranges
            .iter()
            .map(|range| NcSliceInfoElem::Slice {
                start: range.start,
                end: range.end,
                step: 1,
            })
            .collect(),
    };
    let mut values = file
        .read_variable_slice_as_f64(path, &selection)
        .with_context(|| format!("Failed to read NetCDF variable '/{path}'"))?;

    // NetCDF defines implicit fill values even when the file omits _FillValue.
    if let Some(fill) =
        default_fill(variable.dtype()).filter(|_| variable.attribute("_FillValue").is_none())
    {
        values.mapv_inplace(|value| if value == fill { f64::NAN } else { value });
    }
    if let Some(sign) = SignParams::from_variable(variable) {
        sign.apply(&mut values);
    }
    if let Some(mask) = MaskParams::from_variable(variable) {
        mask.apply(&mut values);
    }
    if let Some(unpack) = UnpackParams::from_variable(variable) {
        unpack.apply(&mut values);
    }
    Ok(values.into_iter().collect())
}

// Treat all signed byte codes as valid unless the file declares a fill value.
fn default_fill(dtype: &NcType) -> Option<f64> {
    Some(match dtype {
        NcType::Short => f64::from(NC_FILL_SHORT),
        NcType::Int => f64::from(NC_FILL_INT),
        NcType::Int64 => NC_FILL_INT64 as f64,
        NcType::UByte => f64::from(NC_FILL_UBYTE),
        NcType::UShort => f64::from(NC_FILL_USHORT),
        NcType::UInt => f64::from(NC_FILL_UINT),
        NcType::UInt64 => NC_FILL_UINT64 as f64,
        NcType::Float => f64::from(NC_FILL_FLOAT),
        NcType::Double => NC_FILL_DOUBLE,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plot::build_plot_selection;

    #[test]
    fn classic_slices_follow_dimension_order() {
        let file = NcFile::from_bytes(include_bytes!("../tests/fixtures/classic.nc")).unwrap();
        let metadata = inspection_metadata(&file).unwrap();
        let variable = &metadata.variables["temperature"];
        let selection = build_plot_selection(variable, "station", "time", &HashMap::new()).unwrap();
        assert_eq!((selection.stride_y, selection.stride_x), (1, 2));
        assert_eq!(
            read_subset(&file, variable, &selection.ranges).unwrap(),
            [280.0, 281.0, 282.0, 283.0]
        );
    }

    #[test]
    fn grouped_plot_reads_and_decodes_only_the_requested_slice() {
        let file = NcFile::from_bytes(include_bytes!("../tests/fixtures/grouped.nc")).unwrap();
        let metadata = inspection_metadata(&file).unwrap();
        let packed = &metadata.variables["ocean/packed"];
        let slices = HashMap::from([("time".to_owned(), 1)]);
        let selection = build_plot_selection(packed, "y", "x", &slices).unwrap();
        let values = read_subset(&file, packed, &selection.ranges).unwrap();
        assert_eq!((selection.height, selection.width), (2, 3));
        assert_eq!(values[0], 17.0);
        assert!(values[1].is_nan());
        assert_eq!(values[2..], [19.0, 20.0, 21.0, 22.0]);

        let implicit_fill = &metadata.variables["ocean/implicit_fill"];
        let values = read_subset(&file, implicit_fill, &[0..2, 0..3]).unwrap();
        assert_eq!(values[0], 0.0);
        assert!(values[1].is_nan());
        assert_eq!(values[2..], [2.0, 3.0, 4.0, 5.0]);
    }
}
