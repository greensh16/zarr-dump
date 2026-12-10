use crate::cf::{attr_string, collect_missing_values_f64, resolve_related_var};
use crate::metadata::{AttributeValue, Variable, ZarrMetadata};
use crate::{ArrayFormat, ReadSubset};
use std::ops::Range;
use zarr_dump::PlotSelection;

pub(crate) struct PlotAxis {
    pub label: String,
    pub ticks: Vec<(usize, String)>,
}

impl PlotAxis {
    pub(crate) fn indices(name: &str, length: usize) -> Self {
        Self {
            label: format!("{name} (index)"),
            ticks: tick_indices(length)
                .map(|index| (index, index.to_string()))
                .collect(),
        }
    }
}

pub(crate) fn for_slice(
    metadata: &ZarrMetadata,
    variable: &Variable,
    selection: &PlotSelection,
    format: ArrayFormat,
    read_subset: &ReadSubset<'_>,
) -> [PlotAxis; 2] {
    [
        (selection.dim_x_name.as_str(), selection.width),
        (selection.dim_y_name.as_str(), selection.height),
    ]
    .map(|(name, length)| {
        let dimension_coordinate = resolve_related_var(metadata, &variable.path, name)
            .map(|(_, coordinate)| coordinate)
            .filter(|coordinate| coordinate.shape.len() == 1);
        let auxiliary_coordinates = attr_string(variable, "coordinates")
            .unwrap_or_default()
            .split_whitespace()
            .filter_map(|reference| {
                resolve_related_var(metadata, &variable.path, reference)
                    .map(|(_, coordinate)| coordinate)
            });

        dimension_coordinate
            .into_iter()
            .chain(auxiliary_coordinates)
            .find_map(|coordinate| {
                let slice = coordinate_slice(coordinate, variable, &selection.ranges, name)?;
                coordinate_ticks(coordinate, slice, length, format, read_subset)
            })
            .unwrap_or_else(|| PlotAxis::indices(name, length))
    })
}

// A coordinate must reduce to one value per cell on this axis. A coordinate
// that varies along both drawn axes cannot supply tick labels.
fn coordinate_slice(
    coordinate: &Variable,
    variable: &Variable,
    plot_ranges: &[Range<u64>],
    axis: &str,
) -> Option<(usize, Vec<Range<u64>>)> {
    if coordinate.dimensions.len() != coordinate.shape.len() {
        return None;
    }
    let coordinate_axis = coordinate
        .dimensions
        .iter()
        .position(|dim| dim.name == axis)?;
    let ranges = coordinate
        .dimensions
        .iter()
        .enumerate()
        .map(|(index, dim)| {
            let source_axis = variable
                .dimensions
                .iter()
                .position(|source| source.name == dim.name && source.size == dim.size)?;
            let range = plot_ranges.get(source_axis)?;
            (index == coordinate_axis || (dim.name != axis && range.end - range.start == 1))
                .then(|| range.clone())
        })
        .collect::<Option<Vec<_>>>()?;
    Some((coordinate_axis, ranges))
}

fn coordinate_ticks(
    coordinate: &Variable,
    (axis, mut ranges): (usize, Vec<Range<u64>>),
    length: usize,
    format: ArrayFormat,
    read_subset: &ReadSubset<'_>,
) -> Option<PlotAxis> {
    let (scale, offset, missing) = match format {
        ArrayFormat::Netcdf => (1.0, 0.0, Vec::new()),
        ArrayFormat::Zarr => (
            numeric_attribute(coordinate, "scale_factor", 1.0)?,
            numeric_attribute(coordinate, "add_offset", 0.0)?,
            // A storage fill default can also be a valid coordinate, such as latitude zero.
            collect_missing_values_f64(coordinate, false),
        ),
    };
    let first = ranges[axis].start;
    let values = tick_indices(length)
        .map(|index| {
            let start = first + index as u64;
            ranges[axis] = start..start + 1;
            let sample = read_subset(coordinate, &ranges).ok()?;
            let &[value] = sample.as_slice() else {
                return None;
            };
            if missing.contains(&value) {
                return None;
            }
            let decoded = value * scale + offset;
            decoded.is_finite().then_some((index, decoded))
        })
        .collect::<Option<Vec<_>>>()?;

    let label = match attr_string(coordinate, "units").map(str::trim) {
        Some(units) if !units.is_empty() => format!("{} ({units})", coordinate.name),
        _ => coordinate.name.clone(),
    };
    let rounded: Vec<_> = values
        .iter()
        .map(|&(index, value)| (index, compact_coordinate(value)))
        .collect();
    // Keep close coordinates distinct if rounding would produce identical labels.
    let ambiguous = rounded.iter().enumerate().any(|(index, (_, label))| {
        rounded[..index]
            .iter()
            .zip(&values[..index])
            .any(|((_, other), (_, value))| other == label && *value != values[index].1)
    });
    let ticks = if ambiguous {
        values
            .into_iter()
            .map(|(index, value)| {
                let label = if value == 0.0 || (1e-4..1e7).contains(&value.abs()) {
                    value.to_string()
                } else {
                    format!("{value:e}")
                };
                (index, label)
            })
            .collect()
    } else {
        rounded
    };
    Some(PlotAxis { label, ticks })
}

fn numeric_attribute(variable: &Variable, key: &str, default: f64) -> Option<f64> {
    match variable.attributes.get(key) {
        None => Some(default),
        Some(AttributeValue::Number(value)) if value.is_finite() => Some(*value),
        Some(AttributeValue::Integer(value)) => Some(*value as f64),
        _ => None,
    }
}

fn compact_coordinate(value: f64) -> String {
    if value == 0.0 {
        "0".to_owned()
    } else if (1e-4..1e7).contains(&value.abs()) {
        format!("{value:.6}")
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_owned()
    } else {
        format!("{value:.6e}")
    }
}

fn tick_indices(length: usize) -> impl Iterator<Item = usize> {
    let steps = length.min(6).saturating_sub(1);
    (0..=steps)
        .take(length)
        .map(move |step| step * (length - 1) / steps.max(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::Dimension;
    use std::collections::HashMap;
    use zarr_dump::plot::build_plot_selection;

    fn variable(path: &str, dims: &[(&str, u64)]) -> Variable {
        Variable {
            name: path.rsplit('/').next().unwrap().to_owned(),
            path: path.to_owned(),
            dtype: "<f8".to_owned(),
            shape: dims.iter().map(|&(_, size)| size).collect(),
            chunks: Vec::new(),
            compressor: None,
            fill_value: None,
            order: "C".to_owned(),
            filters: Vec::new(),
            attributes: HashMap::new(),
            dimensions: dims
                .iter()
                .map(|&(name, size)| Dimension {
                    name: name.to_owned(),
                    size,
                    is_unlimited: false,
                })
                .collect(),
        }
    }

    #[test]
    fn zarr_axes_follow_referenced_coordinates_and_the_selected_slice() {
        let mut plotted = variable("ocean/temperature", &[("time", 2), ("y", 3), ("x", 6)]);
        plotted.attributes.insert(
            "coordinates".into(),
            AttributeValue::String("latitude ../longitude".into()),
        );
        let mut latitude = variable("ocean/latitude", &[("time", 2), ("y", 3)]);
        latitude.attributes.insert(
            "units".into(),
            AttributeValue::String("degrees_north".into()),
        );
        latitude
            .attributes
            .insert("scale_factor".into(), AttributeValue::Number(0.1));
        latitude
            .attributes
            .insert("add_offset".into(), AttributeValue::Number(30.0));
        let mut longitude = variable("longitude", &[("x", 6)]);
        longitude.attributes.insert(
            "units".into(),
            AttributeValue::String("degrees_east".into()),
        );
        longitude.fill_value = Some(AttributeValue::Number(0.0));
        let mut metadata = ZarrMetadata::new();
        metadata.variables.insert(latitude.path.clone(), latitude);
        metadata.variables.insert(longitude.path.clone(), longitude);
        let selection =
            build_plot_selection(&plotted, "y", "x", &HashMap::from([("time".to_owned(), 1)]))
                .unwrap();

        let [x, y] = for_slice(
            &metadata,
            &plotted,
            &selection,
            ArrayFormat::Zarr,
            &|coord, ranges| {
                let sample = match coord.name.as_str() {
                    "latitude" => {
                        assert_eq!(ranges[0], 1..2);
                        [175.0, 124.0, 50.0][ranges[1].start as usize]
                    }
                    "longitude" => [-3.0, 0.0, 8.0, 17.0, 21.0, 24.0][ranges[0].start as usize],
                    other => panic!("Unexpected coordinate {other}"),
                };
                Ok(vec![sample])
            },
        );
        assert_eq!(x.label, "longitude (degrees_east)");
        assert_eq!(x.ticks[1], (1, "0".to_owned()));
        assert_eq!(y.label, "latitude (degrees_north)");
        assert_eq!(
            y.ticks,
            [(0, "47.5".into()), (1, "42.4".into()), (2, "35".into())]
        );
    }

    #[test]
    fn netcdf_uses_group_coordinates_and_inherits_parent_coordinates() {
        let file =
            netcdf_reader::NcFile::from_bytes(include_bytes!("../tests/fixtures/grouped.nc"))
                .unwrap();
        let metadata = crate::netcdf::inspection_metadata(&file).unwrap();
        let plotted = &metadata.variables["ocean/salinity"];
        let selection = build_plot_selection(plotted, "time", "x", &HashMap::new()).unwrap();
        let [x, y] = for_slice(
            &metadata,
            plotted,
            &selection,
            ArrayFormat::Netcdf,
            &|coord, ranges| crate::netcdf::read_subset(&file, coord, ranges),
        );
        assert_eq!(x.label, "x (m)");
        assert_eq!(x.ticks, [(0, "0".into()), (1, "0".into()), (2, "2".into())]);
        assert_eq!(y.label, "time (days since 2000-01-01)");
        assert_eq!(y.ticks, [(0, "0".into()), (1, "1".into())]);
    }

    #[test]
    fn missing_coordinate_ticks_and_curvilinear_coordinates_fall_back_to_indices() {
        let mut plotted = variable("temperature", &[("y", 2), ("x", 3)]);
        plotted.attributes.insert(
            "coordinates".into(),
            AttributeValue::String("latitude longitude".into()),
        );
        let latitude = variable("latitude", &[("y", 2), ("x", 3)]);
        let mut longitude = variable("longitude", &[("x", 3)]);
        longitude
            .attributes
            .insert("missing_value".into(), AttributeValue::Number(-9999.0));
        let mut metadata = ZarrMetadata::new();
        metadata.variables.insert(latitude.path.clone(), latitude);
        metadata.variables.insert(longitude.path.clone(), longitude);
        let selection = build_plot_selection(&plotted, "x", "y", &HashMap::new()).unwrap();

        let [x, y] = for_slice(
            &metadata,
            &plotted,
            &selection,
            ArrayFormat::Zarr,
            &|coord, ranges| {
                assert_eq!(coord.name, "longitude");
                Ok(vec![[45.0, -9999.0, 53.0][ranges[0].start as usize]])
            },
        );
        assert_eq!(x.label, "y (index)");
        assert_eq!(x.ticks, [(0, "0".into()), (1, "1".into())]);
        assert_eq!(y.label, "x (index)");
        assert_eq!(y.ticks, [(0, "0".into()), (1, "1".into()), (2, "2".into())]);
    }
}
