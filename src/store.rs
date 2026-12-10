use crate::metadata::*;
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use zarrs::array::{Array, ArrayCreateError, ArrayMetadata, DataType};
use zarrs::array_subset::ArraySubset;
use zarrs::storage::store::FilesystemStore;

pub struct ZarrStore {
    path: PathBuf,
}

impl ZarrStore {
    /// Create a new ZarrStore from a directory path
    pub fn new<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref().to_path_buf();

        if !path.exists() {
            return Err(anyhow::anyhow!("Path does not exist: {}", path.display()));
        }

        if !path.is_dir() {
            return Err(anyhow::anyhow!(
                "Path is not a directory: {}",
                path.display()
            ));
        }

        Ok(Self { path })
    }

    /// Load metadata from the Zarr store, attempting consolidated read first
    pub async fn load_metadata(&self) -> Result<ZarrMetadata> {
        // First check if this is a Zarr v3 store by looking for zarr.json
        let zarr_json_path = self.path.join("zarr.json");
        if zarr_json_path.exists() {
            return self.load_v3_metadata().await;
        }

        // Try consolidated metadata first (v2)
        match self.load_consolidated_metadata().await {
            Ok(metadata) => {
                println!("Loaded consolidated metadata from .zmetadata");
                Ok(metadata)
            }
            Err(e) => {
                println!("Consolidated metadata not found: {}", e);
                println!("Falling back to hierarchical scanning...");
                self.load_hierarchical_metadata().await
            }
        }
    }

    /// Attempt to load consolidated metadata from .zmetadata file
    async fn load_consolidated_metadata(&self) -> Result<ZarrMetadata> {
        let zmetadata_path = self.path.join(".zmetadata");

        // Read .zmetadata file
        let data = fs::read(&zmetadata_path)
            .with_context(|| format!(
                "No consolidated metadata found at '{}'. This file is created when using zarr.convenience.consolidate_metadata().",
                zmetadata_path.display()
            ))?;

        let consolidated: ConsolidatedMetadata = serde_json::from_slice(&data)
            .with_context(|| format!(
                "Invalid consolidated metadata JSON format at '{}'. The file exists but contains malformed JSON.",
                zmetadata_path.display()
            ))?;

        // Parse consolidated metadata
        self.parse_consolidated_metadata(consolidated)
            .await
            .with_context(|| "Failed to process consolidated metadata entries")
    }

    /// Load metadata using hierarchical scanning of .zarray/.zattrs/.zgroup files
    async fn load_hierarchical_metadata(&self) -> Result<ZarrMetadata> {
        let mut metadata = ZarrMetadata::new();

        // Start from root and recursively scan
        Self::scan_directory(&mut metadata, "", &self.path)?;

        // Load async metadata for discovered items
        for (path, _) in metadata.variables.clone() {
            self.load_array_metadata(&mut metadata, &path).await?;
        }

        for (path, _) in metadata.groups.clone() {
            if !path.is_empty() {
                self.load_group_metadata(&mut metadata, &path).await?;
            }
        }

        let has_root_group = self.path.join(".zgroup").is_file();
        if has_root_group {
            self.load_group_metadata(&mut metadata, "").await?;
        } else {
            self.load_global_attributes(&mut metadata).await?;
        }

        // Validate that we found a valid Zarr store
        if !has_root_group && metadata.variables.is_empty() && metadata.groups.is_empty() {
            return Err(anyhow::anyhow!(
                "No Zarr arrays or groups found in '{}'. The directory must contain .zarray, .zgroup, or .zmetadata files to be a valid Zarr store.",
                self.path.display()
            ));
        }

        // Step 4: Infer dimensions and detect unlimited dimensions
        metadata.infer_dimensions();

        Ok(metadata)
    }

    /// Recursively scan directory for Zarr metadata files
    fn scan_directory(
        metadata: &mut ZarrMetadata,
        current_path: &str,
        fs_path: &Path,
    ) -> Result<()> {
        let entries = std::fs::read_dir(fs_path)
            .context(format!("Failed to read directory: {}", fs_path.display()))?;

        let mut has_zgroup = false;
        let mut has_zarray = false;
        let mut children = Vec::new();

        // First pass: check what files exist in this directory
        for entry in entries.flatten() {
            let filename = entry.file_name().to_string_lossy().to_string();
            let entry_path = entry.path();

            match filename.as_str() {
                ".zgroup" => has_zgroup = true,
                ".zarray" => has_zarray = true,
                name if !name.starts_with('.') && entry_path.is_dir() => {
                    children.push(name.to_string());
                }
                _ => {}
            }
        }

        // Mark items for later processing
        if has_zarray {
            // This is an array - add a placeholder
            let variable_name = if current_path.is_empty() {
                "root".to_string()
            } else {
                current_path
                    .split('/')
                    .next_back()
                    .unwrap_or(current_path)
                    .to_string()
            };

            let placeholder = Variable {
                name: variable_name,
                path: current_path.to_string(),
                dtype: "unknown".to_string(),
                shape: vec![],
                chunks: vec![],
                compressor: None,
                fill_value: None,
                order: "C".to_string(),
                filters: vec![],
                attributes: HashMap::new(),
                dimensions: vec![],
            };
            metadata
                .variables
                .insert(current_path.to_string(), placeholder);
        } else if has_zgroup {
            // This is a group - add a placeholder
            let group_name = if current_path.is_empty() {
                "/".to_string()
            } else {
                current_path
                    .split('/')
                    .next_back()
                    .unwrap_or(current_path)
                    .to_string()
            };

            let placeholder = Group {
                name: group_name,
                path: current_path.to_string(),
                attributes: HashMap::new(),
                children: Vec::new(),
            };

            if current_path.is_empty() {
                metadata.root_group = placeholder;
            } else {
                metadata
                    .groups
                    .insert(current_path.to_string(), placeholder);
            }
        }

        // Recursively scan subdirectories
        for child in children {
            let child_path = if current_path.is_empty() {
                child.clone()
            } else {
                format!("{}/{}", current_path, child)
            };
            let child_fs_path = fs_path.join(&child);

            Self::scan_directory(metadata, &child_path, &child_fs_path)?;
        }

        Ok(())
    }

    /// Load array metadata from .zarray and .zattrs files
    async fn load_array_metadata(&self, metadata: &mut ZarrMetadata, path: &str) -> Result<()> {
        let zarray_path = if path.is_empty() {
            self.path.join(".zarray")
        } else {
            self.path.join(path).join(".zarray")
        };

        let zattrs_path = if path.is_empty() {
            self.path.join(".zattrs")
        } else {
            self.path.join(path).join(".zattrs")
        };

        // Load .zarray
        let array_data = fs::read(&zarray_path)
            .with_context(|| {
                if path.is_empty() {
                    format!("Missing .zarray file for root variable at '{}'. This file is required to define array metadata (shape, dtype, chunks).", zarray_path.display())
                } else {
                    format!("Missing .zarray file for variable '{}' at '{}'. This file is required to define array metadata (shape, dtype, chunks).", path, zarray_path.display())
                }
            })?;

        let zarray: ZArrayMetadata = serde_json::from_slice(&array_data)
            .with_context(|| {
                if path.is_empty() {
                    format!("Invalid .zarray JSON format for root variable at '{}'. The file exists but contains malformed JSON.", zarray_path.display())
                } else {
                    format!("Invalid .zarray JSON format for variable '{}' at '{}'. The file exists but contains malformed JSON.", path, zarray_path.display())
                }
            })?;

        // Load .zattrs (optional)
        let attributes = match fs::read(&zattrs_path) {
            Ok(attrs_data) => {
                serde_json::from_slice::<HashMap<String, AttributeValue>>(&attrs_data)
                    .unwrap_or_default()
            }
            Err(_) => HashMap::new(),
        };

        // Create Variable struct
        let variable_name = if path.is_empty() {
            "root".to_string()
        } else {
            path.split('/').next_back().unwrap_or(path).to_string()
        };

        let dimensions = zarray
            .shape
            .iter()
            .enumerate()
            .map(|(i, &size)| Dimension {
                name: format!("dim_{}", i),
                size,
                is_unlimited: false, // Will be updated during dimension inference
            })
            .collect();

        let compressor = zarray
            .compressor
            .as_ref()
            .and_then(|c| c.get("id"))
            .and_then(|id| id.as_str())
            .map(|s| s.to_string());

        let filters = zarray
            .filters
            .as_ref()
            .map(|f| {
                f.iter()
                    .filter_map(|filter| {
                        filter
                            .get("id")
                            .and_then(|id| id.as_str().map(|s| s.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let fill_value = zarray
            .fill_value
            .as_ref()
            .map(|fv| serde_json::from_value(fv.clone()).unwrap_or(AttributeValue::Null));

        let variable = Variable {
            name: variable_name.clone(),
            path: path.to_string(),
            dtype: zarray.dtype,
            shape: zarray.shape,
            chunks: zarray.chunks,
            compressor,
            fill_value,
            order: zarray.order,
            filters,
            attributes,
            dimensions,
        };

        metadata.variables.insert(path.to_string(), variable);
        Ok(())
    }

    /// Load group metadata from .zgroup and .zattrs files
    async fn load_group_metadata(&self, metadata: &mut ZarrMetadata, path: &str) -> Result<()> {
        let zgroup_path = if path.is_empty() {
            self.path.join(".zgroup")
        } else {
            self.path.join(path).join(".zgroup")
        };

        let zattrs_path = if path.is_empty() {
            self.path.join(".zattrs")
        } else {
            self.path.join(path).join(".zattrs")
        };

        // Load .zgroup
        let group_data = fs::read(&zgroup_path)
            .with_context(|| {
                if path.is_empty() {
                    format!("Missing .zgroup file for root group at '{}'. This file is required to define group metadata.", zgroup_path.display())
                } else {
                    format!("Missing .zgroup file for group '{}' at '{}'. This file is required to define group metadata.", path, zgroup_path.display())
                }
            })?;

        let _zgroup: ZGroupMetadata = serde_json::from_slice(&group_data)
            .with_context(|| {
                if path.is_empty() {
                    format!("Invalid .zgroup JSON format for root group at '{}'. The file exists but contains malformed JSON.", zgroup_path.display())
                } else {
                    format!("Invalid .zgroup JSON format for group '{}' at '{}'. The file exists but contains malformed JSON.", path, zgroup_path.display())
                }
            })?;

        // Load .zattrs (optional)
        let attributes = match fs::read(&zattrs_path) {
            Ok(attrs_data) => {
                serde_json::from_slice::<HashMap<String, AttributeValue>>(&attrs_data)
                    .unwrap_or_default()
            }
            Err(_) => HashMap::new(),
        };

        // Create Group struct
        let group_name = if path.is_empty() {
            "/".to_string()
        } else {
            path.split('/').next_back().unwrap_or(path).to_string()
        };

        let group = Group {
            name: group_name,
            path: path.to_string(),
            attributes: attributes.clone(),
            children: Vec::new(), // Will be populated during directory scanning
        };

        if path.is_empty() {
            metadata.root_group = group;
            metadata.global_attributes = attributes;
        } else {
            metadata.groups.insert(path.to_string(), group);
        }

        Ok(())
    }

    /// Load global attributes from root .zattrs
    async fn load_global_attributes(&self, metadata: &mut ZarrMetadata) -> Result<()> {
        let zattrs_path = self.path.join(".zattrs");

        match fs::read(&zattrs_path) {
            Ok(attrs_data) => {
                let attributes: HashMap<String, AttributeValue> =
                    serde_json::from_slice(&attrs_data).unwrap_or_default();

                metadata.global_attributes = attributes.clone();
                metadata.root_group.attributes = attributes;
            }
            Err(_) => {
                // .zattrs is optional
            }
        }
        Ok(())
    }

    /// Parse consolidated metadata into ZarrMetadata structure
    async fn parse_consolidated_metadata(
        &self,
        consolidated: ConsolidatedMetadata,
    ) -> Result<ZarrMetadata> {
        let mut metadata = ZarrMetadata::new();
        metadata.zarr_format = 2; // Consolidated format is typically v2

        let metadata_map = consolidated.metadata.clone();
        for (key, value) in consolidated.metadata {
            if key == ".zattrs" {
                // Root attributes
                let attributes: HashMap<String, AttributeValue> =
                    serde_json::from_value(value).unwrap_or_default();
                metadata.global_attributes = attributes.clone();
                metadata.root_group.attributes = attributes;
            } else if key == ".zgroup" {
                // Root group metadata
                continue; // Already handled in metadata initialization
            } else if key.ends_with("/.zarray") {
                // Array metadata
                let path = key.trim_end_matches("/.zarray");
                let zarray: ZArrayMetadata = serde_json::from_value(value)
                    .context(format!("Failed to parse .zarray for {}", path))?;

                // Look for corresponding .zattrs
                let attrs_key = format!("{}/.zattrs", path);
                let attributes = metadata_map
                    .get(&attrs_key)
                    .and_then(|v| serde_json::from_value(v.clone()).ok())
                    .unwrap_or_default();

                self.create_variable_from_zarray(&mut metadata, path, zarray, attributes)
                    .await?;
            } else if key.ends_with("/.zgroup") {
                // Group metadata
                let path = key.trim_end_matches("/.zgroup");
                if !path.is_empty() {
                    let attrs_key = format!("{}/.zattrs", path);
                    let attributes = metadata_map
                        .get(&attrs_key)
                        .and_then(|v| serde_json::from_value(v.clone()).ok())
                        .unwrap_or_default();

                    let group_name = path.split('/').next_back().unwrap_or(path).to_string();
                    let group = Group {
                        name: group_name,
                        path: path.to_string(),
                        attributes,
                        children: Vec::new(),
                    };

                    metadata.groups.insert(path.to_string(), group);
                }
            }
        }

        // Step 4: Infer dimensions and detect unlimited dimensions
        metadata.infer_dimensions();

        Ok(metadata)
    }

    /// Create a Variable from ZArrayMetadata
    async fn create_variable_from_zarray(
        &self,
        metadata: &mut ZarrMetadata,
        path: &str,
        zarray: ZArrayMetadata,
        attributes: HashMap<String, AttributeValue>,
    ) -> Result<()> {
        let variable_name = path.split('/').next_back().unwrap_or(path).to_string();

        let dimensions = zarray
            .shape
            .iter()
            .enumerate()
            .map(|(i, &size)| Dimension {
                name: format!("dim_{}", i),
                size,
                is_unlimited: false, // Will be updated during dimension inference
            })
            .collect();

        let compressor = zarray
            .compressor
            .as_ref()
            .and_then(|c| c.get("id"))
            .and_then(|id| id.as_str())
            .map(|s| s.to_string());

        let filters = zarray
            .filters
            .as_ref()
            .map(|f| {
                f.iter()
                    .filter_map(|filter| {
                        filter
                            .get("id")
                            .and_then(|id| id.as_str().map(|s| s.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let fill_value = zarray
            .fill_value
            .as_ref()
            .map(|fv| serde_json::from_value(fv.clone()).unwrap_or(AttributeValue::Null));

        let variable = Variable {
            name: variable_name,
            path: path.to_string(),
            dtype: zarray.dtype,
            shape: zarray.shape,
            chunks: zarray.chunks,
            compressor,
            fill_value,
            order: zarray.order,
            filters,
            attributes,
            dimensions,
        };

        metadata.variables.insert(path.to_string(), variable);
        Ok(())
    }

    /// Read coordinate data for a variable using zarrs crate for full Zarr compliance
    pub async fn read_coordinate_data(&self, variable: &Variable) -> Result<Vec<f64>> {
        let array = self.open_array(variable)?;
        let &[length] = array.shape() else {
            anyhow::bail!("Only 1D coordinate variables are supported");
        };
        let range = 0..length;
        Self::read_subset_f64(&array, std::slice::from_ref(&range))
    }

    fn open_array(&self, variable: &Variable) -> Result<Array<FilesystemStore>> {
        let store = Arc::new(
            FilesystemStore::new(&self.path).context("Failed to create zarrs FilesystemStore")?,
        );
        let array_path = format!("/{}", variable.path);
        let array = match Array::open(Arc::clone(&store), &array_path) {
            Err(ArrayCreateError::MissingMetadata) => {
                // A v2 store may expose array metadata only through its consolidated map.
                let consolidated_path = self.path.join(".zmetadata");
                let data = match fs::read(&consolidated_path) {
                    Ok(data) => data,
                    Err(err) if err.kind() == ErrorKind::NotFound => {
                        return Err(ArrayCreateError::MissingMetadata)
                            .with_context(|| format!("Failed to open array '{array_path}'"));
                    }
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!("Failed to read '{}'", consolidated_path.display())
                        });
                    }
                };
                let mut consolidated: ConsolidatedMetadata = serde_json::from_slice(&data)
                    .with_context(|| {
                        format!("Failed to parse '{}'", consolidated_path.display())
                    })?;
                let key = if variable.path.is_empty() {
                    ".zarray".to_owned()
                } else {
                    format!("{}/.zarray", variable.path)
                };
                let raw = consolidated.metadata.remove(&key).with_context(|| {
                    format!("Array '{array_path}' has no entry in consolidated metadata")
                })?;
                let metadata = serde_json::from_value(raw)
                    .with_context(|| format!("Invalid consolidated metadata for '{array_path}'"))?;
                Array::new_with_metadata(store, &array_path, ArrayMetadata::V2(metadata))
            }
            result => result,
        };
        array.with_context(|| format!("Failed to open array '{array_path}'"))
    }

    /// Read a subset of an array and return the values as `f64`.
    ///
    /// This is intended for plotting (a 2D slice is represented as an N-D subset where all
    /// non-plotted dimensions have length 1).
    pub fn read_array_subset_f64(
        &self,
        variable: &Variable,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<f64>> {
        let array = self.open_array(variable)?;
        Self::read_subset_f64(&array, ranges)
    }

    fn read_subset_f64(
        array: &Array<FilesystemStore>,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<f64>> {
        let array_path = array.path();
        let subset = ArraySubset::new_with_ranges(ranges);
        if subset.dimensionality() != array.shape().len() {
            anyhow::bail!(
                "Invalid subset dimensionality {} for array '{}' (expected {}).",
                subset.dimensionality(),
                array_path,
                array.shape().len()
            );
        }

        let values = match array.data_type() {
            DataType::Float64 => array
                .retrieve_array_subset_elements::<f64>(&subset)
                .with_context(|| {
                    format!("Failed to read subset for '{}' as float64", array_path)
                })?,
            DataType::Float32 => array
                .retrieve_array_subset_elements::<f32>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as float32", array_path))?
                .into_iter()
                .map(f64::from)
                .collect(),
            DataType::Int8 => array
                .retrieve_array_subset_elements::<i8>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as int8", array_path))?
                .into_iter()
                .map(f64::from)
                .collect(),
            DataType::Int16 => array
                .retrieve_array_subset_elements::<i16>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as int16", array_path))?
                .into_iter()
                .map(f64::from)
                .collect(),
            DataType::Int32 => array
                .retrieve_array_subset_elements::<i32>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as int32", array_path))?
                .into_iter()
                .map(f64::from)
                .collect(),
            DataType::Int64 => array
                .retrieve_array_subset_elements::<i64>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as int64", array_path))?
                .into_iter()
                .map(|v| v as f64)
                .collect(),
            DataType::UInt8 => array
                .retrieve_array_subset_elements::<u8>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as uint8", array_path))?
                .into_iter()
                .map(f64::from)
                .collect(),
            DataType::UInt16 => array
                .retrieve_array_subset_elements::<u16>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as uint16", array_path))?
                .into_iter()
                .map(f64::from)
                .collect(),
            DataType::UInt32 => array
                .retrieve_array_subset_elements::<u32>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as uint32", array_path))?
                .into_iter()
                .map(|v| v as f64)
                .collect(),
            DataType::UInt64 => array
                .retrieve_array_subset_elements::<u64>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as uint64", array_path))?
                .into_iter()
                .map(|v| v as f64)
                .collect(),
            DataType::Bool => array
                .retrieve_array_subset_elements::<bool>(&subset)
                .with_context(|| format!("Failed to read subset for '{}' as bool", array_path))?
                .into_iter()
                .map(|v| if v { 1.0 } else { 0.0 })
                .collect(),
            other => {
                return Err(anyhow::anyhow!(
                    "Unsupported numeric data type '{}'. Supported: bool, int8/16/32/64, uint8/16/32/64, float32/64.",
                    other.name()
                ));
            }
        };

        Ok(values)
    }

    /// Load Zarr v3 metadata from zarr.json and discover the group's children.
    async fn load_v3_metadata(&self) -> Result<ZarrMetadata> {
        let mut metadata = ZarrMetadata::new();
        metadata.zarr_format = 3;
        self.scan_v3_directory(&mut metadata, "", &self.path)?;
        metadata.infer_dimensions();
        Ok(metadata)
    }

    fn scan_v3_directory(
        &self,
        metadata: &mut ZarrMetadata,
        path: &str,
        directory: &Path,
    ) -> Result<()> {
        let metadata_path = directory.join("zarr.json");
        let data = match fs::read(&metadata_path) {
            Ok(data) => data,
            // Directories without metadata can represent implicit groups.
            Err(err) if !path.is_empty() && err.kind() == ErrorKind::NotFound => {
                return self.scan_v3_children(metadata, path, directory);
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("Failed to read '{}'", metadata_path.display()));
            }
        };
        let node = serde_json::from_slice(&data)
            .with_context(|| format!("Failed to parse '{}'", metadata_path.display()))?;
        self.load_v3_node(metadata, path, node, Some(directory))
    }

    fn scan_v3_children(
        &self,
        metadata: &mut ZarrMetadata,
        path: &str,
        directory: &Path,
    ) -> Result<()> {
        let entries = fs::read_dir(directory)
            .with_context(|| format!("Failed to read directory '{}'", directory.display()))?;

        for entry in entries {
            let entry = entry?;
            let entry_path = entry.path();
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("__") || !entry_path.is_dir() {
                continue;
            }

            let child_path = if path.is_empty() {
                name.into_owned()
            } else {
                format!("{path}/{name}")
            };
            self.scan_v3_directory(metadata, &child_path, &entry_path)?;
        }
        Ok(())
    }

    fn load_v3_node(
        &self,
        metadata: &mut ZarrMetadata,
        path: &str,
        node: ZarrV3Node,
        directory: Option<&Path>,
    ) -> Result<()> {
        let (zarr_format, attributes, consolidated) = match node {
            ZarrV3Node::Array(array) => {
                anyhow::ensure!(
                    array.zarr_format == 3,
                    "Expected Zarr v3 array at '/{path}'"
                );
                if path.is_empty() {
                    metadata.global_attributes = array.attributes.clone().unwrap_or_default();
                }
                return self.convert_v3_array_to_variable(metadata, path, *array);
            }
            ZarrV3Node::Group {
                zarr_format,
                attributes,
                consolidated_metadata,
            } => (
                zarr_format,
                attributes.unwrap_or_default(),
                consolidated_metadata,
            ),
        };
        anyhow::ensure!(zarr_format == 3, "Expected Zarr v3 group at '/{path}'");

        if path.is_empty() {
            metadata.global_attributes = attributes.clone();
            metadata.root_group.attributes = attributes;
        } else {
            metadata.groups.insert(
                path.to_owned(),
                Group {
                    name: path.rsplit('/').next().unwrap_or(path).to_owned(),
                    path: path.to_owned(),
                    attributes,
                    children: Vec::new(),
                },
            );
        }

        if let Some(consolidated) = consolidated {
            anyhow::ensure!(
                consolidated.kind == "inline" || !consolidated.must_understand,
                "Unsupported consolidated metadata kind '{}' at '/{path}'",
                consolidated.kind
            );
            if consolidated.kind == "inline" {
                if path.is_empty() {
                    println!("Loaded consolidated metadata from zarr.json (Zarr v3)");
                }
                for (name, node) in consolidated.metadata {
                    let child_path = if path.is_empty() {
                        name
                    } else {
                        format!("{path}/{name}")
                    };
                    self.load_v3_node(metadata, &child_path, node, None)?;
                }
                return Ok(());
            }
        }

        if let Some(directory) = directory {
            if path.is_empty() {
                println!("Scanning for individual zarr.json files (Zarr v3)...");
            }
            self.scan_v3_children(metadata, path, directory)?;
        }
        Ok(())
    }

    /// Convert Zarr v3 array metadata to internal Variable structure
    fn convert_v3_array_to_variable(
        &self,
        metadata: &mut ZarrMetadata,
        path: &str,
        v3_array: crate::metadata::ZarrV3ArrayMetadata,
    ) -> Result<()> {
        let variable_name = if path.is_empty() {
            "root"
        } else {
            path.rsplit('/').next().unwrap_or(path)
        };

        // Convert v3 data_type to v2 dtype format
        let dtype = self.convert_v3_datatype_to_v2(&v3_array.data_type);

        // Extract chunks from chunk_grid
        let chunks = v3_array.chunk_grid.configuration.chunk_shape.clone();

        // Extract codec names
        let codecs: Vec<String> = v3_array.codecs.iter().map(|c| c.name.clone()).collect();

        // Determine primary compressor (skip 'bytes' codec which is just endianness)
        let compressor = codecs.iter().find(|c| *c != "bytes").cloned();

        // Prepare attributes - merge v3 attributes with dimension_names
        let mut attributes = v3_array.attributes.unwrap_or_default();

        // Add dimension_names as an attribute for easier processing
        if let Some(dim_names) = v3_array.dimension_names {
            let dim_values = dim_names
                .into_iter()
                .map(|name| name.map_or(AttributeValue::Null, AttributeValue::String))
                .collect();
            attributes.insert(
                "dimension_names".to_string(),
                AttributeValue::Array(dim_values),
            );
        }

        let variable = Variable {
            name: variable_name.to_owned(),
            path: path.to_owned(),
            dtype,
            shape: v3_array.shape,
            chunks,
            compressor,
            fill_value: Some(serde_json::from_value(v3_array.fill_value)?),
            order: "C".to_string(),
            filters: vec![],
            attributes,
            dimensions: Vec::new(),
        };

        metadata.variables.insert(path.to_string(), variable);
        Ok(())
    }

    /// Convert Zarr v3 data_type to v2 dtype format
    fn convert_v3_datatype_to_v2(&self, data_type: &str) -> String {
        match data_type {
            "float32" => "<f4".to_string(),
            "float64" => "<f8".to_string(),
            "int8" => "<i1".to_string(),
            "int16" => "<i2".to_string(),
            "int32" => "<i4".to_string(),
            "int64" => "<i8".to_string(),
            "uint8" => "<u1".to_string(),
            "uint16" => "<u2".to_string(),
            "uint32" => "<u4".to_string(),
            "uint64" => "<u8".to_string(),
            "bool" => "?".to_string(),
            other => other.to_string(), // Pass through unknown types
        }
    }
}
