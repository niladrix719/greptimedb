// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Statistics of parquet SSTs.

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use api::v1::SemanticType;
use common_telemetry::{error, warn};
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::{Column, ScalarValue};
use datatypes::arrow::array::{ArrayRef, AsArray, BooleanArray, UInt64Array};
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Float32Type, Float64Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::DataType;
use itertools::Itertools;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{KeyValue, ParquetMetaData, RowGroupMetaData};
use parquet::file::statistics::{Statistics, ValueStatistics};
use serde::{Deserialize, Serialize};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::ColumnId;

use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::format::StatValues;

/// Key of the [NanRowGroups] JSON in the SST key-value metadata.
pub(crate) const NAN_ROW_GROUPS_KEY: &str = "greptime:nan_row_groups";

/// Row groups whose float columns hold a NaN.
///
/// Parquet writers leave NaN out of float min/max statistics, but DataFusion
/// orders NaN above (and -NaN below) every other float. Pruning a row group
/// that holds a NaN on those statistics drops rows for predicates such as
/// `v > 2`, `v = 'NaN'` or `v != 1.0`. The SST writer records where the NaNs
/// are so that [hide_nan_float_stats] only gives up the statistics of the
/// affected column chunks.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NanRowGroups {
    /// Row count of every row group but the last. Row groups are located by
    /// row offset, so [hide_nan_float_stats] ignores the entry if the file has
    /// another layout.
    row_group_size: usize,
    /// Root column index in the SST schema to the row groups holding a NaN.
    columns: BTreeMap<usize, BTreeSet<usize>>,
    /// Rows seen so far by the writer. Not stored.
    #[serde(skip)]
    num_rows: usize,
}

impl NanRowGroups {
    pub(crate) fn new(row_group_size: usize) -> Self {
        Self {
            row_group_size: row_group_size.max(1),
            columns: BTreeMap::new(),
            num_rows: 0,
        }
    }

    /// Records the NaNs of the next `batch` written to the file.
    pub(crate) fn update(&mut self, batch: &RecordBatch) {
        let start = self.num_rows;
        self.num_rows += batch.num_rows();
        // A stored entry may say 0. Only `new()` feeds this method, but never divide by it.
        let row_group_size = self.row_group_size.max(1);
        for (index, column) in batch.columns().iter().enumerate() {
            let mark = |row: usize| {
                self.columns
                    .entry(index)
                    .or_default()
                    .insert((start + row) / row_group_size);
            };
            // Values under null slots may be reported too. That only costs pruning.
            match column.data_type() {
                ArrowDataType::Float32 => column
                    .as_primitive::<Float32Type>()
                    .values()
                    .iter()
                    .positions(|v| v.is_nan())
                    .for_each(mark),
                ArrowDataType::Float64 => column
                    .as_primitive::<Float64Type>()
                    .values()
                    .iter()
                    .positions(|v| v.is_nan())
                    .for_each(mark),
                // Not produced by the SST schema today: flag every row group
                // the batch touches rather than decode it.
                ArrowDataType::Dictionary(_, value_type) if value_type.is_floating() => {
                    (0..batch.num_rows()).for_each(mark)
                }
                _ => {}
            }
        }
    }

    /// Returns the key-value metadata to store in the SST.
    ///
    /// A file without the entry is read like one that predates it.
    pub(crate) fn to_key_value(&self) -> Option<KeyValue> {
        match serde_json::to_string(self) {
            Ok(json) => Some(KeyValue::new(NAN_ROW_GROUPS_KEY.to_string(), json)),
            Err(e) => {
                error!(e; "Failed to serialize NaN row groups, the SST gets no float min/max pruning");
                None
            }
        }
    }

    /// Reads the entry an SST writer stored in `metadata`, if any.
    pub(crate) fn from_parquet_metadata(metadata: &ParquetMetaData) -> Option<Self> {
        let json = metadata
            .file_metadata()
            .key_value_metadata()?
            .iter()
            .find(|kv| kv.key == NAN_ROW_GROUPS_KEY)?
            .value
            .as_ref()?;
        serde_json::from_str(json)
            .inspect_err(|e| {
                warn!(e; "Failed to parse NaN row groups {json:?}, hiding all float min/max statistics");
            })
            .ok()
    }

    /// Returns whether `metadata` has the row group layout the NaNs were located on.
    fn matches_layout(&self, metadata: &ParquetMetaData) -> bool {
        let Some((last, full)) = metadata.row_groups().split_last() else {
            return true;
        };
        i64::try_from(self.row_group_size).is_ok_and(|size| {
            size > 0 && full.iter().all(|rg| rg.num_rows() == size) && last.num_rows() <= size
        })
    }

    fn contains(&self, column: usize, row_group: usize) -> bool {
        self.columns
            .get(&column)
            .is_some_and(|row_groups| row_groups.contains(&row_group))
    }
}

/// Removes the min/max statistics of float column chunks that may hold a NaN,
/// so that every pruning path keeps their row groups. Null counts are kept.
///
/// A chunk may hold a NaN if `nan_row_groups` lists it. Without usable
/// `nan_row_groups` every chunk may: the file predates [NanRowGroups], or its
/// row groups are not laid out the way the entry says.
pub(crate) fn hide_nan_float_stats(
    metadata: ParquetMetaData,
    nan_row_groups: Option<&NanRowGroups>,
) -> parquet::errors::Result<ParquetMetaData> {
    // Checked here, where the writers of memtable parts and the SST loader meet.
    let nan_row_groups = nan_row_groups.filter(|nan| {
        let matches = nan.matches_layout(&metadata);
        if !matches {
            warn!(
                "NaN row groups located on row groups of {} rows do not match the file layout, hiding all float min/max statistics",
                nan.row_group_size
            );
        }
        matches
    });
    if nan_row_groups.is_some_and(|nan| nan.columns.is_empty()) {
        return Ok(metadata);
    }
    let schema = metadata.file_metadata().schema_descr_ptr();
    let may_hold_nan = |row_group: usize, leaf: usize| match nan_row_groups {
        Some(nan) => nan.contains(schema.get_column_root_idx(leaf), row_group),
        None => true,
    };

    let mut builder = metadata.into_builder();
    let row_groups = builder
        .take_row_groups()
        .into_iter()
        .enumerate()
        .map(|(row_group, meta)| {
            let hidden: Vec<bool> = (0..meta.num_columns())
                .map(|leaf| {
                    may_hold_nan(row_group, leaf)
                        && meta.column(leaf).statistics().is_some_and(|stats| {
                            matches!(stats, Statistics::Float(_) | Statistics::Double(_))
                                && (stats.min_bytes_opt().is_some()
                                    || stats.max_bytes_opt().is_some())
                        })
                })
                .collect();
            if !hidden.contains(&true) {
                return Ok(meta);
            }
            let mut rg_builder = meta.into_builder();
            let columns = rg_builder
                .take_columns()
                .into_iter()
                .zip(hidden)
                .map(|(column, hide)| {
                    if !hide {
                        return Ok(column);
                    }
                    let null_count = column.statistics().and_then(|s| s.null_count_opt());
                    let stats = match column.column_type() {
                        PhysicalType::FLOAT => Statistics::Float(ValueStatistics::new(
                            None, None, None, null_count, false,
                        )),
                        _ => Statistics::Double(ValueStatistics::new(
                            None, None, None, null_count, false,
                        )),
                    };
                    column.into_builder().set_statistics(stats).build()
                })
                .collect::<parquet::errors::Result<Vec<_>>>()?;
            rg_builder.set_column_metadata(columns).build()
        })
        .collect::<parquet::errors::Result<Vec<_>>>()?;
    Ok(builder.set_row_groups(row_groups).build())
}

/// Statistics for pruning row groups.
pub(crate) struct RowGroupPruningStats<'a, T> {
    /// Metadata of SST row groups.
    row_groups: &'a [T],
    /// Helper to read the SST.
    read_format: &'a FlatReadFormat,
    /// The metadata of the region.
    /// It contains the schema a query expects to read. If it is not None, we use it instead
    /// of the metadata in the SST to get the column id of a column as the SST may have
    /// different columns.
    expected_metadata: Option<RegionMetadataRef>,
    /// If true, skip columns with Field semantic type during pruning.
    skip_fields: bool,
}

impl<'a, T> RowGroupPruningStats<'a, T> {
    /// Creates a new statistics to prune specific `row_groups`.
    pub(crate) fn new(
        row_groups: &'a [T],
        read_format: &'a FlatReadFormat,
        expected_metadata: Option<RegionMetadataRef>,
        skip_fields: bool,
    ) -> Self {
        Self {
            row_groups,
            read_format,
            expected_metadata,
            skip_fields,
        }
    }

    /// Returns the column id of specific column name if we need to read it.
    /// Prefers the column id in the expected metadata if it exists.
    /// Returns None if skip_fields is true and the column is a Field.
    fn column_id_to_prune(&self, name: &str) -> Option<ColumnId> {
        let metadata = self
            .expected_metadata
            .as_ref()
            .unwrap_or_else(|| self.read_format.metadata());
        let col = metadata.column_by_name(name)?;

        // Skip field columns when skip_fields is enabled
        if self.skip_fields && col.semantic_type == SemanticType::Field {
            return None;
        }

        Some(col.column_id)
    }

    /// Casts stats values to the expected data type when the SST stores the
    /// column with a different type (e.g. after `MODIFY COLUMN` changed the
    /// column type, including widening the time index unit). The pruning
    /// predicate is built against the expected schema, so raw file-typed
    /// stats would prune wrongly.
    ///
    /// Timestamp stats are raw integers: first reinterpret them in the file's
    /// type, then convert to the expected type. A single-step cast would
    /// reinterpret (not rescale) the value. Returns `None` on cast failure so
    /// the row group is kept (conservative).
    fn cast_stats_to_expected(&self, column_id: ColumnId, values: ArrayRef) -> Option<ArrayRef> {
        // Without expected metadata the file metadata is the expected one,
        // so there is nothing to cast toward.
        let Some(expected_metadata) = self.expected_metadata.as_ref() else {
            return Some(values);
        };
        let expected_col = expected_metadata.column_by_id(column_id)?;
        let file_col = self.read_format.metadata().column_by_id(column_id)?;
        if expected_col.column_schema.data_type == file_col.column_schema.data_type {
            return Some(values);
        }
        let file_arrow_type = file_col.column_schema.data_type.as_arrow_type();
        let expected_arrow_type = expected_col.column_schema.data_type.as_arrow_type();
        let values = if values.data_type() == &file_arrow_type {
            values
        } else {
            datatypes::arrow::compute::cast(&values, &file_arrow_type).ok()?
        };
        datatypes::arrow::compute::cast(&values, &expected_arrow_type).ok()
    }

    /// Returns the default value of all row groups for `column` according to the metadata.
    fn compat_default_value(&self, column: &str) -> Option<ArrayRef> {
        let metadata = self.expected_metadata.as_ref()?;
        let col_metadata = metadata.column_by_name(column)?;
        col_metadata
            .column_schema
            .create_default_vector(self.row_groups.len())
            .unwrap_or(None)
            .map(|vector| vector.to_arrow_array())
    }
}

impl<T: Borrow<RowGroupMetaData>> RowGroupPruningStats<'_, T> {
    /// Returns the null count of all row groups for `column` according to the metadata.
    fn compat_null_count(&self, column: &str) -> Option<ArrayRef> {
        let metadata = self.expected_metadata.as_ref()?;
        let col_metadata = metadata.column_by_name(column)?;
        let value = col_metadata
            .column_schema
            .create_default()
            .unwrap_or(None)?;
        let values = self.row_groups.iter().map(|meta| {
            if value.is_null() {
                u64::try_from(meta.borrow().num_rows()).ok()
            } else {
                Some(0)
            }
        });
        Some(Arc::new(UInt64Array::from_iter(values)))
    }
}

impl<T: Borrow<RowGroupMetaData>> PruningStatistics for RowGroupPruningStats<'_, T> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.min_values(self.row_groups, column_id) {
            StatValues::Values(values) => self.cast_stats_to_expected(column_id, values),
            StatValues::NoColumn => self.compat_default_value(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.max_values(self.row_groups, column_id) {
            StatValues::Values(values) => self.cast_stats_to_expected(column_id, values),
            StatValues::NoColumn => self.compat_default_value(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn num_containers(&self) -> usize {
        self.row_groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.null_counts(self.row_groups, column_id) {
            StatValues::Values(values) => Some(values),
            StatValues::NoColumn => self.compat_null_count(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        // TODO(LFC): Impl it.
        None
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        // TODO(LFC): Impl it.
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion_common::Column;
    use datatypes::arrow::array::{Array, Int64Array, TimestampMicrosecondArray};
    use datatypes::arrow::datatypes::TimeUnit;
    use datatypes::prelude::ConcreteDataType;
    use parquet::basic::Type as PhysicalType;
    use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
    use parquet::file::statistics::Statistics;
    use parquet::schema::types::{SchemaDescriptor, Type};
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::RegionMetadataRef;

    use super::*;
    use crate::read::read_columns::ReadColumns;
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;

    /// Builds one row group whose `ts` column (the time index of the
    /// `sst_region_metadata_with_encoding` fixture) carries raw Int64
    /// statistics `ts_min..=ts_max`, like a real parquet file does.
    fn row_group_with_ts_stats(
        read_format: &FlatReadFormat,
        ts_min: i64,
        ts_max: i64,
    ) -> RowGroupMetaData {
        let ts_idx = read_format.arrow_schema().index_of("ts").unwrap();
        let fields: Vec<Arc<Type>> = read_format
            .arrow_schema()
            .fields()
            .iter()
            .map(|field| {
                Arc::new(
                    Type::primitive_type_builder(field.name(), PhysicalType::INT64)
                        .build()
                        .unwrap(),
                )
            })
            .collect();
        let schema_descr = Arc::new(SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap(),
        )));
        let chunks: Vec<_> = (0..schema_descr.num_columns())
            .map(|i| {
                let mut builder = ColumnChunkMetaData::builder(schema_descr.column(i));
                if i == ts_idx {
                    builder = builder.set_statistics(Statistics::int64(
                        Some(ts_min),
                        Some(ts_max),
                        None,
                        Some(0),
                        true,
                    ));
                }
                builder.build().unwrap()
            })
            .collect();
        RowGroupMetaData::builder(schema_descr)
            .set_num_rows(10)
            .set_total_byte_size(0)
            .set_column_metadata(chunks)
            .build()
            .unwrap()
    }

    /// The same region metadata but with the time index unit widened to
    /// microsecond, as the region looks after a widening alter.
    fn expected_metadata_us(file_metadata: &RegionMetadataRef) -> RegionMetadataRef {
        let mut expected = (**file_metadata).clone();
        for column in expected.column_metadatas.iter_mut() {
            if column.column_schema.name == "ts" {
                column.column_schema.data_type = ConcreteDataType::timestamp_microsecond_datatype();
            }
        }
        Arc::new(expected)
    }

    fn read_format_for(file_metadata: &RegionMetadataRef) -> FlatReadFormat {
        FlatReadFormat::new(
            file_metadata.clone(),
            ReadColumns::new([0, 1, 2, 3]),
            None,
            "test",
            false,
        )
        .unwrap()
    }

    /// Timestamp stats are raw Int64 in the file's unit: when the expected
    /// type differs, they must be *rescaled* (1000ms -> 1_000_000us), not
    /// reinterpreted (1000us).
    #[test]
    fn test_row_group_stats_cast_to_expected_unit() {
        let file_metadata: RegionMetadataRef =
            Arc::new(sst_region_metadata_with_encoding(PrimaryKeyEncoding::Dense));
        let read_format = read_format_for(&file_metadata);
        let row_group = row_group_with_ts_stats(&read_format, 1_000, 9_000);
        let column = Column::new_unqualified("ts");

        // No expected metadata: raw file stats pass through as Int64.
        let groups = [&row_group];
        let stats = RowGroupPruningStats::new(&groups, &read_format, None, false);
        let min = stats.min_values(&column).unwrap();
        let min = min.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(1_000, min.value(0));

        // Same type: passthrough, no cast needed.
        let groups = [&row_group];
        let stats =
            RowGroupPruningStats::new(&groups, &read_format, Some(file_metadata.clone()), false);
        let min = stats.min_values(&column).unwrap();
        let min = min.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(1_000, min.value(0));

        // Widened expected unit: rescaled, not reinterpreted.
        let expected = expected_metadata_us(&file_metadata);
        let groups = [&row_group];
        let stats = RowGroupPruningStats::new(&groups, &read_format, Some(expected), false);
        let min = stats.min_values(&column).unwrap();
        assert_eq!(
            datatypes::arrow::datatypes::DataType::Timestamp(TimeUnit::Microsecond, None),
            min.data_type().clone()
        );
        let min = min
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(1_000_000, min.value(0));
        let max = stats.max_values(&column).unwrap();
        let max = max
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(9_000_000, max.value(0));
    }

    /// Writes `values` in row groups of two rows and returns the metadata
    /// with the [NanRowGroups] entry, like the SST writer does.
    fn write_float_file(values: Vec<f64>, row_group_size: usize) -> ParquetMetaData {
        use datatypes::arrow::array::Float64Array;
        use datatypes::arrow::datatypes::{Field, Schema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Float64,
            true,
        )]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Float64Array::from(values))])
                .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_size))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props)).unwrap();
        let mut nan_row_groups = NanRowGroups::new(row_group_size);
        writer.write(&batch).unwrap();
        nan_row_groups.update(&batch);
        writer.append_key_value_metadata(nan_row_groups.to_key_value().unwrap());
        writer.finish().unwrap()
    }

    fn max_values(metadata: &ParquetMetaData) -> Vec<Option<f64>> {
        use datatypes::arrow::array::Float64Array;

        use crate::sst::parquet::format::column_values_by_type;

        let values =
            column_values_by_type(metadata.row_groups(), &ArrowDataType::Float64, 0, false)
                .unwrap();
        let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
        values.iter().collect()
    }

    #[test]
    fn test_hide_nan_float_stats() {
        // Row groups: [1, 2], [NaN, 3], [4]
        let metadata = write_float_file(vec![1.0, 2.0, f64::NAN, 3.0, 4.0], 2);
        assert_eq!(vec![Some(2.0), Some(3.0), Some(4.0)], max_values(&metadata));

        // Only the row group holding the NaN loses its statistics.
        let nan_row_groups = NanRowGroups::from_parquet_metadata(&metadata).unwrap();
        let hidden = hide_nan_float_stats(metadata.clone(), Some(&nan_row_groups)).unwrap();
        assert_eq!(vec![Some(2.0), None, Some(4.0)], max_values(&hidden));
        let stats = hidden.row_group(1).column(0).statistics().unwrap();
        assert_eq!(Some(0), stats.null_count_opt());

        // Files without the entry may hold a NaN anywhere.
        let hidden = hide_nan_float_stats(metadata, None).unwrap();
        assert_eq!(vec![None, None, None], max_values(&hidden));

        // A file without NaN keeps all statistics.
        let metadata = write_float_file(vec![1.0, 2.0, 3.0], 2);
        let nan_row_groups = NanRowGroups::from_parquet_metadata(&metadata).unwrap();
        let hidden = hide_nan_float_stats(metadata, Some(&nan_row_groups)).unwrap();
        assert_eq!(vec![Some(2.0), Some(3.0)], max_values(&hidden));
    }

    /// Replaces the [NanRowGroups] entry of `metadata` with `value`.
    fn with_nan_entry(metadata: &ParquetMetaData, value: String) -> ParquetMetaData {
        let file_metadata = metadata.file_metadata();
        let file_metadata = parquet::file::metadata::FileMetaData::new(
            file_metadata.version(),
            file_metadata.num_rows(),
            None,
            Some(vec![KeyValue::new(NAN_ROW_GROUPS_KEY.to_string(), value)]),
            file_metadata.schema_descr_ptr(),
            None,
        );
        parquet::file::metadata::ParquetMetaDataBuilder::new(file_metadata)
            .set_row_groups(metadata.row_groups().to_vec())
            .build()
    }

    #[test]
    fn test_nan_row_groups_ignored_on_other_layout() {
        // Row groups of 2 rows: [1, 2], [NaN, 3], [4]. Located on row groups
        // of 3 rows, the NaN would be in row group 0.
        let metadata = write_float_file(vec![1.0, 2.0, f64::NAN, 3.0, 4.0], 2);
        let mut other = NanRowGroups::new(3);
        other.columns.entry(0).or_default().insert(0);
        // A stored size of 0 must neither match nor panic.
        let zero = r#"{"row_group_size":0,"columns":{"0":[0]}}"#.to_string();
        for value in [other.to_key_value().unwrap().value.unwrap(), zero] {
            let metadata = with_nan_entry(&metadata, value);
            let nan_row_groups = NanRowGroups::from_parquet_metadata(&metadata).unwrap();
            let hidden = hide_nan_float_stats(metadata, Some(&nan_row_groups)).unwrap();
            assert_eq!(vec![None, None, None], max_values(&hidden));
        }
    }

    #[test]
    fn test_nan_row_groups_malformed_entry() {
        let metadata = write_float_file(vec![1.0, 2.0, f64::NAN, 3.0, 4.0], 2);
        for value in ["", "{}", r#"{"row_group_size":"2"}"#] {
            let metadata = with_nan_entry(&metadata, value.to_string());
            assert_eq!(None, NanRowGroups::from_parquet_metadata(&metadata));
        }
    }
}
