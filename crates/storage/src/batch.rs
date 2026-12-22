// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Reads samples from Arrow batches with other schemas.

use std::borrow::Cow;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt32Type, UInt64Type,
};
use arrow_array::{Array, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, TimeUnit};

use crate::{Error, Result};

/// Where to find the metric name of a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetricName {
    /// A string column with the name of each row.
    Column(String),
    /// The same name for all rows, for example when every metric has its own value column.
    Constant(String),
}

/// Describes how to read samples from an Arrow batch with one sample per row, for
/// [`Appender::append_batch`](crate::Appender::append_batch).
///
/// Columns are found by name, so their order does not matter:
///
/// - Timestamps can be of any Arrow timestamp type, or `Int64` in milliseconds. Precision below a
///   millisecond is dropped. They can only be null in rows whose value is null too.
/// - Values can be `Float64`, `Float32`, or 32 and 64-bit integers.
/// - Names and labels can be `Utf8`, `LargeUtf8`, `Utf8View`, or dictionaries of those. Null and empty
///   labels are absent.
///
/// By default, every remaining column is a label with the name of the column.
///
/// # Example
///
/// A batch with one column per metric:
///
/// ```
/// use std::sync::Arc;
///
/// use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray};
/// use prometheus_schema::SchemaConfig;
/// use prometheus_storage::{BatchLayout, Limits, MemTable, MetricName};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let batch = RecordBatch::try_from_iter([
///     ("time", Arc::new(TimestampNanosecondArray::from(vec![1_000_000_000; 2])) as ArrayRef),
///     ("host", Arc::new(StringArray::from(vec!["a", "b"]))),
///     ("cpu", Arc::new(Float64Array::from(vec![0.5, 0.7]))),
///     ("memory", Arc::new(Float64Array::from(vec![Some(1e9), None]))),
/// ])?;
/// # let limits = Limits::new(1 << 20, 1 << 14, 1 << 20);
/// let table = MemTable::new(SchemaConfig::default(), limits);
/// let mut appender = table.appender();
/// for metric in ["cpu", "memory"] {
///     let layout = BatchLayout::new(MetricName::Constant(metric.into()), "time", metric)
///         .with_labels([("host", "instance")]);
///     appender.append_batch(&batch, &layout)?;
/// }
/// appender.commit();
/// assert_eq!(table.len(), 3);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchLayout {
    name: MetricName,
    timestamp: String,
    value: String,
    /// Pairs of column and label, `None` for all remaining columns.
    labels: Option<Vec<(String, String)>>,
}

impl BatchLayout {
    /// Describes a batch by the names of its `timestamp` and `value` columns.
    pub fn new(name: MetricName, timestamp: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name,
            timestamp: timestamp.into(),
            value: value.into(),
            labels: None,
        }
    }

    /// Uses only the given columns as labels, as pairs of column name and label name.
    #[must_use]
    pub fn with_labels<C: Into<String>, L: Into<String>>(
        mut self,
        labels: impl IntoIterator<Item = (C, L)>,
    ) -> Self {
        let labels = labels.into_iter().map(|(c, l)| (c.into(), l.into()));
        self.labels = Some(labels.collect());
        self
    }

    /// Finds and converts the columns of a batch, which fails if they do not match the layout.
    pub(crate) fn columns<'a>(&'a self, batch: &'a RecordBatch) -> Result<Columns<'a>> {
        let value = column(batch, &self.value)?;
        // Rows without a value have no sample. Their timestamps do not matter, and they must not
        // register a series either.
        let nulls = value.nulls().filter(|nulls| nulls.null_count() > 0);
        let timestamp = column(batch, &self.timestamp)?;
        let timestamps = timestamps_ms(&self.timestamp, timestamp, nulls)?;
        let values = float_values(&self.value, value)?;
        let name = match &self.name {
            MetricName::Column(name) => {
                Name::Column(StringColumn::new(name, name, column(batch, name)?)?)
            }
            MetricName::Constant(name) => Name::Constant(name),
        };
        Ok(Columns {
            name,
            labels: self.label_columns(batch)?,
            timestamps,
            values,
            nulls,
        })
    }

    /// Returns the label columns sorted by label, which is the order that registering needs.
    fn label_columns<'a>(&'a self, batch: &'a RecordBatch) -> Result<Vec<StringColumn<'a>>> {
        let mut columns = match &self.labels {
            Some(labels) => labels
                .iter()
                .map(|(name, label)| StringColumn::new(name, label, column(batch, name)?))
                .collect::<Result<Vec<_>>>()?,
            None => {
                let used = |name: &String| {
                    *name == self.timestamp
                        || *name == self.value
                        || matches!(&self.name, MetricName::Column(column) if column == name)
                };
                let fields = batch.schema_ref().fields().iter().zip(batch.columns());
                fields
                    .filter(|(field, _)| !used(field.name()))
                    .map(|(field, array)| StringColumn::new(field.name(), field.name(), array))
                    .collect::<Result<Vec<_>>>()?
            }
        };
        columns.sort_by_key(|column| column.label);
        Ok(columns)
    }
}

enum Name<'a> {
    Column(StringColumn<'a>),
    Constant(&'a str),
}

/// Columns of a batch, one entry per row.
pub(crate) struct Columns<'a> {
    name: Name<'a>,
    /// Sorted by label.
    labels: Vec<StringColumn<'a>>,
    timestamps: Cow<'a, [i64]>,
    values: Cow<'a, [f64]>,
    /// Rows that are null here have no sample. `None` if there are none.
    nulls: Option<&'a NullBuffer>,
}

impl<'a> Columns<'a> {
    /// Returns the number of samples.
    pub(crate) fn num_samples(&self) -> usize {
        self.values.len() - self.nulls.map_or(0, NullBuffer::null_count)
    }

    /// Finds the series of each sample. Calls `register` with the metric name and labels of each run
    /// of rows with the same series.
    pub(crate) fn resolve(
        self,
        mut register: impl FnMut(&str, &[(&str, &str)]) -> Result<u32>,
    ) -> Result<ResolvedSamples<'a>> {
        let Self {
            name,
            labels,
            mut timestamps,
            mut values,
            nulls,
        } = self;
        // Find where series change one column at a time, which is much faster than comparing rows.
        let mut changes = vec![false; values.len()];
        let name_column = match &name {
            Name::Column(column) => Some(column),
            Name::Constant(_) => None,
        };
        for column in name_column.into_iter().chain(&labels) {
            column.mark_changes(&mut changes);
        }

        let mut series = Vec::with_capacity(values.len());
        let mut pairs = Vec::with_capacity(labels.len());
        let mut current = None;
        for (row, changed) in changes.into_iter().enumerate() {
            if changed {
                current = None;
            }
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                continue;
            }
            let index = match current {
                Some(index) => index,
                None => {
                    pairs.clear();
                    pairs.extend(labels.iter().map(|c| (c.label, c.value(row))));
                    let name = match &name {
                        Name::Column(column) => column.value(row),
                        Name::Constant(name) => name,
                    };
                    register(name, &pairs)?
                }
            };
            current = Some(index);
            series.push(index);
        }
        if let Some(nulls) = nulls {
            timestamps = nulls.valid_indices().map(|row| timestamps[row]).collect();
            values = nulls.valid_indices().map(|row| values[row]).collect();
        }
        Ok(ResolvedSamples {
            series,
            timestamps,
            values,
        })
    }
}

/// Samples of a batch as columns of equal length.
pub(crate) struct ResolvedSamples<'a> {
    pub(crate) series: Vec<u32>,
    pub(crate) timestamps: Cow<'a, [i64]>,
    pub(crate) values: Cow<'a, [f64]>,
}

/// A name or label column.
struct StringColumn<'a> {
    label: &'a str,
    strings: Strings<'a>,
    /// Position in `strings` for each row of a dictionary.
    keys: Option<Vec<usize>>,
    nulls: Option<NullBuffer>,
}

enum Strings<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> StringColumn<'a> {
    /// `column` is the name of the column in the batch, for errors.
    fn new(column: &str, label: &'a str, array: &'a dyn Array) -> Result<Self> {
        let dictionary = array.as_any_dictionary_opt();
        let strings = match dictionary {
            Some(dictionary) => dictionary.values().as_ref(),
            None => array,
        };
        let strings = match strings.data_type() {
            DataType::Utf8 => Strings::Utf8(strings.as_string()),
            DataType::LargeUtf8 => Strings::LargeUtf8(strings.as_string()),
            DataType::Utf8View => Strings::Utf8View(strings.as_string_view()),
            _ => return Err(unsupported(column, array, "strings")),
        };
        // Normalizing keys panics for an empty dictionary, whose rows can only be null.
        let keys = dictionary.map(|dictionary| {
            if dictionary.values().is_empty() {
                vec![0; array.len()]
            } else {
                dictionary.normalized_keys()
            }
        });
        Ok(Self {
            label,
            strings,
            keys,
            nulls: array.logical_nulls(),
        })
    }

    /// Returns the string in `row`, empty if null.
    fn value(&self, row: usize) -> &'a str {
        if self.is_null(row) {
            return "";
        }
        let index = self.keys.as_ref().map_or(row, |keys| keys[row]);
        match self.strings {
            Strings::Utf8(strings) => strings.value(index),
            Strings::LargeUtf8(strings) => strings.value(index),
            Strings::Utf8View(strings) => strings.value(index),
        }
    }

    fn is_null(&self, row: usize) -> bool {
        self.nulls.as_ref().is_some_and(|nulls| nulls.is_null(row))
    }

    /// Sets `changes[row]` for rows whose string differs from the row before.
    ///
    /// May also set it for equal strings if a dictionary has duplicates.
    fn mark_changes(&self, changes: &mut [bool]) {
        let Some(changes) = changes.get_mut(1..) else {
            return;
        };
        if let Some(keys) = &self.keys {
            for (changed, keys) in changes.iter_mut().zip(keys.windows(2)) {
                *changed |= keys[0] != keys[1];
            }
            if self.nulls.is_some() {
                for (row, changed) in changes.iter_mut().enumerate() {
                    *changed |= self.is_null(row) != self.is_null(row + 1);
                }
            }
            return;
        }
        let mut previous = self.value(0);
        for (row, changed) in changes.iter_mut().enumerate() {
            let value = self.value(row + 1);
            // Skip the comparison if another column has changed already.
            *changed = *changed || value != previous;
            previous = value;
        }
    }
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a dyn Array> {
    match batch.column_by_name(name) {
        Some(array) => Ok(array.as_ref()),
        None => Err(Error::InvalidBatch(format!("no column `{name}`"))),
    }
}

fn unsupported(name: &str, array: &dyn Array, expected: &str) -> Error {
    let actual = array.data_type();
    Error::InvalidBatch(format!("`{name}` must contain {expected}, got {actual}"))
}

/// Converts timestamps to milliseconds. Those in rows that are null in `skipped` are not checked, and
/// their results have no meaning.
fn timestamps_ms<'a>(
    name: &str,
    array: &'a dyn Array,
    skipped: Option<&NullBuffer>,
) -> Result<Cow<'a, [i64]>> {
    let is_skipped = |row| skipped.is_some_and(|skipped| skipped.is_null(row));
    if let Some(nulls) = array.nulls()
        && nulls.null_count() > 0
        && !skipped.is_some_and(|skipped| skipped.contains(nulls))
    {
        return Err(Error::InvalidBatch(format!("`{name}` has null timestamps")));
    }
    let divide = |values: &[i64], by| values.iter().map(|ts| ts.div_euclid(by)).collect();
    Ok(match array.data_type() {
        DataType::Int64 => Cow::Borrowed(array.as_primitive::<Int64Type>().values()),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            Cow::Borrowed(array.as_primitive::<TimestampMillisecondType>().values())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let values = array.as_primitive::<TimestampMicrosecondType>().values();
            divide(values, 1_000)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let values = array.as_primitive::<TimestampNanosecondType>().values();
            divide(values, 1_000_000)
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let values = array.as_primitive::<TimestampSecondType>().values();
            let ms = values.iter().enumerate().map(|(row, ts)| {
                let ms = ts.checked_mul(1_000);
                ms.or_else(|| is_skipped(row).then_some(0))
            });
            ms.collect::<Option<_>>()
                .ok_or_else(|| Error::InvalidBatch(format!("`{name}` is out of range")))?
        }
        _ => return Err(unsupported(name, array, "timestamps")),
    })
}

fn float_values<'a>(name: &str, array: &'a dyn Array) -> Result<Cow<'a, [f64]>> {
    macro_rules! convert {
        ($type:ty, $convert:expr) => {
            array
                .as_primitive::<$type>()
                .values()
                .iter()
                .map($convert)
                .collect()
        };
    }
    Ok(match array.data_type() {
        DataType::Float64 => Cow::Borrowed(array.as_primitive::<Float64Type>().values()),
        DataType::Float32 => convert!(Float32Type, |&v| f64::from(v)),
        DataType::Int32 => convert!(Int32Type, |&v| f64::from(v)),
        DataType::UInt32 => convert!(UInt32Type, |&v| f64::from(v)),
        DataType::Int64 => convert!(Int64Type, |&v| v as f64),
        DataType::UInt64 => convert!(UInt64Type, |&v| v as f64),
        _ => return Err(unsupported(name, array, "numbers")),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, DictionaryArray, Float32Array, Float64Array, Int8Array, Int64Array,
        TimestampMicrosecondArray, TimestampSecondArray, UInt64Array,
    };
    use prometheus_schema::{STALE_NAN, is_stale_nan};

    use super::*;

    type Series = (String, Vec<(String, String)>);
    type Samples = Vec<(u32, i64, f64)>;

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(
            columns.into_iter().map(|(name, array)| (name, array, true)),
        )
        .unwrap()
    }

    /// Returns the registered series, and the samples with indexes into them.
    fn resolve(layout: &BatchLayout, batch: &RecordBatch) -> Result<(Vec<Series>, Samples)> {
        let mut registered: Vec<Series> = Vec::new();
        let samples = layout.columns(batch)?.resolve(|name, labels| {
            let labels = labels.iter().map(|(k, v)| ((*k).into(), (*v).into()));
            registered.push((name.into(), labels.collect()));
            Ok(registered.len() as u32 - 1)
        })?;
        let columns = samples.series.iter().zip(samples.timestamps.iter());
        let samples = columns.zip(samples.values.iter());
        let samples = samples.map(|((&s, &ts), &v)| (s, ts, v)).collect();
        Ok((registered, samples))
    }

    fn series(name: &str, labels: &[(&str, &str)]) -> Series {
        let labels = labels.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        (name.into(), labels.collect())
    }

    #[test]
    fn reads_names_labels_and_dictionaries() {
        // The dictionary has a null value and a null key, which both mean that the label is absent.
        let pods = DictionaryArray::new(
            Int8Array::from(vec![Some(1), Some(1), Some(0), None]),
            Arc::new(StringViewArray::from(vec![None, Some("p-1")])),
        );
        let batch = batch(vec![
            ("pod", Arc::new(pods)),
            (
                "value",
                Arc::new(Float64Array::from(vec![1.0, STALE_NAN, 3.0, 4.0])),
            ),
            (
                "job",
                Arc::new(LargeStringArray::from(vec!["a", "a", "a", "b"])),
            ),
            // Only the name tells the first two rows apart.
            (
                "metric",
                Arc::new(StringArray::from(vec!["up", "down", "up", "up"])),
            ),
            ("ts", Arc::new(Int64Array::from(vec![1, 2, 3, 4]))),
        ]);
        let layout = BatchLayout::new(MetricName::Column("metric".into()), "ts", "value");
        let (registered, samples) = resolve(&layout, &batch).unwrap();
        assert_eq!(
            registered,
            [
                series("up", &[("job", "a"), ("pod", "p-1")]),
                series("down", &[("job", "a"), ("pod", "p-1")]),
                series("up", &[("job", "a"), ("pod", "")]),
                series("up", &[("job", "b"), ("pod", "")]),
            ]
        );
        let indexes: Vec<_> = samples.iter().map(|s| (s.0, s.1)).collect();
        assert_eq!(indexes, [(0, 1), (1, 2), (2, 3), (3, 4)]);
        assert!(is_stale_nan(samples[1].2));
    }

    #[test]
    fn converts_types_and_skips_null_values_without_registering() {
        let layout = |value| BatchLayout::new(MetricName::Constant("m".into()), "ts", value);
        let batch = batch(vec![
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![1_999, -1, 5_000])),
            ),
            ("host", Arc::new(StringArray::from(vec!["a", "b", "c"]))),
            (
                "int",
                Arc::new(UInt64Array::from(vec![None, Some(7), Some(8)])),
            ),
            ("float", Arc::new(Float32Array::from(vec![0.5, 1.5, 2.5]))),
        ]);
        let (registered, samples) =
            resolve(&layout("int").with_labels([("host", "instance")]), &batch).unwrap();
        let hosts = [[("instance", "b")], [("instance", "c")]];
        assert_eq!(registered, hosts.map(|labels| series("m", &labels)));
        assert_eq!(samples, [(0, -1, 7.0), (1, 5, 8.0)]);

        let (registered, samples) =
            resolve(&layout("float").with_labels([("", ""); 0]), &batch).unwrap();
        assert_eq!(registered, [series("m", &[])]);
        assert_eq!(samples, [(0, 1, 0.5), (0, -1, 1.5), (0, 5, 2.5)]);
    }

    #[test]
    fn finds_the_series_of_rows_after_nulls() {
        let layout = BatchLayout::new(MetricName::Constant("m".into()), "ts", "value");
        // The run of `b` starts with a row that has no sample.
        let batch_with_null_value = batch(vec![
            ("ts", Arc::new(Int64Array::from(vec![1, 2, 3]))),
            ("host", Arc::new(StringArray::from(vec!["a", "b", "b"]))),
            (
                "value",
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
            ),
        ]);
        let (registered, samples) = resolve(&layout, &batch_with_null_value).unwrap();
        let hosts = [[("host", "a")], [("host", "b")]];
        assert_eq!(registered, hosts.map(|labels| series("m", &labels)));
        assert_eq!(samples, [(0, 1, 1.0), (1, 3, 3.0)]);

        // Null keys look like key 0, which has a value here.
        let resolve_dictionary = |keys: Vec<Option<i8>>, values: Vec<&str>| {
            let rows = keys.len() as i64;
            let hosts =
                DictionaryArray::new(Int8Array::from(keys), Arc::new(StringArray::from(values)));
            let batch = batch(vec![
                ("ts", Arc::new(Int64Array::from_iter_values(0..rows))),
                ("host", Arc::new(hosts)),
                ("value", Arc::new(Int64Array::from_iter_values(0..rows))),
            ]);
            resolve(&layout, &batch).unwrap()
        };
        let (registered, samples) = resolve_dictionary(vec![Some(0), None, Some(0)], vec!["a"]);
        let hosts = [[("host", "a")], [("host", "")], [("host", "a")]];
        assert_eq!(registered, hosts.map(|labels| series("m", &labels)));
        assert_eq!(samples, [(0, 0, 0.0), (1, 1, 1.0), (2, 2, 2.0)]);

        let (registered, samples) = resolve_dictionary(vec![None, None], vec![]);
        assert_eq!(registered, [series("m", &[("host", "")])]);
        assert_eq!(samples, [(0, 0, 0.0), (0, 1, 1.0)]);
    }

    #[test]
    fn ignores_timestamps_of_rows_without_a_value() {
        let layout = BatchLayout::new(MetricName::Constant("m".into()), "ts", "value");
        let resolve = |values: Vec<Option<i64>>| {
            let ts = TimestampSecondArray::from(vec![Some(1), None, Some(i64::MAX), Some(4)]);
            let batch = batch(vec![
                ("ts", Arc::new(ts)),
                ("value", Arc::new(Int64Array::from(values))),
            ]);
            resolve(&layout, &batch)
        };
        let (_, samples) = resolve(vec![Some(5), None, None, Some(6)]).unwrap();
        assert_eq!(samples, [(0, 1_000, 5.0), (0, 4_000, 6.0)]);

        let err = resolve(vec![None, Some(5), None, Some(6)]).unwrap_err();
        assert!(err.to_string().contains("null timestamps"), "{err}");
        let err = resolve(vec![Some(5), None, Some(6), None]).unwrap_err();
        assert!(err.to_string().contains("out of range"), "{err}");
    }

    #[test]
    fn rejects_batches_that_do_not_match() {
        let layout = BatchLayout::new(MetricName::Constant("m".into()), "ts", "value");
        let ok: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let text: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        let null: ArrayRef = Arc::new(Int64Array::from(vec![None]));
        let huge: ArrayRef = Arc::new(TimestampSecondArray::from(vec![i64::MAX]));
        for (columns, message) in [
            (vec![("ts", &ok)], "no column `value`"),
            (
                vec![("ts", &text), ("value", &ok)],
                "`ts` must contain timestamps",
            ),
            (
                vec![("ts", &null), ("value", &ok)],
                "`ts` has null timestamps",
            ),
            (vec![("ts", &huge), ("value", &ok)], "`ts` is out of range"),
            (
                vec![("ts", &ok), ("value", &text)],
                "`value` must contain numbers",
            ),
            (
                vec![("ts", &ok), ("value", &ok), ("n", &ok)],
                "`n` must contain strings",
            ),
        ] {
            let columns = columns.into_iter().map(|(name, a)| (name, Arc::clone(a)));
            let err = resolve(&layout, &batch(columns.collect())).unwrap_err();
            assert!(err.to_string().contains(message), "{err}");
        }

        // Errors name the column, not the label it becomes.
        let layout = layout.with_labels([("host_id", "instance")]);
        let batch = batch(vec![
            ("ts", Arc::clone(&ok)),
            ("value", Arc::clone(&ok)),
            ("host_id", ok),
        ]);
        let err = resolve(&layout, &batch).unwrap_err();
        assert!(
            err.to_string().contains("`host_id` must contain strings"),
            "{err}"
        );
    }
}
