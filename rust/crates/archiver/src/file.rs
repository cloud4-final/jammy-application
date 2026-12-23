use std::fs::File;
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, LazyLock};

use anyhow::{Result, anyhow, ensure};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use parquet::basic::{Compression, LogicalType, Repetition, Type as PhysicalType, ZstdLevel};
use parquet::data_type::{ByteArray, ByteArrayType, DataType, DoubleType, Int32Type, Int64Type};
use parquet::errors::ParquetError;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::{SerializedFileWriter, SerializedRowGroupWriter};
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::TypePtr;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

pub const COVERAGE_KEY: &str = "jammy.jetstream";
const GROUP_ROWS: usize = 4096;
const GROUP_BYTES: usize = 8 << 20;

static SCHEMA: LazyLock<TypePtr> = LazyLock::new(|| {
    let schema = parse_message_type(
        "message Row {
            REQUIRED BYTE_ARRAY event_id (STRING);
            REQUIRED BYTE_ARRAY routing_key (STRING);
            REQUIRED BYTE_ARRAY profile (STRING);
            REQUIRED INT32 schema_version (INTEGER(32,true));
            REQUIRED INT64 event_time (TIMESTAMP(MILLIS,true));
            REQUIRED INT64 received_at (TIMESTAMP(MILLIS,true));
            REQUIRED BYTE_ARRAY ingest_id (STRING);
            REQUIRED DOUBLE primary_value;
            REQUIRED BYTE_ARRAY payload;
        }",
    );
    Arc::new(schema.expect("valid archive schema"))
});

#[derive(Debug, thiserror::Error)]
#[error("parquet encode failed: {0}")]
pub struct EncodeError(pub String);

#[derive(Debug, thiserror::Error)]
#[error("invalid staged Parquet file: {0}")]
pub struct InvalidParquet(pub String);

#[derive(Clone, Debug, Default)]
pub struct Row {
    pub event_id: Bytes,
    pub routing_key: Bytes,
    pub profile: Bytes,
    pub schema_version: i32,
    pub event_time: i64,
    pub received_at: i64,
    pub ingest_id: Bytes,
    pub primary_value: f64,
    pub payload: Bytes,
}

impl Row {
    fn size(&self) -> usize {
        self.event_id.len()
            + self.routing_key.len()
            + self.profile.len()
            + self.ingest_id.len()
            + self.payload.len()
            + 28
    }
}

#[derive(Debug)]
pub struct Staged {
    pub file: NamedTempFile,
    pub rows: i64,
    pub size: u64,
    pub raw_bytes: u64,
    pub sha256: String,
    pub min_time: DateTime<Utc>,
    pub max_time: DateTime<Utc>,
    pub schema_version: i32,
}

struct Sink<W> {
    inner: W,
    hash: Sha256,
    size: u64,
    failed: Option<io::Error>,
}

impl<W: Write> Write for Sink<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self.inner.write(data) {
            Ok(written) => {
                self.hash.update(&data[..written]);
                self.size += written as u64;
                Ok(written)
            }
            Err(error) => {
                let copy = match error.raw_os_error() {
                    Some(code) => io::Error::from_raw_os_error(code),
                    None => error.kind().into(),
                };
                self.failed.get_or_insert(copy);
                Err(error)
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn properties(level: i32) -> Result<WriterProperties> {
    Ok(WriterProperties::builder()
        .set_created_by("jammy archiver".to_owned())
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(level)?))
        .set_column_dictionary_enabled("event_id".into(), false)
        .set_column_dictionary_enabled("payload".into(), false)
        .set_column_statistics_enabled("payload".into(), EnabledStatistics::None)
        .build())
}

fn column<T: DataType, W: Write + Send>(
    group: &mut SerializedRowGroupWriter<'_, W>,
    values: &[T::T],
) -> Result<(), ParquetError> {
    let mut column = group
        .next_column()?
        .ok_or_else(|| ParquetError::General("missing archive column".to_owned()))?;
    column.typed::<T>().write_batch(values, None, None)?;
    column.close()
}

fn write_group<W: Write + Send>(
    writer: &mut SerializedFileWriter<W>,
    rows: &[Row],
) -> Result<(), ParquetError> {
    let bytes = |pick: fn(&Row) -> &Bytes| -> Vec<ByteArray> {
        rows.iter()
            .map(|row| ByteArray::from(pick(row).clone()))
            .collect()
    };
    let millis = |pick: fn(&Row) -> i64| -> Vec<i64> { rows.iter().map(pick).collect() };
    let versions: Vec<_> = rows.iter().map(|row| row.schema_version).collect();
    let values: Vec<_> = rows.iter().map(|row| row.primary_value).collect();
    let mut group = writer.next_row_group()?;
    column::<ByteArrayType, _>(&mut group, &bytes(|row| &row.event_id))?;
    column::<ByteArrayType, _>(&mut group, &bytes(|row| &row.routing_key))?;
    column::<ByteArrayType, _>(&mut group, &bytes(|row| &row.profile))?;
    column::<Int32Type, _>(&mut group, &versions)?;
    column::<Int64Type, _>(&mut group, &millis(|row| row.event_time))?;
    column::<Int64Type, _>(&mut group, &millis(|row| row.received_at))?;
    column::<ByteArrayType, _>(&mut group, &bytes(|row| &row.ingest_id))?;
    column::<DoubleType, _>(&mut group, &values)?;
    column::<ByteArrayType, _>(&mut group, &bytes(|row| &row.payload))?;
    group.close()?;
    Ok(())
}

fn marked<W: Write + Send, T>(
    writer: &mut SerializedFileWriter<Sink<W>>,
    result: Result<T, ParquetError>,
) -> Result<T> {
    result.map_err(|error| match writer.inner_mut().failed.take() {
        Some(io) => io.into(),
        None => EncodeError(error.to_string()).into(),
    })
}

fn time(millis: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_millis(millis)
        .ok_or_else(|| EncodeError("event time out of range".to_owned()).into())
}

pub fn stage(
    dir: &Path,
    rows: impl Iterator<Item = Result<Row>>,
    level: i32,
    coverage: Option<String>,
) -> Result<Staged> {
    let file = tempfile::Builder::new()
        .prefix("jammy-")
        .suffix(".parquet")
        .tempfile_in(dir)?;
    let sink = Sink {
        inner: file.as_file(),
        hash: Sha256::new(),
        size: 0,
        failed: None,
    };
    let mut writer = SerializedFileWriter::new(sink, SCHEMA.clone(), Arc::new(properties(level)?))?;
    if let Some(value) = coverage {
        writer.append_key_value_metadata(KeyValue::new(COVERAGE_KEY.to_owned(), value));
    }
    let mut group: Vec<Row> = Vec::new();
    let (mut group_bytes, mut count, mut raw_bytes) = (0, 0i64, 0u64);
    let (mut oldest, mut newest, mut version) = (i64::MAX, i64::MIN, None);
    for row in rows {
        let row = row?;
        let size = row.size();
        if group.len() == GROUP_ROWS || (!group.is_empty() && group_bytes + size > GROUP_BYTES) {
            let written = write_group(&mut writer, &group);
            marked(&mut writer, written)?;
            group.clear();
            group_bytes = 0;
        }
        if *version.get_or_insert(row.schema_version) != row.schema_version {
            return Err(EncodeError("mixed Parquet schema versions".to_owned()).into());
        }
        oldest = oldest.min(row.event_time);
        newest = newest.max(row.event_time);
        count += 1;
        raw_bytes += size as u64;
        group_bytes += size;
        group.push(row);
    }
    if !group.is_empty() {
        let written = write_group(&mut writer, &group);
        marked(&mut writer, written)?;
    }
    drop(group);
    let finished = writer.finish();
    marked(&mut writer, finished)?;
    let sink = writer.inner_mut();
    let (size, sha256) = (sink.size, hex::encode(sink.hash.finalize_reset()));
    drop(writer);
    let empty = count == 0;
    let staged = Staged {
        rows: count,
        size,
        raw_bytes,
        sha256,
        min_time: time(if empty { 0 } else { oldest })?,
        max_time: time(if empty { 0 } else { newest })?,
        schema_version: version.unwrap_or_default(),
        file,
    };
    validate(staged.file.path(), staged.rows)?;
    Ok(staged)
}

pub fn validate(path: &Path, rows: i64) -> Result<()> {
    let file = File::open(path)?;
    check(file, rows).map_err(|error| InvalidParquet(format!("{error:#}")).into())
}

fn shape(field: &TypePtr) -> (&str, PhysicalType, Repetition, Option<&LogicalType>) {
    let info = field.get_basic_info();
    (
        info.name(),
        field.get_physical_type(),
        info.repetition(),
        info.logical_type_ref(),
    )
}

fn check(file: File, rows: i64) -> Result<()> {
    let reader = SerializedFileReader::new(file)?;
    let metadata = reader.metadata();
    let found = metadata.file_metadata().num_rows();
    ensure!(
        found == rows,
        "parquet row count differs: got {found}, expected {rows}"
    );
    let columns = metadata.file_metadata().schema().get_fields();
    ensure!(
        columns
            .iter()
            .map(shape)
            .eq(SCHEMA.get_fields().iter().map(shape)),
        "parquet schema differs from the archive contract"
    );
    for group in metadata.row_groups() {
        for column in group.columns() {
            ensure!(
                matches!(column.compression(), Compression::ZSTD(_)),
                "parquet column codec differs: got {}, expected ZSTD",
                column.compression()
            );
        }
    }
    Ok(())
}

pub struct Footer {
    pub coverage: Option<String>,
    pub rows: i64,
    pub schema_version: i32,
    pub min_time: DateTime<Utc>,
    pub max_time: DateTime<Utc>,
}

pub fn footer(path: &Path) -> Result<Footer> {
    let reader = SerializedFileReader::new(File::open(path)?)?;
    let metadata = reader.metadata();
    let coverage = metadata
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .find(|entry| entry.key == COVERAGE_KEY)
        .and_then(|entry| entry.value.clone());
    let mut footer = Footer {
        coverage,
        rows: metadata.file_metadata().num_rows(),
        schema_version: 0,
        min_time: DateTime::UNIX_EPOCH,
        max_time: DateTime::UNIX_EPOCH,
    };
    if footer.coverage.is_none() {
        return Ok(footer);
    }
    let (mut oldest, mut newest) = (i64::MAX, i64::MIN);
    for group in metadata.row_groups() {
        ensure!(group.columns().len() > 4, "invalid archive footer schema");
        let bounds = |column: usize| {
            group
                .column(column)
                .statistics()
                .and_then(|stats| Some((stats.min_bytes_opt()?, stats.max_bytes_opt()?)))
        };
        let missing = || anyhow!("archive footer is missing column statistics");
        let (version, _) = bounds(3).ok_or_else(missing)?;
        let (first, last) = bounds(4).ok_or_else(missing)?;
        footer.schema_version = i32::from_le_bytes(version.try_into()?);
        oldest = oldest.min(i64::from_le_bytes(first.try_into()?));
        newest = newest.max(i64::from_le_bytes(last.try_into()?));
    }
    if oldest <= newest {
        (footer.min_time, footer.max_time) = (time(oldest)?, time(newest)?);
    }
    Ok(footer)
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use crate::classify::caused_by;

    fn staged(rows: Vec<Row>) -> Result<(tempfile::TempDir, Staged)> {
        let dir = tempfile::tempdir()?;
        let staged = stage(dir.path(), rows.into_iter().map(Ok), 1, None)?;
        Ok((dir, staged))
    }

    fn row(event_time: i64, payload: usize) -> Row {
        Row {
            schema_version: 1,
            event_time,
            payload: vec![1; payload].into(),
            ..Row::default()
        }
    }

    #[test]
    fn summary_and_row_groups() {
        let mut rows = vec![row(200, 1 << 20); 10];
        rows[3].event_time = 100;
        let (_dir, staged) = staged(rows).unwrap();
        let data = std::fs::read(staged.file.path()).unwrap();
        assert_eq!(staged.sha256, crate::manifest::digest(&data));
        assert_eq!(staged.size, data.len() as u64);
        assert_eq!(staged.raw_bytes, 10 * ((1 << 20) + 28));
        assert_eq!(
            (
                staged.min_time.timestamp_millis(),
                staged.max_time.timestamp_millis()
            ),
            (100, 200)
        );
        let reader = SerializedFileReader::new(staged.file.reopen().unwrap()).unwrap();
        assert_eq!(reader.metadata().num_row_groups(), 2);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 10);
    }

    #[test]
    fn schema_matches_the_contract() {
        #[derive(Deserialize)]
        struct Column {
            name: String,
            r#type: String,
        }
        #[derive(Deserialize)]
        struct Contract {
            compression: String,
            columns: Vec<Column>,
        }
        let contract: Contract = serde_json::from_str(include_str!(
            "../../../../contracts/testdata/parquet_schema.json"
        ))
        .unwrap();
        assert_eq!(contract.compression, "zstd");
        let fields = SCHEMA.get_fields();
        assert_eq!(fields.len(), contract.columns.len());
        for (field, column) in fields.iter().zip(&contract.columns) {
            let kind = match field.get_basic_info().logical_type_ref() {
                None if field.name() == "payload" => "binary".to_owned(),
                None => "double".to_owned(),
                Some(logical) => match format!("{logical:?}") {
                    name if name.starts_with("String") => "string".to_owned(),
                    name if name.starts_with("Integer") => "int32".to_owned(),
                    name if name.starts_with("Timestamp") => "timestamp[ms, tz=UTC]".to_owned(),
                    name => name,
                },
            };
            assert_eq!(
                (field.name(), kind),
                (column.name.as_str(), column.r#type.clone())
            );
        }
    }

    #[test]
    fn separates_encode_and_disk_failures() {
        let mut mixed = vec![row(1, 0), row(2, 0)];
        mixed[1].schema_version = 2;
        assert!(caused_by::<EncodeError>(&staged(mixed).unwrap_err()));
        let rows = std::iter::once(Ok(row(1, 0)));
        let missing = stage(Path::new("/nonexistent"), rows, 1, None).unwrap_err();
        assert!(!caused_by::<EncodeError>(&missing));
        let (_dir, staged) = staged(vec![row(1, 0)]).unwrap();
        let wrong = validate(staged.file.path(), 2).unwrap_err();
        assert!(caused_by::<InvalidParquet>(&wrong));
        let gone = validate(Path::new("/nonexistent"), 1).unwrap_err();
        assert!(!caused_by::<InvalidParquet>(&gone));
    }

    #[test]
    fn reads_a_footer_written_by_the_go_archiver() {
        let path = Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/go.parquet"));
        validate(path, 2).unwrap();
        let footer = footer(path).unwrap();
        assert_eq!(
            footer.coverage.unwrap(),
            r#"{"stream":"raw-a1","sequence_ranges":[[4,5],[7,7]]}"#
        );
        assert_eq!((footer.rows, footer.schema_version), (2, 3));
        assert_eq!(footer.min_time.timestamp_millis(), 1_795_435_200_001);
        assert_eq!(footer.max_time.timestamp_millis(), 1_795_435_200_123);
    }
}
