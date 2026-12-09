package pq

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/parquet-go/parquet-go"
	parquetzstd "github.com/parquet-go/parquet-go/compress/zstd"
)

const Stamp = "2006-01-02T15:04:05.000Z"

// ErrEncodeParquet marks a Parquet encode or schema failure. The same rows
// fail the same way on every retry. File IO errors (create, write, seek,
// close) are never wrapped with it.
var ErrEncodeParquet = errors.New("parquet encode failed")

// ioErrorWriter records the first error of the underlying file writer, so a
// Parquet writer error can be told apart from a file IO error.
type ioErrorWriter struct {
	w   io.Writer
	err error
}

func (e *ioErrorWriter) Write(p []byte) (int, error) {
	n, err := e.w.Write(p)
	if err != nil && e.err == nil {
		e.err = err
	}
	return n, err
}

// markEncode wraps a Parquet writer error with ErrEncodeParquet unless the
// file writer failed first (ioErr), in which case it is an IO error.
func markEncode(ioErr, err error) error {
	if err == nil || ioErr != nil {
		return err
	}
	return fmt.Errorf("%w: %w", ErrEncodeParquet, err)
}

const (
	rowGroupRows  = 4096
	rowGroupBytes = 8 << 20
)

type Row struct {
	EventID       string  `parquet:"event_id"`
	RoutingKey    string  `parquet:"routing_key"`
	Profile       string  `parquet:"profile"`
	SchemaVersion int32   `parquet:"schema_version"`
	EventTime     int64   `parquet:"event_time,timestamp(millisecond:utc)"`
	ReceivedAt    int64   `parquet:"received_at,timestamp(millisecond:utc)"`
	IngestID      string  `parquet:"ingest_id"`
	PrimaryValue  float64 `parquet:"primary_value"`
	Payload       []byte  `parquet:"payload"`
}

type File struct {
	Rows, Size int64
	// RawBytes is the sum of the encoded row sizes before compression.
	RawBytes         int64
	SHA256           string
	MinTime, MaxTime time.Time
	SchemaVersion    int32
}

func Rows(data []Row) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		for _, row := range data {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func Stage(dir string, rows []Row, level int) (string, File, error) {
	return StageFrom(dir, Rows(rows), level)
}

func StageFrom(dir string, rows iter.Seq2[Row, error], level int, options ...parquet.WriterOption) (path string, file File, err error) {
	temp, err := os.CreateTemp(dir, "jammy-*.parquet")
	if err != nil {
		return "", file, err
	}
	path = temp.Name()
	defer func() {
		err = errors.Join(err, temp.Close())
		if err != nil {
			_ = os.Remove(temp.Name())
		}
	}()
	hash := sha256.New()
	options = append(options,
		parquet.Compression(&parquetzstd.Codec{Level: zstd.EncoderLevelFromZstd(level), Concurrency: 1}),
		parquet.MaxRowsPerRowGroup(rowGroupRows),
		parquet.SkipPageBounds("payload"))
	sink := &ioErrorWriter{w: io.MultiWriter(temp, hash)}
	w := parquet.NewGenericWriter[Row](sink, options...)
	buffer := make([]Row, 0, rowGroupRows)
	bufferBytes := 0
	flush := func() error {
		if len(buffer) == 0 {
			return nil
		}
		if _, err := w.Write(buffer); err != nil {
			return err
		}
		clear(buffer)
		buffer = buffer[:0]
		bufferBytes = 0
		return w.Flush()
	}
	for row, rowErr := range rows {
		if rowErr != nil {
			return "", file, rowErr
		}
		// Count the variable-width data and the int32 plus three 64-bit fields.
		// A row larger than the target is written in a group of its own.
		rowBytes := len(row.EventID) + len(row.RoutingKey) + len(row.Profile) + len(row.IngestID) + len(row.Payload) + 28
		if len(buffer) == cap(buffer) || bufferBytes+rowBytes > rowGroupBytes {
			if err = markEncode(sink.err, flush()); err != nil {
				return "", file, err
			}
		}
		ts := time.UnixMilli(row.EventTime).UTC()
		if file.Rows == 0 {
			file.MinTime, file.MaxTime, file.SchemaVersion = ts, ts, row.SchemaVersion
		}
		if row.SchemaVersion != file.SchemaVersion {
			return "", file, fmt.Errorf("%w: mixed Parquet schema versions", ErrEncodeParquet)
		}
		if ts.Before(file.MinTime) {
			file.MinTime = ts
		}
		if ts.After(file.MaxTime) {
			file.MaxTime = ts
		}
		file.Rows++
		file.RawBytes += int64(rowBytes)
		buffer = append(buffer, row)
		bufferBytes += rowBytes
		if bufferBytes >= rowGroupBytes {
			if err = markEncode(sink.err, flush()); err != nil {
				return "", file, err
			}
		}
	}
	if err = markEncode(sink.err, flush()); err != nil {
		return "", file, err
	}
	if err = markEncode(sink.err, w.Close()); err != nil {
		return "", file, err
	}
	file.Size, err = temp.Seek(0, io.SeekCurrent)
	file.SHA256 = hex.EncodeToString(hash.Sum(nil))
	return path, file, err
}
