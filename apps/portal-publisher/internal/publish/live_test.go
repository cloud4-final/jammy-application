package publish

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
)

const liveKey = "portal/_live/now.json.gz"

var liveNow = time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)

type liveDB struct {
	rows    [][]any
	minute  [][]any
	queries int
	asked   time.Time
}

func (db *liveDB) Query(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
	db.queries++
	if len(args) == 1 {
		db.asked = args[0].(time.Time)
		return &fakeRows{rows: db.minute}, nil
	}
	return &liveRows{fakeRows: fakeRows{rows: db.rows}}, nil
}

type liveRows struct{ fakeRows }

func (r *liveRows) Scan(dest ...any) error {
	row := r.rows[r.next-1]
	*dest[0].(*string) = row[0].(string)
	*dest[1].(*string) = row[1].(string)
	*dest[2].(*float64) = row[2].(float64)
	*dest[3].(*time.Time) = row[3].(time.Time)
	return nil
}

func newTestLive(db Querier, store AWSStore, epoch *int64) *Live {
	return NewLive(db, NewAWS(store, "bucket", "portal", func(context.Context) (int64, error) { return *epoch, nil }, nil))
}

func gunzip(t *testing.T, body string) string {
	t.Helper()
	reader, err := gzip.NewReader(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestLiveWritesOneObjectWithStaleMarksAndNoEventTimes(t *testing.T) {
	db := &liveDB{rows: [][]any{
		{"tenant-a", "solar-1", 12.3456, liveNow.Add(-time.Second)},
		{"tenant-a", "solar-2", -4.0, liveNow.Add(-16 * time.Second)},
		{"tenant-b", "solar-3", 7.0, liveNow.Add(-15 * time.Second)},
	}, minute: [][]any{{"tenant-a", "solar-1", 60, 12, 11, 13}}}
	store, epoch := newCondStore(), int64(7)
	if result, err := newTestLive(db, store, &epoch).PublishOnce(t.Context(), liveNow); result != "ok" || err != nil {
		t.Fatalf("result %s, %v", result, err)
	}
	if !db.asked.Equal(liveNow.Add(-2 * time.Minute)) {
		t.Fatalf("summary minute %s", db.asked)
	}
	var got any
	if err := json.Unmarshal([]byte(gunzip(t, store.objects[liveKey])), &got); err != nil {
		t.Fatal(err)
	}
	want := `{"as_of":"2026-12-22T11:00:00Z","epoch":7,"minute":"2026-12-22T10:58:00+00:00",` +
		`"summaries":{"tenant-a":[{"asset_id":"solar-1","avg_kw":12,"count":60,"max_kw":13,"min_kw":11}]},"tenants":{"tenant-a":[["solar-1",12.35],["solar-2",-4,1]],"tenant-b":[["solar-3",7]]}}`
	var expected any
	if err := json.Unmarshal([]byte(want), &expected); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, expected) {
		data, _ := json.Marshal(got)
		t.Fatalf("object %s", data)
	}
}

func TestLiveWithoutLeaseSkipsTheQuery(t *testing.T) {
	db, store, epoch := &liveDB{}, newCondStore(), int64(0)
	if result, err := newTestLive(db, store, &epoch).PublishOnce(t.Context(), liveNow); result != "skipped" || err != nil {
		t.Fatalf("result %s, %v", result, err)
	}
	if db.queries != 0 || len(store.objects) != 0 {
		t.Fatalf("queries %d, objects %v", db.queries, store.objects)
	}
}

func TestLiveNeverRegressesEpochOrTime(t *testing.T) {
	store, epoch := newCondStore(), int64(7)
	live := newTestLive(&liveDB{}, store, &epoch)
	for _, tc := range []struct {
		name   string
		epoch  int64
		at     time.Duration
		result string
		etag   int
	}{
		{"first", 7, 0, "ok", 1},
		{"older time", 7, -time.Second, "skipped", 1},
		{"newer time", 7, time.Second, "ok", 2},
		{"new holder with a slow clock", 8, -time.Minute, "ok", 3},
		{"old holder", 7, time.Hour, "skipped", 3},
	} {
		epoch = tc.epoch
		result, err := live.PublishOnce(t.Context(), liveNow.Add(tc.at))
		if result != tc.result || err != nil || store.etags[liveKey] != tc.etag {
			t.Fatalf("%s: result %s, %v, etag %d", tc.name, result, err, store.etags[liveKey])
		}
	}
}

func TestLiveRereadsAfterFailedCondition(t *testing.T) {
	store, epoch := newCondStore(), int64(7)
	newer := int64(8)
	store.beforePut = func(s *condStore, _ *s3.PutObjectInput) error {
		s.beforePut = nil
		_, err := newTestLive(&liveDB{}, s, &newer).PublishOnce(t.Context(), liveNow)
		epoch = 7
		return err
	}
	if result, err := newTestLive(&liveDB{}, store, &epoch).PublishOnce(t.Context(), liveNow); result != "skipped" || err != nil {
		t.Fatalf("result %s, %v", result, err)
	}
	if !strings.Contains(gunzip(t, store.objects[liveKey]), `"epoch":8`) || store.etags[liveKey] != 1 {
		t.Fatal("older epoch overwrote the newer object")
	}
}

func TestLiveRunKeepsTickingAfterAFailure(t *testing.T) {
	store, epoch := newCondStore(), int64(7)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	puts := 0
	store.beforePut = func(*condStore, *s3.PutObjectInput) error {
		if puts++; puts == 1 {
			return errors.New("unavailable")
		}
		cancel()
		return nil
	}
	newTestLive(&liveDB{}, store, &epoch).Run(ctx, time.Millisecond)
	if puts != 2 {
		t.Fatalf("puts %d, want a second tick after the failed one", puts)
	}
}
