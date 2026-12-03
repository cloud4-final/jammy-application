package envelope

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables"
)

// commands is the contract example, with the row in jsonb key order
// (shorter keys first) as PostgreSQL returns it.
var commands = Event{
	Site: "a", Class: "instruction", Table: "commands",
	KeyCols:    []string{"instruction_id", "asset_id"},
	RowCols:    []string{"command_id", "instruction_id", "asset_id", "reduction_kw", "generation", "epoch", "status", "sent_at", "acked_at"},
	KeyText:    "I-20261203-0001\x1fasset-007",
	SrcXid:     "184467",
	DBEpoch:    "7442191866023114771",
	CapturedAt: time.Date(2026, 12, 3, 7, 15, 2, 481233000, time.UTC),
	Row: []byte(`{"epoch": 12, "status": "acked", "sent_at": "2026-12-03T07:15:00.120044Z", "acked_at": null, "asset_id": "asset-007",
		"command_id": "4c1d7c2e-6a0b-4f43-9a51-3d2c0b9f1e77", "generation": 3, "reduction_kw": "12.500", "instruction_id": "I-20261203-0001"}`),
}

func TestMarshalFieldOrderAndTypes(t *testing.T) {
	got, err := Marshal(commands)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"schema":"jammy.evt.v1","site":"a","class":"instruction","table":"commands","op":"upsert",` +
		`"key":{"instruction_id":"I-20261203-0001","asset_id":"asset-007"},` +
		`"src_xid":"184467","db_epoch":"7442191866023114771","captured_at":"2026-12-03T07:15:02.481233Z",` +
		`"row":{"command_id":"4c1d7c2e-6a0b-4f43-9a51-3d2c0b9f1e77","instruction_id":"I-20261203-0001","asset_id":"asset-007",` +
		`"reduction_kw":"12.500","generation":3,"epoch":12,"status":"acked","sent_at":"2026-12-03T07:15:00.120044Z","acked_at":null}}`
	if string(got) != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestMarshalRejectsRowMismatch(t *testing.T) {
	missing := commands
	missing.Row = []byte(`{"command_id": "x"}`)
	if _, err := Marshal(missing); err == nil {
		t.Fatal("expected error for a row without every field")
	}
	extra := commands
	extra.RowCols = commands.RowCols[1:]
	if _, err := Marshal(extra); err == nil {
		t.Fatal("expected error for a row with an unknown field")
	}
}

func TestMessageHeaders(t *testing.T) {
	msg, err := Message("jammy.evt.instruction.a", commands)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"Nats-Msg-Id":        "a:commands:I-20261203-0001|asset-007:184467",
		"Content-Type":       "application/json",
		"Jammy-Event-Schema": "jammy.evt.v1",
		"Jammy-Table":        "commands",
	} {
		if got := msg.Header.Get(name); got != want {
			t.Fatalf("%s = %q, want %q", name, got, want)
		}
	}
	if msg.Subject != "jammy.evt.instruction.a" {
		t.Fatalf("subject = %s", msg.Subject)
	}
}

// TestGoldenFixtures re-encodes every contract fixture and expects the same
// bytes after whitespace is removed from the fixture.
func TestGoldenFixtures(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "contracts", "testdata", "evt")
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		t.Skip("contracts/testdata/evt is not present yet")
	}
	for _, spec := range tables.All() {
		t.Run(spec.Name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(dir, spec.Name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			var fixture struct {
				Site, Class, Table string
				Key                map[string]json.RawMessage
				SrcXid             string    `json:"src_xid"`
				DBEpoch            string    `json:"db_epoch"`
				CapturedAt         time.Time `json:"captured_at"`
				Row                json.RawMessage
			}
			if err := json.Unmarshal(data, &fixture); err != nil {
				t.Fatal(err)
			}
			if fixture.Table != spec.Name || fixture.Class != spec.Class {
				t.Fatalf("fixture table/class = %s/%s", fixture.Table, fixture.Class)
			}
			var keyText []string
			for _, col := range spec.Key {
				var value any
				if err := json.Unmarshal(fixture.Key[col], &value); err != nil {
					t.Fatalf("key %s: %v", col, err)
				}
				keyText = append(keyText, strings.Trim(string(fixture.Key[col]), `"`))
			}
			event := Event{
				Site: fixture.Site, Class: spec.Class, Table: spec.Name, KeyCols: spec.Key, RowCols: spec.Row,
				KeyText: strings.Join(keyText, "\x1f"), SrcXid: fixture.SrcXid, DBEpoch: fixture.DBEpoch,
				CapturedAt: fixture.CapturedAt, Row: fixture.Row,
			}
			got, err := Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			var want bytes.Buffer
			if err := json.Compact(&want, data); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want.Bytes()) {
				t.Fatalf("encoding differs from fixture\ngot  %s\nwant %s", got, want.Bytes())
			}
			assertTypes(t, spec.Name, fixture.Row)
		})
	}
}

// assertTypes checks the contract types: numeric as string, timestamps as
// string or null.
func assertTypes(t *testing.T, table string, row json.RawMessage) {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal(row, &fields); err != nil {
		t.Fatal(err)
	}
	for name, value := range fields {
		isNumeric := strings.HasSuffix(name, "_kw")
		isTime := strings.HasSuffix(name, "_at") || name == "minute" || strings.HasPrefix(name, "valid_") || strings.HasPrefix(name, "window_")
		switch v := value.(type) {
		case string:
			if isTime {
				if _, err := time.Parse(TimeFormat, v); err != nil {
					t.Fatalf("%s.%s = %q is not RFC 3339 UTC microseconds", table, name, v)
				}
			}
		case nil:
			if !isTime && name != "lease_epoch" {
				t.Fatalf("%s.%s is null", table, name)
			}
		default:
			if isNumeric || isTime {
				t.Fatalf("%s.%s = %v must be a string", table, name, v)
			}
		}
	}
}
