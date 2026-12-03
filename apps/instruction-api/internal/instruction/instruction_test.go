package instruction

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

var idOnly = []string{"instruction_id"}

func payload(t *testing.T, changes map[string]any, remove ...string) []byte {
	t.Helper()
	fields := map[string]any{
		"instruction_id":      "inst-1",
		"target_reduction_kw": "12.500",
		"valid_from":          "2026-11-23T01:00:00Z",
		"valid_until":         "2026-11-23T02:00:00Z",
	}
	for key, value := range changes {
		fields[key] = value
	}
	for _, key := range remove {
		delete(fields, key)
	}
	data, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestParseAcceptsValidPayload(t *testing.T) {
	in, err := Parse(payload(t, map[string]any{"routing_keys": []string{"solar-a"}, "unknown": 1}), idOnly)
	if err != nil {
		t.Fatal(err)
	}
	if in.ID != "inst-1" || in.TargetKW != "12.500" || in.TargetMilli != 12500 ||
		len(in.RoutingKeys) != 1 || in.RoutingKeys[0] != "solar-a" ||
		!in.ValidFrom.Equal(time.Date(2026, 11, 23, 1, 0, 0, 0, time.UTC)) {
		t.Fatalf("unexpected %+v", in)
	}
	if in, err := Parse(payload(t, nil), idOnly); err != nil || in.RoutingKeys != nil {
		t.Fatalf("absent routing_keys: %+v %v", in, err)
	}
}

func TestParseAcceptedVariants(t *testing.T) {
	for name, body := range map[string][]byte{
		"lowercase t and z":   payload(t, map[string]any{"valid_from": "2026-11-23t01:00:00z"}),
		"offset and fraction": payload(t, map[string]any{"valid_until": "2026-11-23T11:00:00.123456+09:00"}),
		"empty id":            payload(t, map[string]any{"instruction_id": ""}),
		"empty routing keys":  payload(t, map[string]any{"routing_keys": []string{}}),
		"max kw":              payload(t, map[string]any{"target_reduction_kw": "99999999999.999"}),
		"min kw":              payload(t, map[string]any{"target_reduction_kw": "0.001"}),
		"duplicate key uses last": []byte(`{"instruction_id":"a","target_reduction_kw":"0.000","target_reduction_kw":"1.000",` +
			`"valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse(body, idOnly); err != nil {
				t.Fatalf("rejected %s", body)
			}
		})
	}
}

func TestParseRejectsInvalidFields(t *testing.T) {
	cases := map[string][]byte{
		"zero kw":             payload(t, map[string]any{"target_reduction_kw": "0.000"}),
		"two decimals":        payload(t, map[string]any{"target_reduction_kw": "12.50"}),
		"number kw":           payload(t, map[string]any{"target_reduction_kw": 12.5}),
		"leading zero kw":     payload(t, map[string]any{"target_reduction_kw": "012.500"}),
		"too many kw digits":  payload(t, map[string]any{"target_reduction_kw": "100000000000.000"}),
		"negative kw":         payload(t, map[string]any{"target_reduction_kw": "-1.000"}),
		"naive from":          payload(t, map[string]any{"valid_from": "2026-11-23T01:00:00"}),
		"naive until":         payload(t, map[string]any{"valid_until": "2026-11-23T02:00:00"}),
		"equal interval":      payload(t, map[string]any{"valid_until": "2026-11-23T01:00:00Z"}),
		"reversed interval":   payload(t, map[string]any{"valid_until": "2026-11-23T00:00:00Z"}),
		"month 13":            payload(t, map[string]any{"valid_from": "2026-13-23T01:00:00Z"}),
		"space separator":     payload(t, map[string]any{"valid_from": "2026-11-23 01:00:00Z"}),
		"number timestamp":    payload(t, map[string]any{"valid_from": 1}),
		"null routing keys":   payload(t, map[string]any{"routing_keys": nil}),
		"string routing keys": payload(t, map[string]any{"routing_keys": "solar-a"}),
		"number routing key":  payload(t, map[string]any{"routing_keys": []any{1}}),
		"number id":           payload(t, map[string]any{"instruction_id": 1}),
		"null id":             payload(t, map[string]any{"instruction_id": nil}),
		"missing id":          payload(t, nil, "instruction_id"),
		"missing kw":          payload(t, nil, "target_reduction_kw"),
		"missing from":        payload(t, nil, "valid_from"),
		"missing until":       payload(t, nil, "valid_until"),
		"nul id":              payload(t, map[string]any{"instruction_id": "bad\x00id"}),
		"nul routing key":     payload(t, map[string]any{"routing_keys": []string{"ok", "bad\x00key"}}),
		"array body":          []byte(`[]`),
		"empty body":          []byte(``),
		"empty object":        []byte(`{}`),
		"trailing data":       append(payload(t, nil), []byte(" {}")...),
		"invalid utf8":        []byte(strings.Replace(string(payload(t, nil)), "inst-1", "inst-\xff", 1)),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse(body, idOnly); err == nil {
				t.Fatalf("accepted %q", body)
			}
		})
	}
}

func TestFormatKW(t *testing.T) {
	for milli, want := range map[int64]string{1: "0.001", 12500: "12.500", 99999999999999: "99999999999.999"} {
		if got := FormatKW(milli); got != want {
			t.Errorf("FormatKW(%d) = %s, want %s", milli, got, want)
		}
	}
}

func TestParseIDFields(t *testing.T) {
	cases := []struct {
		name     string
		fields   []string
		changes  map[string]any
		remove   []string
		wantID   string
		rejected bool
	}{
		{"default instruction_id", []string{"instruction_id", "command_id"}, nil, nil, "inst-1", false},
		{"command_id only", []string{"instruction_id", "command_id"}, map[string]any{"command_id": "cmd-1"}, []string{"instruction_id"}, "cmd-1", false},
		{"priority order", []string{"command_id", "instruction_id"}, map[string]any{"command_id": "cmd-1"}, nil, "cmd-1", false},
		{"instruction_id first", []string{"instruction_id", "command_id"}, map[string]any{"command_id": "cmd-1"}, nil, "inst-1", false},
		{"instruction_id excluded", []string{"command_id"}, nil, nil, "", true},
		{"instruction_id ignored", []string{"command_id"}, map[string]any{"command_id": "cmd-1"}, nil, "cmd-1", false},
		{"null selected keeps body", []string{"command_id", "instruction_id"}, map[string]any{"command_id": nil}, nil, "inst-1", false},
		{"non-string selected", []string{"command_id"}, map[string]any{"command_id": 7}, nil, "", true},
		{"NUL selected", []string{"command_id"}, map[string]any{"command_id": "bad\x00id"}, nil, "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in, err := Parse(payload(t, c.changes, c.remove...), c.fields)
			if c.rejected {
				if err == nil {
					t.Fatalf("accepted %+v", in)
				}
				return
			}
			if err != nil || in.ID != c.wantID {
				t.Fatalf("id = %q, err = %v, want %q", in.ID, err, c.wantID)
			}
		})
	}
}
