package instruction

import (
	"errors"
	"slices"
	"testing"
	"time"
)

const valid = `{"instruction_id":"i-1","target_reduction_kw":"12.500","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`

func TestParseValid(t *testing.T) {
	got, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "i-1" || got.TargetMilli != 12500 || got.RoutingKeys != nil {
		t.Fatalf("unexpected %+v", got)
	}
	if !got.ValidFrom.Equal(time.Date(2026, 11, 23, 1, 0, 0, 0, time.UTC)) {
		t.Fatalf("valid_from %v", got.ValidFrom)
	}
}

func TestParseCases(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"lowercase t and z", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23t01:00:00z","valid_until":"2026-11-23T11:00:00+09:00"}`, true},
		{"fraction and offset", `{"instruction_id":"a","target_reduction_kw":"99999999999.999","valid_from":"2026-11-23T01:00:00.123456+00:00","valid_until":"2026-11-23T02:00:00Z"}`, true},
		{"empty id allowed", `{"instruction_id":"","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, true},
		{"unknown field ignored", `{"x":1,"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, true},
		{"duplicate key uses last", `{"instruction_id":1,"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, true},
		{"routing keys", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":["s-1"]}`, true},
		{"not object", `[]`, false},
		{"null", `null`, false},
		{"bad json", `{`, false},
		{"missing id", `{"target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"numeric id", `{"instruction_id":5,"target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"numeric kw", `{"instruction_id":"a","target_reduction_kw":1.5,"valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"two decimals", `{"instruction_id":"a","target_reduction_kw":"1.50","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"zero kw", `{"instruction_id":"a","target_reduction_kw":"0.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"leading zero", `{"instruction_id":"a","target_reduction_kw":"01.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"too large", `{"instruction_id":"a","target_reduction_kw":"100000000000.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"naive time", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"month 13", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-13-23T01:00:00Z","valid_until":"2027-11-23T02:00:00Z"}`, false},
		{"until not after from", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T02:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"null routing keys", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":null}`, false},
		{"numeric routing key", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":[1]}`, false},
		{"null routing key element", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":["a",null]}`, false},
		{"mixed numeric routing key", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":["a",1]}`, false},
		{"object routing key", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":[{"k":1}]}`, false},
		{"NUL id", `{"instruction_id":"bad\u0000id","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, false},
		{"NUL routing key", `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":["solar\u0000-1"]}`, false},
		{"invalid UTF-8", "{\"instruction_id\":\"\xff\",\"target_reduction_kw\":\"1.000\",\"valid_from\":\"2026-11-23T01:00:00Z\",\"valid_until\":\"2026-11-23T02:00:00Z\"}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.body))
			if tc.ok && err != nil {
				t.Fatalf("unexpected error %v", err)
			}
			if !tc.ok && !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
		})
	}
}

func TestFormatKW(t *testing.T) {
	for milli, want := range map[int64]string{0: "0.000", 12500: "12.500", 7: "0.007", 99999999999999: "99999999999.999"} {
		if got := FormatKW(milli); got != want {
			t.Fatalf("FormatKW(%d)=%q want %q", milli, got, want)
		}
	}
}

func TestRoutingKeysListValues(t *testing.T) {
	const base = `{"instruction_id":"a","target_reduction_kw":"1.000","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z","routing_keys":`
	for _, tc := range []struct {
		raw  string
		want []string
	}{{`[]`, []string{}}, {`["a","b"]`, []string{"a", "b"}}} {
		got, err := Parse([]byte(base + tc.raw + `}`))
		if err != nil || got.RoutingKeys == nil || !slices.Equal(got.RoutingKeys, tc.want) {
			t.Fatalf("%s: %#v %v", tc.raw, got.RoutingKeys, err)
		}
	}
}
