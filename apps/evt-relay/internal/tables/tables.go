// Package tables describes the source tables the relay publishes and the SQL
// that reads their changed rows.
package tables

import (
	"fmt"
	"strings"
)

// Subject classes. Each class has one stream and one subject per site.
const (
	Instruction = "instruction"
	Sequence    = "sequence"
	Status      = "status"
)

// Classes lists every class in a fixed order.
var Classes = []string{Instruction, Sequence, Status}

type column struct{ name, expr string }

// Spec is one source table.
type Spec struct {
	Name     string
	Class    string
	Key      []string // key column names, in key order
	Row      []string // row column names, in message order
	Lookback bool     // bound reads by EVT_SUMMARY_LOOKBACK
	SQL      string
}

// Subject returns the subject a class publishes to.
func Subject(class, site string) string { return "jammy.evt." + class + "." + site }

// Stream returns the stream name of a class.
func Stream(class string) string { return "evt-" + class }

func ts(column string) string { return "jammy.evt_ts(t." + column + ")" }

func plain(column string) string { return "t." + column }

func text(column string) string { return "t." + column + "::text" }

var all = []Spec{
	build("instructions", Instruction, []string{"instruction_id"}, []column{
		{"instruction_id", plain("instruction_id")},
		// encode() wraps base64 at 76 characters; the contract wants one line.
		{"body_b64", "translate(encode(t.body, 'base64'), E'\\n', '')"},
		{"body_sha256", plain("body_sha256")},
		{"target_reduction_kw", text("target_reduction_kw")},
		{"valid_from", ts("valid_from")},
		{"valid_until", ts("valid_until")},
		{"status", plain("status")},
		{"source", plain("source")},
		{"received_at", ts("received_at")},
		{"lease_epoch", plain("lease_epoch")},
	}, false),
	build("commands", Instruction, []string{"instruction_id", "asset_id"}, []column{
		{"command_id", text("command_id")},
		{"instruction_id", plain("instruction_id")},
		{"asset_id", plain("asset_id")},
		{"reduction_kw", text("reduction_kw")},
		{"generation", plain("generation")},
		{"epoch", plain("epoch")},
		{"status", plain("status")},
		{"sent_at", ts("sent_at")},
		{"acked_at", ts("acked_at")},
	}, false),
	build("compliance", Instruction, []string{"instruction_id", "asset_id"}, []column{
		{"instruction_id", plain("instruction_id")},
		{"asset_id", plain("asset_id")},
		{"expected_kw", text("expected_kw")},
		{"observed_reduction_kw", text("observed_reduction_kw")},
		{"verdict", plain("verdict")},
		{"checked_at", ts("checked_at")},
	}, false),
	build("leader_generation", Sequence, []string{"name"}, []column{
		{"name", plain("name")},
		{"generation", plain("generation")},
		{"holder", plain("holder")},
		{"acquired_at", ts("acquired_at")},
	}, false),
	build("site_lease_state", Sequence, []string{"site_id"}, []column{
		{"site_id", plain("site_id")},
		{"holder", plain("holder")},
		{"epoch", plain("epoch")},
		{"fenced", plain("fenced")},
		{"renewed_at", ts("renewed_at")},
	}, false),
	build("summary_1m", Status, []string{"profile", "routing_key", "minute"}, []column{
		{"profile", plain("profile")},
		{"routing_key", plain("routing_key")},
		{"minute", ts("minute")},
		{"count", plain("count")},
		{"sum", plain("sum")},
		{"min", plain("min")},
		{"max", plain("max")},
	}, true),
	build("incidents", Status, []string{"id"}, []column{
		{"id", plain("id")},
		{"routing_key", plain("routing_key")},
		{"profile", plain("profile")},
		{"kind", plain("kind")},
		{"window_start", ts("window_start")},
		{"window_end", ts("window_end")},
		{"details", plain("details")},
	}, false),
}

func build(name, class string, key []string, row []column, lookback bool) Spec {
	exprs := make(map[string]string, len(row))
	pairs := make([]string, 0, len(row))
	names := make([]string, 0, len(row))
	for _, c := range row {
		exprs[c.name] = c.expr
		pairs = append(pairs, fmt.Sprintf("'%s', %s", c.name, c.expr))
		names = append(names, c.name)
	}
	keys := make([]string, 0, len(key))
	for _, k := range key {
		keys = append(keys, "("+exprs[k]+")::text")
	}
	where := ""
	if lookback {
		where = "\n    WHERE t.minute >= now() - $5::interval"
	}
	sql := fmt.Sprintf(`SELECT src_xid::text, key_text, row_json::text FROM (
    SELECT jammy.evt_xid8(t.xmin) AS src_xid,
           concat_ws(E'\x1f', %s) COLLATE "C" AS key_text,
           jsonb_build_object(%s) AS row_json
    FROM jammy.%s t%s
) s
WHERE (src_xid, key_text) > ($1::xid8, $2) AND src_xid < $3::xid8
ORDER BY src_xid, key_text
LIMIT $4`, strings.Join(keys, ", "), strings.Join(pairs, ", "), name, where)
	return Spec{Name: name, Class: class, Key: key, Row: names, Lookback: lookback, SQL: sql}
}

// All returns every table spec.
func All() []Spec { return append([]Spec(nil), all...) }

// Select returns the specs named, in the fixed table order.
func Select(names []string) ([]Spec, error) {
	want := make(map[string]bool, len(names))
	for _, name := range names {
		found := false
		for _, spec := range all {
			found = found || spec.Name == name
		}
		if !found {
			return nil, fmt.Errorf("EVT_TABLES has unknown table %q", name)
		}
		want[name] = true
	}
	var specs []Spec
	for _, spec := range all {
		if want[spec.Name] {
			specs = append(specs, spec)
		}
	}
	return specs, nil
}
