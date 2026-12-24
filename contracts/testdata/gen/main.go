// Command gen regenerates the gate, HMAC and allocation contract fixtures.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"google.golang.org/protobuf/proto"
)

const (
	nowMS    = 1795392000000
	protobuf = "application/x-protobuf"
	jsonType = "application/json"
)

func main() {
	out := flag.String("output", "contracts/testdata", "directory to write fixtures to")
	flag.Parse()
	gateCases(*out)
	hmacCases(*out)
	allocationCases(*out)
}

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func write(path string, data []byte) {
	if err := os.WriteFile(path, data, 0644); err != nil {
		panic(err)
	}
}

func wire(m proto.Message) []byte {
	return must(proto.MarshalOptions{Deterministic: true}.Marshal(m))
}

func solar(asset string, power float64, status pb.Status) []byte {
	return wire(&pb.SolarReading{AssetId: asset, PowerKw: power, IrradianceWm2: 850, TemperatureC: 27.5, Status: status})
}

func ess(asset string, power, soc, capacity float64) []byte {
	return wire(&pb.EssReading{AssetId: asset, PowerKw: power, SocPct: soc, CapacityKwh: capacity, Status: pb.Status_STATUS_OK})
}

func datacenter(asset string, power float64) []byte {
	return wire(&pb.DatacenterReading{AssetId: asset, PowerKw: power, Status: pb.Status_STATUS_OK})
}

func event(profile string) *pb.Event {
	var payload []byte
	switch profile {
	case "solar":
		payload = solar("solar-1", 12.5, pb.Status_STATUS_OK)
	case "ess":
		payload = ess("ess-1", -7.5, 62.5, 40)
	case "datacenter":
		payload = datacenter("datacenter-1", 38.5)
	case "synth-small":
		payload = wire(&pb.SynthSmall{Value: 2.5, Pad: []byte("sample")})
	case "synth-large":
		payload = wire(&pb.SynthLarge{Value: -2.5, Blob: []byte("sample")})
	default:
		panic("unknown fixture profile " + profile)
	}
	return &pb.Event{EventId: "event-1", RoutingKey: profile + "-1", Profile: profile, SchemaVersion: 1, EventTimeUnixMs: nowMS, Payload: payload}
}

func batch(id string, events ...*pb.Event) *pb.EventBatch {
	return &pb.EventBatch{BatchId: id, ProducerId: "producer-1", Events: events}
}

type gateRecord struct {
	Name        string         `json:"name"`
	File        string         `json:"input_file"`
	ContentType string         `json:"content_type"`
	Encoding    *string        `json:"content_encoding"`
	NowMS       int64          `json:"now_unix_ms"`
	Status      int            `json:"expect_status"`
	Accepted    int            `json:"expect_accepted"`
	Rejected    int            `json:"expect_rejected"`
	Reasons     map[string]int `json:"expect_reasons"`
}

type gateWriter struct {
	dir     string
	records bytes.Buffer
}

func (g *gateWriter) add(name string, body []byte, status, accepted, rejected int, reason, contentType, encoding string) {
	r := gateRecord{Name: name, File: name + ".bin", ContentType: contentType, NowMS: nowMS, Status: status, Accepted: accepted, Rejected: rejected, Reasons: make(map[string]int)}
	if encoding != "" {
		r.Encoding = &encoding
	}
	if reason != "" {
		r.Reasons[reason] = 1
	}
	write(filepath.Join(g.dir, r.File), body)
	g.records.Write(must(json.Marshal(r)))
	g.records.WriteByte('\n')
}

func (g *gateWriter) single(name string, item *pb.Event, reason string) {
	accepted, rejected := 1, 0
	if reason != "" {
		accepted, rejected = 0, 1
	}
	g.add(name, wire(batch(name, item)), 202, accepted, rejected, reason, protobuf, "")
}

type jsonBatch struct {
	ID            string      `json:"batchId"`
	Producer      string      `json:"producerId"`
	Events        []jsonEvent `json:"events"`
	ProducerAlias string      `json:"producer_id,omitempty"`
}

type jsonEvent struct {
	ID         string `json:"eventId"`
	RoutingKey string `json:"routingKey"`
	Profile    string `json:"profile"`
	Version    uint32 `json:"schemaVersion"`
	Millis     any    `json:"eventTimeUnixMs"`
	Payload    []byte `json:"payload"`
	Unexpected bool   `json:"unexpected,omitempty"`
	EventAlias string `json:"event_id,omitempty"`
}

func jsonFixture(name string) []byte {
	e := event("solar")
	body := jsonBatch{name, "producer-1", []jsonEvent{{ID: e.EventId, RoutingKey: e.RoutingKey, Profile: e.Profile, Version: e.SchemaVersion, Millis: strconv.FormatInt(e.EventTimeUnixMs, 10), Payload: e.Payload}}, ""}
	switch name {
	case "json-numeric-int64":
		body.Events[0].Millis = e.EventTimeUnixMs
	case "json-unknown-field":
		body.Events[0].Unexpected = true
	case "json-mixed-batch-aliases":
		body.ProducerAlias = body.Producer
	case "json-mixed-event-aliases":
		body.Events[0].EventAlias = e.EventId
	}
	encoded := must(json.Marshal(body))
	if name == "json-snake-case" {
		return []byte(strings.NewReplacer(
			`"batchId":`, `"batch_id":`, `"producerId":`, `"producer_id":`, `"eventId":`, `"event_id":`,
			`"routingKey":`, `"routing_key":`, `"schemaVersion":`, `"schema_version":`, `"eventTimeUnixMs":`, `"event_time_unix_ms":`,
		).Replace(string(encoded)))
	}
	return encoded
}

// zstd 1.5.7 is the upstream codec used by the predecessor generator.
// Provide the exact source size and checksum flag to reproduce its frame bytes.
func zstd(body []byte, checksum bool) []byte {
	args := []string{"-q", "-1", "-c", "--single-thread", fmt.Sprintf("--stream-size=%d", len(body))}
	if !checksum {
		args = append(args, "--no-check")
	}
	cmd := exec.Command("zstd", args...)
	cmd.Stdin = bytes.NewReader(body)
	cmd.Stderr = os.Stderr
	return must(cmd.Output())
}

func gateCases(out string) {
	dir := filepath.Join(out, "gate_cases")
	if err := os.MkdirAll(dir, 0755); err != nil {
		panic(err)
	}
	g := gateWriter{dir: dir}
	for _, profile := range []string{"solar", "ess", "datacenter", "synth-small", "synth-large"} {
		g.single("valid-"+profile, event(profile), "")
	}
	for _, c := range []struct {
		name, reason string
		edit         func(*pb.Event)
	}{
		{"bad-event-id", "bad_event_id", func(e *pb.Event) { e.EventId = "event/1" }},
		{"bad-routing-key", "bad_routing_key", func(e *pb.Event) { e.RoutingKey = "bad key" }},
		{"unknown-profile", "unknown_profile", func(e *pb.Event) { e.Profile = "unknown" }},
		{"unsupported-version", "unsupported_version", func(e *pb.Event) { e.SchemaVersion = 2 }},
		{"too-old", "bad_event_time", func(e *pb.Event) { e.EventTimeUnixMs -= 86_400_001 }},
		{"too-far-in-future", "bad_event_time", func(e *pb.Event) { e.EventTimeUnixMs += 300_001 }},
		{"earliest-valid-time", "", func(e *pb.Event) { e.EventTimeUnixMs -= 86_400_000 }},
		{"latest-valid-time", "", func(e *pb.Event) { e.EventTimeUnixMs += 300_000 }},
		{"bad-payload", "bad_payload", func(e *pb.Event) { e.Payload = []byte{0x80} }},
		{"wrong-solar-asset", "bad_payload", func(e *pb.Event) { e.Payload = solar("solar-2", 12.5, 1) }},
		{"out-of-range", "out_of_range", func(e *pb.Event) { e.Payload = solar("solar-1", 100_000.125, 1) }},
		{"unspecified-solar-status", "out_of_range", func(e *pb.Event) { e.Payload = solar("solar-1", 12.5, 0) }},
		{"unknown-solar-status", "out_of_range", func(e *pb.Event) { e.Payload = solar("solar-1", 12.5, 4) }},
	} {
		e := event("solar")
		c.edit(e)
		g.single(c.name, e, c.reason)
	}
	for _, c := range []struct {
		name, profile, reason string
		payload               []byte
	}{
		{"ess-discharging", "ess", "", ess("ess-1", 7.5, 30, 40)},
		{"wrong-ess-asset", "ess", "bad_payload", ess("ess-2", -7.5, 62.5, 40)},
		{"ess-charge-above-full", "ess", "out_of_range", ess("ess-1", -7.5, 100.5, 40)},
		{"ess-without-capacity", "ess", "out_of_range", ess("ess-1", -7.5, 62.5, 0)},
		{"wrong-datacenter-asset", "datacenter", "bad_payload", datacenter("datacenter-2", 38.5)},
		{"negative-datacenter-load", "datacenter", "out_of_range", datacenter("datacenter-1", -0.5)},
	} {
		e := event(c.profile)
		e.Payload = c.payload
		g.single(c.name, e, c.reason)
	}
	e := event("solar")
	g.add("duplicate-in-batch", wire(batch("duplicate-in-batch", e, e)), 202, 1, 1, "duplicate_in_batch", protobuf, "")
	badAttrs := event("solar")
	badAttrs.Attrs = map[string]string{"fixture": strings.Repeat("é", 33)}
	g.single("bad-attrs", badAttrs, "bad_attrs")

	g.add("empty-batch", wire(batch("empty-batch")), 400, 0, 0, "", protobuf, "")
	g.add("bad-batch-id", wire(batch("bad/id", e)), 400, 0, 0, "", protobuf, "")
	longProducer := batch("long-producer-id", e)
	longProducer.ProducerId = strings.Repeat("x", 129)
	g.add("long-producer-id", wire(longProducer), 400, 0, 0, "", protobuf, "")
	emptyProducer := batch("empty-producer-id", e)
	emptyProducer.ProducerId = ""
	g.add("empty-producer-id", wire(emptyProducer), 202, 1, 0, "", protobuf, "")
	many := make([]*pb.Event, 10001)
	for i := range many {
		many[i] = e
	}
	g.add("too-many-events", wire(batch("too-many-events", many...)), 400, 0, 0, "", protobuf, "")

	for _, name := range []string{"json-canonical", "json-snake-case", "json-numeric-int64"} {
		g.add(name, jsonFixture(name), 202, 1, 0, "", jsonType, "")
	}
	for _, name := range []string{"json-unknown-field", "json-mixed-batch-aliases", "json-mixed-event-aliases"} {
		g.add(name, jsonFixture(name), 400, 0, 0, "", jsonType, "")
	}
	g.add("json-invalid", []byte("{"), 400, 0, 0, "", jsonType, "")
	g.add("json-zstd", zstd(jsonFixture("json-zstd"), false), 202, 1, 0, "", jsonType, "zstd")
	frame := zstd(wire(batch("zstd-integrity", e)), true)
	g.add("truncated_zstd_frame", frame[:len(frame)-1], 400, 0, 0, "", protobuf, "zstd")
	g.add("trailing_bytes_after_frame", append(bytes.Clone(frame), []byte("trailing")...), 400, 0, 0, "", protobuf, "zstd")
	g.add("two_zstd_frames", append(bytes.Clone(frame), zstd(nil, false)...), 400, 0, 0, "", protobuf, "zstd")

	fullBlob := wire(&pb.SynthLarge{Value: 1, Blob: make([]byte, 65536)})
	largeBatch := func(name string, count int) []byte {
		events := make([]*pb.Event, count)
		for i := range events {
			item := event("synth-large")
			item.EventId = fmt.Sprintf("event-%d", i)
			item.Payload = fullBlob
			events[i] = item
		}
		return wire(batch(name, events...))
	}
	const maxWire = 16 * 1024 * 1024
	sizeLimited := largeBatch("wire-size-limit", 256)
	if len(sizeLimited) <= maxWire {
		panic("wire-size fixture is below limit")
	}
	g.add("wire-size-limit", sizeLimited, 413, 0, 0, "", protobuf, "")
	expansion := largeBatch("zstd-expansion-limit", 1024)
	compressed := zstd(expansion, false)
	if len(expansion) <= 64*1024*1024 || len(compressed) >= maxWire {
		panic("expansion fixture does not exercise inflated size limit")
	}
	g.add("zstd-expansion-limit", compressed, 413, 0, 0, "", protobuf, "zstd")
	write(filepath.Join(dir, "cases.jsonl"), g.records.Bytes())
}

type hmacCase struct {
	KeyID     string `json:"key_id"`
	Secret    string `json:"secret"`
	Timestamp int64  `json:"timestamp"`
	Method    string `json:"method"`
	Path      string `json:"path"`
	Body      string `json:"body"`
	Expected  string `json:"expected_signature"`
}

func hmacCases(out string) {
	writeJSON(out, "hmac_cases.json", []hmacCase{
		{"key-a", "fixture-secret", 1795392000, "POST", "/v1/instructions", `{"instruction_id":"demo-1","target_reduction_kw":"12.500","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, "3b482b070f8ae8370f12b0f2cf33f516b3d122ff94de657246112fd85c4c9545"},
		{"key-a", "fixture-secret", 1795392000, "POST", "/v1/instructions", `{ "instruction_id": "demo-1", "target_reduction_kw": "12.500", "valid_from": "2026-11-23T01:00:00Z", "valid_until": "2026-11-23T02:00:00Z" }` + "\n", "e6238069716488a2882fcb43fcea2a598a1d56d6709d3154d5d26fbc75180cc7"},
		{"key-a", "fixture-secret", 1795392001, "GET", "/v1/instructions/demo-1", "", "d70420ffef17a9a40a04478a01304ec219a58008b7cf08fbc1752a6389aadfa4"},
		{"key-b", "another-fixture-secret", 1795392001, "GET", "/v1/instructions/demo-1", "", "bf93c8bb6c3a7fd9d1e93c851040dfcbdfcd7070eca793aa1e39c39322f38408"},
		{"key-b", "another-fixture-secret", 1795392002, "POST", "/v1/instructions", `{"instruction_id":"지시-2","target_reduction_kw":"0.001","valid_from":"2026-11-23T01:00:00Z","valid_until":"2026-11-23T02:00:00Z"}`, "93ca3a6c6fba07efe2d052ef16dc951fbca807dafc6387c6365ba1a1269abe73"},
	})
}

type asset struct {
	ID    string `json:"asset_id"`
	Power string `json:"power_kw"`
}

// allocationValues writes fixture keys in asset input order.
type allocationValues []asset

func (v allocationValues) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, a := range v {
		if i != 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%q:%q", a.ID, a.Power)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

func allocationCases(out string) {
	type allocationCase struct {
		Target   string           `json:"target_kw"`
		Assets   []asset          `json:"assets"`
		Expected allocationValues `json:"expected"`
		Status   string           `json:"expected_status"`
	}
	writeJSON(out, "allocation_cases.json", []allocationCase{
		{"25.000", []asset{{"a", "40.000"}, {"b", "60.000"}}, allocationValues{{"a", "10.000"}, {"b", "15.000"}}, "dispatched"},
		{"0.002", []asset{{"c", "1.000"}, {"b", "1.000"}, {"a", "1.000"}, {"zero", "0.000"}}, allocationValues{{"c", "0.000"}, {"b", "0.001"}, {"a", "0.001"}, {"zero", "0.000"}}, "dispatched"},
		{"0.002", []asset{{"a", "0.001"}, {"b", "0.003"}}, allocationValues{{"a", "0.000"}, {"b", "0.002"}}, "dispatched"},
		{"2.000", []asset{{"a", "1.2349"}, {"b", "0.7654"}}, allocationValues{{"a", "1.234"}, {"b", "0.765"}}, "partially_dispatched"},
		{"5.000", []asset{{"a", "2.000"}, {"b", "3.000"}}, allocationValues{{"a", "2.000"}, {"b", "3.000"}}, "dispatched"},
		{"1.000", []asset{{"zero", "0.000"}, {"negative", "-1.000"}}, allocationValues{{"zero", "0.000"}, {"negative", "0.000"}}, "partially_dispatched"},
	})
}

func writeJSON(out, name string, value any) {
	data := must(json.MarshalIndent(value, "", "  "))
	write(filepath.Join(out, name), append(data, '\n'))
}
