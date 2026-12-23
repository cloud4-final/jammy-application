// Package instruction validates instruction bodies against the published contract.
package instruction

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	kwPattern        = regexp.MustCompile(`^(0|[1-9][0-9]{0,10})\.[0-9]{3}$`)
	timestampPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})$`)
	errInvalid       = errors.New("invalid_body")
)

// Instruction is a validated instruction body. TargetKW keeps the original
// three-decimal string so the database receives the exact value.
type Instruction struct {
	ID          string
	TargetKW    string
	TargetMilli int64
	ValidFrom   time.Time
	ValidUntil  time.Time
	BasisAsOf   time.Time
	RoutingKeys []string // nil when the field is absent
}

// Parse validates body. Every failure maps to the invalid_body problem.
// idFields lists the body fields that carry the instruction ID, in priority order.
// The first present field becomes instruction_id; when idFields omits
// instruction_id, a body instruction_id field is ignored.
func Parse(body []byte, idFields []string) (Instruction, error) {
	return parse(body, idFields, false)
}

// ValidateDashboard preserves the browser proxy's Python validation. The
// instruction API still performs its own validation of the forwarded bytes.
func ValidateDashboard(body []byte) error {
	_, err := ParseDashboard(body)
	return err
}

func ParseDashboard(body []byte) (Instruction, error) {
	if !jsontext.Value(body).IsValid(jsontext.AllowDuplicateNames(true)) {
		return Instruction{}, errInvalid
	}
	return parse(body, []string{"instruction_id"}, true)
}

func parse(body []byte, idFields []string, dashboard bool) (Instruction, error) {
	if !utf8.Valid(body) {
		return Instruction{}, errInvalid
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return Instruction{}, errInvalid
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return Instruction{}, errInvalid
	}
	mapID(fields, idFields)
	var in Instruction
	var target, from, until string
	for name, dest := range map[string]*string{
		"instruction_id": &in.ID, "target_reduction_kw": &target,
		"valid_from": &from, "valid_until": &until,
	} {
		if !stringField(fields[name], dest) {
			return Instruction{}, errInvalid
		}
	}
	if !kwPattern.MatchString(target) || target == "0.000" {
		return Instruction{}, errInvalid
	}
	whole, fraction, _ := strings.Cut(target, ".")
	units, _ := strconv.ParseInt(whole, 10, 64)
	milli, _ := strconv.ParseInt(fraction, 10, 64)
	in.TargetKW, in.TargetMilli = target, units*1000+milli
	var ok bool
	if in.ValidFrom, ok = parseTime(from, dashboard); !ok {
		return Instruction{}, errInvalid
	}
	if in.ValidUntil, ok = parseTime(until, dashboard); !ok {
		return Instruction{}, errInvalid
	}
	if !in.ValidUntil.After(in.ValidFrom) {
		return Instruction{}, errInvalid
	}
	if dashboard {
		var basis string
		if stringField(fields["basis_as_of"], &basis) {
			in.BasisAsOf, _ = time.Parse(time.RFC3339Nano, basis)
		}
	}
	if raw, present := fields["routing_keys"]; present {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return Instruction{}, errInvalid
		}
		var items []json.RawMessage
		if json.Unmarshal(raw, &items) != nil {
			return Instruction{}, errInvalid
		}
		in.RoutingKeys = make([]string, len(items))
		for i, item := range items {
			if !stringField(item, &in.RoutingKeys[i]) || (!dashboard && strings.ContainsRune(in.RoutingKeys[i], 0)) {
				return Instruction{}, errInvalid
			}
		}
	}
	// PostgreSQL text cannot store a NUL character.
	if strings.ContainsRune(in.ID, 0) {
		return Instruction{}, errInvalid
	}
	return in, nil
}

// mapID applies the INSTRUCTION_ID_FIELD selection like the Python service.
func mapID(fields map[string]json.RawMessage, idFields []string) {
	var selected json.RawMessage
	for _, name := range idFields {
		if raw, ok := fields[name]; ok {
			selected = raw
			break
		}
	}
	if !slices.Contains(idFields, "instruction_id") {
		delete(fields, "instruction_id")
	}
	if selected != nil && !bytes.Equal(bytes.TrimSpace(selected), []byte("null")) {
		fields["instruction_id"] = selected
	}
}

// stringField decodes a JSON string without coercing other JSON types.
func stringField(raw json.RawMessage, dest *string) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '"' {
		return false
	}
	return json.Unmarshal(raw, dest) == nil
}

func parseTime(value string, dashboard bool) (time.Time, bool) {
	if !timestampPattern.MatchString(value) {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, strings.NewReplacer("t", "T", "z", "Z").Replace(value))
	if dashboard {
		// Pydantic datetimes have microsecond precision and reject offsets
		// outside ±23:59. time.Parse accepts some larger offsets.
		zone := value[len(value)-6:]
		if parsed.Year() == 0 || ((zone[0] == '-' || zone[0] == '+') &&
			(zone[1:3] > "23" || zone[4:] > "59")) {
			return time.Time{}, false
		}
		parsed = parsed.Truncate(time.Microsecond)
	}
	return parsed, err == nil
}

// FormatKW renders milli-kW as a three-decimal kW string.
func FormatKW(milli int64) string {
	return fmt.Sprintf("%d.%03d", milli/1000, milli%1000)
}
