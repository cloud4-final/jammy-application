// Package instruction validates instruction payloads against the published contract.
//
// The rules match apps/instruction-api/internal/instruction. Both copies use the
// same table tests until the rules move to a shared library.
package instruction

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrInvalid reports a payload that violates the instruction contract.
var ErrInvalid = errors.New("invalid instruction")

var (
	kwPattern        = regexp.MustCompile(`^(0|[1-9][0-9]{0,10})\.[0-9]{3}$`)
	timestampPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})$`)
)

type Instruction struct {
	ID          string
	TargetMilli int64 // "12.500" -> 12500
	ValidFrom   time.Time
	ValidUntil  time.Time
	RoutingKeys []string // nil when omitted
}

// Parse validates a JSON instruction body. Any failure wraps ErrInvalid.
func Parse(body []byte) (Instruction, error) {
	if !utf8.Valid(body) {
		return Instruction{}, invalid("body is not UTF-8")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return Instruction{}, invalid("body is not a JSON object")
	}
	var out Instruction
	var err error
	if out.ID, err = stringField(fields, "instruction_id"); err != nil {
		return Instruction{}, err
	}
	target, err := stringField(fields, "target_reduction_kw")
	if err != nil {
		return Instruction{}, err
	}
	if !kwPattern.MatchString(target) || target == "0.000" {
		return Instruction{}, invalid("target_reduction_kw")
	}
	out.TargetMilli = parseMilli(target)
	if out.ValidFrom, err = timeField(fields, "valid_from"); err != nil {
		return Instruction{}, err
	}
	if out.ValidUntil, err = timeField(fields, "valid_until"); err != nil {
		return Instruction{}, err
	}
	if !out.ValidUntil.After(out.ValidFrom) {
		return Instruction{}, invalid("valid_until must be after valid_from")
	}
	if raw, ok := fields["routing_keys"]; ok {
		if !strings.HasPrefix(strings.TrimSpace(string(raw)), "[") {
			return Instruction{}, invalid("routing_keys must be a list")
		}
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return Instruction{}, invalid("routing_keys must be a list of strings")
		}
		out.RoutingKeys = make([]string, len(items))
		for i, item := range items {
			t := bytes.TrimSpace(item)
			if len(t) == 0 || t[0] != '"' || json.Unmarshal(t, &out.RoutingKeys[i]) != nil {
				return Instruction{}, invalid("routing_keys must be a list of strings")
			}
		}
	}
	if strings.ContainsRune(out.ID, 0) {
		return Instruction{}, invalid("instruction_id contains NUL")
	}
	for _, key := range out.RoutingKeys {
		if strings.ContainsRune(key, 0) {
			return Instruction{}, invalid("routing_keys contains NUL")
		}
	}
	return out, nil
}

// FormatKW renders milli-kilowatts with exactly three fractional digits.
func FormatKW(milli int64) string {
	return fmt.Sprintf("%d.%03d", milli/1000, milli%1000)
}

func parseMilli(kw string) int64 {
	whole, frac, _ := strings.Cut(kw, ".")
	w, _ := strconv.ParseInt(whole, 10, 64)
	f, _ := strconv.ParseInt(frac, 10, 64)
	return w*1000 + f
}

func stringField(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", invalid(name + " is required")
	}
	if !strings.HasPrefix(strings.TrimSpace(string(raw)), `"`) {
		return "", invalid(name + " must be a string")
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", invalid(name + " must be a string")
	}
	return value, nil
}

func timeField(fields map[string]json.RawMessage, name string) (time.Time, error) {
	value, err := stringField(fields, name)
	if err != nil {
		return time.Time{}, err
	}
	if !timestampPattern.MatchString(value) {
		return time.Time{}, invalid(name + " must be an RFC 3339 timestamp")
	}
	parsed, err := time.Parse(time.RFC3339Nano, strings.ToUpper(value))
	if err != nil {
		return time.Time{}, invalid(name + " must be an RFC 3339 timestamp")
	}
	return parsed, nil
}

func invalid(detail string) error {
	return fmt.Errorf("%w: %s", ErrInvalid, detail)
}
