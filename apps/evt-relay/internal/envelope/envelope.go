// Package envelope encodes one changed row as a jammy.evt.v1 message.
package envelope

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

// Schema is the message schema name and the Jammy-Event-Schema header value.
const Schema = "jammy.evt.v1"

// TimeFormat is RFC 3339 UTC with microseconds, the same as jammy.evt_ts.
const TimeFormat = "2006-01-02T15:04:05.000000Z"

// Event is one row version.
type Event struct {
	Site, Class, Table string
	KeyCols, RowCols   []string
	KeyText            string // key column values joined by 0x1f
	SrcXid, DBEpoch    string
	CapturedAt         time.Time
	Row                []byte // JSON object holding every RowCols field
}

// Marshal returns the compact message JSON with a fixed field order.
func Marshal(e Event) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(e.Row, &fields); err != nil {
		return nil, fmt.Errorf("row of %s: %w", e.Table, err)
	}
	if len(fields) != len(e.RowCols) {
		return nil, fmt.Errorf("row of %s has %d fields, expected %d", e.Table, len(fields), len(e.RowCols))
	}
	var b bytes.Buffer
	str := func(s string) {
		data, _ := json.Marshal(s)
		b.Write(data)
	}
	object := func(cols []string) error {
		b.WriteByte('{')
		for i, col := range cols {
			value, ok := fields[col]
			if !ok {
				return fmt.Errorf("row of %s has no field %q", e.Table, col)
			}
			if i > 0 {
				b.WriteByte(',')
			}
			str(col)
			b.WriteByte(':')
			if err := json.Compact(&b, value); err != nil {
				return err
			}
		}
		b.WriteByte('}')
		return nil
	}
	b.WriteByte('{')
	for i, f := range [][2]string{{"schema", Schema}, {"site", e.Site}, {"class", e.Class}, {"table", e.Table}, {"op", "upsert"}} {
		if i > 0 {
			b.WriteByte(',')
		}
		str(f[0])
		b.WriteByte(':')
		str(f[1])
	}
	b.WriteString(`,"key":`)
	if err := object(e.KeyCols); err != nil {
		return nil, err
	}
	for _, f := range [][2]string{{"src_xid", e.SrcXid}, {"db_epoch", e.DBEpoch}, {"captured_at", e.CapturedAt.UTC().Format(TimeFormat)}} {
		b.WriteByte(',')
		str(f[0])
		b.WriteByte(':')
		str(f[1])
	}
	b.WriteString(`,"row":`)
	if err := object(e.RowCols); err != nil {
		return nil, err
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// MsgID is the Nats-Msg-Id: site, table, key with 0x1f replaced by '|', and xid.
func MsgID(e Event) string {
	return e.Site + ":" + e.Table + ":" + strings.ReplaceAll(e.KeyText, "\x1f", "|") + ":" + e.SrcXid
}

// Message builds the NATS message for subject.
func Message(subject string, e Event) (*nats.Msg, error) {
	data, err := Marshal(e)
	if err != nil {
		return nil, err
	}
	msg := nats.NewMsg(subject)
	msg.Data = data
	msg.Header.Set("Nats-Msg-Id", MsgID(e))
	msg.Header.Set("Content-Type", "application/json")
	msg.Header.Set("Jammy-Event-Schema", Schema)
	msg.Header.Set("Jammy-Table", e.Table)
	return msg, nil
}
