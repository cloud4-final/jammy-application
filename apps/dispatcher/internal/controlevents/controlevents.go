// Package controlevents writes dispatcher control events to the
// jammy.control_events outbox and relays committed rows to JetStream.
// It ports apps/dispatcher control_events.py 1:1.
package controlevents

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

// Event types allowed by the jammy.control_events CHECK constraint.
const (
	InstructionReceived  = "instruction.received"
	InstructionAllocated = "instruction.allocated"
	CommandResult        = "command.result"
	InstructionStatus    = "instruction.status"
	RankingUpdated       = "ranking.updated"
)

// Event is one outbox row. An empty InstructionID and nil Generation or
// Epoch are stored as NULL, as the Python dispatcher does for SQS receipts
// (no generation or epoch) and ranking updates (no instruction).
type Event struct {
	Type          string
	SiteID        string
	InstructionID string
	Generation    *int64
	Epoch         *int64
	Data          map[string]any
}

// Record inserts e in tx, so the event commits with the state change it describes.
func Record(ctx context.Context, tx pgx.Tx, e Event) error {
	data, err := json.Marshal(e.Data)
	if err != nil {
		return err
	}
	if e.Data == nil {
		data = []byte("{}")
	}
	var instructionID *string
	if e.InstructionID != "" {
		instructionID = &e.InstructionID
	}
	_, err = tx.Exec(ctx, `
        INSERT INTO jammy.control_events
            (event_type, site_id, instruction_id, generation, epoch, data)
        VALUES ($1, $2, $3, $4, $5, $6::jsonb)
        `, e.Type, e.SiteID, instructionID, e.Generation, e.Epoch, string(data))
	return err
}
