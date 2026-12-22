package main

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

type timestamp struct{ pgtype.Timestamptz }

func (v timestamp) MarshalJSON() ([]byte, error) {
	if !v.Valid {
		return []byte("null"), nil
	}
	if v.InfinityModifier != pgtype.Finite {
		return json.Marshal(int8(v.InfinityModifier))
	}
	layout := "2006-01-02T15:04:05Z"
	if v.Time.Nanosecond() != 0 {
		layout = "2006-01-02T15:04:05.000000Z"
	}
	return json.Marshal(v.Time.UTC().Format(layout))
}

type decimal struct{ pgtype.Numeric }

func (v decimal) MarshalJSON() ([]byte, error) {
	if !v.Valid || (v.Int == nil && !v.NaN && v.InfinityModifier == pgtype.Finite) {
		return []byte("null"), nil
	}
	return json.Marshal(formatDecimal(v.Numeric))
}

type Overview struct {
	BasisAsOf         *time.Time       `json:"-"`
	AbnormalCount     int64            `json:"abnormal_count"`
	AbnormalCounts    map[string]int64 `json:"abnormal_counts"`
	InstructionCounts map[string]int64 `json:"instruction_counts"`
	NormalCount       int64            `json:"normal_count"`
	PlantCount        int64            `json:"plant_count"`
	TotalPowerKW      decimal          `json:"total_power_kw"`
}

type InstructionRow struct {
	AllocationMode      *string   `db:"allocation_mode" json:"allocation_mode"`
	DispatchedKW        decimal   `db:"dispatched_kw" json:"dispatched_kw"`
	InstructionID       string    `db:"instruction_id" json:"instruction_id"`
	ObservedReductionKW *decimal  `db:"observed_reduction_kw" json:"observed_reduction_kw"`
	ReceivedAt          timestamp `db:"received_at" json:"received_at"`
	Status              string    `db:"status" json:"status"`
	TargetReductionKW   decimal   `db:"target_reduction_kw" json:"target_reduction_kw"`
	ValidFrom           timestamp `db:"valid_from" json:"valid_from"`
	ValidUntil          timestamp `db:"valid_until" json:"valid_until"`
}

type InstructionDetail struct {
	AllocationExclusions []Exclusion          `db:"-" json:"allocation_exclusions"`
	AllocationMode       *string              `db:"allocation_mode" json:"allocation_mode"`
	Commands             []InstructionCommand `db:"-" json:"commands"`
	DispatchedKW         decimal              `db:"dispatched_kw" json:"dispatched_kw"`
	InstructionID        string               `db:"instruction_id" json:"instruction_id"`
	ObservedReductionKW  *decimal             `db:"observed_reduction_kw" json:"observed_reduction_kw"`
	ReceivedAt           timestamp            `db:"received_at" json:"received_at"`
	Status               string               `db:"status" json:"status"`
	TargetReductionKW    decimal              `db:"target_reduction_kw" json:"target_reduction_kw"`
	ValidFrom            timestamp            `db:"valid_from" json:"valid_from"`
	ValidUntil           timestamp            `db:"valid_until" json:"valid_until"`
}

type InstructionCommand struct {
	AckedAt             *timestamp `db:"acked_at" json:"acked_at"`
	AssetID             string     `db:"asset_id" json:"asset_id"`
	CommandID           uuid.UUID  `db:"command_id" json:"command_id"`
	ExpectedKW          *decimal   `db:"expected_kw" json:"expected_kw"`
	ObservedReductionKW *decimal   `db:"observed_reduction_kw" json:"observed_reduction_kw"`
	ReductionKW         decimal    `db:"reduction_kw" json:"reduction_kw"`
	SentAt              *timestamp `db:"sent_at" json:"sent_at"`
	Status              string     `db:"status" json:"status"`
	Verdict             *string    `db:"verdict" json:"verdict"`
}

type Exclusion struct {
	AssetID string   `db:"asset_id" json:"asset_id"`
	Reasons []string `db:"reasons" json:"reasons"`
}

type RankingRow struct {
	Abnormal              []string   `db:"abnormal" json:"abnormal"`
	AssetID               string     `db:"asset_id" json:"asset_id"`
	CapacityKW            decimal    `db:"capacity_kw" json:"capacity_kw"`
	CumulativeReductionKW decimal    `db:"cumulative_reduction_kw" json:"cumulative_reduction_kw"`
	CurrentPowerKW        decimal    `db:"current_power_kw" json:"current_power_kw"`
	LastAckedAt           *timestamp `db:"last_acked_at" json:"last_acked_at"`
	LastCurtailedRoundAt  *timestamp `db:"last_curtailed_round_at" json:"last_curtailed_round_at"`
	RankOrder             *int32     `db:"rank_order" json:"rank_order"`
	TenantID              string     `db:"tenant_id" json:"tenant_id"`
	UpdatedAt             timestamp  `db:"updated_at" json:"updated_at"`
}

type Anomaly struct {
	Details     json.RawMessage `db:"details" json:"details"`
	Kind        string          `db:"kind" json:"kind"`
	RoutingKey  string          `db:"routing_key" json:"routing_key"`
	WindowEnd   timestamp       `db:"window_end" json:"window_end"`
	WindowStart timestamp       `db:"window_start" json:"window_start"`
}

type PlantDetail struct {
	AssetID        string            `db:"asset_id" json:"asset_id"`
	CapacityKW     decimal           `db:"capacity_kw" json:"capacity_kw"`
	Commands       []PlantCommand    `db:"-" json:"commands"`
	CurrentPowerKW decimal           `db:"current_power_kw" json:"current_power_kw"`
	Measurement    *Measurement      `db:"-" json:"measurement"`
	Profile        string            `db:"profile" json:"profile"`
	Ranking        *RankingRow       `db:"-" json:"ranking"`
	Reason         *AllocationReason `db:"-" json:"reason"`
	Series         []SeriesPoint     `db:"-" json:"series"`
	TenantID       string            `db:"tenant_id" json:"tenant_id"`
}

type PlantCommand struct {
	AckedAt             *timestamp `db:"acked_at" json:"acked_at"`
	AllocationMode      *string    `db:"allocation_mode" json:"allocation_mode"`
	AssetID             string     `db:"asset_id" json:"asset_id"`
	CommandID           uuid.UUID  `db:"command_id" json:"command_id"`
	ExpectedKW          *decimal   `db:"expected_kw" json:"expected_kw"`
	InstructionID       string     `db:"instruction_id" json:"instruction_id"`
	InstructionStatus   string     `db:"instruction_status" json:"instruction_status"`
	ObservedReductionKW *decimal   `db:"observed_reduction_kw" json:"observed_reduction_kw"`
	ReceivedAt          timestamp  `db:"received_at" json:"received_at"`
	ReductionKW         decimal    `db:"reduction_kw" json:"reduction_kw"`
	SentAt              *timestamp `db:"sent_at" json:"sent_at"`
	Status              string     `db:"status" json:"status"`
	TargetReductionKW   decimal    `db:"target_reduction_kw" json:"target_reduction_kw"`
	ValidFrom           timestamp  `db:"valid_from" json:"valid_from"`
	ValidUntil          timestamp  `db:"valid_until" json:"valid_until"`
	Verdict             *string    `db:"verdict" json:"verdict"`
}

type SeriesPoint struct {
	Minute  timestamp `db:"minute" json:"minute"`
	PowerKW *decimal  `db:"power_kw" json:"power_kw"`
}

type Measurement struct {
	BaselineAt      timestamp `db:"baseline_at" json:"baseline_at"`
	BaselinePowerKW *decimal  `db:"baseline_power_kw" json:"baseline_power_kw"`
	InstructionID   string    `db:"instruction_id" json:"instruction_id"`
	ObservedAt      timestamp `db:"observed_at" json:"observed_at"`
	ObservedPowerKW *decimal  `db:"observed_power_kw" json:"observed_power_kw"`
}

type AllocationReason struct {
	Code    string   `json:"code"`
	Reasons []string `json:"reasons,omitempty"`
}

type selectedInstruction struct {
	AllocationMode *string            `db:"allocation_mode"`
	Body           []byte             `db:"body"`
	CommandStatus  *string            `db:"command_status"`
	InstructionID  string             `db:"instruction_id"`
	ObservedAt     pgtype.Timestamptz `db:"observed_at"`
	Reasons        []string           `db:"reasons"`
	StartMinute    pgtype.Timestamptz `db:"start_minute"`
	Status         string             `db:"status"`
	ValidUntil     pgtype.Timestamptz `db:"valid_until"`
	Verdict        *string            `db:"verdict"`
}
