package main

import "time"

const (
	solarCurtail     = "solar_curtail"
	storageCharge    = "ess_charge"
	storageDischarge = "ess_discharge"
	loadShift        = "datacenter_load_shift"
)

// Instruction is the simulator's opt-in control contract. The existing solar
// instruction endpoint keeps its current request and response types.
type Instruction struct {
	ID              string    `json:"instruction_id"`
	Kind            string    `json:"kind"`
	AssetID         string    `json:"asset_id"`
	ValidFrom       time.Time `json:"valid_from"`
	ValidUntil      time.Time `json:"valid_until"`
	RunAt           time.Time `json:"run_at"`
	DurationMinutes int       `json:"duration_minutes,omitempty"`
	PowerKW         float64   `json:"power_kw,omitempty"`
	JobID           string    `json:"job_id,omitempty"`
}

type Delivery struct {
	Instruction Instruction `json:"instruction"`
	At          time.Time   `json:"at"`
	Site        string      `json:"site"`
	Epoch       int         `json:"epoch"`
	Approved    bool        `json:"approved"`
}

type Lease struct {
	At    time.Time `json:"at"`
	Site  string    `json:"site"`
	Epoch int       `json:"epoch"`
}

type Slot struct {
	SolarKW         float64 `json:"solar_kw"`
	LoadKW          float64 `json:"load_kw"`
	ForecastSolarKW float64 `json:"forecast_solar_kw"`
	ForecastLoadKW  float64 `json:"forecast_load_kw"`
}

type Storage struct {
	AssetID       string  `json:"asset_id"`
	CapacityKWh   float64 `json:"capacity_kwh"`
	MaxPowerKW    float64 `json:"max_power_kw"`
	InitialSocPct float64 `json:"initial_soc_pct"`
	MinSocPct     float64 `json:"min_soc_pct"`
	MaxSocPct     float64 `json:"max_soc_pct"`
}

type Job struct {
	ID              string    `json:"id"`
	AssetID         string    `json:"asset_id"`
	OriginalStart   time.Time `json:"original_start"`
	EarliestStart   time.Time `json:"earliest_start"`
	Deadline        time.Time `json:"deadline"`
	DurationMinutes int       `json:"duration_minutes"`
	PowerKW         float64   `json:"power_kw"`
}

type Scenario struct {
	TenantID        string     `json:"tenant_id"`
	Start           time.Time  `json:"start"`
	SlotMinutes     int        `json:"slot_minutes"`
	SolarAssetID    string     `json:"solar_asset_id"`
	ForecastVersion string     `json:"forecast_version"`
	Storage         Storage    `json:"storage"`
	Jobs            []Job      `json:"jobs"`
	Slots           []Slot     `json:"slots"`
	Leases          []Lease    `json:"leases"`
	Deliveries      []Delivery `json:"deliveries"`
}

type DeliveryEvidence struct {
	ID    string    `json:"instruction_id"`
	Site  string    `json:"site"`
	Epoch int       `json:"epoch"`
	At    time.Time `json:"at"`
	Ack   string    `json:"ack"`
}

type Result struct {
	InstructionID  string    `json:"instruction_id"`
	Kind           string    `json:"kind"`
	AssetID        string    `json:"asset_id"`
	Decision       string    `json:"decision"`
	ValidFrom      time.Time `json:"valid_from"`
	ValidUntil     time.Time `json:"valid_until"`
	EffectiveStart time.Time `json:"effective_start"`
	EffectiveEnd   time.Time `json:"effective_end"`
	RequestedKW    float64   `json:"requested_kw"`
	ObservedKW     float64   `json:"observed_kw"`
	EnergyKWh      *float64  `json:"energy_kwh,omitempty"`
	FinalSocPct    *float64  `json:"final_soc_pct,omitempty"`
	JobID          string    `json:"job_id,omitempty"`
	DeadlineMet    *bool     `json:"deadline_met,omitempty"`
}

type Recommendation struct {
	JobID                      string    `json:"job_id"`
	Start                      time.Time `json:"start"`
	BaselinePeakKW             float64   `json:"baseline_peak_kw"`
	RecommendedPeakKW          float64   `json:"recommended_peak_kw"`
	SimulatedBaselinePeakKW    float64   `json:"simulated_baseline_peak_kw"`
	SimulatedRecommendedPeakKW float64   `json:"simulated_recommended_peak_kw"`
	ApprovalRequired           bool      `json:"approval_required"`
	ForecastVersion            string    `json:"forecast_version"`
	DeadlineMet                bool      `json:"deadline_met"`
}

type Report struct {
	SchemaVersion   int                `json:"schema_version"`
	Month           string             `json:"month"`
	SampleOnly      bool               `json:"sample_only"`
	Results         []Result           `json:"operating_results"`
	Deliveries      []DeliveryEvidence `json:"delivery_evidence"`
	Recommendations []Recommendation   `json:"recommendations"`
}

type TenantReport struct {
	TenantID string `json:"tenant_id"`
	Report   Report `json:"report"`
}
