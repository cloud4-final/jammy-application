package main

import (
	"fmt"
	"math"
	"time"
)

type state struct {
	data        Scenario
	slot        time.Duration
	solar       []float64
	solarBooked []bool
	storage     []float64
	jobs        map[string]Job
	startByJob  map[string]int
	shifted     map[string]bool
}

type execution struct {
	instruction Instruction
	start, end  int
}

func (s *state) index(at time.Time) (int, bool) {
	distance := at.Sub(s.data.Start)
	return int(distance / s.slot), distance >= 0 && distance%s.slot == 0 &&
		distance/s.slot < time.Duration(len(s.data.Slots))
}

func simulate(s Scenario) (Report, error) {
	state, err := newState(s)
	if err != nil {
		return Report{}, err
	}
	report := Report{
		SchemaVersion: 1, SampleOnly: true,
		Month:   s.Start.In(time.FixedZone("KST", 9*3600)).Format("2006-01"),
		Results: []Result{}, Deliveries: []DeliveryEvidence{}, Recommendations: []Recommendation{},
	}
	accepted := make(map[string]Instruction)
	var performed []execution
	previous := time.Time{}
	for _, delivery := range s.Deliveries {
		if delivery.At.IsZero() || delivery.At.Before(previous) {
			return Report{}, fmt.Errorf("deliveries must have ordered timestamps")
		}
		previous = delivery.At
		ack := "acked"
		instruction := delivery.Instruction
		lease := state.leaseAt(delivery.At)
		old, duplicate := accepted[instruction.ID]
		switch {
		case !delivery.Approved:
			ack = "approval_required"
		case lease.Epoch == 0 || lease.Epoch != delivery.Epoch || lease.Site != delivery.Site:
			ack = "stale_epoch"
		case !delivery.At.Before(instruction.ValidUntil):
			ack = "expired"
		case duplicate && !sameInstruction(old, instruction):
			ack = "conflicting_instruction"
		case duplicate:
			ack = "duplicate"
		default:
			item, reason := state.apply(instruction, delivery.At)
			if reason == "" {
				accepted[instruction.ID] = instruction
				performed = append(performed, item)
			} else {
				ack = reason
			}
		}
		report.Deliveries = append(report.Deliveries, DeliveryEvidence{
			ID: instruction.ID, Site: delivery.Site, Epoch: delivery.Epoch, At: delivery.At, Ack: ack,
		})
	}
	for _, item := range performed {
		report.Results = append(report.Results, state.measure(item))
	}
	for _, job := range s.Jobs {
		report.Recommendations = append(report.Recommendations, state.recommend(job))
	}
	return report, nil
}

func newState(s Scenario) (*state, error) {
	if s.TenantID == "" || s.SolarAssetID == "" || s.Start.IsZero() || s.SlotMinutes < 1 ||
		s.SlotMinutes > 60 || len(s.Slots) == 0 || len(s.Slots) > 10080 || s.ForecastVersion == "" {
		return nil, fmt.Errorf("scenario needs a tenant, time grid, readings, solar asset and forecast version")
	}
	for _, slot := range s.Slots {
		if !nonnegative(slot.SolarKW, slot.LoadKW, slot.ForecastSolarKW, slot.ForecastLoadKW) {
			return nil, fmt.Errorf("invalid scenario power")
		}
	}
	storage := s.Storage
	if !nonnegative(storage.CapacityKWh, storage.MaxPowerKW, storage.InitialSocPct, storage.MinSocPct, storage.MaxSocPct) ||
		storage.AssetID == "" || storage.AssetID == s.SolarAssetID || storage.CapacityKWh == 0 || storage.MaxPowerKW == 0 ||
		storage.MinSocPct > storage.InitialSocPct || storage.InitialSocPct > storage.MaxSocPct || storage.MaxSocPct > 100 {
		return nil, fmt.Errorf("invalid ESS ratings or SoC bounds")
	}
	var previous Lease
	for _, lease := range s.Leases {
		if (lease.Site != "A" && lease.Site != "B") || lease.At.IsZero() || lease.Epoch <= previous.Epoch ||
			!lease.At.After(previous.At) {
			return nil, fmt.Errorf("leases must have strictly increasing epochs and timestamps")
		}
		previous = lease
	}
	if len(s.Leases) == 0 {
		return nil, fmt.Errorf("at least one lease is required")
	}
	out := &state{
		data: s, slot: time.Duration(s.SlotMinutes) * time.Minute,
		solar: make([]float64, len(s.Slots)), storage: make([]float64, len(s.Slots)),
		solarBooked: make([]bool, len(s.Slots)),
		jobs:        make(map[string]Job), startByJob: make(map[string]int), shifted: make(map[string]bool),
	}
	for _, job := range s.Jobs {
		start, valid := out.index(job.OriginalStart)
		_, earliest := out.index(job.EarliestStart)
		_, exists := out.jobs[job.ID]
		if !valid || !earliest || job.ID == "" || job.AssetID == "" || job.AssetID == storage.AssetID ||
			job.AssetID == s.SolarAssetID || exists || !nonnegative(job.PowerKW) || job.PowerKW == 0 ||
			job.DurationMinutes < 1 || job.DurationMinutes > len(s.Slots)*s.SlotMinutes ||
			job.DurationMinutes%s.SlotMinutes != 0 ||
			start+job.DurationMinutes/s.SlotMinutes > len(s.Slots) || job.Deadline.IsZero() ||
			job.OriginalStart.Before(job.EarliestStart) ||
			job.OriginalStart.Add(time.Duration(job.DurationMinutes)*time.Minute).After(job.Deadline) {
			return nil, fmt.Errorf("invalid job schedule: %s", job.ID)
		}
		out.jobs[job.ID], out.startByJob[job.ID] = job, start
	}
	return out, nil
}

func nonnegative(values ...float64) bool {
	for _, v := range values {
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

func sameInstruction(a, b Instruction) bool {
	return a.ID == b.ID && a.Kind == b.Kind && a.AssetID == b.AssetID &&
		a.ValidFrom.Equal(b.ValidFrom) && a.ValidUntil.Equal(b.ValidUntil) &&
		a.RunAt.Equal(b.RunAt) && a.DurationMinutes == b.DurationMinutes &&
		a.PowerKW == b.PowerKW && a.JobID == b.JobID
}

func (s *state) leaseAt(at time.Time) Lease {
	var current Lease
	for _, lease := range s.data.Leases {
		if lease.At.After(at) {
			break
		}
		current = lease
	}
	return current
}

func (s *state) apply(instruction Instruction, received time.Time) (execution, string) {
	start, valid := s.index(instruction.RunAt)
	if !valid || instruction.ID == "" || instruction.AssetID == "" || instruction.ValidFrom.IsZero() ||
		!instruction.ValidFrom.Before(instruction.ValidUntil) || received.Before(instruction.ValidFrom) ||
		instruction.RunAt.Before(received) {
		return execution{}, "invalid_window"
	}
	length := instruction.DurationMinutes
	if instruction.Kind == loadShift {
		job, ok := s.jobs[instruction.JobID]
		if !ok || job.AssetID != instruction.AssetID || instruction.PowerKW != 0 || length != 0 {
			return execution{}, "invalid_job"
		}
		if s.shifted[job.ID] || !received.Before(job.OriginalStart) || instruction.RunAt.Before(job.EarliestStart) ||
			instruction.RunAt.Add(time.Duration(job.DurationMinutes)*time.Minute).After(job.Deadline) {
			return execution{}, "job_deadline_or_already_running"
		}
		length = job.DurationMinutes
	} else if !nonnegative(instruction.PowerKW) || instruction.PowerKW == 0 || instruction.JobID != "" {
		return execution{}, "invalid_power"
	}
	if length < 1 || length%s.data.SlotMinutes != 0 || length/s.data.SlotMinutes > len(s.data.Slots)-start ||
		instruction.RunAt.Add(time.Duration(length)*time.Minute).After(instruction.ValidUntil) {
		return execution{}, "invalid_duration"
	}
	end := start + length/s.data.SlotMinutes
	switch instruction.Kind {
	case solarCurtail:
		if instruction.AssetID != s.data.SolarAssetID {
			return execution{}, "wrong_asset"
		}
		for _, booked := range s.solarBooked[start:end] {
			if booked {
				return execution{}, "overlapping_command"
			}
		}
		for i := start; i < end; i++ {
			s.solarBooked[i] = true
			s.solar[i] = -math.Min(s.data.Slots[i].SolarKW, instruction.PowerKW)
		}
	case storageCharge, storageDischarge:
		if instruction.AssetID != s.data.Storage.AssetID || instruction.PowerKW > s.data.Storage.MaxPowerKW {
			return execution{}, "storage_power_limit"
		}
		values := append([]float64(nil), s.storage...)
		power := instruction.PowerKW
		if instruction.Kind == storageCharge {
			power = -power
		}
		for i := start; i < end; i++ {
			if values[i] != 0 {
				return execution{}, "overlapping_command"
			}
			values[i] = power
		}
		for _, soc := range s.storageLevels(values) {
			if soc < s.data.Storage.MinSocPct-1e-9 || soc > s.data.Storage.MaxSocPct+1e-9 {
				return execution{}, "storage_soc_limit"
			}
		}
		s.storage = values
	case loadShift:
		s.startByJob[instruction.JobID] = start
		s.shifted[instruction.JobID] = true
	default:
		return execution{}, "unknown_instruction"
	}
	return execution{instruction: instruction, start: start, end: end}, ""
}

func (s *state) storageLevels(values []float64) []float64 {
	levels := make([]float64, len(values)+1)
	levels[0] = s.data.Storage.InitialSocPct
	for i, v := range values {
		levels[i+1] = levels[i] - v*s.slot.Hours()/s.data.Storage.CapacityKWh*100
	}
	return levels
}

func (s *state) measure(e execution) Result {
	i := e.instruction
	result := Result{
		InstructionID: i.ID, Kind: i.Kind, AssetID: i.AssetID, Decision: "compliant",
		ValidFrom: i.ValidFrom, ValidUntil: i.ValidUntil, EffectiveStart: i.RunAt,
		EffectiveEnd: s.data.Start.Add(time.Duration(e.end) * s.slot), RequestedKW: i.PowerKW,
	}
	switch i.Kind {
	case solarCurtail:
		for _, p := range s.solar[e.start:e.end] {
			result.ObservedKW += -p / float64(e.end-e.start)
		}
		if result.ObservedKW < result.RequestedKW-1e-9 {
			result.Decision = "non_compliant"
		}
	case storageCharge, storageDischarge:
		for _, p := range s.storage[e.start:e.end] {
			result.ObservedKW += math.Abs(p) / float64(e.end-e.start)
		}
		energy := result.ObservedKW * float64(e.end-e.start) * s.slot.Hours()
		soc := s.storageLevels(s.storage)[e.end]
		result.EnergyKWh, result.FinalSocPct = &energy, &soc
	case loadShift:
		job := s.jobs[i.JobID]
		result.JobID, result.RequestedKW, result.ObservedKW = job.ID, job.PowerKW, job.PowerKW
		onTime := !result.EffectiveEnd.After(job.Deadline)
		result.DeadlineMet = &onTime
	}
	return result
}
