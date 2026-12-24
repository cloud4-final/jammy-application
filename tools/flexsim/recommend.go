package main

import (
	"math"
	"time"
)

// Each recommendation holds all other jobs at their existing starts. The
// recommendation does not change the schedule or approve an instruction.
func (s *state) recommend(job Job) Recommendation {
	duration := job.DurationMinutes / s.data.SlotMinutes
	baseline, _ := s.index(job.OriginalStart)
	earliest, _ := s.index(job.EarliestStart)
	latest := min(len(s.data.Slots)-duration, int(job.Deadline.Sub(s.data.Start)/s.slot)-duration)

	forecast := make([]float64, len(s.data.Slots))
	observed := make([]float64, len(s.data.Slots))
	for i, slot := range s.data.Slots {
		forecast[i] = slot.ForecastLoadKW - slot.ForecastSolarKW
		observed[i] = slot.LoadKW - slot.SolarKW
	}
	for _, other := range s.data.Jobs {
		if other.ID == job.ID {
			continue
		}
		start, _ := s.index(other.OriginalStart)
		for i := start; i < start+other.DurationMinutes/s.data.SlotMinutes; i++ {
			forecast[i] += other.PowerKW
			observed[i] += other.PowerKW
		}
	}
	peak := func(net []float64, start int) float64 {
		var result float64
		for i, power := range net {
			if i >= start && i < start+duration {
				power += job.PowerKW
			}
			result = math.Max(result, power)
		}
		return result
	}

	baselinePeak := peak(forecast, baseline)
	bestStart, bestPeak := baseline, baselinePeak
	for start := earliest; start <= latest; start++ {
		if candidate := peak(forecast, start); candidate < bestPeak {
			bestStart, bestPeak = start, candidate
		}
	}

	return Recommendation{
		JobID: job.ID, Start: s.data.Start.Add(s.slot * time.Duration(bestStart)),
		BaselinePeakKW: baselinePeak, RecommendedPeakKW: bestPeak,
		SimulatedBaselinePeakKW:    peak(observed, baseline),
		SimulatedRecommendedPeakKW: peak(observed, bestStart),
		ForecastVersion:            s.data.ForecastVersion, DeadlineMet: bestStart <= latest,
		ApprovalRequired: true,
	}
}
