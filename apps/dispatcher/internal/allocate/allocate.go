// Package allocate splits a target reduction across assets in integer milli-kilowatts.
package allocate

import (
	"math/bits"
	"sort"
)

type Asset struct {
	ID            string
	CapacityMilli int64
}

// Allocate returns each asset's share and the instruction status that share implies.
// Shares are proportional to capacity; leftover units go to the largest remainders.
func Allocate(targetMilli int64, assets []Asset) (map[string]int64, string) {
	capacity := make(map[string]uint64, len(assets))
	var total uint64
	for _, asset := range assets {
		value := uint64(max(asset.CapacityMilli, 0))
		total += value - capacity[asset.ID]
		capacity[asset.ID] = value
	}
	target := uint64(max(targetMilli, 0))
	out := make(map[string]int64, len(capacity))
	if target >= total {
		for id, value := range capacity {
			out[id] = int64(value)
		}
		status := "partially_dispatched"
		if total > 0 && target == total {
			status = "dispatched"
		}
		return out, status
	}

	type share struct {
		id             string
		base, rem, cap uint64
	}
	shares := make([]share, 0, len(capacity))
	var assigned uint64
	for id, value := range capacity {
		// target*value can exceed 64 bits; the quotient is below value, so it fits.
		hi, lo := bits.Mul64(target, value)
		base, rem := bits.Div64(hi, lo, total)
		shares = append(shares, share{id, base, rem, value})
		assigned += base
	}
	sort.Slice(shares, func(i, j int) bool {
		a, b := shares[i], shares[j]
		if a.rem != b.rem {
			return a.rem > b.rem
		}
		if a.cap != b.cap {
			return a.cap > b.cap
		}
		return a.id < b.id
	})
	remaining := target - assigned
	for i, s := range shares {
		extra := uint64(0)
		if uint64(i) < remaining {
			extra = 1
		}
		out[s.id] = int64(s.base + extra)
	}
	return out, "dispatched"
}
