package main

import (
	"testing"
	"time"
)

func TestVerdict(t *testing.T) {
	posted := time.Now()
	after, before := posted.Add(time.Second), posted.Add(-time.Hour)
	two, one := 2, 1
	full := &Receipt{PostedAtMs: posted.UnixMilli(), Accepted: &two}
	all := map[string]struct{}{"e1": {}, "e2": {}}
	cases := []struct {
		name     string
		receipt  *Receipt
		claim    *time.Time
		archived map[string]struct{}
		want     string
	}{
		{"accepted, claimed after replay, archived", full, &after, all, verdictOK},
		{"no claim", full, nil, all, verdictMissing},
		{"event not in Parquet", full, &after, map[string]struct{}{"e1": {}}, verdictMissing},
		{"no receipt", nil, &after, all, verdictUnverified},
		{"duplicate receipt", &Receipt{PostedAtMs: posted.UnixMilli(), Duplicate: true}, &after, all, verdictUnverified},
		{"partial accept at replay", &Receipt{PostedAtMs: posted.UnixMilli(), Accepted: &one}, &after, all, verdictUnverified},
		{"claim predates replay", full, &before, all, verdictUnverified},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got, reason := verdict([]string{"e1", "e2"}, c.receipt, c.claim, c.archived); got != c.want {
				t.Fatalf("verdict = %s (%s), want %s", got, reason, c.want)
			}
		})
	}
}
