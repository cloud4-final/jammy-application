package allocate

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// milli truncates a decimal kW string toward zero, like int(Decimal * 1000).
func milli(t *testing.T, kw string) int64 {
	t.Helper()
	negative := strings.HasPrefix(kw, "-")
	whole, frac, _ := strings.Cut(strings.TrimPrefix(kw, "-"), ".")
	frac = (frac + "000")[:3]
	w, err := strconv.ParseInt(whole, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	f, err := strconv.ParseInt(frac, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if negative {
		return -(w*1000 + f)
	}
	return w*1000 + f
}

func format(milli int64) string {
	return fmt.Sprintf("%d.%03d", milli/1000, milli%1000)
}

func TestAllocationCases(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "contracts", "testdata", "allocation_cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		TargetKW string `json:"target_kw"`
		Assets   []struct {
			AssetID string `json:"asset_id"`
			PowerKW string `json:"power_kw"`
		} `json:"assets"`
		Expected       map[string]string `json:"expected"`
		ExpectedStatus string            `json:"expected_status"`
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		assets := make([]Asset, 0, len(tc.Assets))
		for _, a := range tc.Assets {
			assets = append(assets, Asset{a.AssetID, milli(t, a.PowerKW)})
		}
		got, status := Allocate(milli(t, tc.TargetKW), assets)
		formatted := map[string]string{}
		for id, value := range got {
			formatted[id] = format(value)
		}
		if fmt.Sprint(formatted) != fmt.Sprint(tc.Expected) || status != tc.ExpectedStatus {
			t.Fatalf("case %d: got %v %s, want %v %s", i, formatted, status, tc.Expected, tc.ExpectedStatus)
		}
	}
}

func TestAllocationNeverExceedsPower(t *testing.T) {
	assets := []Asset{{"a", 1001}, {"b", 2000}}
	got, _ := Allocate(2000, assets)
	for _, a := range assets {
		if got[a.ID] > a.CapacityMilli {
			t.Fatalf("%s got %d > %d", a.ID, got[a.ID], a.CapacityMilli)
		}
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 1000 {
		assets := make([]Asset, 1+rng.IntN(6))
		for i := range assets {
			assets[i] = Asset{strconv.Itoa(i), rng.Int64N(100000) - 1000}
		}
		got, _ := Allocate(rng.Int64N(500000), assets)
		for _, a := range assets {
			if got[a.ID] > max(a.CapacityMilli, 0) || got[a.ID] < 0 {
				t.Fatalf("asset %+v got %d", a, got[a.ID])
			}
		}
	}
}

func TestAllocationSumEqualsTarget(t *testing.T) {
	got, status := Allocate(1337, []Asset{{"a", 3000}, {"b", 2000}})
	if got["a"]+got["b"] != 1337 || status != "dispatched" {
		t.Fatalf("got %v %s", got, status)
	}
	rng := rand.New(rand.NewPCG(3, 4))
	for range 1000 {
		assets := make([]Asset, 1+rng.IntN(6))
		var total int64
		for i := range assets {
			assets[i] = Asset{strconv.Itoa(i), rng.Int64N(100000)}
			total += assets[i].CapacityMilli
		}
		if total == 0 {
			continue
		}
		target := rng.Int64N(total)
		got, status := Allocate(target, assets)
		var sum int64
		for _, v := range got {
			sum += v
		}
		if sum != target || status != "dispatched" {
			t.Fatalf("target %d assets %v got %v (%d) %s", target, assets, got, sum, status)
		}
	}
}

func TestAllocationLargeValuesNoOverflow(t *testing.T) {
	const target = 99999999999999 // 99999999999.999 kW
	assets := []Asset{{"a", 99999999999999}, {"b", 99999999999999}, {"c", 1}}
	got, status := Allocate(target, assets)
	if status != "dispatched" || got["a"]+got["b"]+got["c"] != target {
		t.Fatalf("got %v %s", got, status)
	}
	if got["a"] != 49999999999999 || got["b"] != 49999999999999 || got["c"] != 1 {
		t.Fatalf("unexpected split %v", got)
	}
}
