package compliance

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/testdb"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

func TestComplianceToleranceConfig(t *testing.T) {
	for value, ok := range map[string]bool{
		"0.05": true, "0.12": true, "1": true, "1.000": true, "0.5": true,
		"0": false, "0.000": false, "1.01": false, "2": false, "NaN": false, "-0.1": false,
		".5": false, "0.": false, "01": false, "": false, "1e-2": false,
	} {
		got, err := ParseTolerance(value)
		if ok != (err == nil) || (ok && got != value) {
			t.Fatalf("ParseTolerance(%q) = %q, %v", value, got, err)
		}
		if err != nil && err.Error() != "invalid COMPLIANCE_TOLERANCE" {
			t.Fatalf("error %v", err)
		}
	}
}

func TestComplianceVerdict(t *testing.T) {
	_, pool := testdb.New(t)
	ctx := context.Background()
	for _, tc := range []struct {
		observed  *float64
		verdict   string
		reduction string
	}{{ptr(30.5), "met", "9.500"}, {ptr(30.6), "not_met", "9.400"}, {nil, "no_data", "0.000"}} {
		instructionID, assetID := uuid.NewString(), uuid.NewString()
		minute := time.Now().UTC().Truncate(time.Minute).Add(-10 * time.Minute)
		if _, err := pool.Exec(ctx, `INSERT INTO jammy.instructions
			(instruction_id,body,body_sha256,target_reduction_kw,valid_from,valid_until,status,source)
			VALUES ($1,'{}',$2,10,$3,$4,'dispatched','https')`,
			instructionID, fmt.Sprintf("%064d", 0), minute.Add(15*time.Second), minute.Add(9*time.Minute)); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO jammy.commands
			(command_id,instruction_id,asset_id,reduction_kw,generation,epoch,status)
			VALUES ($1,$2,$3,10,1,0,'acked')`, uuid.NewString(), instructionID, assetID); err != nil {
			t.Fatal(err)
		}
		samples := map[time.Time]float64{minute.Add(-time.Minute): 40, minute.Add(2 * time.Minute): 10}
		if tc.observed != nil {
			samples[minute.Add(3*time.Minute)] = *tc.observed
		}
		for at, value := range samples {
			if _, err := pool.Exec(ctx, `INSERT INTO jammy.summary_1m (profile,routing_key,minute,count,sum,min,max)
				VALUES ('solar',$1,$2,2,$3,$4,$4)`, assetID, at, value*2, value); err != nil {
				t.Fatal(err)
			}
		}
		var got Verdicts
		if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) (err error) {
			got, err = Check(ctx, tx, 120, "0.05")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		want := Verdicts{}
		switch tc.verdict {
		case "met":
			want.Met = 1
		case "not_met":
			want.NotMet = 1
		case "no_data":
			want.NoData = 1
		}
		if got != want {
			t.Fatalf("verdict counts %+v, want %+v", got, want)
		}
		// A second check finds nothing new to record.
		if again, err := checkAgain(ctx, pool); err != nil || again != (Verdicts{}) {
			t.Fatalf("second check %+v, %v", again, err)
		}
		var expected, reduction, verdict string
		if err := pool.QueryRow(ctx, `SELECT expected_kw::text, observed_reduction_kw::text, verdict FROM jammy.compliance
			WHERE instruction_id=$1 AND asset_id=$2`, instructionID, assetID).Scan(&expected, &reduction, &verdict); err != nil {
			t.Fatal(err)
		}
		if expected != "10.000" || reduction != tc.reduction || verdict != tc.verdict {
			t.Fatalf("got %s %s %s, want 10.000 %s %s", expected, reduction, verdict, tc.reduction, tc.verdict)
		}
	}
}

func ptr(f float64) *float64 { return &f }

func checkAgain(ctx context.Context, pool *pgxpool.Pool) (got Verdicts, err error) {
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) (err error) {
		got, err = Check(ctx, tx, 120, "0.05")
		return err
	})
	return got, err
}
