package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/google/uuid"
)

const instructions = "/v1/instructions"

type instructionPayload struct {
	ID          string   `json:"instruction_id"`
	Reduction   string   `json:"target_reduction_kw"`
	From        string   `json:"valid_from"`
	Until       string   `json:"valid_until"`
	RoutingKeys []string `json:"routing_keys,omitempty"`
}

func instructionBody(t *testing.T, id, reduction string, assets []string, now time.Time) []byte {
	t.Helper()
	b, err := json.Marshal(instructionPayload{id, reduction, utc(now.Add(-10 * time.Second)), utc(now.Add(5 * time.Minute)), assets})
	noError(t, err)
	return b
}

func (s *stack) signed(method, base, path string, body []byte) (response, error) {
	return request(s.ctx, s.http, method, base+path, body, s.signedHeaders(time.Now().Unix(), method, path, body))
}

func (s *stack) submit(t *testing.T, body []byte) response {
	t.Helper()
	r, err := s.signed(http.MethodPost, s.instruction, instructions, body)
	noError(t, err)
	return r
}

type instructionDetail struct {
	Status   string
	Commands []struct {
		Asset     string `json:"asset_id"`
		Reduction string `json:"reduction_kw"`
		Status    string
		SentAt    *string `json:"sent_at"`
		AckedAt   *string `json:"acked_at"`
	}
}

func (s *stack) instructionDetail(id string) (instructionDetail, error) {
	var detail instructionDetail
	r, err := s.signed(http.MethodGet, s.instruction, instructions+"/"+id, nil)
	if err != nil {
		return detail, err
	}
	if r.status != 200 {
		return detail, fmt.Errorf("get instruction %s: HTTP %d: %s", id, r.status, r.body)
	}
	err = json.Unmarshal(r.body, &detail)
	return detail, err
}

func (s *stack) seedSolarAssets(t *testing.T, run string, assets map[string]float64) []string {
	t.Helper()
	now := time.Now().UTC()
	var keys []string
	for key := range assets {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var events []*pb.Event
	for i, key := range keys {
		_, err := s.db.Exec(s.ctx, `INSERT INTO jammy.assets (asset_id,tenant_id,profile,capacity_kw)
			VALUES ($1,$2,'solar',100.000) ON CONFLICT (asset_id) DO UPDATE SET capacity_kw=100.000`, key, "tenant-"+run)
		noError(t, err)
		if s.controlOnly {
			_, err := s.db.Exec(s.ctx, `INSERT INTO jammy.latest_state (routing_key,profile,primary_value,event_time,updated_at)
			VALUES ($1,'solar',$2,$3,now()) ON CONFLICT (routing_key) DO UPDATE SET
			primary_value=EXCLUDED.primary_value,event_time=EXCLUDED.event_time,updated_at=EXCLUDED.updated_at`, key, assets[key], now)
			noError(t, err)
		} else {
			events = append(events, event(t, fmt.Sprintf("e2e-%s-seed-%d", run, i), key, "solar", now.UnixMilli(), assets[key], nil))
		}
	}
	if !s.controlOnly {
		r, err := postBatch(s.ctx, s.http, s.ingest, batch(t, "seed-"+run, events, true), protobuf, "zstd")
		if err != nil {
			t.Fatalf("ingest-a1 at %s: %v (set E2E_CONTROL_ONLY=1 to seed jammy.latest_state directly)", s.ingest, err)
		}
		status(t, r, 202)
		got := decode[receipt](t, r.body)
		check(t, got.Accepted == len(keys), "seed accepted %d of %d: %s", got.Accepted, len(keys), r.body)
		poll(t, 30*time.Second, 500*time.Millisecond, "latest_state seeded for solar assets", func() (bool, error) {
			var count int
			err := s.db.QueryRow(s.ctx, "SELECT COUNT(*) FROM jammy.latest_state WHERE routing_key=ANY($1)", keys).Scan(&count)
			return count == len(keys), err
		})
	}
	return keys
}

func TestInstructionToCommandsAcked(t *testing.T) {
	s := newStack(t, "", true)
	vectors := decode[[]struct {
		Secret, Method, Path, Body string
		Timestamp                  int64
		Signature                  string `json:"expected_signature"`
	}](t, mustRead(t, filepath.Join(testdata, "hmac_cases.json")))
	for i, v := range vectors {
		got := sign(v.Secret, v.Timestamp, v.Method, v.Path, []byte(v.Body))
		check(t, got == v.Signature, "HMAC vector %d: got %s, want %s", i, got, v.Signature)
	}
	run := tag()
	a1, a2 := "e2e-"+run+"-solar-1", "e2e-"+run+"-solar-2"
	assets := s.seedSolarAssets(t, run, map[string]float64{a1: 40, a2: 60})
	id := "e2e-inst-" + run
	body := instructionBody(t, id, "25.000", assets, time.Now())
	r := s.submit(t, body)
	status(t, r, 202)
	check(t, decode[instructionDetail](t, r.body).Status == "accepted", "unexpected submit response: %s", r.body)
	status(t, s.submit(t, body), 200)
	var detail instructionDetail
	poll(t, 30*time.Second, 500*time.Millisecond, "instruction status == dispatched", func() (bool, error) {
		var err error
		detail, err = s.instructionDetail(id)
		return detail.Status == "dispatched", err
	})
	check(t, len(detail.Commands) == 2, "expected two commands: %+v", detail.Commands)
	want := map[string]string{a1: "10.000", a2: "15.000"}
	for _, command := range detail.Commands {
		check(t, command.Status == "acked" && command.Reduction == want[command.Asset], "unexpected command %+v", command)
		if command.Asset == a1 {
			check(t, command.SentAt != nil && command.AckedAt != nil, "missing sent or ack time: %+v", command)
		}
		delete(want, command.Asset)
	}
}

type leader struct {
	generation int64
	holder     string
}

func (s *stack) leader() (leader, error) {
	var l leader
	err := s.db.QueryRow(s.ctx, "SELECT generation, holder FROM jammy.leader_generation WHERE name = 'dispatcher'").Scan(&l.generation, &l.holder)
	return l, err
}

func TestDispatcherLeaderFailoverNoDuplicateCommands(t *testing.T) {
	s := newStack(t, "split", true)
	d1, d2 := s.container(t, "dispatcher-1"), s.container(t, "dispatcher-2")
	hosts := map[string]string{"dispatcher-1": d1, "dispatcher-2": d2}
	for _, id := range []string{d1, d2} {
		h, err := docker(s.ctx, "inspect", "--format", "{{.Config.Hostname}}", id)
		noError(t, err)
		hosts[h] = id
	}
	oldLeader := s.waitLeader(t)
	var oldLease lease
	poll(t, 20*time.Second, 500*time.Millisecond, "initial DynamoDB site lease", func() (bool, error) {
		var err error
		oldLease, err = getLease(s.ctx, s.config, s.ddb)
		return oldLease.holder != "", err
	})
	check(t, oldLease.holder == s.siteID, "lease holder %q, want %q", oldLease.holder, s.siteID)
	id, assets := s.submitForRestart(t, "fo")
	cid, ok := hosts[oldLeader.holder]
	check(t, ok, "unknown dispatcher leader %q", oldLeader.holder)
	kill(t, cid)
	s.waitDispatch(t, id, len(assets), func(l leader) bool { return l.generation > oldLeader.generation && l.holder != oldLeader.holder })
	got, err := getLease(s.ctx, s.config, s.ddb)
	noError(t, err)
	check(t, got == oldLease, "site lease changed from %+v to %+v", oldLease, got)
}

func TestDispatcherRestartNoDuplicateCommands(t *testing.T) {
	s := newStack(t, "mvp", true)
	cid := s.container(t, "dispatcher-1")
	old := s.waitLeader(t)
	id, assets := s.submitForRestart(t, "rst")
	kill(t, cid)
	start(t, s.ctx, cid)
	s.waitDispatch(t, id, len(assets), func(l leader) bool { return l.generation >= old.generation+1 })
	got, err := s.leader()
	noError(t, err)
	check(t, got.generation == old.generation+1, "generation %d, want %d", got.generation, old.generation+1)
}

func (s *stack) waitLeader(t *testing.T) leader {
	t.Helper()
	var found leader
	poll(t, 20*time.Second, 500*time.Millisecond, "initial dispatcher leader", func() (bool, error) {
		var err error
		found, err = s.leader()
		return found.holder != "", err
	})
	return found
}

func (s *stack) submitForRestart(t *testing.T, kind string) (string, []string) {
	t.Helper()
	run := tag()
	assets := make(map[string]float64)
	for i := range 6 {
		assets[fmt.Sprintf("e2e-%s-%s-%d", run, kind, i)] = 50
	}
	keys := s.seedSolarAssets(t, run, assets)
	id := "e2e-" + kind + "-" + run
	status(t, s.submit(t, instructionBody(t, id, "60.000", keys, time.Now())), 202)
	return id, keys
}

func (s *stack) waitDispatch(t *testing.T, id string, want int, tookOver func(leader) bool) {
	t.Helper()
	var detail instructionDetail
	poll(t, 45*time.Second, 500*time.Millisecond, "dispatcher takeover and dispatched instruction", func() (bool, error) {
		got, err := s.leader()
		if err != nil || !tookOver(got) {
			return false, err
		}
		detail, err = s.instructionDetail(id)
		return detail.Status == "dispatched", err
	})
	check(t, len(detail.Commands) == want, "got %d commands, want %d", len(detail.Commands), want)
	for _, command := range detail.Commands {
		check(t, command.Status == "acked", "unexpected command: %+v", command)
	}
	var total, distinct int
	noError(t, s.db.QueryRow(s.ctx, `SELECT COUNT(*),COUNT(DISTINCT (instruction_id,asset_id))
		FROM jammy.commands WHERE instruction_id=$1`, id).Scan(&total, &distinct))
	check(t, total == want && distinct == want, "command rows %d total and %d distinct, want %d each", total, distinct, want)
}

func TestStaleEpochCommandRejected(t *testing.T) {
	s := newStack(t, "", true)
	run := tag()
	asset := "e2e-" + run + "-stale"
	s.seedSolarAssets(t, run, map[string]float64{asset: 50})
	for i, epoch := range []int{999999, 999998} {
		body, err := json.Marshal(map[string]any{
			"command_id": uuid.NewString(), "instruction_id": fmt.Sprintf("e2e-epoch-%d-%s", epoch, run),
			"asset_id": asset, "reduction_kw": "1.000", "generation": 1, "epoch": epoch,
			"valid_until": utc(time.Now().Add(5 * time.Minute)),
		})
		noError(t, err)
		r, err := request(s.ctx, s.http, http.MethodPost, s.plantsim+"/v1/commands", body, http.Header{"Content-Type": {"application/json"}})
		noError(t, err)
		status(t, r, []int{200, 409}[i])
	}
	id := "e2e-stale-inst-" + run
	status(t, s.submit(t, instructionBody(t, id, "5.000", []string{asset}, time.Now())), 202)
	var detail instructionDetail
	poll(t, 30*time.Second, 500*time.Millisecond, "command status == stale_epoch", func() (bool, error) {
		var err error
		detail, err = s.instructionDetail(id)
		return len(detail.Commands) > 0 && detail.Commands[0].Status == "stale_epoch", err
	})
	check(t, detail.Commands[0].Asset == asset, "unexpected stale asset: %+v", detail.Commands[0])
}

func TestInstructionAPINegativeCases(t *testing.T) {
	s := newStack(t, "", true)
	run := tag()
	id := "e2e-neg-" + run
	keys := []string{"e2e-neg-dummy-" + run}
	now := time.Now()
	body := instructionBody(t, id, "5.000", keys, now)
	t.Run("bad_signature", func(t *testing.T) {
		h := s.signedHeaders(now.Unix(), http.MethodPost, instructions, body)
		h.Set("X-Jammy-Signature", strings.Repeat("0", 64))
		r, err := request(s.ctx, s.http, http.MethodPost, s.instruction+instructions, body, h)
		noError(t, err)
		problem(t, r, 401, "bad_signature")
	})
	t.Run("stale_timestamp", func(t *testing.T) {
		h := s.signedHeaders(now.Unix()-600, http.MethodPost, instructions, body)
		r, err := request(s.ctx, s.http, http.MethodPost, s.instruction+instructions, body, h)
		noError(t, err)
		problem(t, r, 401, "stale_timestamp")
	})
	t.Run("not_found", func(t *testing.T) {
		r, err := s.signed(http.MethodGet, s.instruction, instructions+"/nonexistent-"+run, nil)
		noError(t, err)
		problem(t, r, 404, "not_found")
	})
	t.Run("conflict", func(t *testing.T) {
		status(t, s.submit(t, body), 202)
		problem(t, s.submit(t, instructionBody(t, id, "10.000", keys, now)), 409, "conflict")
	})
	t.Run("invalid_body", func(t *testing.T) {
		invalid, err := json.Marshal(instructionPayload{ID: "e2e-inv-" + run, Reduction: "5.000", From: utc(now.Add(5 * time.Minute)), Until: utc(now.Add(-10 * time.Second))})
		noError(t, err)
		problem(t, s.submit(t, invalid), 422, "invalid_body")
	})
}
