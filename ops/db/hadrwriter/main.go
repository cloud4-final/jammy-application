// Command hadrwriter measures write availability and committed-transaction
// loss across a PostgreSQL primary failover (Task 8, 2026-12-05 HA/DR plan).
//
// It reads the DSN from the first line of stdin so that the password never
// appears in argv, files or logs. Modes:
//
//	setup     create the probe table
//	write     insert one numbered row per interval and log every result as JSON
//	verify    compare the logged commits with the rows in the table, print a summary
//	probe     connect to every host of the DSN separately and report its role
//	drop      drop the probe table
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const table = "hadr_writer_probe"

// Event is one JSON line written by the write mode.
type Event struct {
	Ev    string  `json:"ev"`
	T     float64 `json:"t"`
	RunID string  `json:"run_id,omitempty"`
	Seq   int64   `json:"seq,omitempty"`
	Host  string  `json:"host,omitempty"`
	Role  string  `json:"role,omitempty"`
	Err   string  `json:"err,omitempty"`
}

// Summary is printed by the verify mode.
type Summary struct {
	RunID           string  `json:"run_id"`
	Attempts        int     `json:"attempts"`
	Commits         int     `json:"commits"`
	Fails           int     `json:"fails"`
	FirstFailT      float64 `json:"first_fail_t"`
	RecoverT        float64 `json:"recover_t"`
	WriteGapS       float64 `json:"write_gap_s"`
	PromotionS      float64 `json:"promotion_s"`
	InitialPrimary  string  `json:"initial_primary"`
	NewPrimary      string  `json:"new_primary"`
	PostFailCommits int     `json:"post_fail_commits"`
	AckedMissing    []int64 `json:"acked_missing"`
	CommitLoss      int     `json:"commit_loss"`
	OrphanCommits   int     `json:"orphan_commits"`
	Recovered       bool    `json:"recovered"` // no failure, or a commit after the first failure
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

// Summarize computes the failover measurements from the write log and the set
// of sequence numbers present in the table.
func Summarize(events []Event, present map[int64]bool) Summary {
	s := Summary{PromotionS: -1, AckedMissing: []int64{}}
	acked := map[int64]bool{}
	failed := map[int64]bool{}
	var lastCommitT, stopT, newPrimaryT float64
	haveCommit := false
	for _, e := range events {
		if s.RunID == "" && e.RunID != "" {
			s.RunID = e.RunID
		}
		switch e.Ev {
		case "commit":
			s.Attempts++
			s.Commits++
			acked[e.Seq] = true
			if haveCommit && e.T-lastCommitT > s.WriteGapS {
				s.WriteGapS = e.T - lastCommitT
			}
			if s.FirstFailT > 0 {
				s.PostFailCommits++
				if s.RecoverT == 0 {
					s.RecoverT = e.T
				}
			}
			lastCommitT, haveCommit = e.T, true
		case "fail":
			s.Attempts++
			s.Fails++
			failed[e.Seq] = true
			if s.FirstFailT == 0 {
				s.FirstFailT = e.T
			}
		case "role":
			if e.Role != "primary" {
				continue
			}
			if s.InitialPrimary == "" {
				s.InitialPrimary = e.Host
			} else if e.Host != s.InitialPrimary && s.NewPrimary == "" {
				s.NewPrimary, newPrimaryT = e.Host, e.T
			}
		case "stop":
			stopT = e.T
		}
	}
	if haveCommit && stopT > lastCommitT && stopT-lastCommitT > s.WriteGapS {
		s.WriteGapS = stopT - lastCommitT
	}
	if s.NewPrimary != "" && s.FirstFailT > 0 {
		s.PromotionS = round3(newPrimaryT - s.FirstFailT)
	}
	for seq := range acked {
		if !present[seq] {
			s.AckedMissing = append(s.AckedMissing, seq)
		}
	}
	sort.Slice(s.AckedMissing, func(i, j int) bool { return s.AckedMissing[i] < s.AckedMissing[j] })
	s.CommitLoss = len(s.AckedMissing)
	for seq := range present {
		if failed[seq] && !acked[seq] {
			s.OrphanCommits++
		}
	}
	s.Recovered = s.Fails == 0 || s.PostFailCommits > 0
	s.WriteGapS = round3(s.WriteGapS)
	return s
}

// ReadDSN returns the first non-empty line of r.
func ReadDSN(r io.Reader) (string, error) {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" {
			return line, nil
		}
	}
	return "", errors.New("no DSN on stdin")
}

// HostsFromDSN lists every distinct host:port of a (multi-host) DSN in order.
func HostsFromDSN(dsn string) ([]string, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid DSN")
	}
	hosts := []string{net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port)))}
	for _, fb := range cfg.Fallbacks {
		hosts = append(hosts, net.JoinHostPort(fb.Host, strconv.Itoa(int(fb.Port))))
	}
	seen := map[string]bool{}
	out := []string{}
	for _, h := range hosts {
		if !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	return out, nil
}

// singleHost returns a config that connects only to host with no session check.
func singleHost(dsn, host string) (*pgx.ConnConfig, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid DSN")
	}
	h, p, err := net.SplitHostPort(host)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(p, 10, 16)
	if err != nil {
		return nil, err
	}
	var tls = cfg.TLSConfig
	for _, fb := range cfg.Fallbacks {
		if fb.Host == h && fb.Port == uint16(port) {
			tls = fb.TLSConfig
			break
		}
	}
	cfg.Host, cfg.Port, cfg.TLSConfig = h, uint16(port), tls
	cfg.Fallbacks = nil
	cfg.ValidateConnect = nil
	cfg.ConnectTimeout = time.Second
	return cfg, nil
}

type logger struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (l *logger) emit(e Event) {
	if e.T == 0 {
		e.T = float64(time.Now().UnixNano()) / 1e9
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.enc.Encode(e)
}

func short(err error) string {
	msg := err.Error()
	if len(msg) > 160 {
		msg = msg[:160]
	}
	return msg
}

func monitor(ctx context.Context, dsn, host string, log *logger) {
	var conn *pgx.Conn
	last := ""
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		role := "down"
		if conn == nil {
			if cfg, err := singleHost(dsn, host); err == nil {
				cctx, cancel := context.WithTimeout(ctx, time.Second)
				conn, _ = pgx.ConnectConfig(cctx, cfg)
				cancel()
			}
		}
		if conn != nil {
			var rec bool
			qctx, cancel := context.WithTimeout(ctx, time.Second)
			err := conn.QueryRow(qctx, "select pg_is_in_recovery()").Scan(&rec)
			cancel()
			switch {
			case err != nil:
				_ = conn.Close(context.Background())
				conn = nil
			case rec:
				role = "standby"
			default:
				role = "primary"
			}
		}
		if role != last {
			log.emit(Event{Ev: "role", Host: host, Role: role})
			last = role
		}
		select {
		case <-ctx.Done():
			if conn != nil {
				_ = conn.Close(context.Background())
			}
			return
		case <-tick.C:
		}
	}
}

func write(ctx context.Context, dsn, runID string, interval time.Duration, log *logger) error {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return errors.New("invalid DSN")
	}
	if cfg.ConnectTimeout == 0 || cfg.ConnectTimeout > 2*time.Second {
		cfg.ConnectTimeout = 2 * time.Second
	}
	hosts, err := HostsFromDSN(dsn)
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	for _, h := range hosts {
		wg.Add(1)
		go func(h string) { defer wg.Done(); monitor(ctx, dsn, h, log) }(h)
	}
	log.emit(Event{Ev: "start", RunID: runID})
	var conn *pgx.Conn
	tick := time.NewTicker(interval)
	defer tick.Stop()
	var seq int64
	for ctx.Err() == nil {
		seq++
		err := func() error {
			if conn == nil {
				cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				c, err := pgx.ConnectConfig(cctx, cfg)
				if err != nil {
					return err
				}
				conn = c
			}
			qctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			_, err := conn.Exec(qctx, "insert into "+table+" (run_id, seq, client_ts) values ($1, $2, now())", runID, seq)
			return err
		}()
		if err != nil {
			if conn != nil {
				_ = conn.Close(context.Background())
				conn = nil
			}
			log.emit(Event{Ev: "fail", RunID: runID, Seq: seq, Err: short(err)})
		} else {
			log.emit(Event{Ev: "commit", RunID: runID, Seq: seq, Host: conn.PgConn().Conn().RemoteAddr().String()})
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
	if conn != nil {
		_ = conn.Close(context.Background())
	}
	wg.Wait()
	log.emit(Event{Ev: "stop", RunID: runID})
	return nil
}

func connect(ctx context.Context, dsn string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid DSN")
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return pgx.ConnectConfig(cctx, cfg)
}

func readEvents(path string) ([]Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var events []Event
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, fmt.Errorf("bad line: %w", err)
		}
		events = append(events, e)
	}
	return events, sc.Err()
}

func verify(ctx context.Context, dsn, runID, in string, out io.Writer) (Summary, error) {
	events, err := readEvents(in)
	if err != nil {
		return Summary{}, err
	}
	conn, err := connect(ctx, dsn)
	if err != nil {
		return Summary{}, err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	rows, err := conn.Query(ctx, "select seq from "+table+" where run_id = $1", runID)
	if err != nil {
		return Summary{}, err
	}
	present := map[int64]bool{}
	for rows.Next() {
		var seq int64
		if err := rows.Scan(&seq); err != nil {
			return Summary{}, err
		}
		present[seq] = true
	}
	if err := rows.Err(); err != nil {
		return Summary{}, err
	}
	s := Summarize(events, present)
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return s, enc.Encode(s)
}

func probe(ctx context.Context, dsn string, out io.Writer) (bool, error) {
	hosts, err := HostsFromDSN(dsn)
	if err != nil {
		return false, err
	}
	allOK := true
	enc := json.NewEncoder(out)
	for _, h := range hosts {
		row := map[string]any{"host": h, "ok": false}
		cfg, err := singleHost(dsn, h)
		if err == nil {
			cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			var conn *pgx.Conn
			conn, err = pgx.ConnectConfig(cctx, cfg)
			if err == nil {
				var rec bool
				var user string
				err = conn.QueryRow(cctx, "select pg_is_in_recovery(), current_user").Scan(&rec, &user)
				_ = conn.Close(context.Background())
				if err == nil {
					row["ok"], row["in_recovery"], row["user"] = true, rec, user
				}
			}
			cancel()
		}
		if err != nil {
			row["err"] = short(err)
			allOK = false
		}
		if err := enc.Encode(row); err != nil {
			return false, err
		}
	}
	return allOK, nil
}

func run(args []string, stdin io.Reader, stdout io.Writer) int {
	fs := flag.NewFlagSet("hadrwriter", flag.ContinueOnError)
	mode := fs.String("mode", "", "setup|write|verify|probe|drop")
	runID := fs.String("run-id", "", "run identifier stored with every row")
	interval := fs.Duration("interval", 100*time.Millisecond, "write interval")
	duration := fs.Duration("duration", 0, "write duration")
	in := fs.String("in", "", "write log (JSON lines) for verify")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	dsn, err := ReadDSN(stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx := context.Background()
	switch *mode {
	case "setup", "drop":
		conn, err := connect(ctx, dsn)
		if err != nil {
			fmt.Fprintln(os.Stderr, short(err))
			return 1
		}
		defer func() { _ = conn.Close(context.Background()) }()
		sql := "create table if not exists " + table + " (run_id text not null, seq bigint not null, client_ts timestamptz not null, primary key (run_id, seq))"
		if *mode == "drop" {
			sql = "drop table if exists " + table
		}
		if _, err := conn.Exec(ctx, sql); err != nil {
			fmt.Fprintln(os.Stderr, short(err))
			return 1
		}
		_, _ = fmt.Fprintln(stdout, *mode+" ok")
		return 0
	case "write":
		if *runID == "" || *duration <= 0 || *interval <= 0 {
			fmt.Fprintln(os.Stderr, "write needs -run-id, -duration > 0 and -interval > 0")
			return 2
		}
		wctx, cancel := context.WithTimeout(ctx, *duration)
		defer cancel()
		if err := write(wctx, dsn, *runID, *interval, &logger{enc: json.NewEncoder(stdout)}); err != nil {
			fmt.Fprintln(os.Stderr, short(err))
			return 1
		}
		return 0
	case "verify":
		if *runID == "" || *in == "" {
			fmt.Fprintln(os.Stderr, "verify needs -run-id and -in")
			return 2
		}
		s, err := verify(ctx, dsn, *runID, *in, stdout)
		if err != nil {
			fmt.Fprintln(os.Stderr, short(err))
			return 1
		}
		if s.CommitLoss != 0 || !s.Recovered {
			return 1
		}
		return 0
	case "probe":
		ok, err := probe(ctx, dsn, stdout)
		if err != nil {
			fmt.Fprintln(os.Stderr, short(err))
			return 1
		}
		if !ok {
			return 1
		}
		return 0
	}
	fmt.Fprintln(os.Stderr, "unknown -mode")
	return 2
}

func main() { os.Exit(run(os.Args[1:], os.Stdin, os.Stdout)) }
