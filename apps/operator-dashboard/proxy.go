package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

var errEdgeServer = errors.New("dashboard edge server error")

const snapshotHeader = "X-Jammy-Snapshot-As-Of"
const basisHeader = "X-Jammy-As-Of"
const targetBasisHeader = "X-Jammy-Target-As-Of"
const maxProxyResponse = 8 << 20

type snapshot struct {
	Generated time.Time                  `json:"generated_at"`
	Basis     time.Time                  `json:"basis_as_of"`
	Responses map[string]json.RawMessage `json:"responses"`
}

type readProxy struct {
	origin   string
	client   *http.Client
	snapshot func(context.Context) ([]byte, error)
	peers    func(context.Context, string) ([]string, error)
}

type proxyResponse struct {
	status             int
	contentType, basis string
	targetBasis        string
	body               []byte
}

func newProxyApp(cfg settings, client *http.Client, load func(context.Context) ([]byte, error)) http.Handler {
	p := &readProxy{origin: cfg.readURL, client: client, snapshot: load, peers: net.DefaultResolver.LookupHost}
	return &app{cfg: cfg, read: p, post: submitProxy{
		upstream: cfg.upstream, secret: cfg.secret, client: client, now: time.Now,
		maxAge: time.Duration(cfg.stateMaxAge) * time.Second, origin: cfg.publicOrigin,
		basis: p.submitBasis,
	}}
}

func (p *readProxy) fetch(r *http.Request, path string) (proxyResponse, error) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	target, err := url.Parse(p.origin + path)
	if err != nil {
		return proxyResponse{}, err
	}
	addresses := []string{target.Hostname()}
	if target.Scheme == "http" && net.ParseIP(target.Hostname()) == nil {
		peers, err := p.peers(ctx, target.Hostname())
		if err != nil || len(peers) == 0 {
			return proxyResponse{}, errors.New("dashboard edge DNS lookup failed")
		}
		addresses = peers[:min(2, len(peers))]
	}
	for _, address := range addresses {
		peer := *target
		if target.Scheme == "http" {
			port := target.Port()
			if port == "" {
				port = "80"
			}
			peer.Host = net.JoinHostPort(address, port)
		}
		bound := 3 * time.Second / time.Duration(len(addresses))
		result, err := p.fetchPeer(ctx, bound, target.Host, peer.String(), r.Header.Get("Authorization"))
		if err == nil {
			return result, nil
		}
		if errors.Is(err, errEdgeServer) {
			break
		}
	}
	return proxyResponse{}, errors.New("dashboard edge unavailable")
}

func (p *readProxy) fetchPeer(ctx context.Context, bound time.Duration, host, endpoint, authorization string) (proxyResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return proxyResponse{}, err
	}
	req.Host = host
	req.Header.Set("Authorization", authorization)
	res, err := p.client.Do(req)
	if err != nil {
		return proxyResponse{}, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode >= 500 {
		return proxyResponse{}, errEdgeServer
	}
	if res.StatusCode < 200 || (res.StatusCode >= 300 && res.StatusCode < 400) {
		return proxyResponse{}, errors.New("unexpected dashboard edge status")
	}
	data, err := boundedBody(res.Body)
	return proxyResponse{status: res.StatusCode, contentType: res.Header.Get("Content-Type"),
		basis: res.Header.Get(basisHeader), targetBasis: res.Header.Get(targetBasisHeader), body: data}, err
}

func boundedBody(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxProxyResponse+1))
	if len(data) > maxProxyResponse {
		return nil, errors.New("dashboard response too large")
	}
	return data, err
}

func (p *readProxy) fallback(ctx context.Context) (snapshot, error) {
	var data snapshot
	if p.snapshot == nil {
		return data, errors.New("dashboard snapshot disabled")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	raw, err := p.snapshot(ctx)
	if err != nil {
		return data, err
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return data, err
	}
	if data.Basis.IsZero() || data.Generated.IsZero() {
		return data, errors.New("dashboard snapshot is missing timestamps")
	}
	return data, nil
}

func (s snapshot) response(path string) ([]byte, bool) {
	body := s.Responses[path]
	if len(body) == 0 || string(body) == "null" {
		return nil, false
	}
	if path == "/api/overview" {
		var overview struct {
			PlantCount *int64 `json:"plant_count"`
		}
		if json.Unmarshal(body, &overview) != nil || overview.PlantCount == nil {
			return nil, false
		}
	}
	return body, true
}

func (p *readProxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	res, err := p.fetch(r, r.URL.RequestURI())
	if err == nil {
		w.Header().Set("Content-Type", res.contentType)
		if res.basis != "" {
			w.Header().Set(basisHeader, res.basis)
		}
		w.WriteHeader(res.status)
		_, _ = w.Write(res.body)
		return
	}
	switch r.URL.Path {
	case "/api/overview", "/api/instructions", "/api/ranking", "/api/anomalies":
		if r.URL.RawQuery == "" {
			data, err := p.fallback(r.Context())
			body, complete := data.response(r.URL.Path)
			if err == nil && complete {
				w.Header().Set(basisHeader, data.Basis.UTC().Format(time.RFC3339Nano))
				w.Header().Set(snapshotHeader, data.Generated.UTC().Format(time.RFC3339Nano))
				w.Header().Set("Content-Type", "application/json")
				slog.InfoContext(r.Context(), "dashboard read fallback", "snapshot_age_seconds", time.Since(data.Generated).Seconds(), "route", r.URL.Path)
				_, _ = w.Write(body)
				return
			}
		}
	}
	slog.WarnContext(r.Context(), "dashboard read unavailable", "route", route(r.URL.Path))
	problem(w, 503, "read_unavailable", "Dashboard data unavailable", "")
}

func (p *readProxy) submitBasis(r *http.Request, keys []string) (time.Time, error) {
	path := "/api/overview"
	if len(keys) > 0 {
		path += "?" + url.Values{"routing_key": keys}.Encode()
	}
	res, err := p.fetch(r, path)
	if err == nil {
		if res.status != http.StatusOK {
			return time.Time{}, errors.New("overview rejected")
		}
		basis := res.basis
		if len(keys) > 0 {
			basis = res.targetBasis
		}
		return time.Parse(time.RFC3339Nano, basis)
	}
	if len(keys) > 0 {
		return time.Time{}, errors.New("target measurements cannot be verified without the edge")
	}
	data, err := p.fallback(r.Context())
	if _, complete := data.response("/api/overview"); !complete {
		return time.Time{}, errors.New("overview snapshot incomplete")
	}
	return data.Basis, err
}

func s3Snapshot(ctx context.Context, prefix string) (func(context.Context) ([]byte, error), error) {
	if prefix == "" {
		return nil, nil
	}
	u, err := url.Parse(prefix)
	if err != nil || u.Scheme != "s3" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("DASHBOARD_SNAPSHOT_PREFIX must be an S3 URI")
	}
	key := strings.Trim(strings.TrimSpace(u.Path), "/")
	if key != "" {
		key += "/"
	}
	key += "dashboard.json"
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithDefaultRegion("ap-northeast-2"))
	if err != nil {
		return nil, err
	}
	client := s3.NewFromConfig(cfg)
	return func(ctx context.Context) ([]byte, error) {
		out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(u.Host), Key: aws.String(key)})
		if err != nil {
			return nil, err
		}
		defer func() { _ = out.Body.Close() }()
		return boundedBody(out.Body)
	}, nil
}
