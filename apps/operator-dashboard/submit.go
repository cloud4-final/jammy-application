package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/instruction"
)

const (
	submissionPath = "/v1/instructions"
	maxBody        = 64 * 1024
	submitTimeout  = 5 * time.Second
)

type submitProxy struct {
	upstream string
	secret   []byte
	client   *http.Client
	now      func() time.Time
	maxAge   time.Duration
	basis    func(*http.Request, []string) (time.Time, error)
}

func newUpstreamClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func problem(w http.ResponseWriter, status int, code, title, detail string) {
	body := map[string]any{
		"type": "https://jammy.dev/problems/" + code, "title": title, "status": status,
	}
	if detail != "" {
		body["detail"] = detail
	}
	writeJSON(w, status, "application/problem+json", body)
}

func sameOrigin(r *http.Request) bool {
	values := r.Header.Values("Origin")
	if len(values) != 1 || r.Host == "" {
		return false
	}
	origin, err := url.Parse(values[0])
	return err == nil && origin.User == nil && origin.Host == r.Host &&
		(origin.Scheme == "http" || origin.Scheme == "https")
}

func (p submitProxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	mediaType, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
	if !strings.EqualFold(strings.TrimSpace(mediaType), "application/json") {
		problem(w, 415, "unsupported_media_type", "Content-Type must be application/json", "")
		return
	}
	if !sameOrigin(r) {
		problem(w, 403, "invalid_origin", "A matching Origin is required", "")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if len(body) > maxBody {
		problem(w, 413, "payload_too_large", "Payload exceeds 64 KiB", "")
		return
	}
	if err != nil {
		problem(w, 400, "bad_request", "The request could not be processed", "")
		return
	}
	if err := instruction.ValidateDashboard(body); err != nil {
		problem(w, 422, "invalid_body", "The body does not match the instruction contract", "")
		return
	}
	user, _, _ := r.BasicAuth()
	var draft struct {
		InstructionID string    `json:"instruction_id"`
		ValidUntil    time.Time `json:"valid_until"`
		BasisAsOf     time.Time `json:"basis_as_of"`
		RoutingKeys   []string  `json:"routing_keys"`
	}
	now := p.now()
	if err := json.Unmarshal(body, &draft); err != nil || !draft.ValidUntil.After(now) ||
		draft.ValidUntil.After(now.Add(900*time.Second)) || !p.freshBasis(draft.BasisAsOf, now) {
		problem(w, 422, "invalid_submission_time", "The validity or measurement time is outside the allowed window", "")
		return
	}
	basis, err := p.basis(r, draft.RoutingKeys)
	if err != nil || !p.freshBasis(basis, now) || draft.BasisAsOf.After(basis) {
		problem(w, 422, "invalid_basis", "The measurement basis could not be verified", "")
		return
	}
	status, data, err := p.forward(r.Context(), body)
	if data == nil {
		slog.Warn("instruction submit upstream failed", "user", user, "instruction_id", draft.InstructionID,
			"error", err)
		problem(w, 502, "upstream_unavailable", "Instruction API unavailable", "")
		return
	}
	level := slog.LevelInfo
	if status >= 500 {
		level = slog.LevelWarn
	}
	slog.Log(r.Context(), level, "instruction submitted", "user", user, "instruction_id", draft.InstructionID,
		"upstream_status", status)
	contentType := "application/json"
	if status >= 400 {
		contentType = "application/problem+json"
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func (p submitProxy) freshBasis(basis, now time.Time) bool {
	return !basis.IsZero() && !basis.Before(now.Add(-p.maxAge)) && !basis.After(now.Add(300*time.Second))
}

func (p submitProxy) forward(ctx context.Context, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, submitTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.upstream+submissionPath, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	ts := p.now().Unix()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Jammy-Key-Id", "dashboard")
	req.Header.Set("X-Jammy-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("X-Jammy-Signature", hmacauth.Sign(p.secret, ts, http.MethodPost, submissionPath, body))
	response, err := p.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil, err
	}
	if !json.Valid(data) {
		return 0, nil, errors.New("upstream returned a non-JSON body")
	}
	return response.StatusCode, data, nil
}
