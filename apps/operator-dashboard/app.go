package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const assetsPath = "static/"

//go:embed static/index.html static/app.js static/app.css
var assets embed.FS

var assetTime = func() time.Time {
	if exe, err := os.Executable(); err == nil {
		if info, err := os.Stat(exe); err == nil {
			return info.ModTime()
		}
	}
	return time.Time{}
}()

type app struct {
	cache readCache
	pool  *pgxpool.Pool
	cfg   settings
	post  submitProxy
	read  *readProxy
}

func newApp(pool *pgxpool.Pool, cfg settings, upstream *http.Client) http.Handler {
	return &app{pool: pool, cfg: cfg, cache: readCache{ttl: readCacheTTL}, post: submitProxy{
		upstream: cfg.upstream, secret: cfg.secret, client: upstream, now: time.Now,
		maxAge: time.Duration(cfg.stateMaxAge) * time.Second,
		basis: func(r *http.Request, keys []string) (time.Time, error) {
			ctx, cancel := requestContext(r)
			defer cancel()
			return submitBasis(ctx, pool, cfg.stateMaxAge, keys)
		},
	}}
}

func submitBasis(ctx context.Context, pool *pgxpool.Pool, maxAge int64, keys []string) (time.Time, error) {
	var basis *time.Time
	err := pool.QueryRow(ctx, submitBasisSQL, float64(min(maxAge, 900)), keys).Scan(&basis)
	if basis == nil {
		return time.Time{}, err
	}
	return *basis, err
}

// requestTimeout bounds the queries of one request.
const requestTimeout = 5 * time.Second

func requestContext(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), requestTimeout)
}

// logAuthFailure names the user only when it is a configured account, so
// attacker-chosen names and passwords never reach the log.
func (a *app) logAuthFailure(r *http.Request) {
	attrs := []any{"remote_addr", r.RemoteAddr, "path", route(strings.ToValidUTF8(r.URL.Path, "\uFFFD"))}
	if name, _, ok := r.BasicAuth(); ok {
		if _, known := a.cfg.users[name]; known {
			attrs = append(attrs, "user", name)
		}
	}
	slog.Warn("dashboard authentication failed", append(attrs, "user_known", len(attrs) > 4)...)
}

func writeJSON(w http.ResponseWriter, status int, contentType string, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

var detailCodes = map[int]string{
	401: "unauthorized", 404: "not_found", 405: "method_not_allowed", 503: "database_unavailable",
}

func detail(w http.ResponseWriter, status int, message string) {
	problem(w, status, detailCodes[status], message, message)
}

func queryResponse(w http.ResponseWriter, route string, data any, err error) {
	switch {
	case errors.Is(err, errStoredInstruction):
		slog.Error("query failed", "error", err)
		problem(w, http.StatusInternalServerError, "internal_error", "Internal Server Error", "Internal Server Error")
	case err != nil:
		slog.Warn("query failed", "route", route, "error", err)
		detail(w, 503, "Database unavailable")
	case data == nil:
		detail(w, 404, "Resource not found")
	default:
		writeJSON(w, 200, "application/json", data)
	}
}

// Match the Python path converters: IDs can contain slashes, dot segments, and
// even an empty string. The decoded URL path goes directly to the SQL parameter.
func route(p string) string {
	switch p {
	case "/", "/api/overview", "/api/instructions", "/api/ranking", "/api/anomalies":
		return p
	}
	for _, prefix := range []string{"/static/", "/api/instructions/", "/api/plants/"} {
		if strings.HasPrefix(p, prefix) {
			return prefix
		}
	}
	return ""
}

func (a *app) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := strings.ToValidUTF8(r.URL.Path, "\uFFFD")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if a.read != nil && r.Method == http.MethodGet && p == "/healthz" {
		w.WriteHeader(http.StatusOK)
		return
	}
	if strings.HasPrefix(p, "/api/") {
		w.Header().Set("Cache-Control", "no-store")
		if a.read != nil && !a.cfg.proxyWrite {
			w.Header().Set("X-Jammy-Read-Only", "true")
		}
	}
	if !a.cfg.users.accepts(r.Header.Get("Authorization")) {
		a.logAuthFailure(r)
		w.Header().Set("WWW-Authenticate", `Basic realm="jammy-dashboard"`)
		detail(w, 401, "Valid Basic authentication is required")
		return
	}
	matched := route(p)
	if matched == "" {
		if p != "/" {
			alternate := p + "/"
			if strings.HasSuffix(p, "/") {
				alternate = strings.TrimRight(p, "/")
			}
			if route(alternate) != "" {
				redirectSlash(w, r, alternate)
				return
			}
		}
		detail(w, 404, "Not Found")
		return
	}
	if matched == "/api/instructions" && r.Method == http.MethodPost {
		if a.read != nil && !a.cfg.proxyWrite {
			problem(w, 403, "read_only", "Dashboard is read-only", "")
			return
		}
		a.post.serveHTTP(w, r)
		return
	}
	if r.Method != http.MethodGet && (matched != "/static/" || r.Method != http.MethodHead) {
		if matched != "/static/" {
			w.Header().Set("Allow", http.MethodGet)
		}
		detail(w, 405, "Method Not Allowed")
		return
	}

	if a.read != nil && strings.HasPrefix(matched, "/api/") {
		a.read.serveHTTP(w, r)
		return
	}
	ctx, cancel := requestContext(r)
	defer cancel()
	switch matched {
	case "/":
		serveAsset(w, r, "index.html")
	case "/static/":
		serveAsset(w, r, path.Clean(strings.TrimLeft(strings.TrimPrefix(p, matched), "/")))
	case "/api/overview":
		data, err := a.cached(ctx, r, matched, func(ctx context.Context) (any, error) {
			return overview(ctx, a.pool, a.cfg.stateMaxAge)
		})
		if result, ok := data.(Overview); err == nil && ok && result.BasisAsOf != nil {
			w.Header().Set(basisHeader, result.BasisAsOf.UTC().Format(time.RFC3339Nano))
		}
		if keys := r.URL.Query()["routing_key"]; err == nil && len(keys) > 0 {
			var basis time.Time
			if basis, err = submitBasis(ctx, a.pool, a.cfg.stateMaxAge, keys); !basis.IsZero() {
				w.Header().Set(targetBasisHeader, basis.UTC().Format(time.RFC3339Nano))
			}
		}
		queryResponse(w, matched, data, err)
	case "/api/instructions":
		if limit, ok := integerQuery(w, r, "limit", 50, 200); ok {
			data, err := a.cached(ctx, r, matched, func(ctx context.Context) (any, error) {
				return instructions(ctx, a.pool, limit)
			})
			queryResponse(w, matched, data, err)
		}
	case "/api/instructions/":
		id := strings.TrimPrefix(p, matched)
		if strings.ContainsRune(id, 0) {
			detail(w, 404, "Resource not found")
			return
		}
		data, err := instructionDetail(ctx, a.pool, id)
		queryResponse(w, matched, data, err)
	case "/api/ranking":
		data, err := a.cached(ctx, r, matched, func(ctx context.Context) (any, error) {
			return ranking(ctx, a.pool, a.cfg.stateMaxAge)
		})
		queryResponse(w, matched, data, err)
	case "/api/anomalies":
		if minutes, ok := integerQuery(w, r, "minutes", 60, 1440); ok {
			data, err := a.cached(ctx, r, matched, func(ctx context.Context) (any, error) {
				return anomalies(ctx, a.pool, minutes)
			})
			queryResponse(w, matched, data, err)
		}
	case "/api/plants/":
		id := strings.TrimPrefix(p, matched)
		selected, present := lastQuery(r.URL.RawQuery, "instruction_id")
		if strings.ContainsRune(id, 0) || strings.ContainsRune(selected, 0) {
			detail(w, 404, "Resource not found")
			return
		}
		var instructionID *string
		if present {
			instructionID = &selected
		}
		data, err := plantDetail(ctx, a.pool, id, instructionID, a.cfg.stateMaxAge, a.cfg.graceSeconds)
		queryResponse(w, matched, data, err)
	}
}

func (a *app) cached(ctx context.Context, r *http.Request, key string, query func(context.Context) (any, error)) (any, error) {
	if r.URL.RawQuery != "" {
		return query(ctx)
	}
	return a.cache.load(ctx, key, query)
}

func redirectSlash(w http.ResponseWriter, r *http.Request, newPath string) {
	scheme := r.URL.Scheme
	if scheme == "" {
		scheme = "http"
		if r.TLS != nil {
			scheme = "https"
		}
	}
	location := url.URL{Scheme: scheme, Host: r.Host, Path: newPath, RawQuery: r.URL.RawQuery}
	w.Header().Set("Location", location.String())
	w.WriteHeader(http.StatusTemporaryRedirect)
}

func serveAsset(w http.ResponseWriter, r *http.Request, name string) {
	data, err := assets.ReadFile(assetsPath + name)
	if err != nil {
		detail(w, 404, "Not Found")
		return
	}
	contentType := map[string]string{
		"index.html": "text/html; charset=utf-8", "app.css": "text/css; charset=utf-8",
		"app.js": "text/javascript; charset=utf-8",
	}
	w.Header().Set("Content-Type", contentType[name])
	w.Header().Set("ETag", fmt.Sprintf(`"%x"`, sha256.Sum256(data)))
	http.ServeContent(w, r, name, assetTime, bytes.NewReader(data))
}

func lastQuery(query, name string) (string, bool) {
	var value string
	var found bool
	for _, pair := range strings.Split(query, "&") {
		key, field, _ := strings.Cut(pair, "=")
		key, err := url.QueryUnescape(key)
		if err == nil && key == name {
			value, err = url.QueryUnescape(field)
			if err != nil {
				value = field
			}
			value = strings.ToValidUTF8(value, "\uFFFD")
			found = true
		}
	}
	return value, found
}

var queryInteger = regexp.MustCompile(`^[+-]?[0-9](?:_?[0-9])*(?:\.0+)?$`)

func integerQuery(w http.ResponseWriter, r *http.Request, name string, fallback, maxValue int) (int, bool) {
	input, found := lastQuery(r.URL.RawQuery, name)
	if !found {
		return fallback, true
	}
	value := strings.TrimSpace(input)
	issue := map[string]any{"loc": []string{"query", name}, "input": input}
	digits, _, _ := strings.Cut(value, ".")
	switch {
	case !queryInteger.MatchString(value):
		issue["type"] = "int_parsing"
		issue["msg"] = "Input should be a valid integer, unable to parse string as an integer"
	case len(digits) > 4300:
		issue["type"] = "int_parsing_size"
		issue["msg"] = "Unable to parse input string as an integer, exceeded maximum size"
	default:
		n, _ := new(big.Int).SetString(strings.ReplaceAll(digits, "_", ""), 10)
		switch {
		case n.Sign() < 1:
			issue["type"] = "greater_than_equal"
			issue["msg"] = "Input should be greater than or equal to 1"
			issue["ctx"] = map[string]int{"ge": 1}
		case n.Cmp(big.NewInt(int64(maxValue))) > 0:
			issue["type"] = "less_than_equal"
			issue["msg"] = fmt.Sprintf("Input should be less than or equal to %d", maxValue)
			issue["ctx"] = map[string]int{"le": maxValue}
		default:
			return int(n.Int64()), true
		}
	}
	writeJSON(w, 422, "application/problem+json", map[string]any{
		"type": "https://jammy.dev/problems/validation_error", "title": "Request validation failed", "status": 422,
		"detail": []any{issue},
	})
	return 0, false
}
