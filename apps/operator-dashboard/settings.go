package main

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cloud4-final/jammy-application/libs/go/awsinput"
	"github.com/cloud4-final/jammy-application/libs/go/config"
)

type settings struct {
	users                                 credentials
	secret                                []byte
	upstream                              string
	readURL, snapshotPrefix, publicOrigin string
	proxyWrite                            bool
	stateMaxAge, graceSeconds             int64
}

func required(name string) (string, error) {
	value, err := config.Lookup(name, "")
	if err == nil && value == "" {
		err = errors.New(name + " is required")
	}
	return value, err
}

func loadSettings() (settings, error) {
	var cfg settings
	var err error
	cfg.readURL, err = dashboardOrigin("DASHBOARD_READ_URL", false)
	if err != nil {
		return cfg, err
	}
	cfg.snapshotPrefix, err = config.Lookup("DASHBOARD_SNAPSHOT_PREFIX", "")
	if err != nil {
		return cfg, err
	}
	cfg.publicOrigin, err = dashboardOrigin("DASHBOARD_PUBLIC_ORIGIN", false)
	if err != nil || (cfg.publicOrigin != "" && !strings.HasPrefix(cfg.publicOrigin, "https://")) {
		return cfg, errors.New("DASHBOARD_PUBLIC_ORIGIN must be an HTTPS origin")
	}
	if cfg.readURL != "" {
		raw, err := config.Lookup("DASHBOARD_PROXY_WRITE_ENABLED", "false")
		if err != nil {
			return cfg, err
		}
		cfg.proxyWrite, err = config.ParseBool(raw)
		if err != nil {
			return cfg, errors.New("invalid DASHBOARD_PROXY_WRITE_ENABLED")
		}
		if cfg.proxyWrite && cfg.publicOrigin == "" {
			return cfg, errors.New("DASHBOARD_PUBLIC_ORIGIN is required for proxy writes")
		}
	}
	path, err := required("DASHBOARD_USERS_FILE")
	if err != nil {
		return cfg, err
	}
	cfg.users, err = loadUsers(path)
	if err != nil {
		return cfg, err
	}
	if cfg.readURL == "" || cfg.proxyWrite {
		secret, err := required("DASHBOARD_HMAC_SECRET")
		if err != nil {
			return cfg, err
		}
		cfg.secret = []byte(secret)
		if strings.HasPrefix(secret, awsinput.SecretScheme) {
			cfg.secret, err = awsinput.ReadFile(context.Background(), secret)
			if err != nil || len(cfg.secret) == 0 {
				return cfg, errors.New("DASHBOARD_HMAC_SECRET could not be loaded")
			}
		}
		cfg.upstream, err = dashboardOrigin("INSTRUCTION_API_URL", true)
		if err != nil {
			return cfg, err
		}
	}

	for _, item := range []struct {
		name, fallback string
		dest           *int64
	}{
		{"ALLOCATION_STATE_MAX_AGE", config.AllocationStateMaxAge, &cfg.stateMaxAge},
		{"COMPLIANCE_GRACE_SECONDS", "120", &cfg.graceSeconds},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return cfg, err
		}
		duration, err := config.ParseDuration(item.name, value)
		if err != nil {
			return cfg, err
		}
		*item.dest = int64(duration / time.Second)
	}
	return cfg, nil
}

func dashboardOrigin(name string, mandatory bool) (string, error) {
	value, err := config.Lookup(name, "")
	if err != nil || (!mandatory && value == "") {
		return "", err
	}
	if value == "" {
		return "", errors.New(name + " is required")
	}
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || (u.EscapedPath() != "" && u.EscapedPath() != "/") ||
		u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New(name + " must be an HTTP(S) origin")
	}
	return strings.TrimSuffix(u.String(), "/"), nil
}

type credentials map[string]string

func loadUsers(path string) (credentials, error) {
	invalid := errors.New("DASHBOARD_USERS_FILE must contain a non-empty username-to-password mapping")
	data, err := awsinput.ReadFile(context.Background(), path)
	if err != nil {
		return nil, invalid
	}
	var users credentials
	if err := json.Unmarshal(data, &users, jsontext.AllowDuplicateNames(true)); err != nil || len(users) == 0 {
		return nil, invalid
	}
	for name, password := range users {
		if name == "" || strings.ContainsRune(name, ':') || password == "" {
			return nil, invalid
		}
	}
	return users, nil
}

func (c credentials) accepts(authorization string) bool {
	scheme, token, _ := strings.Cut(authorization, " ")
	if !strings.EqualFold(scheme, "Basic") || strings.ContainsAny(token, "\r\n") {
		return false
	}
	data, err := base64.StdEncoding.DecodeString(token)
	if err != nil {
		return false
	}
	name, password, separated := strings.Cut(string(data), ":")
	if !utf8.ValidString(name) {
		return false
	}
	expected, known := c[name]
	if !known {
		expected = "jammy-dashboard-unknown-user"
	}
	matched := subtle.ConstantTimeCompare([]byte(password), []byte(expected)) == 1
	return separated && matched && known
}
