package main

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cloud4-final/jammy-application/libs/go/config"
)

type settings struct {
	users                     credentials
	secret                    []byte
	upstream                  string
	stateMaxAge, graceSeconds int64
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
	path, err := required("DASHBOARD_USERS_FILE")
	if err != nil {
		return cfg, err
	}
	cfg.users, err = loadUsers(path)
	if err != nil {
		return cfg, err
	}
	secret, err := required("DASHBOARD_HMAC_SECRET")
	if err != nil {
		return cfg, err
	}
	cfg.secret = []byte(secret)
	upstream, err := required("INSTRUCTION_API_URL")
	if err != nil {
		return cfg, err
	}
	u, err := url.Parse(upstream)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || (u.EscapedPath() != "" && u.EscapedPath() != "/") ||
		u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return cfg, errors.New("INSTRUCTION_API_URL must be an HTTP(S) origin")
	}
	u.Fragment, u.RawFragment = "", ""
	cfg.upstream = strings.TrimSuffix(u.String(), "/")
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

type credentials map[string]string

func loadUsers(path string) (credentials, error) {
	invalid := errors.New("DASHBOARD_USERS_FILE must contain a non-empty username-to-password mapping")
	data, err := os.ReadFile(path)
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
