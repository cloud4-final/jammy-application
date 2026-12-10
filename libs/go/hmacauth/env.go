package hmacauth

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/cloud4-final/jammy-application/libs/go/config"
)

// FromEnv loads HMAC_KEYS_FILE, HMAC_MAX_SKEW_SECONDS (default 300) and the
// HMAC_KEY_ID_HEADER, HMAC_TIMESTAMP_HEADER and HMAC_SIGNATURE_HEADER names.
func FromEnv() (*Auth, error) {
	keysFile, err := config.Lookup("HMAC_KEYS_FILE", "")
	if err != nil {
		return nil, err
	}
	if keysFile == "" {
		return nil, errors.New("HMAC_KEYS_FILE is required")
	}
	skewValue, err := config.Lookup("HMAC_MAX_SKEW_SECONDS", "300")
	if err != nil {
		return nil, err
	}
	maxSkew, err := strconv.ParseInt(skewValue, 10, 64)
	if err != nil || maxSkew < 1 {
		return nil, errors.New("invalid HMAC_MAX_SKEW_SECONDS")
	}
	auth, err := Load(keysFile, maxSkew)
	if err != nil {
		return nil, err
	}
	var headers Headers
	for _, header := range []struct {
		name, fallback string
		dest           *string
	}{
		{"HMAC_KEY_ID_HEADER", DefaultHeaders.KeyID, &headers.KeyID},
		{"HMAC_TIMESTAMP_HEADER", DefaultHeaders.Timestamp, &headers.Timestamp},
		{"HMAC_SIGNATURE_HEADER", DefaultHeaders.Signature, &headers.Signature},
	} {
		value, err := config.Lookup(header.name, header.fallback)
		if err != nil {
			return nil, err
		}
		if *header.dest = strings.TrimSpace(value); *header.dest == "" {
			return nil, fmt.Errorf("invalid %s: must not be empty", header.name)
		}
	}
	return auth.WithHeaders(headers), nil
}
