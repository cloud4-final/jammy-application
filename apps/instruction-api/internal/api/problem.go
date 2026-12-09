package api

import "net/http"

type problemSpec struct {
	status        int
	title, detail string
}

var problems = map[string]problemSpec{
	"bad_signature":     {401, "Invalid signature", "Valid HMAC authentication is required."},
	"stale_timestamp":   {401, "Stale timestamp", "The request timestamp is outside the allowed skew."},
	"unknown_key":       {401, "Unknown key", "The signing key is not recognized."},
	"payload_too_large": {413, "Payload too large", "The request body exceeds the configured size limit."},
	"conflict":          {409, "Instruction conflict", "This instruction ID was used with a different body."},
	"stale_epoch":       {409, "Stale lease epoch", "The lease epoch is older than the local site epoch."},
	"invalid_body":      {422, "Invalid body", "The body does not match the instruction contract."},
	"not_found":         {404, "Not found", "The requested resource does not exist."},
	"unavailable":       {503, "Unavailable", "The service could not complete the request."},
	"bad_request":       {400, "Bad request", "The request could not be processed."},
}

// response is written once after the handler and observability finish.
type response struct {
	status int
	header http.Header
	body   []byte
	// label overrides the result label derived from the status.
	label string
}

func problem(code string) response {
	return problemWithStatus(code, problems[code].status)
}

func problemWithStatus(code string, status int) response {
	spec := problems[code]
	body := mustJSON(struct {
		Type   string `json:"type"`
		Title  string `json:"title"`
		Status int    `json:"status"`
		Detail string `json:"detail"`
	}{"https://jammy.dev/problems/" + code, spec.title, status, spec.detail})
	return response{status: status, header: http.Header{"Content-Type": {"application/problem+json"}}, body: body}
}
