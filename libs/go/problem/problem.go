package problem

import (
	"encoding/json"
	"net/http"
)

func JSON(code, title string, status int, detail string) []byte {
	body, err := json.Marshal(struct {
		Type   string `json:"type"`
		Title  string `json:"title"`
		Status int    `json:"status"`
		Detail string `json:"detail,omitempty"`
	}{"https://jammy.dev/problems/" + code, title, status, detail})
	if err != nil {
		panic(err)
	}
	return body
}

func Write(w http.ResponseWriter, status int, code, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_, _ = w.Write(append(JSON(code, title, status, detail), '\n'))
}
