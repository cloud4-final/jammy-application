package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"
)

func main() {
	path := flag.String("input", "", "path to a local simulation scenario")
	listen := flag.String("listen", "", "serve the test equipment on a loopback address")
	flag.Parse()
	var err error
	switch {
	case *listen != "" && *path != "":
		err = fmt.Errorf("choose -input or -listen")
	case *listen != "":
		err = serve(*listen)
	default:
		err = run(*path, os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(path string, output io.Writer) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	report, err := readScenario(file, "")
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}

func readScenario(input io.Reader, tenant string) (TenantReport, error) {
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	var scenario Scenario
	if err := decoder.Decode(&scenario); err != nil {
		return TenantReport{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return TenantReport{}, fmt.Errorf("expected one scenario JSON object")
	}
	if tenant != "" && scenario.TenantID != tenant {
		return TenantReport{}, fmt.Errorf("scenario tenant must be %q", tenant)
	}
	report, err := simulate(scenario)
	if err != nil {
		return TenantReport{}, err
	}
	return TenantReport{TenantID: scenario.TenantID, Report: report}, nil
}

func serve(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return fmt.Errorf("simulation server requires a loopback IP address and port")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/rehearsals", func(response http.ResponseWriter, request *http.Request) {
		report, err := readScenario(http.MaxBytesReader(response, request.Body, 1<<20), "tenant-demo")
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		response.Header().Set("Content-Type", "application/json")
		response.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(response).Encode(report)
	})
	server := &http.Server{Addr: address, Handler: mux, ReadTimeout: 5 * time.Second,
		ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 15 * time.Second}
	return server.ListenAndServe()
}
