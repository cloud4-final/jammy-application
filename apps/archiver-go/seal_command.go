package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/seal"
)

func parseSealArgs(args []string) (seal.ForceRequest, error) {
	var request seal.ForceRequest
	flags := flag.NewFlagSet("seal", flag.ContinueOnError)
	flags.StringVar(&request.Profile, "profile", "", "event profile")
	flags.StringVar(&request.Owner, "owner", "", "ingest ID that stopped")
	hour := flags.String("hour", "", "event hour, RFC 3339")
	path := flags.String("evidence", "", "evidence JSON file, or - for stdin")
	if err := flags.Parse(args); err != nil {
		return request, err
	}
	if request.Profile == "" || request.Owner == "" || *path == "" || flags.NArg() != 0 {
		return request, errors.New("usage: archiver seal -profile P -owner ID -hour RFC3339 -evidence FILE")
	}
	at, err := time.Parse(time.RFC3339, *hour)
	if err != nil {
		return request, fmt.Errorf("invalid -hour: %w", err)
	}
	request.Hour = at.UTC()
	var input io.Reader = os.Stdin
	if *path != "-" {
		file, err := os.Open(*path)
		if err != nil {
			return request, err
		}
		defer func() { _ = file.Close() }()
		input = file
	}
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request.Evidence); err != nil {
		return request, fmt.Errorf("invalid evidence: %w", err)
	}
	return request, nil
}

// runSeal force-seals one hour and prints the result as JSON.
func (cfg settings) runSeal(args []string) error {
	request, err := parseSealArgs(args)
	if err != nil {
		return err
	}
	request.KeyPrefix = cfg.s3Prefix
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client, err := cfg.primaryClient(ctx)
	if err != nil {
		return err
	}
	result, err := seal.Force(ctx, pq.S3{Client: client, Bucket: cfg.bucket}, request)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
