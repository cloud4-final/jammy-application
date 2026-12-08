package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/tests/e2e/internal/ready"
)

func main() {
	args := os.Args[1:]
	controlOnly := slices.Contains(args, "--control-only")
	args = slices.DeleteFunc(args, func(arg string) bool { return arg == "--control-only" })
	if len(args) != 1 || (args[0] != "mvp" && args[0] != "split") {
		fmt.Fprintln(os.Stderr, "Usage: wait-ready mvp|split [--control-only]")
		os.Exit(2)
	}
	ctx := context.Background()
	ports, err := ready.Ports(ctx, "deploy/compose/docker-compose.yml", args[0], controlOnly)
	if err == nil {
		err = ready.Wait(ctx, ports, 90*time.Second)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Ready (%s): %s\n", args[0], strings.Join(ready.Names(ports), ", "))
}
