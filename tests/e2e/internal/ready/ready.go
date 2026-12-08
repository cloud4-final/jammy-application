// Package ready resolves and probes the admin endpoints in a Compose profile.
package ready

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

func Ports(ctx context.Context, composeFile, arm string, controlOnly bool) (map[string]int, error) {
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile, "--profile", arm, "config", "--format", "json")
	config, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("compose config for %s: %w", arm, err)
	}
	var project struct {
		Services map[string]struct {
			Ports []struct {
				Target    int
				Published string
			}
		}
	}
	if err := json.Unmarshal(config, &project); err != nil {
		return nil, err
	}
	ports := make(map[string]int)
	for name, service := range project.Services {
		if controlOnly {
			switch name {
			case "instruction-api", "dispatcher-1", "dispatcher-2", "plantsim":
			default:
				continue
			}
		}
		for _, port := range service.Ports {
			if port.Target == 9090 {
				value, err := strconv.Atoi(port.Published)
				if err != nil {
					return nil, fmt.Errorf("%s admin port: %w", name, err)
				}
				ports[name] = value
			}
		}
	}
	if len(ports) == 0 {
		return nil, fmt.Errorf("no app admin ports found for ARM=%s", arm)
	}
	return ports, nil
}

func Names(ports map[string]int) []string {
	names := make([]string, 0, len(ports))
	for name := range ports {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func Wait(ctx context.Context, ports map[string]int, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	const interval = 500 * time.Millisecond
	client := &http.Client{Timeout: interval, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	names := Names(ports)
	unready := names
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		results := make([]bool, len(names))
		var probes sync.WaitGroup
		for i, name := range names {
			probes.Go(func() {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/readyz", ports[name]), nil)
				if err != nil {
					return
				}
				res, err := client.Do(req)
				if err == nil {
					_ = res.Body.Close()
					results[i] = res.StatusCode == http.StatusOK
				}
			})
		}
		probes.Wait()
		if ctx.Err() != nil {
			break // the deadline cancelled these probes; keep the last full result
		}
		unready = nil
		for i, name := range names {
			if !results[i] {
				unready = append(unready, name)
			}
		}
		if len(unready) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return fmt.Errorf("services unready after %gs: %s", timeout.Seconds(), strings.Join(unready, ", "))
}
