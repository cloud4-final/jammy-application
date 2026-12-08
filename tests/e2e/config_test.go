package e2e

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/cloud4-final/jammy-application/tests/e2e/internal/ready"
)

func unset(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		t.Setenv(name, "")
		noError(t, os.Unsetenv(name))
	}
}

func fakeDocker(t *testing.T, program string) {
	t.Helper()
	dir := t.TempDir()
	noError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte("#!/bin/sh\n"+program+"\n"), 0700))
	t.Setenv("PATH", dir)
}

func startIsolated(t *testing.T, env map[string]string, args []string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "docker", args...)
	cmd.Env = cmd.Environ()
	for key, value := range env {
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	_, err := cmd.Output()
	noError(t, err)
}

func TestConfigDefaultsSiteID(t *testing.T) {
	unset(t, "E2E_SITE_ID", "SITE_ID")
	got := loadConfig(t)
	check(t, got.siteID == "jammy-a", "site ID %q, want jammy-a", got.siteID)
}

func TestFindServiceContainerNeverUsesAnotherProject(t *testing.T) {
	fakeDocker(t, `if [ "$1" = "ps" ]; then printf 'unrelated-container\n'; fi`)
	c := loadConfig(t)
	c.composeFile = filepath.Join(t.TempDir(), "compose.yaml")
	noError(t, os.WriteFile(c.composeFile, nil, 0600))
	_, err := findContainer(t.Context(), c, "processor")
	check(t, err != nil && strings.Contains(err.Error(), "processor"), "expected Compose lookup error, got %v", err)
}

func TestControlOnlyReadinessExcludesDataPlane(t *testing.T) {
	fakeDocker(t, `printf '%s\n' '{"services":{
		"ingest-a1":{"ports":[{"target":9090,"published":"19091"}]},
		"ingest-a2":{"ports":[{"target":9090,"published":"19092"}]},
		"instruction-api":{"ports":[{"target":9090,"published":"19093"}]},
		"dispatcher-1":{"ports":[{"target":9090,"published":"19094"}]},
		"dispatcher-2":{"ports":[{"target":9090,"published":"19095"}]},
		"processor":{"ports":[{"target":9090,"published":"19096"}]},
		"archiver":{"ports":[{"target":9090,"published":"19097"}]},
		"portal-publisher":{"ports":[{"target":9090,"published":"19098"}]},
		"plantsim":{"ports":[{"target":9090,"published":"19099"}]}
	}}'`)
	ports, err := ready.Ports(t.Context(), "compose.yml", "split", true)
	noError(t, err)
	want := map[string]int{"instruction-api": 19093, "dispatcher-1": 19094, "dispatcher-2": 19095, "plantsim": 19099}
	check(t, reflect.DeepEqual(ports, want), "ports %v, want %v", ports, want)
}

type fakeLeaseGetter func(*dynamodb.GetItemInput) *dynamodb.GetItemOutput

func (f fakeLeaseGetter) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return f(in), nil
}

func TestGetSiteLeaseContractKeyDefaults(t *testing.T) {
	unset(t, "E2E_LEASE_KEY_NAME", "LEASE_KEY_NAME", "E2E_LEASE_KEY_VALUE", "LEASE_KEY_VALUE")
	c := loadConfig(t)
	check(t, c.keyName == "lease_id" && c.keyValue == "db-primary", "unexpected lease defaults: %s=%s", c.keyName, c.keyValue)
	calls := 0
	d := fakeLeaseGetter(func(in *dynamodb.GetItemInput) *dynamodb.GetItemOutput {
		calls++
		want := map[string]ddbtypes.AttributeValue{"lease_id": &ddbtypes.AttributeValueMemberS{Value: "db-primary"}}
		check(t, aws.ToString(in.TableName) == c.table && aws.ToBool(in.ConsistentRead) && reflect.DeepEqual(in.Key, want), "unexpected get item: %+v", in)
		return &dynamodb.GetItemOutput{Item: map[string]ddbtypes.AttributeValue{
			"holder": &ddbtypes.AttributeValueMemberS{Value: "jammy-a"}, "epoch": &ddbtypes.AttributeValueMemberN{Value: "3"},
		}}
	})
	got, err := getLease(t.Context(), c, d)
	noError(t, err)
	check(t, got == (lease{"jammy-a", 3}) && calls == 1, "lease %+v from %d calls", got, calls)
}
