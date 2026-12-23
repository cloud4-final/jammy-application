package publish

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestBrokenTenantDoesNotBlockAWSPublication(t *testing.T) {
	for name, garageBucket := range map[string]string{"with Garage": bucket, "AWS only": ""} {
		t.Run(name, func(t *testing.T) {
			store := newCondStore()
			broken := true
			store.beforeGet = func(_ context.Context, key string) error {
				if broken && strings.HasPrefix(key, "portal/broken/") {
					return errors.New("corrupt latest.json")
				}
				return nil
			}
			counter, _ := newCounter(t)
			db := &fakeDB{rows: [][]any{{"broken", "solar-1", 1, 2, 3, 4}, {"healthy", "solar-2", 1, 2, 3, 4}}}
			publisher := New(db, &memStore{objects: map[string][]byte{}}, garageBucket, "", "portal", counter)
			publisher.WithAWS(NewAWS(store, "aws", "portal", func(context.Context) (int64, error) { return 1, nil }, counter))
			start := testMinute.Add(2 * time.Minute)
			history := func(tenant string) (n int) {
				for key := range store.objects {
					if strings.HasPrefix(key, "portal/"+tenant+"/1m/") {
						n++
					}
				}
				return n
			}

			for i := range 3 {
				publisher.PublishOnce(t.Context(), start.Add(time.Duration(i)*time.Minute))
			}
			if history("healthy") != 3 || history("broken") != 0 {
				t.Fatalf("healthy %d, broken %d: %v", history("healthy"), history("broken"), store.objects)
			}
			broken = false
			publisher.PublishOnce(t.Context(), start.Add(3*time.Minute))
			if history("healthy") != 4 || history("broken") != 4 {
				t.Fatalf("after recovery healthy %d, broken %d: %v", history("healthy"), history("broken"), store.objects)
			}
		})
	}
}

func TestAWSOnlyPartialFailureIsNotCountedAsPublished(t *testing.T) {
	store := newCondStore()
	store.beforeGet = func(_ context.Context, key string) error {
		if strings.HasPrefix(key, "portal/broken/") {
			return errors.New("corrupt latest.json")
		}
		return nil
	}
	counter, _ := newCounter(t)
	db := &fakeDB{rows: [][]any{{"broken", "solar-1", 1, 2, 3, 4}, {"healthy", "solar-2", 1, 2, 3, 4}}}
	publisher := New(db, nil, "", "", "portal", counter)
	publisher.WithAWS(NewAWS(store, "aws", "portal", func(context.Context) (int64, error) { return 1, nil }, counter))
	start := testMinute.Add(2 * time.Minute)

	for i := range 2 {
		if result := publisher.PublishOnce(t.Context(), start.Add(time.Duration(i)*time.Minute)); result != "error" {
			t.Fatalf("cycle %d counted as %s", i, result)
		}
	}
	if publisher.lastPublished.Load() != 0 {
		t.Fatal("last published advanced although a tenant failed")
	}
	if publisher.Last() == nil || !publisher.Last().Equal(testMinute.Add(time.Minute)) {
		t.Fatalf("the failing tenant held back the schedule: %v", publisher.Last())
	}
}
