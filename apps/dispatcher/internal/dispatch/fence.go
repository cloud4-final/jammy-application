package dispatch

import (
	"context"
	"log/slog"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ActiveLease reports whether this leader may send, and under which epoch.
func (d *Dispatcher) ActiveLease(ctx context.Context) lease.State {
	if !d.leader.IsHeld(ctx) {
		return lease.State{}
	}
	if !d.lease.Enabled() {
		return lease.State{Active: true}
	}
	d.pubMu.Lock()
	defer d.pubMu.Unlock()
	return lease.State{Active: d.leaseFresh(), Epoch: d.state.Epoch}
}

// leaseFreshNow reads leaseFresh under pubMu.
func (d *Dispatcher) leaseFreshNow() bool {
	d.pubMu.Lock()
	defer d.pubMu.Unlock()
	return d.leaseFresh()
}

func (d *Dispatcher) leaseFresh() bool {
	return d.state.Active && d.leaseGen == d.leader.Generation() && d.renewalFresh()
}

func (d *Dispatcher) renewalFresh() bool {
	return !d.leaseLost && d.renewal != nil && d.clock().Sub(d.renewal.StartedAt) < d.lease.Fence()
}

// RenewLease ticks the lease and publishes its state for this leader generation.
func (d *Dispatcher) RenewLease(ctx context.Context) error {
	if !d.lease.Enabled() || !d.leader.IsHeld(ctx) {
		return nil
	}
	generation := d.leader.Generation()
	d.pubMu.Lock()
	newGeneration := d.leaseGen != generation
	d.pubMu.Unlock()
	state, err := d.lease.Tick(ctx, newGeneration)
	if err != nil {
		if newGeneration {
			d.leader.Release(ctx, generation)
		}
		return err
	}
	renewal := d.lease.Renewal()

	d.pubMu.Lock()
	defer d.pubMu.Unlock()
	if generation != d.leader.Generation() {
		return nil
	}
	if !state.Active {
		slog.WarnContext(ctx, "Site lease lost", "epoch", state.Epoch, "generation", generation)
		d.transition(ctx, "lease_lost")
		d.setLease(func() { d.leaseLost = true })
		if err := d.fenceIfStale(ctx); err != nil {
			return err
		}
		d.leader.Release(ctx, generation)
		return nil
	}
	if d.leaseGen == generation && !d.renewalFresh() {
		return d.fenceIfStale(ctx)
	}
	steady := d.leaseGen == generation && d.state.Epoch == state.Epoch && d.state.Active
	if steady {
		d.setLease(func() { d.renewal = renewal })
	} else if d.leaseGen != generation || renewal != d.renewal {
		d.setLease(func() {
			d.leaseGen = generation
			d.state = lease.State{Active: false, Epoch: state.Epoch}
			d.renewal = renewal
			d.leaseLost = false
			d.fenced = false
		})
	}
	if !d.renewalFresh() {
		return d.fenceIfStale(ctx)
	}
	if steady {
		published, err := d.publishLease(ctx, false)
		if err != nil || !published {
			d.setLease(func() { d.state.Active = false })
		}
		return err
	}
	if !d.state.Active {
		published, err := d.publishLease(ctx, false)
		if err != nil {
			return err
		}
		if published {
			d.setLease(func() { d.state = state })
			slog.InfoContext(ctx, "Site lease acquired", "epoch", state.Epoch, "generation", generation)
			d.transition(ctx, "lease_acquired")
		}
	}
	return nil
}

// FenceIfStale publishes a fence and gives up leadership once the renewal is too old.
func (d *Dispatcher) FenceIfStale(ctx context.Context) error {
	d.pubMu.Lock()
	defer d.pubMu.Unlock()
	return d.fenceIfStale(ctx)
}

func (d *Dispatcher) fenceIfStale(ctx context.Context) error {
	generation := d.leader.Generation()
	if d.renewal == nil || generation == 0 || d.leaseGen != generation || d.fenced || d.renewalFresh() {
		return nil
	}
	d.setLease(func() { d.state.Active = false })
	if _, err := d.publishLease(ctx, true); err != nil {
		return err
	}
	d.setLease(func() { d.fenced = true })
	slog.WarnContext(ctx, "Site lease fenced", "epoch", d.state.Epoch, "generation", generation)
	d.transition(ctx, "lease_fenced")
	d.leader.Release(ctx, d.leaseGen)
	return nil
}

func (d *Dispatcher) publishLease(ctx context.Context, fenced bool) (bool, error) {
	published := false
	err := d.leader.Tx(ctx, func(tx leader.DB) error {
		if d.leaseGen != d.leader.Generation() {
			return nil
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO jammy.site_lease_state (site_id, holder, epoch, fenced, renewed_at)
			VALUES ($1, $2, $3, $4, clock_timestamp() - ($5 * interval '1 second'))
			ON CONFLICT (site_id) DO UPDATE SET
				holder = EXCLUDED.holder, epoch = EXCLUDED.epoch,
				fenced = EXCLUDED.fenced,
				renewed_at = CASE WHEN EXCLUDED.fenced
				                  AND jammy.site_lease_state.epoch = EXCLUDED.epoch
				                  THEN jammy.site_lease_state.renewed_at
				                  ELSE EXCLUDED.renewed_at END
			WHERE jammy.site_lease_state.epoch <= EXCLUDED.epoch`,
			d.siteID, !fenced, d.state.Epoch, fenced, d.clock().Sub(d.renewal.StartedAt).Seconds())
		published = err == nil && tag.RowsAffected() == 1
		return err
	})
	return published, err
}

// transition counts a leader or lease state change.
func (d *Dispatcher) transition(ctx context.Context, kind string) {
	d.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
}

// setLease changes the published lease fields. Callers hold pubMu, so readers
// may hold either pubMu or stateMu.
func (d *Dispatcher) setLease(change func()) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	change()
}
