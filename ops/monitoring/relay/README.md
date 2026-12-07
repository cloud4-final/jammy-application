# Host remote-write relay

This unit runs the pinned `vmagent-prod` binary as a restricted system user. It
listens on the host's `br-svc` address at TCP 8429 and forwards Prometheus
remote-write requests to the observability host at TCP 8428. It does not change
firewall rules, touch cron jobs, or stop an existing relay.

## Prepare a host

Copy `jammy-obs-relay.env.example` to a private file outside the repository,
replace every placeholder, and set mode `0600`. `RELAY_LISTEN_ADDR` must be the
IPv4 address assigned to that host's `br-svc` interface. The remote URL must
end in `:8428/api/v1/write`; keep credentials out of the URL. The example uses
a masked address and reserved `.invalid` hostname so it cannot be mistaken for
live configuration.

For example, on a host with the repository and the existing relay binary:

```sh
cp ops/monitoring/relay/jammy-obs-relay.env.example /root/jammy-obs-relay.env
chmod 600 /root/jammy-obs-relay.env
sudo ops/monitoring/relay/install.sh --dry-run \
  --env-file /root/jammy-obs-relay.env \
  --binary /home/yang/vmagent/vmagent-prod
sudo ops/monitoring/relay/install.sh --apply \
  --env-file /root/jammy-obs-relay.env \
  --binary /home/yang/vmagent/vmagent-prod
```

The default mode is `--dry-run`; it prints planned paths and commands without
reading or printing env-file values. `--apply` requires root on Linux, systemd,
the host's `br-svc` address, an executable vmagent binary, and a complete env
file. It installs `/opt/jammy-obs-relay/vmagent-relay`,
`/etc/default/jammy-obs-relay`, and
`/etc/systemd/system/jammy-obs-relay.service`, creates the `jammy-relay` system
user and state directory, then runs `systemctl daemon-reload` and
`systemctl enable --now jammy-obs-relay`.

For the a2 host, first copy the binary from a1 and verify its SHA-256 matches
the a1 copy. Then pass that copied binary path to `install.sh`. Install and
check one host at a time. If TCP 8429 is already used outside an active
`jammy-obs-relay` unit, the installer stops before writing anything.

## Offline checks

```sh
bash ops/monitoring/relay/tests/test_install.sh
shellcheck ops/monitoring/relay/install.sh ops/monitoring/relay/tests/test_install.sh
systemd-analyze verify ops/monitoring/relay/jammy-obs-relay.service
```

The redundancy proof is in `redundancy-test.sh`. Its default is `--dry-run`; use
`--run` only for the local VictoriaMetrics and vmagent processes on the
implementer's Mac. It warms up a full five-minute query range, stops relay 1 for
five minutes, then confirms the sender queue drains after restart. It writes its
configs and logs under the temporary scratch directory and stops only PIDs it
started.
