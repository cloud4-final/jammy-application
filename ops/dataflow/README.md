# ops/dataflow

Test plants for the Task 14 data-flow test (`plant-test-01..03`, tenant `tenant-test`, 20 kW each).

- Apply: `ssh db-main 'sudo -n -u postgres psql -d jammy -v ON_ERROR_STOP=1 -f /tmp/assets-test-plants.sql'`
- Revert: same command with `assets-test-plants-revert.sql`. It removes the three assets, their `curtailment_ranking` rows and their `latest_state` rows. It keeps instructions, commands and compliance rows.
- Rehearse before live: `bash ops/dataflow/test-assets.sh` (throwaway PostgreSQL on port 5433, needs Docker; aborts if 5433 is in use).
- `pv-smoke-01` stays in `jammy.assets`. It has no telemetry, so the dispatcher excludes it as `no_telemetry`.

## Server-side units (Task 14)

`jammy-t14-ssh-login.service` runs the login proxy on two loopback ports.
`127.0.0.1:18081` forwards to the dashboard NodePort `30081` and
`127.0.0.1:18082` forwards to the portal NodePort `30082`.

Build from the repository root for Linux amd64:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o ssh-login ./apps/ssh-login
```

On the destination host, run the following as the service account from the
repository root with the compiled binary available. If replacing an existing
installation, save the current unit, binary, and local configuration first.

```bash
install -D -m 0700 ssh-login "$HOME/.local/lib/jammy-t14-ssh-login/ssh-login"
install -D -m 0644 ops/dataflow/systemd/jammy-t14-ssh-login.service \
  "$HOME/.config/systemd/user/jammy-t14-ssh-login.service"
```

Create `~/.config/jammy-t14-ssh-login.env` with mode `0600` and replace each
host placeholder with the appropriate node address:

```ini
DASHBOARD_ORIGIN=http://<DASHBOARD_NODE>:30081
PORTAL_ORIGIN=http://<PORTAL_NODE>:30082
```

The file holds upstream origins only. Each user chooses and manages their
dashboard or portal credential outside Git and submits it through the login
form. The proxy keeps authenticated session credentials in memory and uses
them to authenticate to the corresponding upstream.

Enable linger to keep the user service running after logout, then start it:

```bash
sudo loginctl enable-linger "$USER"
systemctl --user daemon-reload
systemctl --user enable --now jammy-t14-ssh-login.service
systemctl --user status jammy-t14-ssh-login.service
```

To stop temporarily, run `systemctl --user stop jammy-t14-ssh-login.service`.
To revert a new installation, disable and stop the service, remove the unit,
and reload systemd:

```bash
systemctl --user disable --now jammy-t14-ssh-login.service
rm "$HOME/.config/systemd/user/jammy-t14-ssh-login.service"
systemctl --user daemon-reload
```

Remove the binary and environment file if they were created for this
installation. If replacing an existing installation, restore the saved files
before reloading and restore the previous enablement and running state. Disable
linger with `sudo loginctl disable-linger "$USER"` only if this installation
enabled it and the account has no other services that need it.
