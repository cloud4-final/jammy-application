# Tenant portal

The portal reads the Site A publisher's minute aggregates from Garage
`jammy-meter` at `${S3_PREFIX}portal/<tenant>/latest.json` (`portal` follows `PORTAL_PREFIX`) or
`${S3_PREFIX}portal/<tenant>/1m/<YYYYMMDDHHMM>.json`. The `minute` query
parameter selects a UTC minute. Basic authentication selects the tenant from
the account mapping. The portal also checks the tenant ID inside the object.

## Site A deployment

From the [jammy-k8s](https://github.com/cloud4-final/jammy-k8s) repository root, set `SITE_A_S3_ENDPOINT` and `SITE_A_S3_PREFIX`
to the live `S3_ENDPOINT` and `S3_PREFIX` of
`jammy-platform-portal-publisher` in namespace `jammy`. Render the portal
Deployment and Service with the Site A overlay.

```sh
helm template jammy-platform deploy/helm/jammy-platform --namespace jammy \
  -f deploy/helm/jammy-platform/tests/site-values.yaml \
  -f deploy/helm/site-values/site-a.yaml \
  -f deploy/helm/site-values/site-a-portal.yaml \
  --set-string global.s3.endpoint="${SITE_A_S3_ENDPOINT:?}" \
  --set-string global.s3.prefix="${SITE_A_S3_PREFIX:?}" \
  --set-string portalWeb.image=localhost/jammy-portal-web:t14 \
  --show-only templates/portal-web.yaml > portal-rendered.yaml
```

Use the Site A context to run a server-side dry run on
`portal-rendered.yaml` before applying it. For the live trial, the
`linux/amd64` Go binary was built locally, packaged in a scratch image as
UID 65532, and imported into the container runtime on `app-main`.
`apps/portal-web/Dockerfile` provides the repository build. The live
trial image OCI index digest is
`sha256:dbb585d3115e9630ea00de6eebfa4512aebb85fe61b7744916642ffcbaa5af03`.
The overlay selects `app-main` and uses `IfNotPresent`. For a new build,
import a new tag on that node and render with that tag.

The Deployment uses Secret `jammy/jammy-platform-portal-web`.

| Key | Source |
| --- | --- |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Garage key `task14-portal-reader` with read access to `jammy-meter` and `jammy-reports` |
| `PORTAL_USERS` | JSON mapping a Basic auth username to `tenant_id` and `password`. The deployed `tenant-test` account maps to tenant `tenant-test`. |

## Service status card

Set `PUBLIC_STATUS_URL` to the HTTP(S) address of an allow-listed public
status source, such as the incident receiver's `GET /public/status` in
`tools/dr-incident-eval`. The portal then serves `GET /public/status` without
authentication and shows a status card at the top of the signed-in page. The
card refreshes every minute and has a "지금 확인" button.

The portal re-applies the allow list and forwards only `service.state`,
`data.state`, `data.as_of`, `data.affected_window` (only for `partial`) and
`last_checked_at`. Any other field, such as an alert name or cause, is
dropped. An unknown state, a missing timestamp, an upstream error, a 3 second
timeout or a body over 8 KiB returns HTTP 503.

| Upstream | Card |
| --- | --- |
| `available` and `fresh` | 정상 |
| `degraded`, `stale` or `partial` | 계량 지연 |
| `checking` | 확인 중 |
| `unavailable`, HTTP 503 or no answer | 조회 불가 |

A status snapshot older than three minutes is reported as checking. If the
snapshot is current but the meter timestamp is more than three minutes old,
the meter is reported as stale. These limits prevent an old snapshot from
keeping the status card green. Timestamps up to 30 seconds ahead are accepted
at the portal boundary to accommodate differences between server clocks. The
publisher waits 10 seconds after the minute closes. The threshold counts from
the minute start and also covers the next probe tick. Measuring live
publication lag is still required before changing the current three-minute
metering threshold.

With `PUBLIC_STATUS_URL` unset, the route returns 404 and the card is hidden.

The signed-in home page renders the meter once with a two-second read deadline
and refreshes it separately through the tenant-authenticated `GET /status`.
A metering failure leaves the home page and report link available. An open
page keeps the last displayed readings and their timestamp while retrying.
The meter and the status card show coverage through the end of the completed
minute, in KST. The time the status probe itself ran has a separate label.
A hidden aggregation line retains the minute start and its offset for the
existing probe.
A historical `?minute=` view does not automatically switch to the latest meter.

## Live values

With `PORTAL_LIVE_KEY` set, the portal reads the publisher's live object with a
conditional GET once a second and serves each signed-in tenant its own part.

- `GET /events` is a server-sent event stream with `live`, `metering`, `status`
  and `ping` events. The server sends `live` at least every 5 seconds, closes a
  stream after about 15 minutes and accepts at most 3,000 streams.
- `GET /now` returns the same data as one JSON document with an `ETag`. The page
  uses it while the stream is unavailable.

The first `metering` event of a page carries the complete HTML. Later events
carry only the minute's numbers in asset order, and the page updates the table,
totals and map from them. A changed asset list sends the complete HTML again.

The page stops polling `/status`, reads `/history` only when it opens or finds a
gap, and closes its stream in a hidden tab.

## Tailnet access

On a tailnet client with SSH access to `jammy-main`, open both forwards.

```sh
ssh -NT -p 22 -o ExitOnForwardFailure=yes \
  -L 127.0.0.1:18081:127.0.0.1:18081 \
  -L 127.0.0.1:18082:127.0.0.1:18082 jammy-main
```

If you already have the older SSH tunnel open, close it before running this
command so the local ports are available. Both pages now open with a sign-in
form.

Use [the tenant portal](http://127.0.0.1:18082/) with `tenant-test` from
the portal Secret. Use [the operator dashboard](http://127.0.0.1:18081/)
with `operator` from `jammy/jammy-platform-secrets` key `DASHBOARD_USERS`.
Each application has its own 30-minute session.

On `jammy-main`, the `jammy-t14-ssh-login.service` user unit runs the
[SSH sign-in proxy](../ssh-login) on loopback under `yang`. It maps ports
`18081` and `18082` to the existing dashboard and portal NodePorts
`30081` and `30082`, using the existing Basic authentication upstream. The user manager has linger
enabled so it runs after SSH sessions close.

## Optional B1 publication

B1 matches sealed meter data with same-period JetStream control history.
Its database results feed monthly reports in the team design. The Site A
trial writes to PostgreSQL and `jammy-reports` is empty. The overlay leaves
the reports prefix empty while MWGL-25 and the publisher contract are pending.

The portal can consume the following proposed envelope from
`jammy-reports/<prefix>/<tenant>/latest.json` once a publisher is agreed.

```json
{
  "tenant_id": "tenant-test",
  "report": {}
}
```

The portal checks that `tenant_id` matches the authenticated tenant and
returns the non-null `report` value from `/reports/latest`. The object has a
1 MiB size limit. `/reports` renders the published version 1 report as a table
and labels sample and partial-month data. The original JSON remains available
for other report formats.

The current Rust image also serves `/welcome`, `/plants`, `/account`,
`/service-status`, and `/notices`. The last two show the same allow-listed
snapshot as `/public/status` and show a checking state when it is unavailable.
They never use a tenant's private metering object. The plant details and map
only use assets in the signed-in tenant's current aggregate. The map uses the
registered sites file when it is configured.

`/reports/archive` lists up to 100 published keys under
`<reports-prefix>/<tenant>/<YYYY-MM>/`. The storage account needs list access
to that prefix to use the archive. Latest and selected-version reports can
also be downloaded as `/reports.csv`. The CSV carries the sample/coverage
label; monthly object reads and export use the same tenant check as the latest
JSON. When the archive cannot be listed, the latest report is still linked.

## Dashboard totals and output trend

The signed-in page shows the summed average output, the number of plants and
the meter reading count of the latest minute. The displayed net output
includes ESS charging as a negative contribution. These come from the same
`latest.json` object, so the home page reads no extra objects.
When a public status source and the live stream are both absent, the same
aggregate shows a signed-in user's meter coverage and flags delays three
minutes after the end of the latest represented minute.

The "최근 30분 출력" chart calls `GET /history?minutes=30` once a minute.
`/history` requires the same login and reads
`${S3_PREFIX}portal/<tenant>/1m/<YYYYMMDDHHMM>.json` for each whole UTC minute
before the current one, up to 60 minutes, with at most 6 reads at a time and a
4 second limit for the request. It returns the authenticated tenant's
`total_kw` for each minute, oldest first. A missing,
unreadable or mislabeled minute is counted in `missing` and left as a gap.
A missing object for the newest closed minute is retried on the next poll and
excluded from the gap count while the publisher finishes. Successful validated
minutes are cached for 61 minutes per tenant and UTC minute (at most 61
entries per configured account, and at least 2,048, per process). Hidden browser
tabs pause polling. Errors and missing objects are always retried, and
responses remain private. `minutes` outside 1 to 60 returns HTTP 400.

Set `PORTAL_ASSET_SITES_FILE` to a JSON file that maps asset IDs to a place
name and coordinates, such as
`{"plant-a":{"name":"전남 해남","lat":34.57,"lon":126.6}}`. `jammy.assets` has no
location column, so operators keep this file, for example in a ConfigMap. The
portal hides the optional map and logs a warning when the file cannot be read
or a site lies outside the map bounds. Metering and reports remain available.
Under the meter it draws an outline map of the tenant's
registered assets without calling an external map service. Circle size grows
with the absolute one-minute average output, and green marks negative output. Assets without a site are listed as unregistered. With
the variable unset, the map is hidden. The map uses no `p` or `title` element,
because the status probe reads those.
