# portal-sse

Load client for the portal's `GET /events` stream and `GET /now` polling.
`-users` takes the same JSON as `PORTAL_USERS_FILE`.

Feed a test key, never the live key, with synthetic data every 5 seconds. Start
the portal with `PORTAL_LIVE_KEY` set to the same key.

```sh
while sleep 5; do
  go run ./loadtest/portal-sse -users users.json -synthetic 50 |
    aws s3 cp - "s3://${BUCKET:?}/portal/_loadtest/now.json.gz"
done
```

```sh
go run ./loadtest/portal-sse -url "${PORTAL_URL:?}" -users users.json -connections 1000 -ramp 60s -duration 30m
go run ./loadtest/portal-sse -url "${PORTAL_URL:?}" -users users.json -connections 1000 -ramp 60s -duration 10m -mode poll
```

The client logs its counters every 10 seconds and prints a JSON summary at the
end. A stream that ends before `-lifetime` (13 minutes) counts as an unexpected
drop. `foreign_assets` counts asset IDs that do not start with the account's
tenant ID, which holds for synthetic data only. `as_of_lag_p99_s` needs
synchronized clocks.
