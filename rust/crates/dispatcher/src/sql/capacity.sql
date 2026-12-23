SELECT a.asset_id,
    trunc(greatest(CASE WHEN s.event_time >= now() - make_interval(secs => $1)
                        THEN s.primary_value ELSE 0 END, 0)::numeric * 1000)::bigint
FROM jammy.assets AS a
LEFT JOIN jammy.latest_state AS s ON s.routing_key = a.asset_id AND s.profile = 'solar'
WHERE a.profile = 'solar' AND ($2::text[] IS NULL OR a.asset_id = ANY($2::text[]))
