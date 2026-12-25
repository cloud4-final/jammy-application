SET LOCAL lock_timeout = '3s';

ALTER TABLE jammy.assets
    DROP CONSTRAINT assets_profile_check,
    ADD CONSTRAINT assets_profile_check CHECK (profile IN ('solar', 'synth-small', 'synth-large')) NOT VALID;
ALTER TABLE jammy.raw_events
    DROP CONSTRAINT raw_events_profile_check,
    ADD CONSTRAINT raw_events_profile_check CHECK (profile IN ('solar', 'synth-small', 'synth-large')) NOT VALID;
ALTER TABLE jammy.latest_state
    DROP CONSTRAINT latest_state_profile_check,
    ADD CONSTRAINT latest_state_profile_check CHECK (profile IN ('solar', 'synth-small', 'synth-large')) NOT VALID;
ALTER TABLE jammy.summary_1m
    DROP CONSTRAINT summary_1m_profile_check,
    ADD CONSTRAINT summary_1m_profile_check CHECK (profile IN ('solar', 'synth-small', 'synth-large')) NOT VALID;
ALTER TABLE jammy.incidents
    DROP CONSTRAINT incidents_profile_check,
    ADD CONSTRAINT incidents_profile_check CHECK (profile IN ('solar', 'synth-small', 'synth-large')) NOT VALID;

ALTER TABLE jammy.assets VALIDATE CONSTRAINT assets_profile_check;
ALTER TABLE jammy.raw_events VALIDATE CONSTRAINT raw_events_profile_check;
ALTER TABLE jammy.latest_state VALIDATE CONSTRAINT latest_state_profile_check;
ALTER TABLE jammy.summary_1m VALIDATE CONSTRAINT summary_1m_profile_check;
ALTER TABLE jammy.incidents VALIDATE CONSTRAINT incidents_profile_check;
ALTER TABLE jammy.latest_state DROP COLUMN soc_pct;
