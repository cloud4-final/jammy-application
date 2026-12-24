ALTER TABLE jammy.assets VALIDATE CONSTRAINT assets_profile_check;
ALTER TABLE jammy.raw_events VALIDATE CONSTRAINT raw_events_profile_check;
ALTER TABLE jammy.latest_state VALIDATE CONSTRAINT latest_state_profile_check;
ALTER TABLE jammy.summary_1m VALIDATE CONSTRAINT summary_1m_profile_check;
ALTER TABLE jammy.incidents VALIDATE CONSTRAINT incidents_profile_check;
