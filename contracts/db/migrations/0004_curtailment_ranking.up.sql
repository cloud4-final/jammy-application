CREATE TABLE jammy.curtailment_ranking (
    asset_id text PRIMARY KEY,
    rank_order integer CHECK (rank_order >= 1),
    cumulative_reduction_kw numeric NOT NULL DEFAULT 0,
    last_curtailed_round_at timestamptz,
    last_acked_at timestamptz,
    abnormal text[] NOT NULL DEFAULT '{}' CHECK (
        abnormal <@ ARRAY['no_telemetry','over_capacity','drop','command_failed']::text[]
    ),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((rank_order IS NULL) = (cardinality(abnormal) > 0))
);

CREATE TABLE jammy.allocation_exclusions (
    instruction_id text NOT NULL REFERENCES jammy.instructions (instruction_id),
    asset_id text NOT NULL,
    reasons text[] NOT NULL CHECK (cardinality(reasons) > 0),
    PRIMARY KEY (instruction_id, asset_id)
);

ALTER TABLE jammy.instructions
    ADD COLUMN allocation_mode text CHECK (allocation_mode IN ('proportional', 'ranking'));
