CREATE TABLE IF NOT EXISTS fleet_agent_catalog (
    singleton boolean PRIMARY KEY CHECK (singleton),
    revision bigint NOT NULL,
    configs jsonb NOT NULL CHECK (jsonb_typeof(configs) = 'object')
);
