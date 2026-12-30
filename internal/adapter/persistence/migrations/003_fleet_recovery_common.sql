-- One row for the coordinator that owns the database. The epoch grows with
-- each owner. fleet_control_owner stays the row that writers lock, since
-- earlier versions know only that one.
CREATE TABLE IF NOT EXISTS fleet_control_epoch (
    singleton integer PRIMARY KEY CHECK (singleton = 1),
    epoch bigint NOT NULL,
    owner text NOT NULL,
    released boolean NOT NULL
);

-- What operators last asked for. An agent without a row counts as stopped.
CREATE TABLE IF NOT EXISTS fleet_agent_desired (
    agent_id text PRIMARY KEY,
    desired text NOT NULL CHECK (desired IN ('running', 'stopped'))
);

-- Batches to continue after a restart, with the operator who confirmed them.
CREATE TABLE IF NOT EXISTS fleet_batch_queue (
    batch_id text PRIMARY KEY,
    actor_kind text NOT NULL,
    actor_id text NOT NULL
);

-- state is pending, done or failed. config identifies the definition that
-- the operator confirmed.
CREATE TABLE IF NOT EXISTS fleet_batch_targets (
    batch_id text NOT NULL,
    agent_id text NOT NULL,
    config text NOT NULL,
    state text NOT NULL,
    code text NOT NULL,
    PRIMARY KEY (batch_id, agent_id)
);
