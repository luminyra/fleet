CREATE TABLE IF NOT EXISTS fleet_task_runs (
    id text PRIMARY KEY,
    agent_id text NOT NULL,
    agent_name text NOT NULL,
    model text NOT NULL,
    status text NOT NULL,
    started_at text NOT NULL,
    finished_at text NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS fleet_task_runs_agent ON fleet_task_runs (agent_id, id);
CREATE INDEX IF NOT EXISTS fleet_task_runs_status ON fleet_task_runs (status, id);
CREATE INDEX IF NOT EXISTS fleet_task_runs_agent_status ON fleet_task_runs (agent_id, status, id);

CREATE TABLE IF NOT EXISTS fleet_control_owner (
    singleton integer PRIMARY KEY,
    owner text NOT NULL
);
CREATE TABLE IF NOT EXISTS fleet_worker_policy (
    node text PRIMARY KEY,
    paused boolean NOT NULL,
    cap integer NOT NULL CHECK (cap BETWEEN 0 AND 1024)
);
CREATE TABLE IF NOT EXISTS fleet_batches (
    id text PRIMARY KEY,
    payload text NOT NULL
);
