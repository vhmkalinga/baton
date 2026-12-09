-- Fencing tokens. Every claim takes the next value, so a token is never reused,
-- even when a job is released and claimed again.
CREATE SEQUENCE baton_fence;

CREATE TABLE baton_schedules (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name            text NOT NULL UNIQUE CHECK (name <> ''),
  spec            text NOT NULL,
  timezone        text NOT NULL DEFAULT 'UTC',
  queue           text NOT NULL DEFAULT 'default',
  kind            text NOT NULL,
  args            jsonb NOT NULL DEFAULT '{}',
  priority        smallint NOT NULL DEFAULT 0,
  max_attempts    integer NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
  timeout_seconds integer CHECK (timeout_seconds > 0),
  enabled         boolean NOT NULL DEFAULT true,
  next_run_at     timestamptz NOT NULL,
  last_run_at     timestamptz,
  last_job_id     bigint,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX baton_schedules_due ON baton_schedules (next_run_at) WHERE enabled;

CREATE TABLE baton_jobs (
  id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue            text NOT NULL DEFAULT 'default' CHECK (queue <> ''),
  kind             text NOT NULL CHECK (kind <> ''),
  args             jsonb NOT NULL DEFAULT '{}',
  state            text NOT NULL DEFAULT 'available' CHECK (state IN
                     ('scheduled', 'available', 'running', 'retryable', 'succeeded', 'dead', 'cancelled')),
  priority         smallint NOT NULL DEFAULT 0,
  attempt          integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
  max_attempts     integer NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
  timeout_seconds  integer CHECK (timeout_seconds > 0),
  run_at           timestamptz NOT NULL DEFAULT now(),
  idempotency_key  text,
  schedule_id      bigint REFERENCES baton_schedules (id) ON DELETE SET NULL,
  fence            bigint,
  worker_id        text,
  lease_expires_at timestamptz,
  attempted_at     timestamptz,
  finished_at      timestamptz,
  last_error       text,
  result           jsonb,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  -- A job holds a fencing token and a lease exactly while it is running.
  CONSTRAINT baton_jobs_lease CHECK ((state = 'running') = (fence IS NOT NULL AND lease_expires_at IS NOT NULL))
);

CREATE UNIQUE INDEX baton_jobs_idempotency_key ON baton_jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX baton_jobs_ready ON baton_jobs (queue, priority DESC, run_at, id)
  WHERE state IN ('scheduled', 'available', 'retryable');
CREATE INDEX baton_jobs_leases ON baton_jobs (lease_expires_at) WHERE state = 'running';
CREATE INDEX baton_jobs_worker ON baton_jobs (worker_id) WHERE state = 'running';
CREATE INDEX baton_jobs_finished ON baton_jobs (state, finished_at) WHERE finished_at IS NOT NULL;
CREATE INDEX baton_jobs_kind ON baton_jobs (kind, state);

CREATE TABLE baton_events (
  id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  at      timestamptz NOT NULL DEFAULT clock_timestamp(),
  kind    text NOT NULL,
  job_id  bigint REFERENCES baton_jobs (id) ON DELETE CASCADE,
  node_id text,
  attempt integer,
  fence   bigint,
  message text NOT NULL DEFAULT ''
);

CREATE INDEX baton_events_job ON baton_events (job_id, id) WHERE job_id IS NOT NULL;
CREATE INDEX baton_events_kind ON baton_events (kind, at);

CREATE TABLE baton_nodes (
  id           text PRIMARY KEY,
  name         text NOT NULL,
  kind         text NOT NULL CHECK (kind IN ('worker', 'server')),
  host         text NOT NULL,
  pid          integer NOT NULL,
  version      text NOT NULL DEFAULT '',
  queues       text[] NOT NULL DEFAULT '{}',
  concurrency  integer NOT NULL DEFAULT 0,
  heartbeat_ms integer NOT NULL CHECK (heartbeat_ms > 0),
  lease_ms     integer NOT NULL DEFAULT 0 CHECK (lease_ms >= 0), -- job lease length; 0 for servers
  elect        boolean NOT NULL DEFAULT false,
  chaos        boolean NOT NULL DEFAULT false,
  state        text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'draining', 'stopped', 'lost')),
  started_at   timestamptz NOT NULL DEFAULT now(),
  heartbeat_at timestamptz NOT NULL DEFAULT now(),
  stopped_at   timestamptz,
  processed    bigint NOT NULL DEFAULT 0,
  failed       bigint NOT NULL DEFAULT 0
);

-- One row: whoever holds an unexpired lease is the leader for that term.
CREATE TABLE baton_leader (
  id          smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  holder      text NOT NULL,
  term        bigint NOT NULL,
  acquired_at timestamptz NOT NULL,
  renewed_at  timestamptz NOT NULL,
  expires_at  timestamptz NOT NULL
);

-- Wake idle workers as soon as a job is inserted. Polling covers jobs that
-- become due later and notifications lost while a listener reconnects.
CREATE FUNCTION baton_notify_jobs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('baton_jobs', '');
  RETURN NULL;
END
$$;

CREATE TRIGGER baton_jobs_inserted AFTER INSERT ON baton_jobs
  FOR EACH STATEMENT EXECUTE FUNCTION baton_notify_jobs();

-- Every state change writes an event, so dashboards can listen to one channel.
CREATE FUNCTION baton_notify_events() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('baton_events', '');
  RETURN NULL;
END
$$;

CREATE TRIGGER baton_events_inserted AFTER INSERT ON baton_events
  FOR EACH STATEMENT EXECUTE FUNCTION baton_notify_events();
