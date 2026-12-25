-- source: the simulated upstream systems, and a ledger of everything they ever produced.
-- The ledger is the ground truth that the drills compare the loaded data with.
CREATE SCHEMA source;

CREATE TABLE source.order_batch (
    batch_id       bigint      PRIMARY KEY,
    file_name      text        NOT NULL UNIQUE,
    first_order_id bigint      NOT NULL,
    last_order_id  bigint      NOT NULL,
    event_time     timestamptz NOT NULL,
    emitted_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE source.payment (
    payment_seq bigint        PRIMARY KEY,
    order_id    bigint        NOT NULL,
    amount      numeric(12,2) NOT NULL,
    method      text          NOT NULL,
    event_time  timestamptz   NOT NULL,
    recorded_at timestamptz   NOT NULL DEFAULT now()
);

CREATE TABLE source.customer_snapshot (
    snapshot_id bigint      PRIMARY KEY,
    file_name   text        NOT NULL UNIQUE,
    row_count   integer     NOT NULL,
    as_of       timestamptz NOT NULL
);

-- data: what the readers use.
CREATE SCHEMA data;

CREATE TABLE data.orders (
    order_id    bigint        PRIMARY KEY,
    customer_id bigint        NOT NULL,
    amount      numeric(12,2) NOT NULL CHECK (amount >= 0),
    ordered_at  timestamptz   NOT NULL,
    run_id      uuid          NOT NULL,
    loaded_at   timestamptz   NOT NULL DEFAULT now()
);
CREATE INDEX orders_ordered_at ON data.orders (ordered_at);

CREATE TABLE data.daily_sales (
    sales_date  date          PRIMARY KEY,
    order_count bigint        NOT NULL,
    revenue     numeric(18,2) NOT NULL   -- wider than an amount, because it is a sum
);

CREATE TABLE data.payments (
    payment_seq bigint        PRIMARY KEY,
    order_id    bigint        NOT NULL,
    amount      numeric(12,2) NOT NULL,
    method      text          NOT NULL,
    event_time  timestamptz   NOT NULL,
    run_id      uuid          NOT NULL,
    loaded_at   timestamptz   NOT NULL DEFAULT now()
);

CREATE TABLE data.customers (
    customer_id bigint      PRIMARY KEY,
    name        text        NOT NULL,
    city        text        NOT NULL,
    segment     text        NOT NULL,
    is_active   boolean     NOT NULL DEFAULT true,
    as_of       timestamptz NOT NULL
);

-- ops: what the reliability layer uses.
CREATE SCHEMA ops;

CREATE TABLE ops.pipeline_run (
    run_id        uuid        PRIMARY KEY,
    pipeline      text        NOT NULL,
    started_at    timestamptz NOT NULL,
    ended_at      timestamptz,
    status        text        NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    rows_read     bigint,
    rows_written  bigint,
    rows_rejected bigint,
    error_type    text,
    error_message text,
    CHECK ((status = 'running') = (ended_at IS NULL))
);
CREATE INDEX pipeline_run_recent ON ops.pipeline_run (pipeline, started_at DESC);

CREATE TABLE ops.dataset_freshness (
    dataset        text        PRIMARY KEY,
    loaded_through timestamptz NOT NULL,   -- source fully read up to this moment
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ops.quality_result (
    run_id     uuid    NOT NULL REFERENCES ops.pipeline_run (run_id),
    check_name text    NOT NULL,
    severity   text    NOT NULL CHECK (severity IN ('error', 'warn')),
    passed     boolean NOT NULL,
    PRIMARY KEY (run_id, check_name)
);

CREATE TABLE ops.rejected_row (
    dataset      text        NOT NULL,
    business_key text        NOT NULL,
    reason       text        NOT NULL,
    run_id       uuid        NOT NULL REFERENCES ops.pipeline_run (run_id),
    rejected_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, business_key)
);

-- Files that could not be read. A row stays open until the same file arrives again and loads.
CREATE TABLE ops.quarantined_file (
    dataset        text        NOT NULL,
    file_name      text        NOT NULL,
    reason         text        NOT NULL,
    run_id         uuid        NOT NULL REFERENCES ops.pipeline_run (run_id),
    quarantined_at timestamptz NOT NULL DEFAULT now(),
    resolved_at    timestamptz,
    PRIMARY KEY (dataset, file_name)
);

-- Least privilege. Nobody but the simulator writes to source, and only the pipelines write to data.
GRANT USAGE ON SCHEMA source TO source_app, pipeline;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA source TO source_app;
GRANT SELECT ON source.payment TO pipeline;

GRANT USAGE ON SCHEMA data, ops TO pipeline;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA data TO pipeline;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA ops TO pipeline;

GRANT USAGE ON SCHEMA ops TO exporter;
GRANT SELECT ON ALL TABLES IN SCHEMA ops TO exporter;
