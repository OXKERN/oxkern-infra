CREATE TABLE IF NOT EXISTS assets (
    id         TEXT        PRIMARY KEY,
    name       TEXT        NOT NULL,
    type       TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
