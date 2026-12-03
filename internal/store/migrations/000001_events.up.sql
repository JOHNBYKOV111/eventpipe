-- П11: таблица событий. Идемпотентность потока держит UNIQUE (source, id):
-- повторная доставка не создаёт дублей, см. internal/store/repo/batch.go.
CREATE TABLE events (
    source      text        NOT NULL,
    id          text        NOT NULL,
    type        text        NOT NULL,
    occurred_at timestamptz,
    payload     jsonb       NOT NULL,
    metadata    jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT events_source_id_key UNIQUE (source, id)
);
