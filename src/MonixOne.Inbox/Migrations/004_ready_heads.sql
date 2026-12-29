-- One head per ordering key. No handler-specific timeouts are persisted:
-- workers compare the indexed time with the current startup/gap policy.
ALTER TABLE {{schema}}.consumer_state
    ADD COLUMN head_id uuid,
    ADD COLUMN head_sequence bigint,
    ADD COLUMN first_received_at timestamptz,
    ADD COLUMN head_retry_at timestamptz;

CREATE INDEX inbox_active_received_idx ON {{schema}}.inbox
    (handler_id, producer, sequence_scope, object_key, received_at)
    WHERE status IN ('pending', 'retry');

-- Backfill once, in the same migration transaction as the trigger installation.
WITH heads AS (
    SELECT DISTINCT ON (handler_id, producer, sequence_scope, object_key)
        handler_id, producer, sequence_scope, object_key, id, sequence, next_attempt_at,
        min(received_at) OVER (PARTITION BY handler_id, producer, sequence_scope, object_key) AS first_at
    FROM {{schema}}.inbox WHERE status IN ('pending', 'retry')
    ORDER BY handler_id, producer, sequence_scope, object_key, sequence
)
UPDATE {{schema}}.consumer_state s
SET head_id=h.id, head_sequence=h.sequence, first_received_at=h.first_at, head_retry_at=h.next_attempt_at
FROM heads h
WHERE (s.handler_id,s.producer,s.sequence_scope,s.object_key) =
      (h.handler_id,h.producer,h.sequence_scope,h.object_key);

ALTER TABLE {{schema}}.consumer_state
    ADD COLUMN head_kind integer GENERATED ALWAYS AS (
        CASE
            WHEN head_id IS NULL THEN NULL
            WHEN head_sequence <= last_sequence THEN 0
            WHEN head_retry_at IS NOT NULL THEN 3
            WHEN last_sequence IS NULL THEN 1
            WHEN head_sequence - 1 > last_sequence THEN 2
            ELSE 0
        END
    ) STORED,
    ADD COLUMN head_due_at timestamptz GENERATED ALWAYS AS (
        CASE
            WHEN head_sequence <= last_sequence THEN updated_at
            WHEN head_retry_at IS NOT NULL THEN head_retry_at
            WHEN last_sequence IS NOT NULL AND head_sequence - 1 = last_sequence THEN updated_at
            ELSE first_received_at
        END
    ) STORED;

CREATE INDEX consumer_state_ready_head_idx ON {{schema}}.consumer_state
    (handler_id, head_kind, head_due_at, head_id) WHERE head_id IS NOT NULL;

CREATE FUNCTION {{schema}}.refresh_inbox_head() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $fn$
DECLARE
    k {{schema}}.inbox%ROWTYPE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.status NOT IN ('pending','retry') THEN RETURN NULL; END IF;
        k := OLD;
    ELSE
        IF NEW.status NOT IN ('pending','retry') AND
            (TG_OP = 'INSERT' OR OLD.status NOT IN ('pending','retry')) THEN RETURN NULL; END IF;
        k := NEW;
    END IF;

    -- Serialize only the short projection update. A separate statement after
    -- the wait sees the preceding writer's commit under READ COMMITTED.
    PERFORM 1 FROM {{schema}}.consumer_state s
    WHERE (s.handler_id,s.producer,s.sequence_scope,s.object_key) =
          (k.handler_id,k.producer,k.sequence_scope,k.object_key)
    FOR NO KEY UPDATE;

    UPDATE {{schema}}.consumer_state s
    SET (head_id, head_sequence, head_retry_at, first_received_at) = (
        SELECT i.id, i.sequence, i.next_attempt_at,
            (SELECT r.received_at FROM {{schema}}.inbox r
             WHERE (r.handler_id,r.producer,r.sequence_scope,r.object_key) =
                   (k.handler_id,k.producer,k.sequence_scope,k.object_key)
               AND r.status IN ('pending','retry')
             ORDER BY r.received_at LIMIT 1)
        FROM {{schema}}.inbox i
        WHERE (i.handler_id,i.producer,i.sequence_scope,i.object_key) =
              (k.handler_id,k.producer,k.sequence_scope,k.object_key)
          AND i.status IN ('pending','retry')
        ORDER BY i.sequence LIMIT 1
    )
    WHERE (s.handler_id,s.producer,s.sequence_scope,s.object_key) =
          (k.handler_id,k.producer,k.sequence_scope,k.object_key);
    RETURN NULL;
END
$fn$;

CREATE TRIGGER inbox_refresh_head
AFTER INSERT OR UPDATE OF status, received_at, next_attempt_at OR DELETE ON {{schema}}.inbox
FOR EACH ROW EXECUTE FUNCTION {{schema}}.refresh_inbox_head();
