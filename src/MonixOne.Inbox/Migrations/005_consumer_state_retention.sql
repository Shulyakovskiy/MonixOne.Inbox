CREATE INDEX consumer_state_retention_idx ON {{schema}}.consumer_state (handler_id, updated_at)
    WHERE head_id IS NULL;
