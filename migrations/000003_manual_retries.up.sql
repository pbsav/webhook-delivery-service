BEGIN;
CREATE TABLE webhook_retries (
    webhook_id uuid NOT NULL REFERENCES webhooks(id) ON DELETE CASCADE,
    idempotency_key text NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 256),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (webhook_id,idempotency_key)
);

CREATE FUNCTION retry_webhook(p_id uuid,p_key text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE current_status text; current_limit integer;
BEGIN
    SELECT status,max_attempts INTO current_status,current_limit FROM webhooks WHERE id=p_id FOR UPDATE;
    IF NOT FOUND THEN RETURN 'not_found'; END IF;
    IF EXISTS (SELECT 1 FROM webhook_retries WHERE webhook_id=p_id AND idempotency_key=p_key) THEN
        RETURN 'replay';
    END IF;
    IF current_status<>'failed' OR current_limit>2147483642 THEN RETURN 'conflict'; END IF;
    UPDATE webhooks SET status='pending',max_attempts=attempts+5,next_retry_at=statement_timestamp(),
        last_error=NULL,last_http_status=NULL,last_duration_ms=NULL,updated_at=statement_timestamp()
        WHERE id=p_id;
    INSERT INTO webhook_retries(webhook_id,idempotency_key) VALUES (p_id,p_key);
    RETURN 'accepted';
END;
$$;
COMMIT;
