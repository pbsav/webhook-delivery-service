BEGIN;

ALTER TABLE webhooks ADD COLUMN last_http_status integer CHECK (last_http_status BETWEEN 100 AND 599);
ALTER TABLE webhooks ADD COLUMN last_duration_ms bigint CHECK (last_duration_ms >= 0);

CREATE TABLE delivery_attempts (
    claim_token uuid PRIMARY KEY,
    webhook_id uuid NOT NULL REFERENCES webhooks(id) ON DELETE CASCADE,
    attempt_number integer NOT NULL CHECK (attempt_number > 0),
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    outcome text NOT NULL CHECK (outcome IN ('processing','delivered','retry','failed','expired')),
    http_status integer CHECK (http_status BETWEEN 100 AND 599),
    duration_ms bigint CHECK (duration_ms >= 0),
    error text,
    CHECK ((outcome='processing') = (finished_at IS NULL))
);
CREATE INDEX delivery_attempts_webhook_idx ON delivery_attempts(webhook_id, attempt_number, started_at, claim_token);

CREATE FUNCTION track_delivery_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status='processing' AND OLD.claim_token IS DISTINCT FROM NEW.claim_token THEN
        UPDATE delivery_attempts SET
            finished_at=statement_timestamp(),
            outcome=CASE WHEN OLD.locked_until<=statement_timestamp() OR NEW.status='processing' THEN 'expired'
                         WHEN NEW.status='pending' THEN 'retry' ELSE NEW.status END,
            http_status=NEW.last_http_status,
            duration_ms=NEW.last_duration_ms,
            error=NEW.last_error
        WHERE claim_token=OLD.claim_token AND finished_at IS NULL;
    END IF;
    IF NEW.status='processing' AND NEW.claim_token IS DISTINCT FROM OLD.claim_token THEN
        NEW.last_http_status=NULL;
        NEW.last_duration_ms=NULL;
        INSERT INTO delivery_attempts(claim_token,webhook_id,attempt_number,started_at,outcome)
        VALUES (NEW.claim_token,NEW.id,NEW.attempts,statement_timestamp(),'processing');
    END IF;
    RETURN NEW;
END;
$$;

-- Сохраняем текущие захваты при обновлении существующей БД. Прошлые попытки восстановить нельзя.
INSERT INTO delivery_attempts(claim_token,webhook_id,attempt_number,started_at,outcome)
SELECT claim_token,id,attempts,updated_at,'processing' FROM webhooks WHERE status='processing';

CREATE TRIGGER webhooks_delivery_attempt BEFORE UPDATE ON webhooks
FOR EACH ROW EXECUTE FUNCTION track_delivery_attempt();
COMMIT;
