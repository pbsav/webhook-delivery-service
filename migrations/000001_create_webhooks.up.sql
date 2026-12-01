BEGIN;

CREATE TABLE webhooks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key TEXT NOT NULL,
    url TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until TIMESTAMPTZ,
    claim_token UUID,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ,

    CONSTRAINT webhooks_idempotency_key_unique UNIQUE (idempotency_key),
    CONSTRAINT webhooks_idempotency_key_not_blank CHECK (btrim(idempotency_key) <> ''),
    CONSTRAINT webhooks_url_not_blank CHECK (btrim(url) <> ''),
    CONSTRAINT webhooks_status_valid CHECK (status IN ('pending', 'processing', 'delivered', 'failed')),
    CONSTRAINT webhooks_max_attempts_positive CHECK (max_attempts > 0),
    CONSTRAINT webhooks_attempts_valid CHECK (attempts >= 0 AND attempts <= max_attempts),
    CONSTRAINT webhooks_pending_has_attempts_left CHECK (status <> 'pending' OR attempts < max_attempts),
    CONSTRAINT webhooks_started_has_attempt CHECK (status = 'pending' OR attempts > 0),
    CONSTRAINT webhooks_claim_matches_status CHECK (
        (status = 'processing' AND locked_until IS NOT NULL AND claim_token IS NOT NULL)
        OR
        (status <> 'processing' AND locked_until IS NULL AND claim_token IS NULL)
    ),
    CONSTRAINT webhooks_delivery_matches_status CHECK (
        (status = 'delivered') = (delivered_at IS NOT NULL)
    )
);


CREATE INDEX webhooks_pending_due_idx
    ON webhooks (next_retry_at, created_at, id)
    WHERE status = 'pending';


CREATE INDEX webhooks_processing_expired_idx
    ON webhooks (locked_until, id)
    WHERE status = 'processing';

COMMIT;
