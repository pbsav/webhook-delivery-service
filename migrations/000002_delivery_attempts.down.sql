BEGIN;
DROP TRIGGER webhooks_delivery_attempt ON webhooks;
DROP FUNCTION track_delivery_attempt();
DROP TABLE delivery_attempts;
ALTER TABLE webhooks DROP COLUMN last_http_status, DROP COLUMN last_duration_ms;
COMMIT;
