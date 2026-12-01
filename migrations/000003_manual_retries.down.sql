BEGIN;
DROP FUNCTION retry_webhook(uuid,text);
DROP TABLE webhook_retries;
COMMIT;
