-- SPEC-7.1.1, SPEC-7.1.2: see migrations/sqlite/0045_secrets_pq_key.sql for the rationale.

ALTER TABLE secrets ADD COLUMN ciphertext_pq BYTEA;
ALTER TABLE secrets ALTER COLUMN ciphertext DROP NOT NULL;

INSERT INTO settings (key, value, updated_at)
SELECT
    'secrets.active_key',
    'x25519',
    to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
WHERE NOT EXISTS (SELECT 1 FROM settings WHERE key = 'secrets.active_key')
  AND EXISTS (SELECT 1 FROM secrets);
