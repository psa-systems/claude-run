-- SPEC-7.1.1, SPEC-7.1.2: the secrets key moves to post-quantum `age` identities while every
-- legacy X25519 key file keeps decrypting what it already stored. A secret's ciphertext now has
-- a second, nullable home: `ciphertext_pq`, written once the active key is post-quantum.
--
-- `secrets.active_key` in `settings` names which column `src/state.rs`'s `secret_*` functions
-- read and write for every row: 'x25519' (the existing `ciphertext` column) or 'pq'
-- (`ciphertext_pq`). This piece only makes that per-row choice marker-aware; a sibling issue owns
-- the multi-row rotation transaction that re-encrypts every row and flips the marker in one step.
--
-- Only an existing deployment gets a row here, and only 'x25519': it already has rows in
-- `secrets`, encrypted under the X25519 key that has been active until now. A brand new store has
-- none yet and stays unmarked, the same way a fresh `settings` has no `instance.id` row until
-- `ensure_instance_id` creates one; `settings::secrets_active_key` reads an absent row as 'pq',
-- matching the post-quantum key `secrets::ensure_key` generates for a store with nothing to
-- migrate.
--
-- `ciphertext` moves from `NOT NULL` to nullable in the same step: a row written once the active
-- key is post-quantum carries its ciphertext in `ciphertext_pq` instead and leaves `ciphertext`
-- unset. SQLite has no `ALTER COLUMN`, so the table is rebuilt.

CREATE TABLE secrets_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    ciphertext BLOB,
    ciphertext_pq BLOB,
    created_at TEXT NOT NULL,
    last_used_at TEXT
);

INSERT INTO secrets_new (id, name, ciphertext, created_at, last_used_at)
SELECT id, name, ciphertext, created_at, last_used_at FROM secrets;

DROP TABLE secrets;

ALTER TABLE secrets_new RENAME TO secrets;

INSERT INTO settings (key, value, updated_at)
SELECT 'secrets.active_key', 'x25519', strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
WHERE NOT EXISTS (SELECT 1 FROM settings WHERE key = 'secrets.active_key')
  AND EXISTS (SELECT 1 FROM secrets);
