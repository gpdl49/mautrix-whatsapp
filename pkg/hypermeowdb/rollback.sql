-- Returns a hypermeow database (v22, or v18 after a failed upgrade) to whatsmeow v16.
-- Postgres only. See third_party/HYPERMEOW.md.
-- Stop the bridge and back up first. Run it in one transaction:
--   psql --single-transaction -v ON_ERROR_STOP=1 -f rollback.sql
--
-- whatsmeow also opens a v22 database without this. But it would then skip its own
-- v17 to v22 when they are released, so do not leave the version at 22.
--
-- What is lost: WhatsApp usernames (fetched again), the hosted-account flag,
-- post-quantum prekeys (unused unless GetPQSignalGates is set). Sessions, sender keys,
-- identities, app state and the LID map are not touched.
DROP TABLE IF EXISTS whatsmeow_kyber_pre_keys;
DROP TABLE IF EXISTS whatsmeow_kyber_state;
ALTER TABLE whatsmeow_event_buffer DROP COLUMN IF EXISTS group_status;
ALTER TABLE whatsmeow_device DROP COLUMN IF EXISTS is_hosted;
ALTER TABLE whatsmeow_contacts DROP COLUMN IF EXISTS username;
DROP INDEX IF EXISTS whatsmeow_sender_keys_sender_idx;
DROP INDEX IF EXISTS whatsmeow_identity_keys_their_pattern_idx;
DROP INDEX IF EXISTS whatsmeow_sessions_their_pattern_idx;
DROP INDEX IF EXISTS whatsmeow_sender_keys_sender_pattern_idx;
UPDATE whatsmeow_version SET version=16, compat=8;
