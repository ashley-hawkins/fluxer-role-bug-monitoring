-- Records every write that removes roles from a guild member, or deletes a member row that had roles,
-- in the Fluxer Postgres KV table. Read-only for the app: it never blocks or alters a write.
--
-- Install:   psql "$DATABASE_URL" -f role-loss-trap.sql
-- Inspect:   SELECT * FROM fluxer_role_loss_log ORDER BY logged_at DESC;
-- Remove:    DROP TRIGGER fluxer_role_loss_trap ON fluxer_kv;
--            DROP FUNCTION fluxer_role_loss_trap();
--            DROP TABLE fluxer_role_loss_log;
--
-- If you renamed the KV table, replace fluxer_kv below.

CREATE TABLE IF NOT EXISTS fluxer_role_loss_log (
	id bigserial PRIMARY KEY,
	logged_at timestamptz NOT NULL DEFAULT clock_timestamp(),
	op text NOT NULL,
	guild_id text,
	user_id text,
	old_role_count int,
	new_role_count int,
	old_role_ids jsonb,
	new_role_ids jsonb,
	old_version jsonb,
	new_version jsonb,
	old_joined_at jsonb,
	new_joined_at jsonb,
	old_updated_at timestamptz,
	new_expires_at timestamptz,
	application_name text,
	client_addr inet,
	backend_pid int,
	query text
);

CREATE OR REPLACE FUNCTION fluxer_role_loss_trap() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
	old_count int := coalesce(jsonb_array_length(OLD.row_data -> 'role_ids' -> 'value'), 0);
	new_count int := 0;
BEGIN
	IF TG_OP = 'UPDATE' THEN
		new_count := coalesce(jsonb_array_length(NEW.row_data -> 'role_ids' -> 'value'), 0);
	END IF;
	IF old_count > 0 AND (TG_OP = 'DELETE' OR new_count < old_count) THEN
		BEGIN
			INSERT INTO fluxer_role_loss_log (
				op, guild_id, user_id, old_role_count, new_role_count, old_role_ids, new_role_ids,
				old_version, new_version, old_joined_at, new_joined_at, old_updated_at, new_expires_at,
				application_name, client_addr, backend_pid, query
			) VALUES (
				TG_OP,
				OLD.row_data -> 'guild_id' ->> 'value',
				OLD.row_data -> 'user_id' ->> 'value',
				old_count,
				CASE WHEN TG_OP = 'UPDATE' THEN new_count END,
				OLD.row_data -> 'role_ids',
				CASE WHEN TG_OP = 'UPDATE' THEN NEW.row_data -> 'role_ids' END,
				OLD.row_data -> 'version',
				CASE WHEN TG_OP = 'UPDATE' THEN NEW.row_data -> 'version' END,
				OLD.row_data -> 'joined_at',
				CASE WHEN TG_OP = 'UPDATE' THEN NEW.row_data -> 'joined_at' END,
				OLD.updated_at,
				CASE WHEN TG_OP = 'UPDATE' THEN NEW.expires_at END,
				current_setting('application_name', true),
				inet_client_addr(),
				pg_backend_pid(),
				left(current_query(), 4000)
			);
		EXCEPTION WHEN OTHERS THEN
			-- Never let logging break an app write.
			RAISE WARNING 'fluxer_role_loss_trap failed: %', SQLERRM;
		END;
	END IF;
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS fluxer_role_loss_trap ON fluxer_kv;
CREATE TRIGGER fluxer_role_loss_trap
	AFTER UPDATE OR DELETE ON fluxer_kv
	FOR EACH ROW
	WHEN (OLD.table_name = 'guild_members')
	EXECUTE FUNCTION fluxer_role_loss_trap();
