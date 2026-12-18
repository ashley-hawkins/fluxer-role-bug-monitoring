// Throwaway Postgres helpers for the harnesses (docker container on port 55432, see README).
import {SQL} from 'bun';

export const DATABASE_URL = 'postgres://postgres:pw@127.0.0.1:55432/postgres';

const big = (v: string) => ({__fluxer_type: 'bigint', value: v});
export const key = (...ids: Array<string>) => ids.map((id) => JSON.stringify(big(id))).join('\u001f');
const roleSet = (ids: Array<string>) => (ids.length ? {__fluxer_type: 'set', value: ids.map(big)} : null);

/** Fresh fluxer_kv with the same columns Fluxer's Postgres KV store creates, and no trap installed. */
export async function resetDb(): Promise<SQL> {
	const sql = new SQL(DATABASE_URL);
	await sql.unsafe(`
		DROP TABLE IF EXISTS fluxer_kv;
		DROP TABLE IF EXISTS fluxer_role_loss_log;
		DROP FUNCTION IF EXISTS fluxer_role_loss_trap();
		CREATE TABLE fluxer_kv (
			table_name text NOT NULL, partition_key text COLLATE "C" NOT NULL, row_key text COLLATE "C" NOT NULL,
			row_data jsonb NOT NULL, expires_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now(), sort_id bigint,
			PRIMARY KEY (table_name, row_key))`);
	return sql;
}

async function put(sql: SQL, table: string, rowKey: string, data: unknown) {
	await sql.unsafe(
		`INSERT INTO fluxer_kv (table_name, partition_key, row_key, row_data) VALUES ($1, $2, $2, $3::text::jsonb)`,
		[table, rowKey, JSON.stringify(data)],
	);
}

export async function putRole(sql: SQL, guildId: string, roleId: string) {
	await put(sql, 'guild_roles', key(guildId, roleId), {guild_id: big(guildId), role_id: big(roleId)});
}

export async function putMember(sql: SQL, guildId: string, userId: string, roles: Array<string>, version = 3) {
	await put(sql, 'guild_members', key(guildId, userId), {
		guild_id: big(guildId),
		user_id: big(userId),
		role_ids: roleSet(roles),
		version,
		joined_at: {__fluxer_type: 'date', value: '2025-01-01T00:00:00.000Z'},
	});
}

/** Clears a member's roles the way the KV store's patch does (row_data || patch), without bumping version. */
export async function clearRolesInPlace(sql: SQL, guildId: string, userId: string) {
	await sql.unsafe(
		`INSERT INTO fluxer_kv AS kv (table_name, partition_key, row_key, row_data)
		 VALUES ('guild_members', $1, $1, '{"role_ids":null}'::jsonb)
		 ON CONFLICT (table_name, row_key) DO UPDATE SET row_data = kv.row_data || EXCLUDED.row_data, updated_at = now()`,
		[key(guildId, userId)],
	);
}

/** Roles currently stored for a member, as strings. */
export async function storedRoles(sql: SQL, guildId: string, userId: string): Promise<Array<string> | null> {
	const rows = await sql.unsafe(`SELECT row_data FROM fluxer_kv WHERE table_name = 'guild_members' AND row_key = $1`, [
		key(guildId, userId),
	]);
	if (!rows.length) return null;
	const data = typeof rows[0].row_data === 'string' ? JSON.parse(rows[0].row_data) : rows[0].row_data;
	return (data.role_ids?.value ?? []).map((r: {value: string}) => r.value);
}
