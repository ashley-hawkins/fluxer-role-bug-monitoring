// Shared check: compare persisted guild member roles (Postgres KV store) with what the Fluxer API returns.
//
// Sources compared per member:
//   db      row in <kv-table> with table_name = 'guild_members' (the source of truth)
//   list    GET /guilds/:id/members?limit=1000&after=..  (served from the gateway's in-memory guild state)
//   single  GET /guilds/:id/members/:user_id             (served from a fresh DB read; only fetched for mismatches)
//
// Mismatches are re-read from the DB before being reported so a role edit during the run isn't flagged.

import {FluxerAPIError, HTTPError, REST} from '@fluxerjs/rest';
import type {Sql} from 'postgres';

export interface DriftOptions {
	sql: Sql;
	rest: REST;
	guildId: string;
	kvTable?: string;
	singleCheck?: boolean;
	roleless?: boolean;
}

export interface DbMember {
	userId: string;
	roles: Set<string>;
	rawRoles: unknown;
	updatedAt: Date;
	expiresAt: Date | null;
	version: unknown;
	temporary: unknown;
	joinedAt: unknown;
	nick: unknown;
	rowKey: string;
	hasJoinedAt: boolean;
}

export type FindingKind =
	| 'gateway_shows_no_roles'
	| 'postgres_lost_roles_gateway_stale'
	| 'role_mismatch'
	| 'in_gateway_not_in_db'
	| 'in_db_not_in_gateway'
	| 'single_get_differs_from_db'
	| 'db_roles_reference_missing_roles'
	| 'db_member_row_has_ttl'
	| 'db_member_row_expired'
	| 'db_member_row_non_canonical_key'
	| 'db_member_row_partial'
	| 'db_member_has_no_roles';

export interface Finding {
	userId: string;
	kind: FindingKind;
	db: Array<string> | null;
	list: Array<string> | null;
	single?: Array<string> | null;
	dbUpdatedAt?: string;
	dbVersion?: unknown;
	note?: string;
}

export interface DriftSummary {
	guild: string;
	dbMembers: number;
	dbMembersWithNoRoles: number;
	dbExpiredMemberRows: number;
	dbNonCanonicalMemberRows: number;
	gatewayListedMembers: number;
	guildRoles: number;
	findings: number;
}

export interface DriftResult {
	summary: DriftSummary;
	findings: Array<Finding>;
	/** Roles per member as the gateway listed them during this run. */
	gatewayRoles: Map<string, Set<string>>;
}

export function assertIdentifier(value: string, what: string): void {
	if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw new Error(`${what} must be a plain identifier`);
}

export function assertSnowflake(value: string, what: string): void {
	if (!/^\d+$/.test(value)) throw new Error(`${what} must be a numeric snowflake`);
}

function decodeId(value: unknown): string {
	if (value && typeof value === 'object' && '__fluxer_type' in value) {
		return String((value as Record<string, unknown>).value);
	}
	return String(value);
}

function decodeRoleSet(raw: unknown): Set<string> {
	if (raw == null) return new Set();
	if (Array.isArray(raw)) return new Set(raw.map(decodeId));
	if (typeof raw === 'object' && (raw as {__fluxer_type?: string}).__fluxer_type === 'set') {
		return new Set(((raw as {value?: Array<unknown>}).value ?? []).map(decodeId));
	}
	throw new Error(`Unexpected role_ids encoding: ${JSON.stringify(raw)}`);
}

function decodeScalar(raw: unknown): unknown {
	if (raw && typeof raw === 'object' && '__fluxer_type' in raw) return (raw as Record<string, unknown>).value;
	return raw;
}

function jsonObject(value: unknown): Record<string, unknown> {
	return (typeof value === 'string' ? JSON.parse(value) : value) as Record<string, unknown>;
}

interface StoredRow {
	row_key: string;
	row_data: unknown;
	updated_at: Date;
	expires_at: Date | null;
}

function toDbMember(row: StoredRow): DbMember {
	const data = jsonObject(row.row_data);
	return {
		userId: decodeId(data.user_id),
		roles: decodeRoleSet(data.role_ids),
		rawRoles: data.role_ids,
		updatedAt: row.updated_at,
		expiresAt: row.expires_at,
		version: decodeScalar(data.version),
		temporary: data.temporary,
		joinedAt: decodeScalar(data.joined_at),
		nick: data.nick ?? null,
		rowKey: row.row_key ?? '',
		hasJoinedAt: data.joined_at != null,
	};
}

export const sortedIds = (set: Set<string> | null | undefined) => (set ? [...set].sort() : null);
export const sameSet = (a: Set<string>, b: Set<string>) => a.size === b.size && [...a].every((v) => b.has(v));

interface ApiMember {
	user: {id: string};
	roles: Array<string>;
}

/** HTTP status of a Fluxer.js REST error, if it has one. */
export function errorStatus(error: unknown): number | undefined {
	return error instanceof FluxerAPIError || error instanceof HTTPError ? error.statusCode : undefined;
}

/** Fluxer.js REST client for a bot token. `apiBase` may include the version, e.g. https://host/api/v1. */
export function createRest(apiBase: string, token: string): REST {
	const match = apiBase.trim().replace(/\/+$/, '').match(/^(.*?)(?:\/v(\d+))?$/)!;
	return new REST({api: match[1], version: match[2] ?? '1'}).setToken(token);
}

export async function listGatewayMembers(rest: REST, guildId: string): Promise<Map<string, Set<string>>> {
	const members = new Map<string, Set<string>>();
	let after: string | undefined;
	for (;;) {
		const query = new URLSearchParams({limit: '1000'});
		if (after) query.set('after', after);
		const page = await rest.get<Array<ApiMember>>(`/guilds/${guildId}/members?${query}`);
		for (const member of page) members.set(member.user.id, new Set(member.roles));
		if (page.length < 1000) break;
		const last = page.at(-1)!.user.id;
		if (last === after) break;
		after = last;
	}
	return members;
}

export async function getMemberRoles(rest: REST, guildId: string, userId: string): Promise<Set<string> | null> {
	try {
		const member = await rest.get<ApiMember>(`/guilds/${guildId}/members/${userId}`);
		return new Set(member.roles);
	} catch (error) {
		if (errorStatus(error) === 404) return null;
		throw error;
	}
}

export class DriftStore {
	private readonly kvTable: string;
	// Row keys are the primary key columns JSON-encoded and joined with U+001F (see keyFromColumns/encodeValue in
	// PostgresKvQueryExecutor.ts). guild_members and guild_roles both lead with guild_id, so every row of the guild
	// sits in the C-collated range [prefix + U+001F, prefix + U+0020).
	private readonly lower: string;
	private readonly upper: string;
	private static readonly RANGE = `row_key COLLATE "C" >= $1 AND row_key COLLATE "C" < $2`;

	constructor(
		private readonly sql: Sql,
		private readonly guildId: string,
		kvTable = 'fluxer_kv',
	) {
		assertIdentifier(kvTable, 'kv table');
		assertSnowflake(guildId, 'guild id');
		this.kvTable = kvTable;
		const prefix = JSON.stringify({__fluxer_type: 'bigint', value: guildId});
		this.lower = `${prefix}\u001f`;
		this.upper = `${prefix} `;
	}

	async members(): Promise<{live: Map<string, DbMember>; expired: Array<DbMember>}> {
		const rows = await this.sql.unsafe<Array<StoredRow>>(
			`SELECT row_key, row_data, updated_at, expires_at FROM ${this.kvTable}
			 WHERE table_name = 'guild_members' AND ${DriftStore.RANGE}`,
			[this.lower, this.upper],
		);
		const live = new Map<string, DbMember>();
		const expired: Array<DbMember> = [];
		for (const row of rows) {
			const member = toDbMember(row);
			if (member.expiresAt !== null && member.expiresAt.getTime() <= Date.now()) expired.push(member);
			else live.set(member.userId, member);
		}
		return {live, expired};
	}

	async member(userId: string): Promise<DbMember | null> {
		assertSnowflake(userId, 'user id');
		const rowKey = `${this.lower}${JSON.stringify({__fluxer_type: 'bigint', value: userId})}`;
		const rows = await this.sql.unsafe<Array<StoredRow>>(
			`SELECT row_key, row_data, updated_at, expires_at FROM ${this.kvTable}
			 WHERE table_name = 'guild_members' AND row_key = $1 AND (expires_at IS NULL OR expires_at > now())`,
			[rowKey],
		);
		return rows[0] ? toDbMember(rows[0]) : null;
	}

	// Rows whose row_data says they belong to this guild but whose row_key isn't the canonical bigint encoding.
	// The Postgres KV store keys rows by the JSON encoding of the bound values, so a write that bound guild_id/user_id
	// as a string or number (instead of a bigint) lands in a separate row that Cassandra would have merged.
	async nonCanonicalMembers(): Promise<Array<DbMember>> {
		const rows = await this.sql.unsafe<Array<StoredRow>>(
			`SELECT row_key, row_data, updated_at, expires_at FROM ${this.kvTable}
			 WHERE table_name = 'guild_members' AND NOT (${DriftStore.RANGE})
			   AND (row_data -> 'guild_id' ->> 'value' = $3 OR row_data ->> 'guild_id' = $3)`,
			[this.lower, this.upper, this.guildId],
		);
		return rows.map(toDbMember);
	}

	async roleIds(): Promise<Set<string>> {
		const rows = await this.sql.unsafe<Array<{row_data: unknown}>>(
			`SELECT row_data FROM ${this.kvTable}
			 WHERE table_name = 'guild_roles' AND ${DriftStore.RANGE} AND (expires_at IS NULL OR expires_at > now())`,
			[this.lower, this.upper],
		);
		return new Set(rows.map((row) => decodeId(jsonObject(row.row_data).role_id)));
	}
}

export async function runDriftCheck(options: DriftOptions): Promise<DriftResult> {
	const {sql, guildId, singleCheck = true, roleless = false} = options;
	const {rest} = options;
	const store = new DriftStore(sql, guildId, options.kvTable);

	const [{live: dbMembers, expired}, roleIds, listMembers, nonCanonical] = await Promise.all([
		store.members(),
		store.roleIds(),
		listGatewayMembers(rest, guildId),
		store.nonCanonicalMembers(),
	]);
	const findings: Array<Finding> = [];
	const fromRow = (member: DbMember) => ({
		userId: member.userId,
		db: sortedIds(member.roles),
		list: sortedIds(listMembers.get(member.userId)),
		dbUpdatedAt: member.updatedAt.toISOString(),
		dbVersion: member.version,
	});

	const candidates = new Set<string>();
	for (const [userId, member] of dbMembers) {
		const listed = listMembers.get(userId);
		if (!listed || !sameSet(member.roles, listed)) candidates.add(userId);
	}
	for (const userId of listMembers.keys()) if (!dbMembers.has(userId)) candidates.add(userId);

	for (const userId of candidates) {
		// Re-read both sides to filter out edits that happened during the run.
		const db = await store.member(userId);
		const listed = listMembers.get(userId) ?? null;
		const single = singleCheck ? await getMemberRoles(rest, guildId, userId) : undefined;
		const base = {
			userId,
			db: sortedIds(db?.roles),
			list: sortedIds(listed),
			...(single !== undefined ? {single: sortedIds(single)} : {}),
			dbUpdatedAt: db?.updatedAt.toISOString(),
			dbVersion: db?.version,
		};
		if (!db && listed) {
			findings.push({...base, kind: 'in_gateway_not_in_db', note: 'gateway still lists a member with no live DB row'});
		} else if (db && !listed) {
			findings.push({...base, kind: 'in_db_not_in_gateway', note: 'member row exists but gateway list omits it'});
		} else if (db && listed && !sameSet(db.roles, listed)) {
			const kind =
				listed.size === 0 && db.roles.size > 0
					? 'gateway_shows_no_roles'
					: db.roles.size === 0 && listed.size > 0
						? 'postgres_lost_roles_gateway_stale'
						: 'role_mismatch';
			findings.push({...base, kind});
		}
		if (db && single != null && !sameSet(db.roles, single)) {
			findings.push({...base, kind: 'single_get_differs_from_db', note: 'unexpected: this endpoint reads the DB'});
		}
	}

	for (const member of dbMembers.values()) {
		const dangling = [...member.roles].filter((id) => !roleIds.has(id) && id !== guildId);
		if (dangling.length > 0) {
			findings.push({
				...fromRow(member),
				kind: 'db_roles_reference_missing_roles',
				note: `missing guild_roles rows: ${dangling.join(', ')}`,
			});
		}
		if (member.expiresAt !== null) {
			findings.push({
				...fromRow(member),
				kind: 'db_member_row_has_ttl',
				note: `guild_members rows should never expire; expires_at=${member.expiresAt.toISOString()}`,
			});
		}
		if (!member.hasJoinedAt) {
			findings.push({
				...fromRow(member),
				kind: 'db_member_row_partial',
				note: 'row has no joined_at: likely re-created by a patch that landed after the member was deleted',
			});
		}
		if (roleless && member.roles.size === 0) {
			findings.push({
				...fromRow(member),
				kind: 'db_member_has_no_roles',
				note: `joined_at=${member.joinedAt ?? '-'} nick=${JSON.stringify(member.nick)} temporary=${member.temporary ?? '-'} raw_role_ids=${JSON.stringify(member.rawRoles)}`,
			});
		}
	}
	for (const member of expired) {
		findings.push({
			...fromRow(member),
			kind: 'db_member_row_expired',
			note: `row is hidden from reads; expires_at=${member.expiresAt!.toISOString()}`,
		});
	}
	for (const member of nonCanonical) {
		findings.push({
			...fromRow(member),
			kind: 'db_member_row_non_canonical_key',
			note: `duplicate row under key ${JSON.stringify(member.rowKey)}; canonical row ${dbMembers.has(member.userId) ? 'also exists' : 'missing'}`,
		});
	}

	return {
		summary: {
			guild: guildId,
			dbMembers: dbMembers.size,
			dbMembersWithNoRoles: [...dbMembers.values()].filter((m) => m.roles.size === 0).length,
			dbExpiredMemberRows: expired.length,
			dbNonCanonicalMemberRows: nonCanonical.length,
			gatewayListedMembers: listMembers.size,
			guildRoles: roleIds.size,
			findings: findings.length,
		},
		findings,
		gatewayRoles: listMembers,
	};
}
