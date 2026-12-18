#!/usr/bin/env bun
// Fluxer bot that watches one guild for role drift between the gateway's in-memory member copy and Postgres.
// It talks to Fluxer through Fluxer.js (@fluxerjs/core) and to Postgres through postgres.js, and runs on Bun or Deno.
//
// - Every CHECK_INTERVAL_MINUTES it runs the drift check (drift.ts) and posts to REPORT_CHANNEL_ID when it finds
//   mismatches. Clean runs post nothing. A mismatch set identical to the last one posted is not repeated unless
//   REPEAT_UNCHANGED=true.
// - "!drift" in the report channel runs a check on demand and always answers, including "no mismatches".
//   "!drift roleless" also lists every member whose Postgres row has no roles.
// - When a GUILD_MEMBER_UPDATE leaves a member with no roles, it looks up fluxer_role_loss_log (role-loss-trap.sql),
//   the member's Postgres row and the guild audit log, and posts what it found.
//
// Environment:
//   FLUXER_API               API base including the version, e.g. https://chat.example.com/api/v1   (required)
//   FLUXER_BOT_TOKEN         bot token, without the "Bot " prefix                                     (required)
//   DATABASE_URL             Postgres connection URI for the Fluxer database                         (required)
//   REPORT_CHANNEL_ID        channel to post reports in and take commands from                       (required)
//   GUILD_ID                 guild to watch                         (default: the report channel's guild)
//   KV_TABLE                 Postgres KV table name                                    (default fluxer_kv)
//   CHECK_INTERVAL_MINUTES   minutes between automatic checks                          (default 10)
//   COMMAND                  command word                                              (default !drift)
//   REPEAT_UNCHANGED         repost an unchanged mismatch set on every run             (default false)
//   ROLE_LOSS_WINDOW_MINUTES how far back to search the role-loss log and audit log    (default 30)
//   INSTALL_TRAP             install role-loss-trap.sql at startup when it's missing   (default true)
//
// The bot needs to be in the watched guild with View Audit Log (for the audit-log part of role-loss alerts), and
// able to see and send messages in the report channel, which can be in another guild.

import {readFile} from 'node:fs/promises';
import process from 'node:process';
import {setTimeout as sleep} from 'node:timers/promises';
import {fileURLToPath} from 'node:url';
import {Client, Events} from '@fluxerjs/core';
import postgres from 'postgres';
import {assertIdentifier, assertSnowflake, DriftStore, errorStatus, type Finding, runDriftCheck} from './drift.ts';

function env(name: string, fallback?: string): string {
	const value = process.env[name] ?? fallback;
	if (value === undefined || value === '') {
		console.error(`Missing ${name}. See the comment at the top of bot.ts.`);
		process.exit(2);
	}
	return value;
}

const config = {
	api: env('FLUXER_API').replace(/\/+$/, ''),
	token: env('FLUXER_BOT_TOKEN'),
	databaseUrl: env('DATABASE_URL'),
	reportChannelId: env('REPORT_CHANNEL_ID'),
	guildId: process.env.GUILD_ID || null,
	kvTable: env('KV_TABLE', 'fluxer_kv'),
	intervalMs: Number(env('CHECK_INTERVAL_MINUTES', '10')) * 60_000,
	command: env('COMMAND', '!drift'),
	repeatUnchanged: env('REPEAT_UNCHANGED', 'false') === 'true',
	roleLossWindowMinutes: Number(env('ROLE_LOSS_WINDOW_MINUTES', '30')),
	installTrap: env('INSTALL_TRAP', 'true') !== 'false',
};
assertSnowflake(config.reportChannelId, 'REPORT_CHANNEL_ID');
if (config.guildId !== null) assertSnowflake(config.guildId, 'GUILD_ID');
assertIdentifier(config.kvTable, 'KV_TABLE');
if (!(config.intervalMs > 0)) throw new Error('CHECK_INTERVAL_MINUTES must be positive');
if (!(config.roleLossWindowMinutes > 0)) throw new Error('ROLE_LOSS_WINDOW_MINUTES must be positive');

const MESSAGE_LIMIT = 1900;
const FLUXER_EPOCH = 1420070400000n;
const AUDIT_MEMBER_UPDATE = 24;
const AUDIT_MEMBER_ROLE_UPDATE = 25;

// Fluxer.js strips a trailing /v1 from api_public. The gateway URL comes from GET /gateway/bot on login.
const client = new Client({
	instance: {api_public: config.api},
	ignoredEvents: ['TYPING_START', 'PRESENCE_UPDATE', 'MESSAGE_REACTION_ADD', 'MESSAGE_REACTION_REMOVE'],
});
// Set before login so the startup checks below can use REST.
const rest = client.rest.setToken(config.token);
const sql = postgres(config.databaseUrl, {onnotice: () => {}});

const log = (...parts: Array<unknown>) => console.log(new Date().toISOString(), ...parts);

// ---------------------------------------------------------------------------------------------------------------
// Guild state

let guildId = '';
let store: DriftStore;
let botUserId = '';
const roleNames = new Map<string, string>();
/** Roles per member as last seen on the gateway (from drift runs and member events). */
const knownRoles = new Map<string, {roles: Set<string>; at: number}>();

async function refreshRoleNames(): Promise<void> {
	const roles = await rest.get<Array<{id: string; name: string}>>(`/guilds/${guildId}/roles`);
	roleNames.clear();
	for (const role of roles) roleNames.set(role.id, role.name);
}

function roleList(ids: Iterable<string> | null | undefined): string {
	if (ids == null) return '(not present)';
	const names = [...ids].map((id) => (roleNames.has(id) ? roleNames.get(id)! : `unknown role ${id}`));
	return names.length === 0 ? '(none)' : names.sort().join(', ');
}

function snowflakeTime(id: string): number {
	return Number((BigInt(id) >> 22n) + FLUXER_EPOCH);
}

function shortTime(value: Date | string | number | null | undefined): string {
	if (value == null) return '-';
	const date = value instanceof Date ? value : new Date(value);
	return Number.isNaN(date.getTime()) ? String(value) : `${date.toISOString().slice(0, 19).replace('T', ' ')} UTC`;
}

// ---------------------------------------------------------------------------------------------------------------
// Posting

function splitMessage(text: string): Array<string> {
	const chunks: Array<string> = [];
	let current = '';
	for (const line of text.split('\n')) {
		const piece = line.length > MESSAGE_LIMIT ? `${line.slice(0, MESSAGE_LIMIT - 1)}…` : line;
		if (current.length + piece.length + 1 > MESSAGE_LIMIT) {
			chunks.push(current);
			current = '';
		}
		current = current ? `${current}\n${piece}` : piece;
	}
	if (current) chunks.push(current);
	return chunks;
}

async function post(channelId: string, text: string, replyTo?: string): Promise<void> {
	for (const [index, content] of splitMessage(text).entries()) {
		await rest.post(`/channels/${channelId}/messages`, {
			body: {
				content,
				// Show user mentions as names without pinging anyone.
				allowed_mentions: {},
				...(index === 0 && replyTo ? {message_reference: {message_id: replyTo}} : {}),
			},
		});
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Drift reports

const KIND_LABELS: Record<Finding['kind'], string> = {
	gateway_shows_no_roles: 'Gateway shows no roles, Postgres has roles',
	postgres_lost_roles_gateway_stale:
		'Postgres has no roles, gateway still shows roles (lost in the database; the next refresh will show it)',
	role_mismatch: 'Gateway and Postgres roles differ',
	in_gateway_not_in_db: 'In the gateway member list, no Postgres row',
	in_db_not_in_gateway: 'Postgres row, missing from the gateway member list',
	single_get_differs_from_db: 'Single-member GET disagrees with Postgres (unexpected)',
	db_roles_reference_missing_roles: 'Postgres roles point at deleted roles',
	db_member_row_has_ttl: 'Member row has an expiry set',
	db_member_row_expired: 'Member row has expired (hidden from reads)',
	db_member_row_non_canonical_key: 'Duplicate member row under a non-bigint key',
	db_member_row_partial: 'Partial member row (no joined_at)',
	db_member_has_no_roles: 'No roles in Postgres',
};

function fingerprint(findings: Array<Finding>): string {
	return JSON.stringify(
		findings.map((f) => [f.kind, f.userId, f.db, f.list, f.single ?? null, f.note ?? null]).sort(),
	);
}

function formatReport(result: Awaited<ReturnType<typeof runDriftCheck>>): string {
	const {summary, findings} = result;
	const lines = [
		`**Role drift check: ${findings.length} finding${findings.length === 1 ? '' : 's'}**`,
		`Postgres ${summary.dbMembers} members (${summary.dbMembersWithNoRoles} with no roles) · gateway ${summary.gatewayListedMembers} members · ${summary.guildRoles} roles`,
	];
	const byKind = new Map<Finding['kind'], Array<Finding>>();
	for (const finding of findings) byKind.set(finding.kind, [...(byKind.get(finding.kind) ?? []), finding]);
	for (const [kind, group] of byKind) {
		lines.push('', `__${KIND_LABELS[kind]}__ (${group.length})`);
		for (const f of group) {
			const parts = [`<@${f.userId}>`, `Postgres: ${roleList(f.db)}`, `gateway: ${roleList(f.list)}`];
			if (f.single !== undefined) parts.push(`single GET: ${roleList(f.single)}`);
			if (f.dbUpdatedAt) parts.push(`row written ${shortTime(f.dbUpdatedAt)}, version ${f.dbVersion ?? '-'}`);
			lines.push(`• ${parts.join(' · ')}`);
			if (f.note) lines.push(`  ↳ ${f.note}`);
		}
	}
	return lines.join('\n');
}

let checkRunning = false;
let lastPostedFingerprint = '';
let lastPostedError = '';

async function runCheck(params: {manual: boolean; channelId: string; replyTo?: string; roleless?: boolean}) {
	if (checkRunning) {
		if (params.manual) await post(params.channelId, 'A check is already running; try again in a moment.', params.replyTo);
		return;
	}
	checkRunning = true;
	const startedAt = Date.now();
	try {
		await refreshRoleNames();
		const result = await runDriftCheck({
			sql,
			rest,
			guildId,
			kvTable: config.kvTable,
			roleless: params.roleless,
		});
		for (const [userId, roles] of result.gatewayRoles) {
			const known = knownRoles.get(userId);
			if (!known || known.at < startedAt) knownRoles.set(userId, {roles, at: startedAt});
		}
		lastPostedError = '';
		log(`check (${params.manual ? 'manual' : 'scheduled'}): ${result.findings.length} findings`);
		if (result.findings.length === 0) {
			if (!params.roleless) lastPostedFingerprint = '';
			if (params.manual) {
				await post(
					params.channelId,
					`**Role drift check: no mismatches.** Postgres and the gateway agree on all ${result.summary.dbMembers} members.`,
					params.replyTo,
				);
			}
			return;
		}
		const print = fingerprint(result.findings);
		if (params.manual || config.repeatUnchanged || print !== lastPostedFingerprint) {
			await post(params.channelId, formatReport(result), params.replyTo);
			if (!params.roleless) lastPostedFingerprint = print;
		}
	} catch (error) {
		const message = (error as Error).message ?? String(error);
		log('check failed:', error);
		if (params.manual || message !== lastPostedError) {
			await post(params.channelId, `**Role drift check failed:** ${message.slice(0, 1500)}`, params.replyTo).catch(
				(postError) => log('could not post the failure:', postError),
			);
			lastPostedError = message;
		}
	} finally {
		checkRunning = false;
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Role-loss investigation

interface RoleLossEntry {
	logged_at: Date;
	op: string;
	old_role_ids: unknown;
	new_role_ids: unknown;
	old_role_count: number;
	new_role_count: number | null;
	old_version: unknown;
	new_version: unknown;
	old_joined_at: unknown;
	new_joined_at: unknown;
	old_updated_at: Date | null;
	new_expires_at: Date | null;
	application_name: string | null;
	client_addr: string | null;
	backend_pid: number | null;
	query: string | null;
}

let trapInstalled: boolean | null = null;

async function checkTrapInstalled(): Promise<boolean> {
	const rows = await sql`
		SELECT to_regclass('fluxer_role_loss_log') IS NOT NULL
		   AND EXISTS (
		       SELECT 1 FROM pg_trigger
		       WHERE tgname = 'fluxer_role_loss_trap' AND tgrelid = to_regclass(${config.kvTable}::text)
		   ) AS present`;
	trapInstalled = Boolean(rows[0]?.present);
	return trapInstalled;
}

/** Installs role-loss-trap.sql when the trigger or log table is missing. Returns an error message on failure. */
async function ensureTrap(): Promise<string | null> {
	if (await checkTrapInstalled()) return null;
	if (!config.installTrap) return 'INSTALL_TRAP=false and role-loss-trap.sql is not installed.';
	const script = (await readFile(fileURLToPath(import.meta.resolve('./role-loss-trap.sql')), 'utf8')).replaceAll(
		'fluxer_kv',
		config.kvTable,
	);
	try {
		await sql.begin(async (tx) => {
			// Adding the trigger briefly locks the KV table; give up rather than queue behind Fluxer's writes.
			await tx.unsafe(`SET LOCAL lock_timeout = '5s'`);
			await tx.unsafe(script).simple();
		});
	} catch (error) {
		return `Could not install role-loss-trap.sql: ${(error as Error).message}`;
	}
	if (!(await checkTrapInstalled())) return 'role-loss-trap.sql ran but the trigger is still missing.';
	log(`installed the role-loss trap on ${config.kvTable}`);
	return null;
}

function jsonValue(value: unknown): unknown {
	const parsed = typeof value === 'string' ? safeJson(value) : value;
	if (parsed && typeof parsed === 'object' && '__fluxer_type' in parsed) return (parsed as Record<string, unknown>).value;
	return parsed;
}

function safeJson(text: string): unknown {
	try {
		return JSON.parse(text);
	} catch {
		return text;
	}
}

function roleIdsFromJson(value: unknown): Array<string> {
	const parsed = typeof value === 'string' ? safeJson(value) : value;
	if (parsed == null) return [];
	const items = Array.isArray(parsed) ? parsed : ((parsed as {value?: Array<unknown>}).value ?? []);
	return items.map((item) => String(jsonValue(item)));
}

function describeEntry(entry: RoleLossEntry): Array<string> {
	const oldVersion = Number(jsonValue(entry.old_version));
	const newVersion = Number(jsonValue(entry.new_version));
	const joinedChanged =
		entry.op === 'UPDATE' && JSON.stringify(entry.old_joined_at) !== JSON.stringify(entry.new_joined_at);
	const lines = [
		`• ${shortTime(entry.logged_at)} **${entry.op}**: ${roleList(roleIdsFromJson(entry.old_role_ids))} → ${entry.op === 'DELETE' ? 'row deleted' : roleList(roleIdsFromJson(entry.new_role_ids))}`,
	];
	const facts: Array<string> = [];
	if (entry.op === 'UPDATE') facts.push(`version ${jsonValue(entry.old_version) ?? '-'} → ${jsonValue(entry.new_version) ?? '-'}`);
	if (joinedChanged) facts.push(`joined_at changed ${jsonValue(entry.old_joined_at)} → ${jsonValue(entry.new_joined_at)}`);
	if (entry.new_expires_at) facts.push(`row now expires ${shortTime(entry.new_expires_at)}`);
	facts.push(`from ${entry.client_addr ?? 'local socket'}${entry.application_name ? ` (${entry.application_name})` : ''}, pid ${entry.backend_pid ?? '-'}`);
	lines.push(`  ↳ ${facts.join(' · ')}`);
	let reading: string;
	if (entry.op === 'DELETE') {
		reading = 'The member row was deleted (leave, kick, ban or temporary-member kick). A rejoin creates a fresh row with no roles.';
	} else if (joinedChanged) {
		reading = 'joined_at changed, so the row was re-created by a join.';
	} else if (Number.isFinite(oldVersion) && Number.isFinite(newVersion) && newVersion === oldVersion + 1) {
		reading = "Version went up by one: written through Fluxer's normal member update path.";
	} else if (Number.isFinite(oldVersion) && newVersion === oldVersion) {
		reading = "Version unchanged: written outside Fluxer's normal member update path (another tool, migration, restore or manual edit).";
	} else {
		reading = 'Unusual version change; compare with the API logs at this time.';
	}
	lines.push(`  ↳ ${reading}`);
	if (entry.query) lines.push(`  ↳ statement: \`${entry.query.replace(/\s+/g, ' ').replace(/`/g, "'").slice(0, 220)}\``);
	return lines;
}

interface AuditEntry {
	id: string;
	action_type: number;
	user_id?: string | null;
	target_id?: string | null;
	options?: {role_name?: string; self_assignable?: boolean};
	changes?: Array<{key: string; old_value?: unknown; new_value?: unknown}>;
}

async function auditEntriesFor(userId: string, sinceMs: number): Promise<Array<AuditEntry> | string> {
	const matches: Array<AuditEntry> = [];
	for (const actionType of [AUDIT_MEMBER_ROLE_UPDATE, AUDIT_MEMBER_UPDATE]) {
		try {
			const page = await rest.get<{audit_log_entries: Array<AuditEntry>}>(
				`/guilds/${guildId}/audit-logs?limit=100&action_type=${actionType}`,
			);
			for (const entry of page.audit_log_entries ?? []) {
				if (entry.target_id === userId && snowflakeTime(entry.id) >= sinceMs) matches.push(entry);
			}
		} catch (error) {
			if (errorStatus(error) === 403) return 'The bot lacks View Audit Log, so the audit log was not checked.';
			return `Could not read the audit log: ${(error as Error).message.slice(0, 200)}`;
		}
	}
	return matches.sort((a, b) => (BigInt(b.id) > BigInt(a.id) ? 1 : -1));
}

const recentAlerts = new Map<string, number>();

async function investigateRoleLoss(userId: string, previous: Set<string> | undefined): Promise<void> {
	const last = recentAlerts.get(userId);
	if (last && Date.now() - last < 60_000) return;
	// The audit entry for a role change is written after the update is broadcast; give it a moment.
	await sleep(2000);
	const windowStart = Date.now() - config.roleLossWindowMinutes * 60_000;

	let entries: Array<RoleLossEntry> = [];
	const installed = trapInstalled ?? (await checkTrapInstalled());
	if (installed) {
		entries = (await sql`
			SELECT logged_at, op, old_role_ids, new_role_ids, old_role_count, new_role_count, old_version, new_version,
			       old_joined_at, new_joined_at, old_updated_at, new_expires_at, application_name,
			       host(client_addr) AS client_addr, backend_pid, query
			FROM fluxer_role_loss_log
			WHERE guild_id = ${guildId} AND user_id = ${userId}
			  AND logged_at > now() - make_interval(mins => ${config.roleLossWindowMinutes})
			ORDER BY logged_at DESC
			LIMIT 10`) as unknown as Array<RoleLossEntry>;
	}
	// A member with no roles changing their nickname also sends an update; only alert when they had roles before or
	// the trap saw something.
	if (previous === undefined && entries.length === 0) return;
	recentAlerts.set(userId, Date.now());

	const [row, audit] = await Promise.all([store.member(userId), auditEntriesFor(userId, windowStart)]);
	const lines = [
		`**⚠ <@${userId}> now has no roles**`,
		`Before (gateway's last known): ${previous ? roleList(previous) : 'unknown (not seen since the bot started)'}`,
		row
			? `Postgres now: ${roleList(row.roles)} · joined_at ${row.joinedAt ?? '-'} · version ${row.version ?? '-'} · row written ${shortTime(row.updatedAt)}`
			: 'Postgres now: no member row (the member was removed)',
		'',
		`__Role-loss log, last ${config.roleLossWindowMinutes} min__`,
	];
	if (!installed) {
		lines.push('The role-loss trap is not installed (see the startup warning), so the write that removed the roles was not recorded.');
	} else if (entries.length === 0) {
		lines.push(
			'No logged write removed roles from this member in the window. The row did not change here, so the roles were lost earlier (and the gateway only just caught up), or the read side is off.',
		);
	} else {
		for (const entry of entries) lines.push(...describeEntry(entry));
	}
	lines.push('', `__Audit log, last ${config.roleLossWindowMinutes} min__`);
	if (typeof audit === 'string') {
		lines.push(audit);
	} else if (audit.length === 0) {
		lines.push('No member or role audit entries for this member. The change did not come through an audited path.');
	} else {
		for (const entry of audit.slice(0, 8)) {
			const what =
				entry.action_type === AUDIT_MEMBER_ROLE_UPDATE
					? `role update${entry.options?.role_name ? ` (${entry.options.role_name})` : ''}${entry.options?.self_assignable ? ', self-assigned' : ''}`
					: 'member update';
			const keys = entry.changes?.map((change) => change.key).join(', ');
			lines.push(
				`• ${shortTime(snowflakeTime(entry.id))} ${what} by ${entry.user_id ? `<@${entry.user_id}>` : 'system'}${keys ? ` · changed ${keys}` : ''}`,
			);
		}
	}
	await post(config.reportChannelId, lines.join('\n'));
}

function onMemberUpdate(userId: string, roleIds: ReadonlyArray<string>, cachedRoleIds?: ReadonlyArray<string>): void {
	const roles = new Set(roleIds);
	const previous = knownRoles.get(userId)?.roles ?? (cachedRoleIds ? new Set(cachedRoleIds) : undefined);
	knownRoles.set(userId, {roles, at: Date.now()});
	if (roles.size > 0) return;
	if (previous && previous.size === 0) return;
	investigateRoleLoss(userId, previous).catch((error) => log('role-loss investigation failed:', error));
}

// ---------------------------------------------------------------------------------------------------------------
// Commands

const HELP = [
	`\`${config.command}\` run a drift check now and report the result, even when clean`,
	`\`${config.command} roleless\` the same, plus every member whose Postgres row has no roles`,
	`\`${config.command} help\` this message`,
].join('\n');

function onMessage(message: {id: string; channelId: string; content: string; author: {id: string; bot: boolean}}): void {
	if (message.channelId !== config.reportChannelId || message.author.bot || message.author.id === botUserId) return;
	const [word, arg] = (message.content ?? '').trim().split(/\s+/);
	if (word !== config.command) return;
	if (arg === 'help') {
		post(message.channelId, HELP, message.id).catch((error) => log('help reply failed:', error));
		return;
	}
	if (arg !== undefined && arg !== 'roleless') {
		post(message.channelId, `Unknown option \`${arg.slice(0, 50)}\`.\n${HELP}`, message.id).catch((error) =>
			log('reply failed:', error),
		);
		return;
	}
	runCheck({manual: true, channelId: message.channelId, replyTo: message.id, roleless: arg === 'roleless'});
}

// ---------------------------------------------------------------------------------------------------------------
// Gateway events

client.on(Events.Ready, () => {
	botUserId = client.user?.id ?? '';
	log(`ready as ${client.user?.username ?? botUserId}`);
});
client.on(Events.Resumed, () => log('resumed'));
client.on(Events.Error, (error) => log('client error:', error));
client.on(Events.MessageCreate, (message) => onMessage(message));
client.on(Events.GuildMemberAdd, (member) => {
	if (member.guild.id === guildId) knownRoles.set(member.id, {roles: new Set(member.roles.roleIds), at: Date.now()});
});
client.on(Events.GuildMemberUpdate, (oldMember, newMember) => {
	if (newMember.guild.id !== guildId) return;
	onMemberUpdate(newMember.id, newMember.roles.roleIds, oldMember?.roles.roleIds);
});
client.on(Events.GuildMemberRemove, (member) => {
	if (member.guild.id === guildId) knownRoles.delete(member.id);
});
const onRoleChange = (changedGuildId: string) => {
	if (changedGuildId === guildId) refreshRoleNames().catch((error) => log('role refresh failed:', error));
};
client.on(Events.GuildRoleCreate, (role) => onRoleChange(role.guildId));
client.on(Events.GuildRoleUpdate, (_oldRole, role) => onRoleChange(role.guildId));
client.on(Events.GuildRoleDelete, (_role, changedGuildId) => onRoleChange(changedGuildId));

// ---------------------------------------------------------------------------------------------------------------
// Startup

async function getOrNull<T>(route: string): Promise<T | null> {
	try {
		return await rest.get<T>(route);
	} catch (error) {
		const status = errorStatus(error);
		if (status === 403 || status === 404) return null;
		throw error;
	}
}

const channel = await getOrNull<{guild_id?: string | null}>(`/channels/${config.reportChannelId}`);
if (!channel) {
	console.error('REPORT_CHANNEL_ID is not a channel the bot can see.');
	process.exit(2);
}
if (config.guildId === null && !channel.guild_id) {
	console.error('REPORT_CHANNEL_ID is not in a guild; set GUILD_ID to the guild to watch.');
	process.exit(2);
}
guildId = config.guildId ?? channel.guild_id!;
if (!(await getOrNull<{id: string}>(`/guilds/${guildId}`))) {
	console.error(`The bot can't see guild ${guildId}; add it to that guild first.`);
	process.exit(2);
}
store = new DriftStore(sql, guildId, config.kvTable);
await refreshRoleNames();
const trapProblem = await ensureTrap();
if (trapProblem) {
	log(trapProblem);
	await post(
		config.reportChannelId,
		`**Role-loss trap not installed.** ${trapProblem.slice(0, 1500)}\nRole-loss alerts can't say which write removed the roles until it is. Install role-loss-trap.sql manually as a user that owns \`${config.kvTable}\`, then restart the bot.`,
	).catch((error) => log('could not post the trap warning:', error));
}
log(`watching guild ${guildId}, reporting to channel ${config.reportChannelId}`);

await client.login(config.token);

runCheck({manual: false, channelId: config.reportChannelId});
const timer = setInterval(() => runCheck({manual: false, channelId: config.reportChannelId}), config.intervalMs);

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
	process.on(signal, async () => {
		log(`${signal}, shutting down`);
		clearInterval(timer);
		await client.destroy();
		await sql.end();
		process.exit(0);
	});
}
