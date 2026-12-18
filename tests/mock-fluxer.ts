// Minimal mock of a Fluxer instance for the harnesses: the HTTP routes the bot calls and a gateway that sends
// Hello, READY and GUILD_CREATE the way Fluxer does, so Fluxer.js builds its caches and emits events.
import type {Server, ServerWebSocket} from 'bun';

export const PORT = 55433;
export const API = `http://127.0.0.1:${PORT}/v1`;
export const BOT_ID = '999';

export interface MockGuild {
	id: string;
	roles: Array<{id: string; name: string}>;
	channels: Array<string>;
}

export interface MockOptions {
	guilds: Array<MockGuild>;
	/** Extra routes, tried before the built-in ones. Return undefined to fall through. */
	route?: (req: Request, path: string) => Response | undefined | Promise<Response | undefined>;
	/** Gateway member list served at GET /guilds/:id/members. */
	members?: (guildId: string) => Array<{id: string; roles: Array<string>}>;
	onPost?: (channelId: string, body: any) => void;
}

const user = (id: string) => ({id, username: `user${id}`, discriminator: '0000', global_name: null, avatar: null, flags: 0});

const member = (guildId: string, id: string, roles: Array<string>) => ({
	guild_id: guildId,
	user: user(id),
	nick: null,
	avatar: null,
	banner: null,
	roles,
	joined_at: '2025-01-01T00:00:00.000Z',
	mute: false,
	deaf: false,
	communication_disabled_until: null,
});

const role = (guildId: string, r: {id: string; name: string}, position: number) => ({
	id: r.id,
	guild_id: guildId,
	name: r.name,
	color: 0,
	position,
	permissions: '0',
	hoist: false,
	mentionable: false,
});

const channel = (guildId: string, id: string) => ({id, guild_id: guildId, type: 0, name: `channel-${id}`, position: 0, parent_id: null, permission_overwrites: []});

export function startMockFluxer(options: MockOptions) {
	let socket: ServerWebSocket<unknown> | null = null;
	let seq = 0;
	let messageId = 5000;
	const send = (payload: unknown) => socket?.send(JSON.stringify(payload));
	const dispatch = (t: string, d: unknown) => send({op: 0, t, s: ++seq, d});
	const guildOf = (channelId: string) => options.guilds.find((g) => g.channels.includes(channelId));

	const server: Server<unknown> = Bun.serve({
		port: PORT,
		async fetch(req, srv) {
			const url = new URL(req.url);
			const path = url.pathname;
			if (path === '/gw') return srv.upgrade(req, {data: undefined}) ? undefined : new Response('', {status: 400});
			const custom = await options.route?.(req, path);
			if (custom) return custom;
			if (req.headers.get('authorization') !== 'Bot tok') return Response.json({code: 'UNAUTHORIZED', message: 'no'}, {status: 401});
			if (path === '/v1/gateway/bot') {
				return Response.json({
					url: `ws://127.0.0.1:${PORT}/gw`,
					shards: 1,
					session_start_limit: {total: 1000, remaining: 1000, reset_after: 0, max_concurrency: 1},
				});
			}
			let match = path.match(/^\/v1\/channels\/(\d+)$/);
			if (match) {
				const guild = guildOf(match[1]!);
				return guild ? Response.json(channel(guild.id, match[1]!)) : Response.json({code: 'UNKNOWN_CHANNEL', message: 'Unknown channel'}, {status: 404});
			}
			match = path.match(/^\/v1\/guilds\/(\d+)$/);
			if (match) {
				const guild = options.guilds.find((g) => g.id === match![1]);
				return guild ? Response.json({id: guild.id, name: `guild-${guild.id}`, owner_id: '1'}) : Response.json({code: 'UNKNOWN_GUILD', message: 'Unknown guild'}, {status: 404});
			}
			match = path.match(/^\/v1\/guilds\/(\d+)\/roles$/);
			if (match) {
				const guild = options.guilds.find((g) => g.id === match![1]);
				return Response.json((guild?.roles ?? []).map((r, i) => role(guild!.id, r, i)));
			}
			match = path.match(/^\/v1\/guilds\/(\d+)\/members$/);
			if (match) {
				const after = url.searchParams.get('after');
				const list = (options.members?.(match[1]!) ?? []).filter((m) => !after || BigInt(m.id) > BigInt(after));
				return Response.json(list.map((m) => member(match![1]!, m.id, m.roles)));
			}
			match = path.match(/^\/v1\/guilds\/(\d+)\/audit-logs$/);
			if (match) return Response.json({audit_log_entries: [], users: [], webhooks: []});
			match = path.match(/^\/v1\/channels\/(\d+)\/messages$/);
			if (match && req.method === 'POST') {
				const body = (await req.json()) as any;
				options.onPost?.(match[1]!, body);
				return Response.json({id: String(++messageId), channel_id: match[1], content: body.content, author: user(BOT_ID)});
			}
			return Response.json({code: 'UNHANDLED', message: `unhandled ${req.method} ${path}`}, {status: 500});
		},
		websocket: {
			open(ws) {
				socket = ws;
				ws.send(JSON.stringify({op: 10, d: {heartbeat_interval: 41250}}));
			},
			message(_ws, raw) {
				const msg = JSON.parse(String(raw));
				if (msg.op === 1) send({op: 11});
				if (msg.op !== 2) return;
				dispatch('READY', {
					v: 1,
					session_id: 'session',
					user: {...user(BOT_ID), username: 'drift-bot', bot: true},
					guilds: options.guilds.map((g) => ({id: g.id, unavailable: true})),
					private_channels: [],
					relationships: [],
				});
				for (const g of options.guilds) {
					dispatch('GUILD_CREATE', {
						id: g.id,
						name: `guild-${g.id}`,
						owner_id: '1',
						icon: null,
						features: [],
						member_count: 1,
						roles: g.roles.map((r, i) => role(g.id, r, i)),
						channels: g.channels.map((c) => channel(g.id, c)),
						members: [member(g.id, BOT_ID, [])],
						emojis: [],
						stickers: [],
						voice_states: [],
					});
				}
			},
		},
	});

	return {
		server,
		get connected() {
			return socket !== null;
		},
		memberUpdate(guildId: string, userId: string, roles: Array<string>) {
			dispatch('GUILD_MEMBER_UPDATE', member(guildId, userId, roles));
		},
		say(channelId: string, content: string, authorId = '42') {
			dispatch('MESSAGE_CREATE', {
				id: String(++messageId),
				channel_id: channelId,
				guild_id: guildOf(channelId)?.id,
				author: user(authorId),
				content,
				timestamp: new Date().toISOString(),
				edited_timestamp: null,
				type: 0,
				flags: 0,
				mentions: [],
				mention_roles: [],
				mention_everyone: false,
				attachments: [],
				embeds: [],
				pinned: false,
				tts: false,
				channel_type: 0,
			});
		},
		stop() {
			server.stop(true);
		},
	};
}

export function botEnv(extra: Record<string, string>): Record<string, string | undefined> {
	return {
		...process.env,
		FLUXER_API: API,
		FLUXER_BOT_TOKEN: 'tok',
		DATABASE_URL: 'postgres://postgres:pw@127.0.0.1:55432/postgres',
		...extra,
	};
}

/** Command that starts the bot: Bun by default, Deno with BOT_RUNTIME=deno. */
export function botCommand(): Array<string> {
	const bot = `${import.meta.dir}/../bot.ts`;
	return process.env.BOT_RUNTIME === 'deno' ? ['deno', 'run', '--allow-net', '--allow-env', '--allow-read', bot] : ['bun', bot];
}
