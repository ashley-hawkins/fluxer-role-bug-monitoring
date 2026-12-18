// End-to-end: real Postgres + mock Fluxer. The bot installs the trap, alerts on a role loss, answers !drift.
// With cross = true the report channel lives in another guild and GUILD_ID picks the watched one.
import {DATABASE_URL, clearRolesInPlace, putMember, putRole, resetDb, storedRoles} from './db';
import {botEnv, startMockFluxer} from './mock-fluxer';

export async function runBotHarness({cross}: {cross: boolean}) {
	const sql = await resetDb();
	if (cross) await sql.file(`${import.meta.dir}/../role-loss-trap.sql`); // covers the "already installed" path
	await putRole(sql, '100', '11');
	await putRole(sql, '100', '12');
	await putMember(sql, '100', '1', ['11', '12']);
	await putMember(sql, '100', '8', [], 1);

	const reportChannel = cross ? '600' : '500';
	const gatewayList: Record<string, Array<string>> = {'1': ['11', '12'], '8': []};
	const posted: Array<string> = [];
	const mock = startMockFluxer({
		guilds: [
			{id: '100', roles: [{id: '11', name: 'Mod'}, {id: '12', name: 'VC'}], channels: ['500']},
			...(cross ? [{id: '200', roles: [], channels: ['600']}] : []),
		],
		members: (guildId) => (guildId === '100' ? Object.entries(gatewayList).map(([id, roles]) => ({id, roles})) : []),
		route: async (_req, path) => {
			const one = path.match(/^\/v1\/guilds\/100\/members\/(\d+)$/);
			if (!one) return undefined;
			const roles = await storedRoles(sql, '100', one[1]!);
			return roles ? Response.json({user: {id: one[1]}, roles}) : Response.json({code: 'UNKNOWN_MEMBER', message: 'Unknown member'}, {status: 404});
		},
		onPost: (channelId, body) => {
			posted.push(body.content);
			console.log(`\n===== POSTED to ${channelId}${body.message_reference ? ' (reply)' : ''} mentions=${JSON.stringify(body.allowed_mentions)} =====\n${body.content}`);
		},
	});

	const bot = Bun.spawn(['bun', `${import.meta.dir}/../bot.ts`], {
		env: botEnv({REPORT_CHANNEL_ID: reportChannel, ...(cross ? {GUILD_ID: '100'} : {}), DATABASE_URL}),
		stdout: 'inherit',
		stderr: 'inherit',
	});
	const step = (name: string) => console.log(`\n########## ${name}`);

	await Bun.sleep(3000);
	step(`1. startup scheduled check on a clean guild: expect no post (posted so far: ${posted.length})`);

	step('2. roles cleared in place outside the update path (version unchanged), then GUILD_MEMBER_UPDATE with no roles');
	await clearRolesInPlace(sql, '100', '1');
	mock.memberUpdate('100', '1', []);
	await Bun.sleep(3500);

	step('3. a roleless member changes nickname: expect no alert');
	mock.memberUpdate('100', '8', []);
	await Bun.sleep(3000);

	step('4. manual check while the gateway still lists the old roles: expect a report');
	mock.say(reportChannel, '!drift');
	await Bun.sleep(1500);

	step('5. gateway caught up: manual check should say no mismatches');
	gatewayList['1'] = [];
	mock.say(reportChannel, '!drift');
	await Bun.sleep(1500);

	step('6. help, a bad option, unrelated chatter, and !drift from another channel (ignored)');
	mock.say(reportChannel, '!drift help');
	mock.say(reportChannel, '!drift bogus');
	mock.say(reportChannel, 'unrelated chatter');
	if (cross) mock.say('500', '!drift');
	await Bun.sleep(1500);

	console.log(`\n########## total posts: ${posted.length} (expect 5)`);
	bot.kill('SIGTERM');
	await bot.exited;
	mock.stop();
	await sql.close();
}

if (import.meta.main) await runBotHarness({cross: false});
