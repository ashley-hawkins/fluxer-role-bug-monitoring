// Scheduled runs: post on new findings, stay quiet when unchanged or clean, post again on recurrence, and post an
// API failure once.
import {DATABASE_URL, putMember, putRole, resetDb} from './db';
import {botEnv, startMockFluxer} from './mock-fluxer';

const sql = await resetDb();
await putRole(sql, '100', '11');
await putMember(sql, '100', '1', [], 2);

let gatewayRoles = ['11'];
let failApi = false;
const posts: Array<string> = [];
const mock = startMockFluxer({
	guilds: [{id: '100', roles: [{id: '11', name: 'Mod'}], channels: ['500']}],
	members: () => [{id: '1', roles: gatewayRoles}],
	route: (_req, path) => {
		if (failApi && path === '/v1/guilds/100/members') return Response.json({code: 'BAD_GATEWAY', message: 'boom'}, {status: 502});
		if (path === '/v1/guilds/100/members/1') return Response.json({user: {id: '1'}, roles: []});
		return undefined;
	},
	onPost: (_channelId, body) => {
		posts.push(body.content);
		console.log('POST:', body.content.split('\n').slice(0, 4).join(' | '));
	},
});

const bot = Bun.spawn(['bun', `${import.meta.dir}/../bot.ts`], {
	env: botEnv({REPORT_CHANNEL_ID: '500', CHECK_INTERVAL_MINUTES: '0.05', DATABASE_URL}),
	stdout: 'ignore',
	stderr: 'inherit',
});
const phase = async (name: string, ms: number) => {
	const before = posts.length;
	await Bun.sleep(ms);
	console.log(`-- ${name}: ${posts.length - before} post(s)`);
};
await phase('mismatch present, ~3 runs (expect 1 post)', 8000);
gatewayRoles = [];
await phase('clean, ~2 runs (expect 0)', 6000);
gatewayRoles = ['11'];
await phase('mismatch recurs, ~2 runs (expect 1)', 6000);
failApi = true;
await phase('API failing, ~2 runs (expect 1 failure post)', 9000);
bot.kill('SIGTERM');
await bot.exited;
mock.stop();
await sql.close();
