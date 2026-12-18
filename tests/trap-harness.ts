// The bot connects as a Postgres user that can read fluxer_kv but doesn't own it, so installing the trap fails.
// Expect: the bot keeps running and posts one warning to the report channel.
import {resetDb} from './db';
import {botEnv, startMockFluxer} from './mock-fluxer';

const admin = await resetDb();
await admin.unsafe(`
	DROP ROLE IF EXISTS reader; CREATE ROLE reader LOGIN PASSWORD 'pw';
	GRANT SELECT ON fluxer_kv TO reader; REVOKE CREATE ON SCHEMA public FROM PUBLIC;`);

const posts: Array<string> = [];
const mock = startMockFluxer({
	guilds: [{id: '100', roles: [], channels: ['500']}],
	onPost: (_channelId, body) => {
		posts.push(body.content);
		console.log(`POST: ${body.content}`);
	},
});

const bot = Bun.spawn(['bun', `${import.meta.dir}/../bot.ts`], {
	env: botEnv({REPORT_CHANNEL_ID: '500', DATABASE_URL: 'postgres://reader:pw@127.0.0.1:55432/postgres'}),
	stdout: 'inherit',
	stderr: 'inherit',
});
await Bun.sleep(3000);
const running = bot.exitCode === null;
const installed = (await admin`SELECT to_regclass('fluxer_role_loss_log') IS NOT NULL AS present`)[0].present;
const warnings = posts.filter((p) => p.includes('trap not installed')).length;
console.log(`-- bot still running: ${running} · warning posts: ${warnings} · log table created: ${installed} (expect true · 1 · false)`);
bot.kill('SIGTERM');
await bot.exited;
mock.stop();
await admin.close();
