#!/usr/bin/env bun
// One-off CLI for the drift check in drift.ts.
//
// Usage:
//   bun member-role-drift.ts \           # or: deno run -A member-role-drift.ts
//     --db postgres://user:pass@host:5432/fluxer \
//     --api https://chat.example.com/api/v1 \
//     --token <bot token>                 # without the "Bot " prefix
//     --guild 123456789012345678 \
//     [--kv-table fluxer_kv] [--no-single] [--roleless] [--json]
//
//   --roleless  also list every DB member with an empty role set (joined_at/nick/version help tell a fresh
//               re-created row apart from an established member whose roles were cleared in place)
//
// Exits 0 when nothing was found, 1 when there are findings, 2 on bad arguments, 3 when the check itself failed.

import process from 'node:process';
import {parseArgs} from 'node:util';
import postgres from 'postgres';
import {assertIdentifier, assertSnowflake, createRest, runDriftCheck} from './drift.ts';

const {values: args} = parseArgs({
	options: {
		db: {type: 'string'},
		api: {type: 'string'},
		token: {type: 'string'},
		guild: {type: 'string'},
		'kv-table': {type: 'string', default: 'fluxer_kv'},
		'no-single': {type: 'boolean', default: false},
		roleless: {type: 'boolean', default: false},
		json: {type: 'boolean', default: false},
	},
});

try {
	for (const required of ['db', 'api', 'token', 'guild'] as const) {
		if (!args[required]) throw new Error(`Missing --${required}. See the usage comment at the top of this file.`);
	}
	assertSnowflake(args.guild!, '--guild');
	assertIdentifier(args['kv-table']!, '--kv-table');
} catch (error) {
	console.error((error as Error).message);
	process.exit(2);
}

const sql = postgres(args.db!, {onnotice: () => {}});
let result: Awaited<ReturnType<typeof runDriftCheck>>;
try {
	result = await runDriftCheck({
		sql,
		rest: createRest(args.api!, args.token!),
		guildId: args.guild!,
		kvTable: args['kv-table'],
		singleCheck: !args['no-single'],
		roleless: args.roleless,
	});
} catch (error) {
	console.error(`Drift check failed: ${(error as Error).message}`);
	process.exit(3);
} finally {
	await sql.end();
}
const {summary, findings} = result;

if (args.json) {
	console.log(JSON.stringify({summary, findings}, null, 2));
} else {
	console.log(summary);
	for (const f of findings) {
		console.log(
			`\n[${f.kind}] user ${f.userId}` +
				`\n  db:     ${JSON.stringify(f.db)}  (updated_at ${f.dbUpdatedAt ?? '-'}, version ${f.dbVersion ?? '-'})` +
				`\n  list:   ${JSON.stringify(f.list)}` +
				(f.single !== undefined ? `\n  single: ${JSON.stringify(f.single)}` : '') +
				(f.note ? `\n  note:   ${f.note}` : ''),
		);
	}
	if (findings.length === 0) console.log('\nNo mismatches between Postgres and the API.');
}
process.exit(findings.length > 0 ? 1 : 0);
