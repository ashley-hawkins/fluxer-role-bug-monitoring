// Same scenarios as bot-harness.ts, with the report channel in guild 200 and GUILD_ID=100 as the watched guild.
import {runBotHarness} from './bot-harness.ts';

await runBotHarness({cross: true});
