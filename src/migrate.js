import { config as loadEnv } from 'dotenv'; import pg from 'pg'; import { readFile } from 'node:fs/promises';
loadEnv({ path: new URL('../../../.env', import.meta.url) });
const url=process.env.AGENT_DATABASE_URL;if(!url)throw new Error('AGENT_DATABASE_URL obrigatório.');const pool=new pg.Pool({connectionString:url});await pool.query(await readFile(new URL('./schema.sql',import.meta.url),'utf8'));await pool.end();console.log('Migração de alma_app_db concluída.');
