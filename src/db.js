import pg from 'pg'; import { config } from './config.js'; export const pool=new pg.Pool({connectionString:config.AGENT_DATABASE_URL});
