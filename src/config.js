import { config as loadEnv } from 'dotenv'; import { z } from 'zod';
loadEnv({ path: new URL('../../../.env', import.meta.url) });
const emptyAsUndefined=schema=>z.preprocess(value=>value===''?undefined:value,schema);
export const integrationUrl = emptyAsUndefined(z.url().refine(value => {
  const url = new URL(value);
  return url.protocol === 'https:' || (url.protocol === 'http:' && ['localhost','127.0.0.1'].includes(url.hostname));
}).optional()).parse(process.env.ALMA_INTEGRATION_URL);
export const config=z.object({AGENT_PORT:z.coerce.number().default(3100),AGENT_DATABASE_URL:z.string().min(1),ALMA_WEB_URL:z.string().url(),MACHINE_ID:emptyAsUndefined(z.string().uuid().default('00000000-0000-0000-0000-000000000000')),MACHINE_API_KEY:emptyAsUndefined(z.string().min(20).default('maquina-ainda-nao-configurada')),SYNC_INTERVAL_MS:z.coerce.number().min(1000).default(5000)}).parse(process.env);
