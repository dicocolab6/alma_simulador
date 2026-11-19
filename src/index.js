import Fastify from 'fastify';
import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { z } from 'zod';
import { config } from './config.js';
import { pool } from './db.js';

const app = Fastify({ logger: true }); // Agente local da perfiladeira
const publicDir = join(dirname(fileURLToPath(import.meta.url)), '../public');
const machineHeaders = {'Content-Type':'application/json','x-machine-id':config.MACHINE_ID,'x-machine-key':config.MACHINE_API_KEY};
let remoteBalance = null;
let serverOnline = false;
let syncing = false;
let lastSyncError = null;

async function remote(path, init={}) {
  const baseUrl = config.ALMA_WEB_URL.replace(/\/+$/, '');
  const response = await fetch(`${baseUrl}${path}`, {...init, headers:{...machineHeaders,...init.headers}, signal:AbortSignal.timeout(60000)});
  const body = await response.json();
  if (!response.ok) throw new Error(body.error ?? `HTTP ${response.status}`);
  return body;
}
async function state() {
  const {rows:[row]} = await pool.query('SELECT * FROM machine_state WHERE machine_id=$1',[config.MACHINE_ID]);
  return row;
}
async function availableMeters(row) {
  if (remoteBalance === null) return 0;
  return Math.max(0, remoteBalance - (Number(row.meters_printed) - Number(row.meters_synced)));
}
async function sync() {
  if (syncing) return {ok:false,error:'Sincronização já está em andamento.'};
  syncing = true;
  try {
    const row = await state();
    const unqueued = Number(row.meters_printed) - Number(row.meters_queued);
    if (unqueued >= 0.001) {
      await pool.query(`WITH current AS (SELECT machine_id,meters_printed,meters_queued FROM machine_state WHERE machine_id=$2 FOR UPDATE), updated AS (UPDATE machine_state m SET meters_queued=current.meters_printed FROM current WHERE m.machine_id=current.machine_id RETURNING current.meters_printed-current.meters_queued AS meters) INSERT INTO meter_sync_queue(id,machine_id,meters) SELECT $1,$2,meters FROM updated WHERE meters>=0.001`,[randomUUID(),config.MACHINE_ID]);
    }
    const {rows:events}=await pool.query(`SELECT * FROM meter_sync_queue WHERE machine_id=$1 AND status='pending' ORDER BY created_at LIMIT 100`,[config.MACHINE_ID]);
    for (const event of events) {
      try {
        await remote('/api/machines/consume',{method:'POST',body:JSON.stringify({eventId:event.id,meters:Number(event.meters),source:{system:'simulator'}})});
        await pool.query(`WITH done AS (UPDATE meter_sync_queue SET status='synced',synced_at=now(),attempts=attempts+1,last_error=null WHERE id=$1 AND status='pending' RETURNING machine_id,meters) UPDATE machine_state m SET meters_synced=m.meters_synced+done.meters,last_sync_at=now(),updated_at=now() FROM done WHERE m.machine_id=done.machine_id`,[event.id]);
      } catch (error) {
        await pool.query(`UPDATE meter_sync_queue SET attempts=attempts+1,last_error=$2 WHERE id=$1`,[event.id,error.message]);
        if (error.message.includes('Saldo')) await pool.query(`UPDATE machine_state SET status='blocked',stop_reason='Créditos esgotados',updated_at=now() WHERE machine_id=$1`,[config.MACHINE_ID]);
        break;
      }
    }
    const balance=await remote('/api/machines/balance');
    remoteBalance=Number(balance.balanceMeters);
    serverOnline=true;
    lastSyncError=null;
    await pool.query(`UPDATE machine_state SET last_sync_at=now(),updated_at=now() WHERE machine_id=$1`,[config.MACHINE_ID]);
    return {ok:true,balanceMeters:remoteBalance};
  } catch (error) {
    serverOnline=false;
    lastSyncError=error.message;
    app.log.warn(`Sincronização: ${error.message}`);
    return {ok:false,error:error.message};
  } finally { syncing=false; }
}
async function tick() {
  const row=await state();
  if (!row || row.status!=='printing') return;
  const available=await availableMeters(row);
  const remainingProject=Math.max(0,Number(row.target_meters)-Number(row.project_meters));
  if (available<=0 || remainingProject<=0) {
    const reason=available<=0?'Créditos esgotados':'Projeto concluído';
    await pool.query(`UPDATE machine_state SET status=$1,stop_reason=$2,updated_at=now() WHERE machine_id=$3`,[available<=0?'blocked':'stopped',reason,config.MACHINE_ID]);
    return;
  }
  const delta=Math.min(Number(row.speed_m_per_min)/60,available,remainingProject);
  const nextProject=Number(row.project_meters)+delta;
  const profiles=Math.floor(nextProject/Number(row.profile_length_m));
  const finished=nextProject+0.0001>=Number(row.target_meters);
  await pool.query(`UPDATE machine_state SET meters_printed=meters_printed+$1,project_meters=$2,profiles_printed=$3,status=$4,stop_reason=$5,updated_at=now() WHERE machine_id=$6`,[delta,nextProject,profiles,finished?'stopped':'printing',finished?'Projeto concluído':null,config.MACHINE_ID]);
}

app.get('/',async(_req,reply)=>reply.type('text/html').send(await readFile(join(publicDir,'index.html'),'utf8')));
app.get('/simulator.css',async(_req,reply)=>reply.type('text/css').send(await readFile(join(publicDir,'simulator.css'),'utf8')));
app.get('/simulator.js',async(_req,reply)=>reply.type('application/javascript').send(await readFile(join(publicDir,'simulator.js'),'utf8')));
app.get('/favicon.ico',async(_req,reply)=>reply.code(204).send());
app.get('/health',async()=>({ok:true,serverOnline,syncing}));
app.get('/api/simulator/status',async()=>{const row=await state();const {rows:[queue]}=await pool.query(`SELECT count(*)::int count,COALESCE(sum(meters),0) meters FROM meter_sync_queue WHERE machine_id=$1 AND status='pending'`,[config.MACHINE_ID]);return {machineId:config.MACHINE_ID,machineKeyPreview:`${config.MACHINE_API_KEY.slice(0,4)}••••${config.MACHINE_API_KEY.slice(-4)}`,status:row.status,metersPrinted:Number(row.meters_printed),metersSynced:Number(row.meters_synced),profilesPrinted:row.profiles_printed,projectName:row.project_name,projectFileName:row.project_file_name,profileModel:row.profile_model,profileLengthM:Number(row.profile_length_m),targetMeters:Number(row.target_meters),projectMeters:Number(row.project_meters),speedMPerMin:Number(row.speed_m_per_min),stopReason:row.stop_reason,lastSyncAt:row.last_sync_at,remoteBalanceMeters:remoteBalance,availableMeters:await availableMeters(row),serverOnline,syncError:lastSyncError,pendingEvents:queue.count,pendingMeters:Number(queue.meters)};});
app.post('/api/simulator/project',async(req,reply)=>{const parsed=z.object({name:z.string().min(1).max(120),fileName:z.string().max(180).optional(),profileModel:z.enum(['1.5','1.6','1.8']),profileLengthM:z.coerce.number().min(.1).max(30),targetMeters:z.coerce.number().min(.1).max(100000),speedMPerMin:z.coerce.number().min(.1).max(120)}).safeParse(req.body);if(!parsed.success)return reply.code(400).send({error:'Dados do projeto inválidos.'});const b=parsed.data;await pool.query(`UPDATE machine_state SET project_name=$1,project_file_name=$2,profile_model=$3,profile_length_m=$4,target_meters=$5,speed_m_per_min=$6,project_meters=0,profiles_printed=0,status='stopped',stop_reason=null,updated_at=now() WHERE machine_id=$7`,[b.name,b.fileName,b.profileModel,b.profileLengthM,b.targetMeters,b.speedMPerMin,config.MACHINE_ID]);return {ok:true};});
app.post('/api/simulator/start',async(_req,reply)=>{await sync();const row=await state();if(!row.project_name)return reply.code(409).send({error:'Carregue um projeto antes de iniciar.'});if(!serverOnline)return reply.code(409).send({error:'Servidor web indisponível. Não é seguro iniciar.'});if(await availableMeters(row)<=0)return reply.code(409).send({error:'Sem créditos disponíveis.'});if(Number(row.project_meters)>=Number(row.target_meters))return reply.code(409).send({error:'Projeto já concluído. Carregue outro projeto.'});await pool.query(`UPDATE machine_state SET status='printing',stop_reason=null,updated_at=now() WHERE machine_id=$1`,[config.MACHINE_ID]);return {ok:true};});
app.post('/api/simulator/stop',async()=>{await pool.query(`UPDATE machine_state SET status='stopped',stop_reason='Parada pelo operador',updated_at=now() WHERE machine_id=$1`,[config.MACHINE_ID]);await sync();return {ok:true};});
app.post('/api/simulator/sync',async(_req,reply)=>{const result=await sync();if(!result.ok)return reply.code(502).send({error:`Falha ao consultar o webservice: ${result.error}`});return result;});

await pool.query(`INSERT INTO machine_state(machine_id) VALUES($1) ON CONFLICT DO NOTHING`,[config.MACHINE_ID]);
await sync(); setInterval(()=>tick().catch(error=>app.log.error(error)),1000).unref(); setInterval(sync,config.SYNC_INTERVAL_MS).unref();
await app.listen({port:config.AGENT_PORT,host:'0.0.0.0'});
