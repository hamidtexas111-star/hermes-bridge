// Claims at most one queued message and answers it through the local Hermes container.
// The lease is renewed while the model thinks, so a slow answer cannot be claimed twice.
import {spawn} from 'node:child_process';
import {join} from 'node:path';
import {homedir} from 'node:os';
import {isDurablePlan,processDurablePlan} from '../client.mjs';

const url=new URL(process.env.BRIDGE_URL);
const key=process.env.BRIDGE_KEY;
const container=process.env.HERMES_NAME||'hermes';
const maxAnswer=10500;
if(!key||key.length<32)throw Error('BRIDGE_KEY is missing');

const call=async(path,data)=>{
  const res=await fetch(url.origin+'/'+path,{
    method:'POST',headers:{authorization:'Bearer '+key,'content-type':'application/json'},
    body:JSON.stringify(data),signal:AbortSignal.timeout(20000),redirect:'error'
  });
  if(!res.ok)throw Error('bridge '+path+' -> '+res.status);
  return res.json();
};

function bot(action){
  const token=process.env.BOT_TOKEN, chat=process.env.OWNER_ID;
  if(!token||!chat)return;
  fetch('https://api.telegram.org/bot'+token+'/'+action,{
    method:'POST',headers:{'content-type':'application/json'},
    body:JSON.stringify({chat_id:chat,action:'typing'}),
    signal:AbortSignal.timeout(5000),redirect:'error'
  }).catch(()=>{});
}

function generate(prompt,signal){
  return new Promise((resolve,reject)=>{
    const env={...process.env};
    for(const k of ['BACKUP_TOKEN','BACKUP_DIR','BRIDGE_KEY','NODE_KEY','BOT_TOKEN','OWNER_ID',
      'WEBHOOK_SECRET','CLOUDFLARE_API_TOKEN','GH_DISPATCH_TOKEN','GITHUB_TOKEN','RECOVERY_KEY',
      'HERMES_WEBAPP_PASSWORD','HERMES_WEBAPP_SECRET'])delete env[k];
    const child=spawn('docker',['exec','-i','-w','/workspace',container,'timeout','--signal=TERM','--kill-after=5s',signal?'75s':'100s','hermes','-z',
      'Respond to this text in its language. Text only.\n'+prompt],
      {env,signal,stdio:['ignore','pipe','ignore'],timeout:signal?85000:115000,killSignal:'SIGKILL',shell:false});
    let text='';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data',s=>{if(text.length<maxAnswer*2)text+=s});
    child.once('error',reject);
    child.once('close',code=>code===0?resolve(text):reject(Error('hermes exited '+code)));
  });
}

const {job}=await call('claim',{protocol:2});
if(!job){
  process.exit(0);
}
if(isDurablePlan(job)){
  const state=await processDurablePlan(call,generate,job,{
    // Results are already in D1. For a tool step, require a verified snapshot
    // of the designated workspace before acknowledging completion, when enabled.
    beforeComplete:async signal=>{
      if(process.env.HERMES_PROJECT_CHECKPOINT_READY!=='1')throw Error('workspace backup unavailable');
      const home=homedir(),vault=process.env.BACKUP_DIR||join(home,'.hermes-recovery'),
        project=process.env.HERMES_PROJECT_DIR||join(home,'.hermes-projects'),work=join(home,'.hermes-node');
      await new Promise((resolve,reject)=>{
        const child=spawn('flock',['-w','10',join(work,'project.lock'),process.execPath,'node/project-state.mjs','save',project,vault,work],
          {signal,stdio:'ignore',timeout:45000,killSignal:'SIGTERM'});
        child.once('error',reject);child.once('close',code=>code===0?resolve():reject(Error('project checkpoint failed')));
      });
    }
  });
  console.log('durable job',job.id,'->',state);process.exit(0);
}
const ref={id:job.id,token:job.token};
let answer;
if(job.step===1){
  answer=JSON.parse(job.progress).answer;
}else if(job.step===0){
  // Keep the lease alive: the default lease is 120s and a warm model can take longer.
  const beat=setInterval(()=>call('renew',ref).catch(()=>{}),30000);
  const typing=setInterval(()=>bot('sendChatAction'),8000);
  try{
    answer=(await generate(job.prompt)).trim();
  }finally{
    clearInterval(beat);
    clearInterval(typing);
  }
  if(!answer)throw Error('empty model response');
  if(answer.length>maxAnswer)answer=answer.slice(0,maxAnswer-60)+'\n… [پاسخ کوتاه شد]';
  await call('checkpoint',{...ref,progress:JSON.stringify({answer}),step:1});
}else{
  throw Error('unsupported checkpoint');
}
const result=await call('finish',{...ref,answer});
console.log('job',job.id,'->',result.state);
