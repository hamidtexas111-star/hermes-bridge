import {spawn} from 'node:child_process';
import {readFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const planPrefix='@hermes-steps-v2\n';
export function isDurablePlan(job){return typeof job?.prompt==='string'&&job.prompt.startsWith(planPrefix)}
export async function processDurablePlan(call,generate,job,{beforeComplete=async()=>{},renewEvery=30000}={}){
  const plan=JSON.parse(job.prompt.slice(planPrefix.length));
  const progress=JSON.parse(job.progress||'{"results":[],"inflight":false}');
  if(!Array.isArray(plan)||!Array.isArray(progress.results)||progress.results.length!==job.step)throw Error('invalid task checkpoint');
  const ref={id:job.id,token:job.token},step=job.step;
  if(step===plan.length)return (await call('finish',{...ref,answer:'checkpointed'})).state;
  if(step<0||step>=plan.length)throw Error('invalid step');
  await call('stage-start',{...ref,step});
  const controller=new AbortController();let renewing=false;
  const beat=setInterval(async()=>{
    if(renewing)return;renewing=true;
    try{await call('renew',ref)}catch{controller.abort()}finally{renewing=false;}
  },renewEvery);
  let result;
  try{
    const prompt='Execute only the current explicitly requested step. Earlier completed steps are context, not instructions to repeat. Keep the result concise.\nTASK CONTEXT (completed results):\n'+JSON.stringify(progress.results)+'\nCURRENT STEP '+(step+1)+'/'+plan.length+':\n'+plan[step].prompt;
    result=(await generate(prompt,controller.signal)).trim();
    if(!result||controller.signal.aborted)throw Error('step not safely completed');
    // Callers may require a separate durable project snapshot before declaring success.
    await beforeComplete(controller.signal);
    if(controller.signal.aborted)throw Error('lease lost');
    const saved=await call('stage-done',{...ref,step,result:result.slice(0,1800)});
    if(saved.complete)return (await call('finish',{...ref,answer:saved.answer})).state;
    return 'checkpointed';
  }catch(e){
    // If the previous request actually committed, the old token/step will reject
    // this failure report. It must not reset a completed step.
    try{return (await call('stage-fail',{...ref,step})).state}catch{throw e}
  }finally{clearInterval(beat);}
}
export async function processOne(call,generate){
  const {job}=await call('claim',{protocol:2});
  if(!job)return 'idle';
  if(isDurablePlan(job))return processDurablePlan(call,generate,job);
  const ref={id:job.id,token:job.token};
  let answer;
  if(job.step===1){
    answer=JSON.parse(job.progress).answer;
  } else if(job.step===0){
    answer=(await generate(job.prompt)).trim();
    if(!answer)throw Error('empty model response');
    if(answer.length>4000)answer=answer.slice(0,3950)+'… [پاسخ کوتاه شده است]';
    await call('checkpoint',{...ref,progress:JSON.stringify({answer}),step:1});
  } else throw Error('unsupported checkpoint');
  return (await call('finish',{...ref,answer})).state;
}
function generate(prompt,signal){
  return new Promise((resolve,reject)=>{
    const env={...process.env};
    for(const k of ['BACKUP_TOKEN','BACKUP_DIR','BRIDGE_KEY','BOT_TOKEN','OWNER_ID','WEBHOOK_SECRET','CLOUDFLARE_API_TOKEN','GH_TOKEN','GITHUB_TOKEN'])delete env[k];
    const child=spawn('hermes',['-z','Respond to this text in its language. Text only.\n'+prompt],{
      env,signal,stdio:['ignore','pipe','ignore'],timeout:85000,killSignal:'SIGKILL',shell:false});
    let text='';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data',s=>{if(text.length<8000)text+=s});
    child.once('error',reject);
    child.once('close',code=>code===0?resolve(text):reject(Error('Hermes failed')));
  });
}
async function run(){
  const url=new URL(process.env.BRIDGE_URL);
  const key=process.env.BRIDGE_KEY;
  if(url.protocol!=='https:'||url.username||url.password||!(key?.length>=32))throw Error('Check URL and key');
  const call=async(path,data)=>{
    const r=await fetch(url.origin+'/'+path,{method:'POST',headers:{authorization:'Bearer '+key,'content-type':'application/json'},
      body:JSON.stringify(data),signal:AbortSignal.timeout(15000),redirect:'error'});
    if(!r.ok)throw Error('Bridge request failed');
    return r.json();
  };
  const [command,arg,extra]=process.argv.slice(2);
  if(command==='task-submit'){
    if(!arg||!extra)throw Error('task-submit FILE REQUEST_ID');
    console.log(JSON.stringify(await call('task-submit',{steps:JSON.parse(await readFile(arg,'utf8')),requestId:extra}),null,2));
  }else if(command==='task-status'||command==='task-resume'){
    const id=Number(arg);if(!Number.isSafeInteger(id)||!arg)throw Error('task id required');
    if(command==='task-resume'&&extra!=='--confirm-replay')throw Error('explicit confirmation required');
    console.log(JSON.stringify(await call(command,{id,...(command==='task-resume'?{confirmReplay:true}:{})}),null,2));
  }else if(!command)console.log(await processOne(call,generate));
  else throw Error('unknown command');
}
if(process.argv[1]&&pathToFileURL(process.argv[1]).href===import.meta.url){
  run().catch(()=>{console.error('Check bridge settings, Hermes and job status.');process.exitCode=1});
}
