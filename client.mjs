import {spawn} from 'node:child_process';
import {pathToFileURL} from 'node:url';
export async function processOne(call,generate){
  const {job}=await call('claim',{});
  if(!job)return 'idle';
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
function generate(prompt){
  return new Promise((resolve,reject)=>{
    const env={...process.env};
    for(const k of ['BACKUP_TOKEN','BACKUP_DIR','BRIDGE_KEY','BOT_TOKEN','OWNER_ID','WEBHOOK_SECRET','CLOUDFLARE_API_TOKEN','GH_TOKEN','GITHUB_TOKEN'])delete env[k];
    const child=spawn('hermes',['-z','Respond to this text in its language. Text only.\n'+prompt],{
      env,stdio:['ignore','pipe','ignore'],timeout:85000,killSignal:'SIGKILL',shell:false});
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
  console.log(await processOne(call,generate));
}
if(process.argv[1]&&pathToFileURL(process.argv[1]).href===import.meta.url){
  run().catch(()=>{console.error('Check bridge settings, Hermes and job status.');process.exitCode=1});
}
