// A finite deployment transaction. It does not schedule deployments or touch data.
const uuid=s=>typeof s==='string'&&/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(s);
export function singleActive(result){
  const d=result?.deployments?.[0],v=d?.versions;
  if(!Array.isArray(v)||v.length!==1||v[0].percentage!==100||!uuid(v[0].version_id))throw Error('single active Worker version required; refusing uncertain rollback');
  return v[0].version_id;
}
export async function guardedRelease({active,probe,deploy,rollback,sleep=ms=>new Promise(r=>setTimeout(r,ms))}){
  const old=await active();if(!uuid(old)||!await probe(false))throw Error('previous deployment is not verified healthy; no changes');
  const next=await deploy();if(!uuid(next)||next===old)throw Error('deployment identity not verified; inspect manually');
  let verified=false;
  for(let i=0;i<3;i++){
    if(i)await sleep(2000*i);
    if(await active()!==next)throw Error('deployment changed independently; no automatic rollback');
    try{if(await probe(true)){verified=true;break}}catch{}
  }
  if(verified)return {version:next,rolledBack:false};
  // Never roll back a version deployed by another operator or restore a failed
  // baseline; never force rollback across secret or incompatible binding changes.
  if(await active()!==next)throw Error('deployment changed independently; no automatic rollback');
  await rollback(old);
  for(let i=0;i<3;i++){
    if(i)await sleep(2000*i);
    if(await active()===old&&await probe(false))throw Error('new deployment failed health checks; previous healthy version restored');
  }
  throw Error('rollback requested but not verified; inspect deployment');
}
