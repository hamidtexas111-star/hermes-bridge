import {test} from 'node:test';
import {execFileSync} from 'node:child_process';
// Opt in explicitly: the container test is slow and pulls a large image, so CI only
// runs it when the repository variable RUN_HERMES_IT=1 is set.
const enabled=process.env.TEST_HERMES==='1';
test('official Hermes Gateway and Webapp respond inside an isolated container',{
  skip:enabled?false:'Requires Docker. Set TEST_HERMES=1 (or the RUN_HERMES_IT variable in CI).'
},()=>{
  execFileSync('bash',['check-hermes.sh'],{stdio:'inherit',timeout:420000});
});
