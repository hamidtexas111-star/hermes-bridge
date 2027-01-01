import importlib.util
import pathlib
import sqlite3
import tempfile
import json
import unittest

spec=importlib.util.spec_from_file_location('repair',pathlib.Path(__file__).resolve().parent/'repair-session-scope.py')
repair=importlib.util.module_from_spec(spec);spec.loader.exec_module(repair)

class ScopeTest(unittest.TestCase):
    def test_only_same_profile_verified_receipts(self):
        with tempfile.TemporaryDirectory() as d:
            root=pathlib.Path(d)
            named=root/'profiles'/'business'; named.mkdir(parents=True)
            external=root/'outside';external.mkdir()
            (root/'profiles'/'linked').symlink_to(external, target_is_directory=True)
            def fixture(home, profile, cases):
                p=home/'state.db'
                with sqlite3.connect(p) as db:
                    db.executescript('create table sessions(id text primary key,profile_name text);create table state_meta(key text primary key,value text);')
                    for sid,old,owner,other in cases:
                        original={'home':old,'profile':other or old,'fingerprint':'fixed','bindings':{'model':'unchanged'}}
                        rec={'session_id':sid,'profile_id':'legacy-path','request_id':'same','policy':{'model':'keep','config_secret_ref':repair.PREFIX+json.dumps(original)}}
                        db.execute('insert into sessions values(?,?)',(sid,owner))
                        db.execute('insert into state_meta values(?,?)',(repair.RECEIPT+sid,json.dumps(rec)))
                return p
            a=fixture(root,'default',[('ok','/home/legacy/.hermes','default',None)])
            b=fixture(named,'business',[('ok','/home/legacy/.hermes/profiles/business','business',None),('wrong','/home/legacy/.hermes/profiles/other','business',None),('owner','/home/legacy/.hermes/profiles/business','other',None),('different','/home/legacy/.hermes/profiles/business','business','/else'),('already','/opt/data/profiles/business','business',None)])
            c=fixture(external,'linked',[('ok','/home/legacy/.hermes/profiles/linked','linked',None)])
            def records(p):
                with sqlite3.connect(p) as db:return dict(db.execute('select key,value from state_meta'))
            before=records(b);outside=records(c)
            result=repair.rebase(root)
            self.assertEqual(result['rebound'],2)
            after=records(b)
            for k,v in before.items():
                if k!=repair.RECEIPT+'ok':self.assertEqual(after[k],v)
            old=json.loads(before[repair.RECEIPT+'ok']);new=json.loads(after[repair.RECEIPT+'ok'])
            old_ref=json.loads(old['policy'].pop('config_secret_ref').split(':',1)[1]);new_ref=json.loads(new['policy'].pop('config_secret_ref').split(':',1)[1])
            self.assertEqual(old,new)
            old_ref.update(home='/opt/data/profiles/business',profile='/opt/data/profiles/business')
            self.assertEqual(old_ref,new_ref)
            self.assertEqual(records(c),outside)
            self.assertEqual(repair.rebase(root)['rebound'],0)
            self.assertEqual(records(b),after)
    def test_registered_router_address_only(self):
        import subprocess,sys
        script=pathlib.Path(__file__).with_name('run-node.sh').read_text()
        code=script.split("<<'PYNAMED'\n",1)[1].split("\nPYNAMED",1)[0]
        with tempfile.TemporaryDirectory() as d:
            home=pathlib.Path(d)/'profiles'/'business';home.mkdir(parents=True)
            cfg=home/'config.yaml'
            original="model:\n  provider: nous\n  base_url: https://portal.example/v1\nwebapp:\n  public_url: https://old.go.altare.global\nproviders:\n  omni:\n    base_url: http://127.0.0.1:8080/v1\n    key_env: SECRET_POINTER\n  unrelated:\n    base_url: http://127.0.0.1:8080/v1\n"
            cfg.write_text(original)
            cmd=[sys.executable,'-c',code,d,'20128','https://stable.example']
            expected=original.replace('https://old.go.altare.global','https://stable.example').replace('  omni:\n    base_url: http://127.0.0.1:8080/v1','  omni:\n    base_url: http://omniroute:20128/v1')
            subprocess.run(cmd,check=True)
            self.assertEqual(cfg.read_text(),expected)
            subprocess.run(cmd,check=True)
            self.assertEqual(cfg.read_text(),expected)
if __name__=='__main__':unittest.main()
