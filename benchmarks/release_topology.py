"""Three matched Locust pairs through the same isolated Compose Nginx."""
import argparse
import asyncio
import json
import subprocess
from pathlib import Path
from uuid import UUID, uuid4

import httpx

from benchmarks.load import run_trial
from benchmarks.load_contracts import verify_host

FIXTURE = '''import asyncio
from uuid import UUID
from sqlalchemy import text
from src.db.main import async_engine
from src.flash_sales.runtime import isolated_mode
from src.config import Config
assert isolated_mode() and Config.REDIS_URL=='redis://redis-critical:6379/15'
async def main():
 async with async_engine.begin() as conn:
  assert (await conn.exec_driver_sql("SELECT current_database()")).scalar_one()=='booktrade_test'
  if CLEAN:
   await conn.execute(text("DELETE FROM books WHERE publisher=:run"), {"run":RUN})
  else:
   await conn.execute(text("""INSERT INTO books (uid,title,author,publisher,published_date,page_count,language,created_at,update_at)
    SELECT md5(:run || CAST(n AS text))::uuid, 'Topology '||n,'Fixture',:run,DATE '2020-01-01',100,'en',now(),now()
    FROM generate_series(1,2000) n"""), {"run":RUN})
   print((await conn.execute(text("SELECT md5(:run || '1')::uuid"), {"run":RUN})).scalar_one())
 await async_engine.dispose()
asyncio.run(main())
'''


async def main(args):
    verify_host(args.host)
    assert args.project.startswith('booktrade-m5-') and args.env_file.startswith('/tmp/booktrade-m5-')
    args.output.mkdir(parents=True)
    root = ['wsl.exe','-d',args.distro,'-u','root','--','docker','compose','-p',args.project,
            '--env-file',args.env_file,'--profile','flash-test','--profile','monitoring']
    def call(*cmd, input=None):
        return subprocess.run([*root,*cmd], input=input,capture_output=True,text=True,encoding='utf-8',errors='replace',check=True).stdout
    def scale(count):
        call('up','-d','--wait','--wait-timeout','90','--scale',f'web={count}')
        assert len(call('ps','-q','--status','running','web').splitlines())==count
    assert args.host == 'http://' + call('port', 'proxy', '8080').strip()
    namespace = 'topology-'+uuid4().hex
    def fixture(clean):
        return call('exec','-T','web','python','-',input=f'CLEAN={clean!r}\nRUN={namespace!r}\n'+FIXTURE).strip()
    book = fixture(False)
    UUID(book)
    report = {'users':12,'wait_seconds':.2,'seconds':5,'repeats':3,'books':2000,'trials':{}}
    try:
        async with httpx.AsyncClient(base_url=args.host,trust_env=False) as api:
            for repeat in range(1,4):
                for replicas in ((1,2) if repeat%2 else (2,1)):
                    scale(replicas)
                    (await api.get('/api/v1/books/'+book)).raise_for_status()
                    name = f'api-{replicas}-{repeat}'
                    report['trials'][name] = await run_trial(args.output,
                        {'host':args.host,'guard':'compose','books':[book]},name,'TopologyReadUser',12,5)
                    (args.output/'audit.json').write_text(json.dumps(report,indent=2)+'\n')
    finally:
        fixture(True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--distro',default='Ubuntu-24.04')
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--host',required=True)
    parser.add_argument('--project',required=True)
    parser.add_argument('--env-file',required=True)
    asyncio.run(main(parser.parse_args()))
