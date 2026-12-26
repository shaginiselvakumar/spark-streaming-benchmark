"""Exercise the real dashboard HTTP endpoints. No synthetic events or estimated pass flags."""
from project_env import launch
if __name__=='__main__':launch(__file__)
import app as a
import json,time,threading,urllib.request,shutil,sys
from datetime import datetime
folder=a.HERE/'checks'/datetime.now().strftime('%Y%m%d-%H%M%S')
report=a.HERE/'Check-report.txt'
def log(*parts):
    line=time.strftime('%H:%M:%S')+'  '+' '.join(map(str,parts))
    print(line,flush=True)
    with report.open('a',encoding='utf8') as f:print(line,file=f)
def api(op=None,**kw):
    data=json.dumps(dict(op=op,**kw)).encode() if op else None
    req=urllib.request.Request(a.url+('/action' if op else '/state'),data=data,headers={'Origin':a.url,'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=12) as response:obj=json.load(response)
    if 'error' in obj:raise RuntimeError(obj['error'])
    return obj
def assess(s,seconds,crash,restarted):
    status=s['status']
    valid=(status=='Complete' and s['sent']==s['unique']==seconds*1000 and s['samples'] and any(row[2]!=None for row in s['series']))
    metrics=any(row[4]!=None and row[5]!=None for row in s['series'])
    recovery=bool(restarted and s.get('crash_confirmed') and s.get('restart_ms')!=None and s['restart_ms']>=0)
    ok=bool(valid and metrics and (recovery if crash else s['duplicates']==0))
    return ok,metrics
def test(key,crash):
    name=key+('-recovery' if crash else '-smoke')
    seconds=150 if crash else 30
    log(name,'1000 events/s, 2 workers,',seconds,'seconds')
    api('start',key=key,rate=1000,workers=2,duration=seconds,trigger=1)
    last=None;down=None;requested=False;restarted=False
    deadline=time.monotonic()+650
    while time.monotonic()<deadline:
        s=api();status=s['status']
        if status!=last:
            log(status,'sent',s['sent'],'unique',s['unique'],'pending',s['pending'])
            last=status
        if not s['active']:break
        if crash and not requested and status=='Running' and s['sent']>=40000 and s['unique']>0:
            api('crash');requested=True
        if status=='Crashed' and not restarted:
            if down is None:down=time.monotonic()
            if time.monotonic()-down>=5:api('restart');restarted=True
        time.sleep(.5)
    else:raise TimeoutError(name)
    (folder/(name+'.json')).write_text(json.dumps(s,indent=2),encoding='utf8')
    if (a.HERE/'engine.log').exists() and hasattr(a.run,'log'):shutil.copyfile(a.HERE/'engine.log',folder/(name+'.log'))
    ok,metrics=assess(s,seconds,crash,restarted)
    log('PASS' if ok else 'FAIL',name,'duplicates',s['duplicates'],'CPU/memory samples',metrics,'restart to output ms',s.get('restart_ms','-'))
    return ok
def main():
    log('BD-31 dashboard verification',folder.name)
    log('Linux engine',a.ensure_docker(threading.Event(),log))
    log(a.docker('compose','version').strip())
    a.docker('compose','config','--quiet')
    a.docker('compose','up','-d','--no-recreate','kafka',timeout=180)
    server=a.ThreadingHTTPServer(('127.0.0.1',0),a.Handler)
    a.url='http://127.0.0.1:'+str(server.server_port)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    passed=0
    try:
        for crash in [False,True]:
            for key in a.engines.ENGINES:
                try:passed+=int(test(key,crash))
                except Exception as e:
                    log('FAIL',key,e)
                    if a.run.active:raise
        log(passed,'of 8 trials passed. Recovery checks allow reported duplicates. Review the per-run JSON and logs in',folder.relative_to(a.HERE))
        return passed==8
    finally:
        if a.run.active:a.run.stop.set()
        server.shutdown()
if __name__=='__main__':
    if '--check-env' in sys.argv:
        import confluent_kafka
        print('Environment OK. confluent_kafka',confluent_kafka.__version__,'and dashboard data loaded.')
        sys.exit(0)
    folder.mkdir(parents=True)
    report.write_text('',encoding='utf8')
    try:ok=main()
    except BaseException as e:log('INCOMPLETE',type(e).__name__,e);ok=False
    shutil.copyfile(report,folder/report.name)
    sys.exit(0 if ok else 1)
