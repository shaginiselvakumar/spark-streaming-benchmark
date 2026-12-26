"""One live, isolated Spark demonstration using the dashboard controls."""
from project_env import launch
if __name__=='__main__':launch(__file__)
import app as a
import time,threading,json,webbrowser
from datetime import datetime

def next_action(s,requested,down,now):
    if not requested and s['status']=='Running' and 40000<=s['sent']<135000 and s['unique']>0:
        return 'crash'
    if s['status']=='Crashed' and down is not None and now-down>=5:
        return 'restart'

def demo():
    a.command(dict(op='start',key='spark-microbatch',rate=1000,duration=150,workers=2,trigger=1))
    job=a.run
    requested=False
    down=None
    last=None
    while True:
        s=job.snapshot()
        if s['status']!=last:
            last=s['status']
            print(datetime.now().strftime('%H:%M:%S'),last,'| Sent',s['sent'],'| Unique',s['unique'],'| Pending',s['pending'],flush=True)
        if not s['active']:break
        if s['status']=='Crashed' and down is None:down=time.monotonic()
        action=next_action(s,requested,down,time.monotonic())
        if action:
            with a.lock:
                if job is not a.run or job.stop.is_set():continue
                if action=='crash':requested=True
                if job.state['status']==s['status']:a.command(dict(op=action))
        time.sleep(.25)
    s['verified']=bool(s['status']=='Complete' and s['sent']==s['unique']==150000 and s.get('crash_confirmed') and s.get('restart_ms') is not None)
    folder=a.HERE/'live-runs'
    folder.mkdir(exist_ok=True)
    (folder/(job.id+'.json')).write_text(json.dumps(s,indent=2),encoding='utf8')
    print('Recovery verified:' ,s['verified'],'Duplicates:',s['duplicates'],'Restart to output (ms):',s.get('restart_ms'))
    print('Dashboard remains open. Press Ctrl+C here to exit.')

if __name__=='__main__':
    server=a.ThreadingHTTPServer(('127.0.0.1',0),a.Handler)
    a.url='http://127.0.0.1:'+str(server.server_port)
    print(a.url,flush=True)
    threading.Thread(target=demo).start()
    webbrowser.open(a.url+'/#auto')
    try:server.serve_forever()
    except KeyboardInterrupt:a.run.stop.set()
