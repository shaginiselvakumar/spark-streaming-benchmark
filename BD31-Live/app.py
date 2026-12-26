import os,sys,json,csv,threading as th,time,uuid,subprocess as sp,webbrowser,math
from datetime import datetime
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from collections import Counter,deque
from project_env import HERE, root, launch
if __name__=='__main__':launch(__file__)
os.chdir(root)
sys.path.insert(0,str(root/'src'))
from bd31 import engines,resources
from bd31.orchestrate import READY_BODY
from bd31.generator import build_bodies,make_payload,KafkaSink
import pandas as pd
from confluent_kafka import Consumer,TopicPartition,Producer
from confluent_kafka.admin import AdminClient,NewTopic
df=pd.read_parquet('data/processed/trips_clean.parquet')
def rows(name):
    with open('results/final/tables/'+name+'.csv',encoding='utf-8-sig') as f:return list(csv.DictReader(f))
archive={k:rows(k) for k in ['performance','recovery','trigger_summary']}
archive['window']=json.load(open('results/final/raw/window.json'))
counts=df.groupby([pd.to_datetime(df.pickup_ts).dt.floor('5min'),df.pu_location_id]).size()
archive['zones']=[[str(t),int(z),int(n)] for (t,z),n in counts.nlargest(20).items()]
lock=th.RLock()
def docker(*args,timeout=45):
    r=sp.run(['docker',*args],capture_output=True,text=True,timeout=timeout)
    if r.returncode:raise RuntimeError((r.stderr or r.stdout)[-450:])
    return r.stdout
def ensure_docker(stop,phase):
    # Only use local Docker Desktop. Never send demo commands to a remote context.
    os.environ.pop('DOCKER_HOST',None)
    os.environ.pop('DOCKER_CONTEXT',None)
    os.environ['DOCKER_HOST']='npipe:////./pipe/dockerDesktopLinuxEngine'
    def ready():
        for pipe in ['dockerDesktopLinuxEngine','docker_engine']:
            os.environ['DOCKER_HOST']='npipe:////./pipe/'+pipe
            try:
                version=docker('info','--format','{{.OSType}} {{.ServerVersion}}',timeout=6).strip()
                if version.startswith('linux '):return version
            except Exception:pass
    version=ready()
    if version:return version
    phase('Starting Docker Desktop')
    paths=[Path(os.environ.get('LOCALAPPDATA',''))/'Programs/DockerDesktop/Docker Desktop.exe',
           Path(os.environ.get('ProgramFiles',''))/'Docker/Docker/Docker Desktop.exe']
    exe=next((p for p in paths if p.exists()),None)
    if exe:
        sp.Popen([str(exe)],stdout=sp.DEVNULL,stderr=sp.DEVNULL,creationflags=getattr(sp,'CREATE_NO_WINDOW',0))
    else:docker('desktop','start',timeout=130)
    until=time.monotonic()+150
    while time.monotonic()<until and not stop.wait(2):
        version=ready()
        if version:return version
    if not stop.is_set():raise RuntimeError('Linux engine unavailable. Check Docker Desktop and WSL under the signed-in Windows account.')
def calc(x):
    d=(datetime.fromisoformat(x['dropoff_ts'])-datetime.fromisoformat(x['pickup_ts'])).total_seconds()
    m=x['trip_distance'];f=x['fare_amount']
    return dict(x,duration_s=int(d),speed_mph=round(m*3600/d,1),fare_per_mile=round(f/m,2),tip_pct=round(100*x['tip_amount']/f,1))
class Run:
    def __init__(self,key='local',rate=1000,workers=2,duration=60,trigger=1):
        if key not in ['local',*engines.ENGINES] or rate not in [250,500,1000,2000,4000] or workers not in [1,2,4] or duration not in [30,60,150] or trigger not in [.5,1,2]:raise ValueError('Invalid setting')
        self.key=key;self.rate=int(rate);self.w=int(workers);self.duration=int(duration);self.trigger=trigger
        self.local=key=='local';self.id='bd31-demo-'+uuid.uuid4().hex[:12]
        self.active=False;self.stop=th.Event();self.action='';self.proc=None;self.consumer=None
        self.sent=self.dups=0;self.seen=set();self.lats=[];self.samples=deque(maxlen=8)
        self.state=dict(run_id=self.id,status='Ready',key=key,rate=rate,workers=workers,duration=duration,trigger=trigger,series=[],events=[],cpu=None,mem=None)
    def phase(self,s):
        with lock:
            self.state.update(status=s)
            self.state['events'].insert(0,time.strftime('%H:%M:%S')+'  '+s)
    def snapshot(self):
        with lock:return dict(self.state,series=self.state['series'].copy(),events=self.state['events'].copy(),active=self.active,sent=self.sent,unique=len(self.seen),duplicates=self.dups,samples=list(self.samples),pending=self.sent-len(self.seen))
    def receive(self,x,ts):
        i=x['seq']
        if i<0:return
        if self.state['status']=='Restarting' and ts>=self.restart_ms:
            self.state['restart_ms']=ts-self.restart_ms;self.phase('Output resumed after '+str(ts-self.restart_ms)+' ms');self.phase('Running')
        if i>=self.sent:raise ValueError('Unexpected output ID')
        if i in self.seen:self.dups+=1
        else:self.seen.add(i)
        self.lats.append(ts-x['event_ts_ms'])
        with lock:self.samples.appendleft(x)
    def tick(self):
        now=time.monotonic();dt=now-self.last
        if dt<.5:return
        a=sorted(self.lats);self.lats=[]
        self.state['series'].append([round(now-self.start,1),round((len(self.seen)-self.previous)/dt),a[math.ceil(.99*len(a))-1] if a else None,self.sent-len(self.seen),self.state['cpu'],self.state['mem']])
        self.previous=len(self.seen);self.last=now
    def launch(self):
        cmd=self.engine.start_cmd(self.w,self.id,in_topic=self.inp,out_topic=self.out,trigger=str(int(self.trigger*1000) if self.key=='spark-microbatch' else 1000)+' milliseconds')
        self.proc=sp.Popen(['docker','compose','run','--no-deps','--rm','-T','--name',self.id,self.engine.service,*cmd[5:]],stdout=self.log,stderr=sp.STDOUT)
    def stats(self):
        while self.active and not self.stop.wait(1):
            try:
                a=resources.parse_stats_line(resources.docker_stats(self.id))
                with lock:self.state.update(cpu=round(a['cpu_pct'],1),mem=round(a['mem_mb'],1))
            except Exception:pass
    def setup(self):
        self.phase('Connecting to Docker')
        ensure_docker(self.stop,self.phase)
        if self.stop.is_set():return
        self.phase('Starting Kafka')
        docker('compose','up','-d','--no-recreate','kafka',timeout=120)
        cfg={'bootstrap.servers':'localhost:9094'}
        self.admin=AdminClient(cfg)
        for _ in range(45):
            if self.stop.is_set():return
            try:
                if self.admin.list_topics(timeout=2).brokers:break
            except Exception:time.sleep(1)
        else:raise RuntimeError('Kafka did not respond on port 9094')
        self.inp=self.id+'-in';self.out=self.id+'-out'
        topics=[NewTopic(t,self.w,1,config={'retention.ms':'3600000','message.timestamp.type':'LogAppendTime'}) for t in [self.inp,self.out]]
        for f in self.admin.create_topics(topics,request_timeout=20).values():f.result()
        self.consumer=Consumer(dict(cfg,**{'group.id':self.id,'enable.auto.commit':False,'auto.offset.reset':'earliest'}))
        self.consumer.assign([TopicPartition(self.out,i,0) for i in range(self.w)])
        self.engine=engines.get(self.key);self.log=open(HERE/'engine.log','wb')
        self.phase('Waiting for engine output');self.launch()
        p=Producer(cfg)
        for i in range(300):
            if self.stop.is_set():return
            self.check()
            p.produce(self.inp,make_payload(READY_BODY,-1-i,int(time.time()*1000)));p.poll(0)
            m=self.consumer.poll(1)
            if m and not m.error() and json.loads(m.value())['seq']<0:break
        else:raise RuntimeError('Startup timed out. See engine.log')
        # The startup producer is separate from measured traffic. Drain its final marker.
        if p.flush(10):
            raise RuntimeError('Kafka startup marker delivery timed out')
        self.sink=KafkaSink('localhost:9094',self.inp)
        th.Thread(target=self.stats,daemon=True).start()
    def check(self):
        if self.proc and self.proc.poll() is not None:raise RuntimeError('Engine exited. See engine.log in BD31-Live.')
    def control(self,action):
        try:
            if action=='crash':
                docker('kill',self.id)
                self.proc.wait(timeout=20);self.proc=None
                self.state['crash_confirmed']=True
                self.state.update(cpu=None,mem=None);self.phase('Crashed')
            else:
                self.restart_ms=time.time_ns()//1000000;self.launch();self.phase('Restarting')
        except Exception as e:self.phase('Control failed — '+str(e));self.stop.set()
    def work(self):
        result='Stopped'
        try:
            self.phase('Loading taxi trips')
            bodies=build_bodies(df.iloc[:min(len(df),self.rate*self.duration)])
            if not self.local and not self.stop.is_set():self.setup()
            if self.stop.is_set():return
            self.phase('Running');self.start=self.last=time.monotonic();self.previous=0
            target=self.rate*self.duration;end=None;quiet=None
            while not self.stop.is_set():
                now=time.monotonic()
                n=min(target,int((now-self.start)*self.rate))
                for i in range(self.sent,n):
                    b=make_payload(bodies[i%len(bodies)],i,time.time_ns()//1000000)
                    self.sent+=1
                    if self.local:self.receive(calc(json.loads(b)),time.time_ns()//1000000)
                    else:self.sink.send(b)
                if not self.local:
                    if not self.state['status'] in ['Crashing','Crashed','Launching']:self.check()
                    for m in self.consumer.consume(2000,timeout=.01):
                        if m.error():raise RuntimeError(str(m.error()))
                        self.receive(json.loads(m.value()),m.timestamp()[1]);quiet=None
                    self.sink._p.poll(0)
                self.tick()
                if n==target:
                    if end is None:
                        end=now
                        if not self.local:
                            self.sink.flush()
                            if self.sink.errors or len(self.sink._p):raise RuntimeError('Kafka delivery incomplete')
                    if len(self.seen)==target:
                        if quiet is None:quiet=now
                        if self.local or (now-quiet>3 and self.state['status']=='Running'):result='Complete';break
                    if now-end>100:result='Drain timed out';break
                time.sleep(.009)
        except Exception as e:result='Error — '+str(e)
        finally:
            with lock:self.stop.set()
            if hasattr(self,'controller'):self.controller.join(50)
            if self.proc:
                for _ in range(15):
                    if self.proc.poll() is not None:break
                    try:docker('kill',self.id,timeout=10);self.proc.wait(timeout=12);break
                    except Exception:time.sleep(1)
                if self.proc.poll() is None:result='Check demo container '+self.id+' in Docker Desktop'
            if hasattr(self,'log'):self.log.close()
            if self.consumer:
                try:self.consumer.close()
                except Exception as e:result='Consumer cleanup failed: '+str(e)
            if hasattr(self,'out'):
                try:
                    for f in self.admin.delete_topics([self.inp,self.out],request_timeout=6).values():f.result()
                except Exception:pass
            with lock:
                if self.state['status'].startswith('Control failed'):result=self.state['status']
                self.phase(result);self.active=False
run=Run()
def command(a):
    global run
    with lock:
        op=a.pop('op')
        if op=='start' and not run.active:
            run=Run(**a);run.active=True;th.Thread(target=run.work).start()
        elif op=='stop' and run.active:run.stop.set();run.phase('Stopping')
        elif run.active and not run.stop.is_set() and not run.local and (op!='crash' or run.sent<run.rate*run.duration) and (op,run.state['status']) in [('crash','Running'),('restart','Crashed')]:
            run.phase('Crashing' if op=='crash' else 'Launching')
            run.controller=th.Thread(target=run.control,args=(op,));run.controller.start()
        else:raise ValueError('Control unavailable at this stage')
def recent_checks():
    report=HERE/'Check-report.txt'
    if not report.exists():return {}
    lines=report.read_text(encoding='utf-8-sig',errors='replace').splitlines()
    if not lines or 'dashboard verification' not in lines[0]:return {}
    stamp=lines[0].split()[-1]
    try:date=datetime.strptime(stamp,'%Y%m%d-%H%M%S')
    except ValueError:return {}
    folder=HERE/'checks'/stamp
    result=[]
    for mode in ('smoke','recovery'):
        for key in engines.ENGINES:
            trial=key+'-'+mode
            outcome=next((word for word in ['PASS','FAIL'] if any('  '+word+' '+trial+' ' in row for row in lines)),None)
            if not outcome:continue
            try:
                raw=json.loads((folder/(trial+'.json')).read_text(encoding='utf8'))
            except (OSError,ValueError):continue
            item={k:raw.get(k) for k in ['key','sent','unique','pending','duplicates','restart_ms','events','series']}
            item.update(mode=mode,outcome=outcome)
            result.append(item)
    return dict(date=date.strftime('%d %b %Y, %H:%M'),items=result)

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def reply(self,data,typ='application/json'):
        b=data if isinstance(data,bytes) else json.dumps(data).encode()
        self.send_response(200);self.send_header('Content-Type',typ);self.send_header('Cache-Control','no-store');self.send_header('X-Frame-Options','DENY');self.send_header('Content-Length',str(len(b)));self.end_headers();self.wfile.write(b)
    def do_GET(self):
        if self.path=='/':self.reply((HERE/'index.html').read_bytes(),'text/html; charset=utf-8')
        elif self.path=='/state':self.reply(run.snapshot())
        elif self.path=='/checks':self.reply(recent_checks())
        elif self.path=='/archive':self.reply(archive)
        else:self.send_error(404)
    def do_POST(self):
        if self.path!='/action' or self.headers.get('Origin')!=url or self.headers.get('Host')!=url[7:] or self.headers.get('Content-Type')!='application/json':return self.send_error(403)
        try:
            n=int(self.headers['Content-Length'])
            if not 0<n<512:raise ValueError()
            command(json.loads(self.rfile.read(n)));self.reply({})
        except Exception as e:self.reply({'error':str(e)})
if __name__=='__main__':
    if '--check-env' in sys.argv:
        import confluent_kafka
        print('Environment OK. confluent_kafka',confluent_kafka.__version__,'and dashboard data loaded.')
        sys.exit(0)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);url='http://127.0.0.1:'+str(server.server_port)
    print(url,flush=True)
    if '--test' not in sys.argv:webbrowser.open(url)
    try:server.serve_forever()
    except KeyboardInterrupt:run.stop.set()
