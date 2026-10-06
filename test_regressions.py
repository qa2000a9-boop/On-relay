"""Fast regressions for the production noData/auth/privacy fixes."""
import os, pathlib, stat, sys, tempfile, threading, time

DIR = pathlib.Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else pathlib.Path(__file__).resolve().parent
os.environ.setdefault('PASSWORD', 'audit-password')
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp())
os.environ.setdefault('FFMPEG_PATH', os.getenv('FFMPEG_PATH') or '/bin/true')
sys.path.insert(0, str(DIR))

failed=[];passed=0
def check(name, cond, detail=''):
    global passed
    if cond:
        passed+=1;print('PASS ',name)
    else:
        failed.append(name);print('FAIL ',name,detail)

# UI regression: refresh() used to throw because these two elements did not exist.
html=(DIR/'index.html').read_text(encoding='utf-8')
for ident in ('login-panel','admin-password','accounts-panel','youtube-panel','system-panel','ncpu','nram'):
    check('dashboard contains #'+ident, ('id="%s"'%ident) in html)
check('dashboard API sends the in-page Basic credential', 'headers.Authorization=authHeader' in html)

from youtube_manager import ManagedYouTube
from ingest import hub

# The manager's normal sleep lands on every full scan. The old `if/else` therefore never
# called restart_dead_senders() for a live supervisor whose FFmpeg child was gone.
tmp=pathlib.Path(tempfile.mkdtemp())
mgr=ManagedYouTube(os.environ['FFMPEG_PATH'], lambda u,force=False:{'status':'offline','sources':[]},
                   lambda *a:None, lambda:[], tmp/'yt.json')
called=[]
mgr.check_channel=lambda *a,**k:None
mgr.tick=lambda:called.append('tick')
def restart_once():
    called.append('restart');mgr.manager_stop.set();return 0
mgr.restart_dead_senders=restart_once
mgr.run_manager()
check('fast sender watchdog runs in the same pass as the full tick', called[:2]==['tick','restart'], str(called))

# A network reader can ignore the three-second join. Once its stop flag is set and FFmpeg is
# terminated, the stale slot must not block a replacement forever.
key='alice:1'
mgr2=ManagedYouTube(os.environ['FFMPEG_PATH'], lambda u:{'status':'offline','sources':[]},
                    lambda *a:None, lambda:['alice'], tmp/'yt2.json')
mgr2.journal.change(lambda d:d['events'].update({key:{'username':'alice','room_id':'1'}}))
class StuckThread:
    def is_alive(self):return True
    def join(self,timeout=None):return None
class DeadSender:
    def __init__(self):self.terminated=0
    def alive(self):return False
    def terminate(self):self.terminated+=1
    def snapshot(self):return {'last_source_at':time.monotonic()-30}
snd=DeadSender();th=StuckThread();stop=threading.Event()
mgr2.senders[key]={'thread':th,'sender':snd,'stop':stop}
with hub.lock:hub.slots.clear()
hub.occupy('alice','oauth',sender=snd,thread=th)
check('stuck stopped supervisor is detached', mgr2.stop_sender(key) and key not in mgr2.senders)
check('detached supervisor releases RelayHub slot', not hub.snapshot('alice'))
check('stuck supervisor was fenced and terminated', stop.is_set() and snd.terminated==1)

# Real ASGI boundary: public shell + minimal liveness, protected operational APIs.
import app as appmod
from fastapi.testclient import TestClient
with TestClient(appmod.app) as client:
    root=client.get('/')
    health=client.get('/health').json()
    unauth=client.get('/api/state')
    wrong=client.get('/api/state',auth=('admin','wrong'))
    right=client.get('/api/state',auth=('admin',os.environ['PASSWORD']))
check('embedded root shows login instead of raw 401', root.status_code==200 and 'login-panel' in root.text)
check('public health contains no broadcaster/account details', set(health)<= {'status','application','monitor','version'}, str(health))
check('operational API rejects anonymous access', unauth.status_code==401)
check('operational API rejects a wrong password', wrong.status_code==401)
check('operational API accepts the configured password', right.status_code==200)

appmod.set_token('alice','sessionid='+'x'*32)
mode=stat.S_IMODE(appmod.TOKENS.stat().st_mode)
check('legacy token store is owner-only (0600)', mode==0o600, oct(mode))

print('%d passed, %d failed'%(passed,len(failed)))
if failed:sys.exit(1)
