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
from relay import Sender, ffmpeg_output_failure, source_http_headers
from ingest import hub

# Login cookies belong to tiktok.com. Signed media CDN hosts must receive the public Referer
# only; manually forwarding sessionid cross-domain both leaks it and can upset CDN edges.
header_calls=[]
def account_headers(user):
    header_calls.append(user)
    return {'Cookie':'sessionid=secret; sid_tt=secret','X-Account':'private','Host':'wrong.example'}
cdn=source_http_headers('https://pull-flv-l1-va01.tiktokcdn-us.com/stage/stream.flv',
                        'alice',account_headers)
check('signed CDN gets Referer but no account cookie',
      cdn=={'Referer':'https://www.tiktok.com/'} and header_calls==[],str(cdn))
tiktok=source_http_headers('https://www.tiktok.com/@alice/live','alice',account_headers)
check('real tiktok.com host retains its account cookie',
      tiktok.get('Cookie','').startswith('sessionid=') and tiktok.get('X-Account')=='private',str(tiktok))
check('caller cannot override the HTTP Host header', 'Host' not in tiktok,str(tiktok))
evil=source_http_headers('https://tiktok.com.attacker.example/stream.flv','alice',account_headers)
check('lookalike hostname cannot receive TikTok credentials', 'Cookie' not in evil,str(evil))
hls_blob=Sender('/bin/true',lambda *a:None,account_headers).headers_blob(
    {'url':'https://pull.example/stream.m3u8','user':'alice'})
check('FFmpeg HLS headers enforce the same CDN cookie boundary',
      'Referer: https://www.tiktok.com/\r\n' in hls_blob and 'sessionid' not in hls_blob,hls_blob)

# Production evidence was "Error opening output files: End of file" after 10 seconds.
# Once RTMPS blocks, FFmpeg stops reading stdin and the source meter ages as a consequence;
# that must not be misdiagnosed as TikTok/CDN starvation.
check('FFmpeg output-open EOF is classified as publishing-side failure',
      ffmpeg_output_failure('Error opening output files: End of file'))
check('an HLS input 403 is not mislabeled as an RTMPS output failure',
      not ffmpeg_output_failure('Error opening input files: Server returned 403 Forbidden'))

old_forced=os.environ.get('YOUTUBE_FORCE_TRANSCODE_USERS')
os.environ['YOUTUBE_FORCE_TRANSCODE_USERS']='@alice, bob'
check('forced reliability mode is scoped per account',
      ManagedYouTube.forced_mode('alice')=='matchgop' and ManagedYouTube.forced_mode('carol')=='')
if old_forced is None:os.environ.pop('YOUTUBE_FORCE_TRANSCODE_USERS',None)
else:os.environ['YOUTUBE_FORCE_TRANSCODE_USERS']=old_forced

out_logs=[]
tmp_out=pathlib.Path(tempfile.mkdtemp())
mgr_out=ManagedYouTube(os.environ['FFMPEG_PATH'],lambda u:{'status':'offline','sources':[]},
                       lambda u,m:out_logs.append(str(m)),lambda:[],tmp_out/'yt-output.json')
refreshed=[]
mgr_out.destinations['alice']='rtmps://a.rtmps.youtube.com/live2/old'
def refresh_ingest(user):
    refreshed.append(user);mgr_out.destinations[user]='rtmps://a.rtmps.youtube.com/live2/current';return {}
mgr_out.ensure_stream=refresh_ingest
class OutputRejected:
    last_exit_code=187;last_source_gap=12;last_failure_side='output'
    def __init__(self):self.sticky=[]
    def snapshot(self):return {'source_bytes':262144,'send_mode':'copy'}
    def send_mode(self):return 'copy'
    def request_sticky(self,mode,user,reason):self.sticky.append((mode,user,reason));return True
out_sender=OutputRejected()
mgr_out._note_early_exit('alice',out_sender,300)
check('output rejection after a long run still refreshes ingest and is not called TikTok starvation',
      refreshed==['alice'] and mgr_out.hammer.get('alice')==1 and 'alice' not in mgr_out.starve)
mgr_out._note_early_exit('alice',out_sender,10)
check('second output rejection normalizes that publisher instead of reconnect storming COPY',
      bool(out_sender.sticky) and mgr_out._sender_sticky.get('alice')=='matchgop',str(out_sender.sticky))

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
    stream_events=client.get('/api/stream-events',auth=('admin',os.environ['PASSWORD']))
check('embedded root shows login instead of raw 401', root.status_code==200 and 'login-panel' in root.text)
check('public health contains no broadcaster/account details', set(health)<= {'status','application','monitor','version'}, str(health))
check('operational API rejects anonymous access', unauth.status_code==401)
check('operational API rejects a wrong password', wrong.status_code==401)
check('operational API accepts the configured password', right.status_code==200)
check('authenticated stream-event API exposes the bounded JSON log',
      stream_events.status_code==200 and stream_events.json().get('file')=='logs/stream_events.json')

appmod.set_token('alice','sessionid='+'x'*32)
mode=stat.S_IMODE(appmod.TOKENS.stat().st_mode)
check('legacy token store is owner-only (0600)', mode==0o600, oct(mode))

print('%d passed, %d failed'%(passed,len(failed)))
if failed:sys.exit(1)
