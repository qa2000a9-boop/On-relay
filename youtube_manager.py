"""One managed YouTube event per live TikTok session, several events at the same time.
Each event carries the name/title/hashtags of the TikTok account it relays, and each
account gets its own reusable ingestion stream so concurrent events never mix.
Fail closed on ambiguous remote creates."""
import os, re, subprocess, threading, time, uuid
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from urllib.parse import urlparse, urlunparse, quote
from curl_cffi import requests
from relay import RelayStartError, Sender, SourceStalled, source_http_headers
from flv_bridge import FLVBridge
from stream_monitor import log_event
from telemetry import record_event as telemetry_event
import inspect

from youtube_api import GoogleAPI, Journal, APIError
from ingest import hub, env_rtmp_destination, rtmp_configured, format_session_title, APP_VERSION, max_concurrent_relays, light_max

class ManagedYouTube:
    def __init__(self,ffmpeg,observe,log,accounts,path,headers_for=None):
        self.ffmpeg=ffmpeg;self.observe=observe;self.log=log;self.accounts=accounts
        # ffprobe path is resolved by the app; the codec-aware copy/transcode decision needs it,
        # and its absence must only disable that decision, never the relay.
        self.ffprobe=os.getenv('FFPROBE_PATH') or ''
        # Supervisor backoff: 1s after a healthy run, doubling to a cap while a fault persists.
        self.retry_min=max(1.0,float(os.getenv('YOUTUBE_RETRY_MIN','1')))
        self.retry_max=max(self.retry_min,float(os.getenv('YOUTUBE_RETRY_MAX','60')))
        self._publish_wait={}   # username -> انتظار نشر مفروض قبل المحاولة التالية (انضباط قبول مقعد يوتيوب)
        self.publish_settle=max(0.0,float(os.getenv('YOUTUBE_PUBLISH_SETTLE_SECONDS','10')))
        self.publish_max_defer=max(self.publish_settle,float(os.getenv('YOUTUBE_PUBLISH_MAX_DEFER_SECONDS','20')))
        self.retry={}          # username -> current backoff seconds
        self.shutdown=threading.Event()
        self.headers_for=headers_for or (lambda user:{})
        self.journal=Journal(path);self.api=GoogleAPI(self.journal)
        self.operations=threading.RLock()
        self.manager_thread=None;self.manager_stop=threading.Event()
        self.senders={}      # session_key -> {'thread','stop','sender'}
        self.destinations={} # username -> rtmps url (in-memory only, never persisted)
        self._ingest_routes={};self._ingest_preferred={}
        self._ingest_open_failures={} # username -> مرات متتالية لم يُفتح فيها الاتصال على المسار الحالي
        self._ingest_route_blocked={} # username -> فهارس مسارات لم تفتح أصلًا؛ لا تُعاد تجربتها حتى يثبت مسار
        self.scan=max(8,int(os.getenv('YOUTUBE_SCAN_SECONDS') or os.getenv('CHECK_INTERVAL','20')))
        self.end_grace=max(15,int(os.getenv('YOUTUBE_END_GRACE','40')))
        self._unstable={}
        self._live_confirm={}
        self._rendition_pin={}
        # A stalled high rendition may fall back to a lower same-codec FLV without closing
        # FFmpeg/RTMP. Keep the preferred pin so a later *natural* source refresh can restore it
        # after a long stable interval; never churn a healthy connection merely to gain pixels.
        self._quality_fallback={}
        self._sender_sticky={}
        self._sender_gop={}
        self._sender_pending={}
        # Reuse one YouTube broadcast when TikTok moves the streamer to a new session. The stream
        # key is persistent (isReusable) and the broadcast is created with enableAutoStop=false,
        # so the broadcast stays resumable and the watch URL does not change. YOUTUBE_REUSE_IDLE
        # is how long a broadcast with no source at all is held open before it is ended cleanly.
        self.reuse=str(os.getenv('YOUTUBE_REUSE_BROADCAST','1')).strip().lower() not in ('0','false','off','no')
        self.reuse_idle=max(120,int(os.getenv('YOUTUBE_REUSE_IDLE','600')))
        self.resume_check=max(30,int(os.getenv('YOUTUBE_RESUME_CHECK','60')))
        # إيقاع إعادة المحاولة عندما تكون تيك توك «مباشرة» بلا مرشّحات (لحظات انتقال جولات PK):
        # كان الحدث ينتظر دورة المشغّل كاملة (30ث) مع كاش رصد قديم، فبدا «معلّقًا على يوتيوب».
        self.source_retry=max(5,int(os.getenv('YOUTUBE_SOURCE_RETRY',str(min(15,self.scan)))))
        try:
            self.max_events=int(os.getenv('YOUTUBE_MAX_EVENTS') or 0)
        except (TypeError, ValueError):
            self.max_events=0
        if self.max_events<=0:
            self.max_events=int(max_concurrent_relays() or 0)
        self.last_logged=None;self.status_text='متوقف'
        # Written in _select_source / _skip_note; declared here so a fresh manager never has to
        # rely on getattr() defaults (and so the reason survives the first skip).
        self._probe_note='';self._skip_last={}
        # آخر رصد صالح لكل حساب. أثناء جولات PK ترجع تيك توك لحظاتٍ بلا أي stream block
        # (أو تُقصف جلستُنا بـ 403)، ومن دون هذه الذاكرة يسقط المرسل إلى «انتظار المصدر»
        # حتى لو كانت روابطه الموقّعة ما زالت صالحة لساعات. YOUTUBE_OBS_HOLD_SECONDS يضبط
        # السقف، و0 يطفئ الاحتفاظ.
        self.hold_seconds=max(0.0,float(os.getenv('YOUTUBE_OBS_HOLD_SECONDS','900')))
        self._held={};self._last_force_at={};self.hammer={};self.retry_at={};self._offline_logged=set();self._gate_note_at={};self.auth_pause={};self.starve={};self._hold_notes={};self.last_seen_status={};self._blocked403={};self._skip_probe_once={};self._skip_hold=set();self._loop_miss={}
        # تنظيف خامل تلقائي: بلا أي بث لفترة مستمرة تتراكم بقايا التكيّف (وضع ترميز
        # لاصق matchgop ومقاسه، تثبيت جودة، عدّادات تأجيل، رصد محفوظ) فتبدأ الجلسة
        # التالية من حالة متعبة بدل حالة نظيفة. بعد YOUTUBE_IDLE_RESET_SECONDS من
        # غياب البث الكامل تُصفَّر هذه البقايا مرة واحدة في كل فترة خمول، والرصد
        # لا يتوقف لحظة. 0 يعطّل الميزة.
        self._idle_since=None;self._idle_cleaned=False
        try:self.idle_reset_seconds=float(os.getenv('YOUTUBE_IDLE_RESET_SECONDS','600'))
        except (TypeError,ValueError):self.idle_reset_seconds=600.0
        if self.idle_reset_seconds<0:self.idle_reset_seconds=0.0
        # هل تقبل دالة الرصد المحقونة force=؟ (app.py يفعّلها؛ الاختبارات قد لا تفعل)
        try:self._observe_force='force' in inspect.signature(self.observe).parameters
        except (TypeError,ValueError):self._observe_force=False
    def _observe(self,user,force=False,bypass_throttle=False,allow_hold=True):
        """Rصد مع تجاوز الكاش عند الطلب، ومع آخر نتيجة صالحة كاحتياطي.

        «الجلسة مستمرة؛ انتظار المصدر المحدد للجودة» كان يظهر في كل مرة تُبدّل فيها تيك
        توك شكل الاستجابة (دخول جولة PK أو الخروج منها) أو ترفض جلستَنا مؤقتًا: المرسل
        كان يرى room_id/مصدرًا قديمًا أو فارغًا فيخرج أو ينتظر. الآن نطلب رصدًا طازجًا
        فورًا بدل انتظار انتهاء الكاش، وإذا كان الطازج فارغًا/فاشلًا نتمسك بآخر مصدر صالح
        طالما أنه ضمن YOUTUBE_OBS_HOLD_SECONDS — الروابط الموقّعة تعيش أطول من هذه الفجوة.
        """
        now=time.monotonic()
        if force and not self._observe_force:force=False
        # الفواصل الصغيرة تمنع عاصرة رصد: القفز مسموح مرة كل YOUTUBE_FORCE_GAP ث، إلا عند
        # علامة صريحة (موت خيط الإرسال) فلا داعي لتأخير إعادة الربط.
        gap=max(0.0,float(os.getenv('YOUTUBE_FORCE_GAP','5')))
        if force and not bypass_throttle and now-float(self._last_force_at.get(user) or 0)<gap:force=False
        err=None
        try:
            obs=self.observe(user,force=force) if force else self.observe(user)
        except Exception as e:
            err=e;obs=None
        if obs and obs.get('status')=='live' and obs.get('sources'):
            self._held[user]=(now,obs);return obs
        held=self._held.get(user)
        use_hold=allow_hold and user not in self._skip_hold
        if use_hold and held and self.hold_seconds and now-held[0]<=self.hold_seconds:
            if err is not None or not (obs or {}).get('sources'):
                self._log_throttled(user,'تيك توك لم يُرجع مصدرًا الآن (%s)؛ نتمسك بآخر مصدر صالح (%ds)'
                    %((type(err).__name__ if err else 'بلا مرشّحات'),int(now-held[0])))
                return held[1]
        if err is not None:raise err
        return obs or {'status':'unknown','room_id':'','sources':[],'nickname':'','live_title':''}
    def sender_exit_on_observe(self, user, status, pushing):
        """True only after confirmed idle+offline. A single empty observe must not kill the supervisor."""
        if pushing or status=='live':
            self._loop_miss.pop(user, None)
            return False
        n=int(self._loop_miss.get(user) or 0)+1
        self._loop_miss[user]=n
        need=max(2, int(os.getenv('YOUTUBE_SENDER_OFFLINE_CONFIRM','2')))
        return n>=need
    def needs_attention(self,key):
        """الخيط مات بلا دفعة أخيرة = علامة انتقال غرفة/انتهاء توقيعيات لا علامة انتهاء بث.
        تُستعمل للقفز فوق كاش الرصد في الدورة التالية بدل انتظاره."""
        entry=self.senders.get(key)
        if not entry:return False
        if entry['thread'].is_alive():return False
        try:return not entry['sender'].alive()
        except Exception:return True
    def marker(self):return 'QUSAI-AUTO-'+self.journal.read()['instance']
    def event_marker(self):
        """Public YouTube description line that still uniquely owns the event.

        The old QUSAI-AUTO-…-EVENT-… token is not shown. Stream ingest markers
        stay QUSAI-AUTO so existing reusable liveStreams keep matching.
        """
        return '🌸｜守護コード｜'+uuid.uuid4().hex+'｜🛡️'
    def send_mode_setting(self):
        """Ingestion mode chosen in the UI (persisted), else the image default.

        The mode is the actual lever against viewer-side freezing: a constant canvas never has
        to renegotiate when TikTok flips to a PK layout or changes size, while copy mode must
        re-announce and re-keyframe. It lives in the journal because a Space cannot rewrite its
        own environment variables, so a Dockerfile ENV would need a factory rebuild.
        """
        try:return str((self.journal.read()['settings'].get('send_mode') or '')).strip().lower()
        except Exception:return ''
    @staticmethod
    def forced_mode(user):
        """Optional per-account reliability mode; never forces every relay to burn CPU."""
        users={x.strip().lower().lstrip('@') for x in
               os.getenv('YOUTUBE_FORCE_TRANSCODE_USERS','').split(',') if x.strip()}
        if str(user or '').lower().lstrip('@') not in users:
            return ''
        mode=os.getenv('YOUTUBE_FORCE_TRANSCODE_MODE','matchgop').strip().lower()
        return mode if mode in ('matchgop','fixed720','fixed1080') else 'matchgop'
    def audio_mode_note(self):
        """What the audience actually receives, for the UI line."""
        try:d=self.journal.read()
        except Exception:return ''
        return str(d['settings'].get('send_mode') or '')
    @staticmethod
    def video_sources(sources):
        """Renditions the relay may use, best first.

        Two hard rules, both learned from the live source of this Space:
        1. H.264 remains the compatibility preference when the same useful resolution exists;
           HEVC is nevertheless relayable through Enhanced RTMP hvc1 without re-encoding.
        2. the list is not truncated to one item — a TikTok rendition URL is signed and expires
           before the broadcast ends, and the next rendition must be reachable in the same tick.
        """
        mode=os.getenv('YOUTUBE_VIDEO_MODE','h264').strip().lower()
        limit=int(os.getenv('YOUTUBE_SOURCE_LIMIT','6'))
        def _cod(c):
            return (str(c.get('codec') or '')+' '+str(c.get('label') or '')+' '+str(c.get('brief') or '')).lower()
        if mode=='h264':
            out=[c for c in sources if any(k in _cod(c) for k in ('h264','avc'))]
        elif mode=='original':
            supported=[c for c in sources if any(k in _cod(c) for k in ('h264','avc','h265','hevc'))] or list(sources)
            prefer=str(os.getenv('YOUTUBE_PREFER_H264','1')).strip().lower() in ('1','on','true','yes')
            if prefer and os.getenv('YOUTUBE_SEND_MODE','auto').strip().lower() in ('auto','copy'):
                h264=[c for c in supported if any(k in _cod(c) for k in ('h264','avc'))]
                def _short(c):
                    try:w=int(c.get('width') or 0);h=int(c.get('height') or 0)
                    except (TypeError,ValueError):w=h=0
                    return min(w,h) if w and h else 0
                # Prefer 720-class+ AVC for widest player compatibility. HEVC remains a valid
                # Enhanced-RTMP copy fallback when no useful AVC rendition exists.
                decent=[c for c in h264 if _short(c)>=720]
                if decent:
                    # Prefer useful AVC, but retain SD/LD and HEVC behind it. Dropping them
                    # removed the only working escape when a high rendition/CDN edge stalled.
                    supported=decent+[c for c in supported if c not in decent]
            out=supported
        else:
            raise RuntimeError('YOUTUBE_VIDEO_MODE يجب أن يكون original أو h264')
        # cpu-basic: one 1440 copy can run; 1440+1280 pegged quota. Demote 1440 only when
        # another publisher is already live — never on the first (or only) relay refresh.
        try:
            busy=hub.active_count()
        except Exception:
            busy=0
        def _too_heavy(c):
            try:w=int(c.get('width') or 0); h=int(c.get('height') or 0)
            except (TypeError,ValueError):w=h=0
            if w and h:
                # 720x1440 vertical is 720-class (~1 Mbps), not a 1440p master.
                return min(w,h)>=1440 or (w*h)>=(1600*900)
            text=str(c.get('label') or c.get('brief') or '')
            return any(x in text for x in ('2160','4k','4K'))
        if busy>=2 or hub.light_count()>=light_max():
            light=[c for c in out if not _too_heavy(c)]
            if light:
                out=light
        return out[:limit]
    @staticmethod
    def _adult_account(user):
        # قيد جمهور 18+ غير مدعوم في واجهة يوتيوب الرسمية (ageGating/ytRating قراءة فقط
        # ولا يُقبل في insert/update). الإعلان الوحيد المدعوم: selfDeclaredMadeForKids=false
        # — إعلان صريح أن البث ليس للأطفال، يحمي من الإعداد الافتراضي على مستوى القناة
        # الذي قد يصنّف البث «محتوى أطفال»؛ قيد 18+ الفعلي يُضبط من استوديو يوتيوب.
        allowed=str(os.getenv('YOUTUBE_ADULT_ACCOUNTS','ahmedbarbooka1,ahmadbarbooka23,ahmedbarbooka2')).strip()
        return str(user or '').strip().lower() in [x.strip().lower() for x in allowed.split(',') if x.strip()]
    @staticmethod
    def extract_hashtags(text):
        """Hashtags come from the TikTok live title itself, deduplicated, at most 12."""
        seen=[];out=[]
        for tag in re.findall(r'#[^\s#]+',text or ''):
            if tag not in seen:seen.append(tag);out.append(tag)
            if len(out)>=12:break
        return ' '.join(out)[:400]
    @staticmethod
    def description_with_links(text,user,hashtags):
        """Per-account footer: the broadcaster's own TikTok profile + hashtags of this live.
        No cross-account links, so concurrent events never mix attributions."""
        text=text.rstrip()
        link=f'https://www.tiktok.com/@{user}'
        if link not in text:
            text+=f'\n\n🎵 حساب المذيع على تيك توك\n@{user}\n{link}'
        if hashtags and hashtags not in text:text+='\n\n'+hashtags
        return re.sub(r'\n{3,}','\n\n',text)

    # ---------- journal helpers ----------
    def event_update(self,key,**kw):
        def change(d):
            ev=d['events'].get(key)
            if ev is not None:ev.update(kw)
        self.journal.change(change)
    def event_note(self,key,text):self.event_update(key,note=text)
    def streams_change(self,user,**kw):
        def change(d):d['streams'].setdefault(user,{}).update(kw)
        self.journal.change(change)
    def set_status(self,text):self.status_text=text
    @staticmethod
    def safe_error(e):
        # A TikTok session/limit fault reaches us as the RuntimeError app.py raises (never an
        # APIError/manager fault), and drive_event writes its text straight into the event note.
        # It is not a manager fault: the next cycle retries the same event and the watch URL does
        # not change — but raw it read as "تيك توك رفض الجلسة" on an otherwise healthy push.
        if isinstance(e,(APIError,RuntimeError,ValueError)):
            text=str(e)
            if isinstance(e,RuntimeError) and any(m in text for m in ('رفض الجلسة','حدّ الطلبات','تعذر الوصول إلى تيك توك','لا يعرف هذا الحساب')):
                return 'تعذّر التأكد من تيك توك؛ سيُعاد في الدورة التالية — '+text
            return text
        # Keep the message generic (no raw network/traceback text can leak) but name the
        # exception class *and the exact code location*. A bare "(TypeError)" is what left
        # @viggoo313's event at output_seconds=0 with no way to tell which line was dying —
        # the frame is repo-internal text, so it leaks nothing about tokens or stream URLs.
        where=''
        tb=getattr(e,'__traceback__',None)
        if tb is not None:
            while tb.tb_next is not None:tb=tb.tb_next
            where=' عند %s:%d'%(os.path.basename(tb.tb_frame.f_code.co_filename),tb.tb_lineno)
        return 'خطأ داخلي في إدارة يوتيوب؛ التوقف عن الإنشاء لحماية الأحداث ('+type(e).__name__+where+')'
    FAULT_MARKS=('حماية الأحداث','خطأ داخلي','networkOrInvalidResponse','تعذّر التأكد من تيك توك')
    @classmethod
    def is_fault_note(cls,note):
        """Single source of truth for «this note is a transient fault marker, wipe it once
        the path that failed has worked again». It used to be an inline tuple of two marks
        repeated at seven call sites, which is how the recovery checks drifted apart."""
        note=note or ''
        return any(m in note for m in cls.FAULT_MARKS)
    def _event_error(self,key,e):
        text=self.safe_error(e)
        ev=self.journal.read()['events'].get(key) or {}
        if text!=ev.get('note'):self.log(ev.get('username') or key,text)
        self.event_note(key,text)
    def _clear_stale_error_note(self,key):
        """FIX C: clear the sticky 'حماية الأحداث' / 'خطأ داخلي' note after recovery.
        Previously _event_error wrote the note and nothing ever cleared it, so a transient
        SSLError left the UI stuck for 40 min even though the stream was healthy."""
        ev=self.journal.read()['events'].get(key)
        if not ev:return
        if self.is_fault_note(ev.get('note')):
            self.event_update(key, note='')

    def _youtube_rejected(self,user,room_id,reason):
        """N16/N16b: رفض يوتيوب 403 (صلاحية/سقف) عند إنشاء الحدث أو تحديثه.
        ليست خطأً عابرًا: حدث planned بلا مفتاح يعني مقعدًا محروقًا من السقف وحالة
        مربكة على اللوحة، وإعادة المحاولة كل دورة مسح تكرر الرفض بلا نهاية. نكتب
        ملاحظة صادقة، نُنهي كل أحداث المستخدم غير المغلقة، ونقفل مفتاح الجلسة داخل
        نافذة زمنية — يُعاد الاكتشاف تلقائيًا بعد معالجة الصلاحية أو انقضاء النافذة."""
        _keys=[k for k,ev in self.journal.read()['events'].items() if ev.get('username')==user and not ev.get('closing')]
        for _k in _keys:
            self.event_note(_k,'يوتيوب رفض إنشاء/تحديث الحدث (%s): تحقّق من صلاحية البث المباشر وسقف الأحداث في حسابك' % reason)
            try:self.finish_event(_k)
            except Exception:self.archive_event(_k,'local_cancelled_'+str(reason))
        _rid=str(room_id or '')
        if _rid:self._blocked403[user+':'+_rid]=time.monotonic()
        self.log(user,'[MONITOR] يوتيوب رفض إنشاء الحدث (403/%s)؛ أُغلق حدثه ويُمنع تكرار المفتاح %d ث — يُعاد الاكتشاف بعد معالجة الصلاحية'%(reason,int(float(os.getenv('YOUTUBE_403_BLOCK_SECONDS','600')))))

    # ---------- channel / settings ----------
    def check_channel(self,allow_switch=False,expected=None,report_only=False):
        result=self.api.call('channels',params={'part':'id,snippet','mine':'true'})
        channels=result.get('items',[])
        if len(channels)!=1:raise RuntimeError('لم نجد قناة واحدة مفوضة؛ أعد OAuth واختر قناة يوتيوب الصحيحة')
        channel={'id':channels[0]['id'],'title':channels[0]['snippet']['title']}
        # Validate the explicit confirmation BEFORE changing any journal state, including
        # first-time setup. A token rotated between check and confirm must fail closed.
        if expected is not None and expected!=channel['id']:
            raise ValueError('القناة المفوضة لا تطابق آخر فحص؛ افحص OAuth والقناة مجددًا وأكّد القناة الصحيحة')
        old=self.journal.read()['channel']
        if old and old['id']!=channel['id']:
            # التبديل المتعمد فقط: تمرير معرف القناة الجديدة نفسه في /api/youtube/start
            # هو تأكيد المشغّل الصريح (فحص الربط ثم تأكيد القناة). بلا هذا التأكيد يبقى
            # التوقف الآمن — فتغيّر القناة غير المتوقع قد يعني اختطاف التوكن، والقناة
            # الجديدة لا ترث أحداث القناة السابقة ولا مصادرها إطلاقًا.
            if allow_switch and expected==channel['id']:
                self._migrate_channel(old,channel)
            elif report_only:
                # «فحص الربط» يبلّغ عن القناة الجديدة دون اعتمادها: المشغّل يحتاج المعرف
                # ليؤكده في التفعيل، وكتابته بالسجل هنا كانت تُبطل التوقف الآمن نفسه.
                return dict(channel,previous=old)
            else:
                raise RuntimeError('القناة المفوضة تغيرت؛ توقف آمن لحماية أحداث القناة السابقة')
        self.journal.change(lambda d:d.update(channel=channel))
        return channel
    def _migrate_channel(self,old,new):
        # Stop before removing events: stop_sender needs their username to release the old
        # RelayHub slot. Never carry an old channel's cached RTMPS destination into the new one.
        for key in list(self.senders):
            if not self.stop_sender(key):
                raise RuntimeError('تعذر إيقاف مرسل القناة السابقة؛ لم تُعتمد القناة الجديدة')
        d=self.journal.read();_n=len(d['events'])
        def change(dd):
            # Legacy history belonged to the channel recorded at the time of this switch.
            # Retain it, but it must not block/resume the same TikTok room on a new channel.
            for entry in dd['history']:
                entry.setdefault('channel_id',old['id'])
            for ev in dd['events'].values():
                dd['history'].append({'session_key':ev.get('session_key',''),'broadcast_id':ev.get('broadcast_id'),
                    'channel_id':old['id'],
                    'title':ev.get('title',''),'username':ev.get('username',''),'nickname':ev.get('nickname',''),
                    'note':'تبديل القناة المفوضة؛ الحدث كان يخص القناة السابقة ('+str(old.get('title') or old['id'])+')',
                    'outcome':'local_cancelled_channel_switch','ended_at':time.time()})
            dd.update(channel=dict(new),enabled=False,events={},streams={})
        # One atomic journal replacement; no YouTube event update/delete/transition call.
        self.journal.change(change)
        self.destinations.clear();self._ingest_routes.clear();self._ingest_preferred.clear();self._ingest_open_failures.clear();self._ingest_route_blocked.clear();self._publish_wait.clear();self._blocked403.clear();self.retry.clear()
        self.clear_pacing(None,'تبديل القناة المفوضة')
        self.last_logged=None
        self.set_status('القناة الجديدة معتمدة؛ الأتمتة معطلة حتى تفعيلها')
        self.log('youtube','تم اعتماد قناة جديدة («%s» بدل «%s») بتأكيدك الصريح: أُرشفت %d حدثًا للقناة السابقة محليًا بلا أي تعديل بعيد، وأُسقطت مصادرها القديمة'%(new.get('title',''),old.get('title',''),_n))
    def check(self):
        # الفحص بلاغٌ لا اعتماد: يعيد القناة الجديدة (+ السابقة) ويبقي التوقف الآمن قائمًا
        with self.operations:return self.check_channel(report_only=True)
    def confirm_channel(self,expected_channel):
        """Explicitly adopt the checked channel without starting a broadcast.

        Switching pauses automation; same-channel confirmation preserves its current state.
        """
        if not expected_channel:raise ValueError('افحص OAuth والقناة أولًا')
        with self.operations:
            return self.check_channel(allow_switch=True,expected=expected_channel)
    def settings(self,values):
        with self.operations:
            d=self.journal.read()
            clean={k:str(values.get(k,'')).strip() for k in ('name','privacy','title','description','send_mode')}
            if clean['send_mode'] and clean['send_mode'] not in ('auto','copy','fixed1080','fixed720','matchgop'):
                raise ValueError('وضع الإرسال يجب أن يكون auto أو copy أو fixed1080 أو fixed720 أو matchgop')
            if clean['privacy'] not in ('public','unlisted','private'):raise ValueError('خصوصية غير صالحة')
            if 'send_mode' in values:
                # The ingestion mode is safe to change mid-broadcast: it only decides what the
                # next FFmpeg restart receives, and the sender re-reads it from the journal.
                # Rejected while templates change, because a broken template would publish a
                # malformed event nobody can fix without OAuth.
                def change(dd):
                    dd['settings']['send_mode']=clean['send_mode']
                self.journal.change(change)
                for entry in self.senders.values():
                    try:entry['sender'].mode_override=clean['send_mode'] or None
                    except Exception:pass
                self.log('system','وضع الإرسال الآن: '+(clean['send_mode'] or 'auto')+
                         ' — يُطبَّق على إعادة الاتصال التالية (خلوًا من إعادة تشغيل الحاوية)')
                if not any(k in values and values.get(k) for k in ('title','description','privacy','name')):
                    return
            if d['enabled'] or d['events']:
                raise ValueError('عطّل الأتمتة وانتظر إغلاق الأحداث قبل تعديل قوالب الأحداث')
            if len(clean['name'])>80:raise ValueError('الاسم الاحتياطي حتى 80 حرفًا (الاسم الفعلي يُجلب من حساب تيك توك)')
            test={'name':'فلان','title':'بث تجريبي','hashtags':'#تجربة','date':'2026-09-23','time':'14:35','username':'example','room_id':'123',
                  'nickname':'فلان','live_title':'بث تجريبي','broadcaster':'فلان'}
            try:title=clean['title'].format(**test);desc=clean['description'].format(**test)
            except (KeyError,ValueError,IndexError,AttributeError):raise ValueError('متغير قالب غير مدعوم')
            if not title or len(title)>100 or any(c in title+desc for c in '<>') or len(desc)>4500:
                raise ValueError('العنوان الناتج حتى 100 حرف والوصف حتى 4500، وبدون < أو >')
            # Prevent arbitrary attribute/index lookups in format templates.
            import string
            for template in (clean['title'],clean['description']):
                for _,field,spec,conv in string.Formatter().parse(template):
                    if field is not None and (field not in test or spec or conv):raise ValueError('استخدم متغيرات القالب البسيطة فقط')
            self.journal.change(lambda x:x.update(settings=clean))
    def snapshot(self):
        d=self.journal.read()
        events=[]
        for key,ev in d['events'].items():
            entry=self.senders.get(key)
            s=entry['sender'].snapshot() if entry and entry['thread'].is_alive() else {}
            events.append({'username':ev.get('username',''),'nickname':ev.get('nickname',''),'room_id':ev.get('room_id',''),
                # `.get` عمدًا: القيد ملف JSON على قرص مشارك — سطر ناقص من كتابة متقطعة كان
                # سيرمي KeyError داخل snapshot() فيسقط /api/youtube بـ500 ويُعمى Panel كله.
                'title':ev.get('title',''),'phase':ev.get('phase'),'youtube_status':ev.get('youtube_status'),
                'closing':bool(ev.get('closing')),'broadcast_id':ev.get('broadcast_id',''),'note':ev.get('note',''),
                'adult_only':bool(ev.get('adult_only')),
                'status':s.get('status',''),'source':s.get('source',''),'output_seconds':s.get('output_seconds',0),
                'send_mode':s.get('send_mode') or ev.get('sender_mode',''),
                'pending_send_mode':s.get('pending_send_mode') or ev.get('sender_pending_mode',''),
                # عمر آخر بايت من المصدر + حدّ الحارس: اللوحة تُظهر «المصدر صامت 12 ث» بدل أن
                # يظن المشاهد أن البث ميت بينما الجلسة تعمل (ما حدث في تجمّد @viggoo313).
                # صمت المصدر لحظة آخر قفل: يشرح في اللوحة سبب 187 (جوع تغذية لا رفض مستقبِل).
                'source_age_seconds':s.get('source_age'),'source_gap':s.get('source_gap'),
                'rtmp_phase':s.get('rtmp_phase',''),
                # آخر سطور stderr من FFmpeg بعد إخفاء الرابط والمفتاح: «لماذا أُغلقت الجلسة» لا يُترك تخمينًا
                'ffmpeg_errors':list(s.get('ffmpeg_errors') or []),
                'ffmpeg_diagnostics':list(s.get('ffmpeg_diagnostics') or []),
                'source_stall_limit':entry['sender'].stall_limit if entry else 0,
                'retry_in':round(max(0.0, (self.retry_at.get(key) or 0)-time.monotonic()), 1),
                # YouTube's own verdict on the inbound stream, so the UI can show why
                # viewers buffer instead of us guessing at the cause.
                'youtube_health':ev.get('youtube_health',''),'youtube_issues':ev.get('youtube_issues','')})
        # Effective ingestion mode, including the automatic anti-flap fallback, so the
        # UI can show whether the constant-canvas protection has kicked in.
        try:
            probe_sender=Sender(self.ffmpeg,self.log,self.headers_for)
            probe_sender.mode_override=self.send_mode_setting()
            send_mode=probe_sender.send_mode()
        except Exception:
            send_mode=self.send_mode_setting() or os.getenv('YOUTUBE_SEND_MODE','auto')
        return {'status':self.status_text,'automatic':d['enabled'],
                'app_version':APP_VERSION,
                'rtmp_configured':rtmp_configured(),
                'oauth_configured':self.api.configured(),
                'metadata_automation':bool(d['enabled'] and self.api.configured()),
                'events':events,
                # the persisted UI choice (may be '' = use the image default) — the UI shows this
                # rather than guessing, because the effective mode also depends on the source codec
                'send_mode_setting':d['settings'].get('send_mode',''),
                'video_mode':os.getenv('YOUTUBE_VIDEO_MODE','original'),'configured':self.api.configured(),
                'send_mode':send_mode,
                'watched_accounts':list(self.accounts()),'channel':d['channel'],'settings':d['settings'],
                'budget':d['budget'],'history_count':0,'max_events':self.max_events,
                'history':[]}

    # ---------- enable / disable / lifecycle ----------
    def enable(self,expected_channel):
        if os.getenv('YOUTUBE_VIDEO_MODE','original').strip().lower() not in ('original','h264'):raise ValueError('YOUTUBE_VIDEO_MODE يجب أن يكون original أو h264')
        with self.operations:
            if not self.api.configured():raise ValueError('أسرار OAuth الثلاثة غير مكتملة')
            channel=self.check_channel(allow_switch=True,expected=expected_channel)
            if not expected_channel or expected_channel!=channel['id']:raise ValueError('افحص الربط وأكّد القناة الصحيحة قبل التفعيل')
            if any(e.get('closing') for e in self.journal.read()['events'].values()):
                raise ValueError('توجد أحداث قيد الإنهاء؛ انتظر اكتمال تنظيفها')
            self.clear_pacing(None, 'تفعيل الأتمتة')      # قرار بشري صريح يُلغي العقاب الآلي
            self.journal.change(lambda d:d.update(enabled=True));self.launch()
    def disable(self):
        self.clear_pacing(None, 'تعطيل الأتمتة')
        with self.operations:
            def change(d):
                d['enabled']=False
                for ev in d['events'].values():ev['closing']=True
            self.journal.change(change)
            for key in list(self.senders):self.stop_sender(key)
            self.launch()
            self.set_status('تعطيل الأتمتة وإنهاء الأحداث الجارية')
    def launch(self):
        if self.manager_thread and self.manager_thread.is_alive():return
        self.manager_stop=threading.Event()
        self.manager_thread=threading.Thread(target=self.run_manager,daemon=True);self.manager_thread.start()
    def restore(self):
        d=self.journal.read()
        if d['enabled'] or d['events']:
            self.launch()
    def stop(self):
        # Process shutdown is not a user-requested end. Preserve remote events for restart recovery.
        self.shutdown.set();self.manager_stop.set()
        for key in list(self.senders):self.stop_sender(key)

    # ---------- remote helpers ----------
    def remote(self,resource,rid):
        items=self.api.call(resource,params={'part':'id,snippet,status,contentDetails'+(',cdn' if resource=='liveStreams' else ''),'id':rid}).get('items',[])
        return items[0] if items else None
    def reconcile(self,resource,marker):
        params={'part':'id,snippet,status,contentDetails','mine':'true','maxResults':50}
        if resource=='liveBroadcasts':
            params.pop('mine');params.update(broadcastStatus='all',broadcastType='all')
        items=self.api.items(resource,params)
        matches=[i for i in items if marker in i.get('snippet',{}).get('description','').splitlines()]
        if len(matches)>1:raise RuntimeError('أحداث متكررة بنفس علامة التطبيق؛ توقف للمراجعة دون حذف تلقائي')
        return matches[0] if matches else None

    # ---------- per-account ingestion streams ----------
    def stream_markers(self,user,legacy):
        markers=[self.marker()+'-STREAM-'+user]
        if legacy:markers.append(self.marker()+'-STREAM') # stream migrated from V6/V7
        return markers
    @staticmethod
    def secure_ingest_url(address,key):
        p=urlparse(str(address or ''))
        if (p.scheme!='rtmps' or not p.hostname or not p.hostname.endswith('.youtube.com')
                or p.username or p.password or not key):
            raise RuntimeError('لم يُرجع يوتيوب عنوان إرسال آمنًا صالحًا')
        # Official backup addresses carry ?backup=1. The key belongs in the PATH,
        # not after the query string, and neither endpoint nor key is persisted.
        return urlunparse((p.scheme,p.netloc,p.path.rstrip('/')+'/'+quote(str(key),safe=''),'',p.query,''))

    def ingest_destinations(self,user):
        """وجهات النشر المتزامن [المفضّلة الآن، ثم الباقي] من مسارات YouTube API
        المحفوظة لهذا (قناة، مصدر) حصرًا — نفس حارس الملكية في switch_ingest_route
        حتى لا تُنشر وجهة قناة/مصدر سابق على حدث جديد. النشر على الاستقبالين معًا
        (لا التنقّل بينهما بعد الموت) هو وفرة يوتيوب الرسمية: الاحتياطي يصل قبل
        الحاجة إليه، فموت الأساسي لا يمرّ بالمشاهدين. وجهة البيئة (env) تبقى
        مفردة: لا زوج احتياطيًا موثّقًا لها. YOUTUBE_DUAL_INGEST=off يرجع للمفرد."""
        single=self.destinations.get(user)
        if str(os.getenv('YOUTUBE_DUAL_INGEST','1')).strip().lower() in ('0','off','false','no'):
            return [single] if single else []
        routes=self._ingest_routes.get(user) or {}
        urls=list(routes.get('urls') or [])
        d=self.journal.read()
        if (len(urls)>=2 and routes.get('channel_id')==(d.get('channel') or {}).get('id')
                and routes.get('stream_id')==(d.get('streams',{}).get(user) or {}).get('id')):
            pref=int(self._ingest_preferred.get(user,0) or 0)
            if 0<=pref<len(urls):
                return [urls[pref]]+[u for i,u in enumerate(urls) if i!=pref]
            return urls
        return [single] if single else []

    def switch_ingest_route(self,user):
        routes=self._ingest_routes.get(user) or {}
        d=self.journal.read()
        if (routes.get('channel_id')!=(d.get('channel') or {}).get('id') or
                routes.get('stream_id')!=(d.get('streams',{}).get(user) or {}).get('id')):
            return False  # Do not reuse a route across a channel/stream ownership change.
        choices=routes.get('urls') or []
        if len(choices)<2:return False
        current=self.destinations.get(user)
        blocked=self._ingest_route_blocked.get(user) or set()
        alt=next((u for i,u in enumerate(choices) if u!=current and i not in blocked),None)
        if not alt:return False
        self._ingest_preferred[user]=choices.index(alt)
        self.destinations[user]=alt
        self._ingest_open_failures.pop(user,None) # مسار جديد: عدّاد فتح جديد
        self.log(user,'[RECOVERY] تجربة مستقبل RTMPS البديل من يوتيوب بنفس المصدر والحدث؛ بلا إنشاء مفتاح جديد')
        return True

    @staticmethod
    def _never_opened(sender):
        """الاتصال لم يُفتح أصلًا: لا ثانية خرج واحدة ولم نبلغ حتى أمر النشر.
        هذا فشل وصول إلى العنوان (TLS/شبكة) لا رفض نشر — علاجه الرجوع عن العنوان
        لا إعادة قراءة المفتاح ولا تغيير الترميز."""
        try:snap=sender.snapshot() or {}
        except Exception:snap={}
        if 'output_seconds' not in snap:return False  # لا حكم بلا دليل إيجابي
        if float(snap.get('output_seconds') or 0)>0:return False
        return str(snap.get('rtmp_phase') or '') in ('','opening','handshake')

    def rotate_ingest_route(self,user):
        """المسار الحالي لم يفتح الاتصال أصلًا مرتين متتاليتين (لا إطار واحد): يُحظر
        ويُنتقل إلى المسار الآخر بنفس المفتاح والحدث — بالاتجاهين. بلا هذا كان
        ensure_stream يُعيد تثبيت العنوان غير القابل للوصول في كل تجديد فتموت كل
        محاولة قبل أول إطار (حادثة 2026-10-14: بث حيّ لم يبدأ على يوتيوب أبدًا).
        إن كان المساران محظورين فالانقطاع خارجي: يُعاد ضبط الحظر ويُكمل التناوب
        البطيء المُهدَّأ بدل التوقف."""
        routes=self._ingest_routes.get(user) or {}
        d=self.journal.read()
        if (routes.get('channel_id')!=(d.get('channel') or {}).get('id') or
                routes.get('stream_id')!=(d.get('streams',{}).get(user) or {}).get('id')):
            return False  # نفس حارس ملكية switch_ingest_route
        choices=routes.get('urls') or []
        if len(choices)<2:return False
        pref=int(self._ingest_preferred.get(user,0) or 0)
        if pref<0 or pref>=len(choices):return False
        blocked=self._ingest_route_blocked.setdefault(user,set())
        blocked.add(pref)
        others=[i for i in range(len(choices)) if i!=pref and i not in blocked]
        if not others:
            blocked.clear();blocked.add(pref)
            others=[i for i in range(len(choices)) if i!=pref]
            if not others:return False
        target=others[0]
        self._ingest_preferred[user]=target
        self.destinations[user]=choices[target]
        self._ingest_open_failures.pop(user,None)
        self.log(user,'[RECOVERY] مسار الاستقبال الحالي لم يفتح الاتصال أصلًا مرتين (لا إطار واحد مُرسل)؛ '
                      'حُظر هذا المسار حتى يثبت آخر، وانتقلنا إلى المسار الآخر بنفس المفتاح والحدث')
        return True

    def fallback_ingest_route(self,user):
        return self.rotate_ingest_route(user)

    def _pace_publish(self,user,n):
        """تهدئة نشر بعد موت خرج: يوتيوب لا يحرّر مقعد استقبال البث لحظة اختفاء
        المُرمِّز؛ اتصال جديد أسرع من التحرير يُرفض (EOF/187 عند ~11 ث) فيولّد حلقة
        رفض لا نهائية — موثّق بتجارب مشغّلين وبقياسنا (إعادة اتصال بعد 2-3 ث = موت
        مؤكد). الانتظار 10 ث +5 لكل موتة حتى سقف 20 ث: تهدئة كافية لتحرير المقعد،
        وأقصر بكثير من تصاعد 20/40/80/120 القديم — عودة سريعة بلا عاصفة."""
        desired=min(self.publish_max_defer,self.publish_settle+5.0*max(0,int(n)-1))
        self._publish_wait[user]=desired
        self.retry[user]=desired
        ready=time.monotonic()+desired
        for k,ev in self.journal.read()['events'].items():
            if ev.get('username')==user:self.retry_at[k]=ready
        return desired

    def ensure_stream(self,user):
        d=self.journal.read();st=d['streams'].get(user) or {}
        markers=self.stream_markers(user,bool(st.get('legacy')))
        if not st.get('id'):
            if st.get('pending'):
                found=None
                for m in markers:
                    found=self.reconcile('liveStreams',m)
                    if found:break
                if not found:raise RuntimeError('إنشاء مصدر سابق غير محسوم؛ ننتظر المصالحة بدل إنشاء مفتاح مكرر')
                self.streams_change(user,id=found['id'],pending=False)
            else:
                self.streams_change(user,pending=True)
                try:
                    r=self.api.call('liveStreams','POST',{'part':'snippet,cdn,contentDetails'},
                        {'snippet':{'title':user+' — مصدر بث التطبيق القابل لإعادة الاستخدام','description':markers[0]},
                         'cdn':{'ingestionType':'rtmp','resolution':'variable','frameRate':'variable'},'contentDetails':{'isReusable':True}})
                except APIError as e:
                    if e.status and 400<=e.status<500:self.streams_change(user,pending=False)
                    raise
                if not r.get('id'):raise RuntimeError('استجابة إنشاء المصدر غير محسومة؛ لن نكرر الإنشاء')
                self.streams_change(user,id=r['id'],pending=False)
        sid=self.journal.read()['streams'][user]['id']
        dnow=self.journal.read()
        dup=[u for u,s in (dnow.get('streams') or {}).items() if u!=user and (s or {}).get('id')==sid]
        if dup:
            self.log(user,'[RELAY] @%s stream id collided with %s; allocating a dedicated ingest'%(user,','.join(dup[:3])))
            self.streams_change(user,id='',pending=False,legacy=False)
            return self.ensure_stream(user)
        stream=self.remote('liveStreams',sid)
        if not stream or not any(m in stream.get('snippet',{}).get('description','').splitlines() for m in markers):
            raise RuntimeError('مصدر التطبيق مفقود أو هويته تغيرت؛ لا ننشئ مفاتيح بديلة تلقائيًا')
        ingest=stream.get('cdn',{}).get('ingestionInfo',{});key=ingest.get('streamName')
        secure=ingest.get('rtmpsIngestionAddress')
        if not secure:
            # YouTube's secure endpoint; streamName remains in memory only.
            secure='rtmps://a.rtmps.youtube.com:443/live2'
        primary=self.secure_ingest_url(secure,key)
        backup_address=ingest.get('rtmpsBackupIngestionAddress')
        if not backup_address:
            backup_address='rtmps://b.rtmps.youtube.com:443/live2?backup=1'
        backup=self.secure_ingest_url(backup_address,key)
        choices=list(dict.fromkeys((primary,backup)))
        self._ingest_routes[user]={'urls':choices,'stream_id':sid,
            'channel_id':(dnow.get('channel') or {}).get('id')}
        index=min(int(self._ingest_preferred.get(user,0)),len(choices)-1)
        self.destinations[user]=choices[index]
        return stream

    # ---------- events ----------
    @staticmethod
    def _history_on_channel(entry,channel):
        # Untagged legacy entries belong to the current channel until the first switch.
        return not entry.get('channel_id') or entry['channel_id']==(channel or {}).get('id')
    def _history_entry(self,key,d=None):
        if d is None:d=self.journal.read()
        return next((h for h in d['history'] if h.get('session_key')==key
                     and self._history_on_channel(h,d.get('channel'))),None)
    def _forget_history(self,key):
        self.journal.change(lambda d:d.update(history=[h for h in d['history']
            if h.get('session_key')!=key or not self._history_on_channel(h,d.get('channel'))]))
    def open_event(self,user,observation):
        d=self.journal.read();key=user+':'+observation['room_id']
        # قفل رفض 403 يُفحص أولًا: بعد الإغلاق يبقى المفتاح في history والفحص اللاحق كان
        # يسمح بلوغ الحدث مرة أخرى كل دورة رفض متكررة (الرفض حصل لأن المفتاح في history).
        block=self._blocked403.get(key)
        if block and time.monotonic()-block<float(os.getenv('YOUTUBE_403_BLOCK_SECONDS','600')):
            self._skip_note(user,'يوتيوب رفض إنشاء حدث لهذه الجلسة (403) مؤخرًا؛ ننتظر %d ث قبل المحاولة من جديد'%int(float(os.getenv('YOUTUBE_403_BLOCK_SECONDS','600'))-(time.monotonic()-block)))
            return False
        if key in d['events'] or self._history_entry(key,d) is not None:return False
        dt=datetime.now(ZoneInfo('Asia/Baghdad'));settings=d['settings']
        nickname=str(observation.get('nickname') or '').strip()
        live_title=str(observation.get('live_title') or '').strip()
        name=nickname or user
        title_value=live_title or name
        hashtags=self.extract_hashtags(live_title)
        values={'name':name,'title':title_value,'hashtags':hashtags,'date':dt.strftime('%Y-%m-%d'),
                'time':dt.strftime('%H:%M'),'username':user,'room_id':observation['room_id'],
                'nickname':name,'live_title':live_title,'broadcaster':name}
        title_tpl=(os.getenv('YOUTUBE_TITLE_TEMPLATE','').strip() or settings.get('title') or '{broadcaster} | {date} {time}')
        try:title=title_tpl.format(**values)[:100]
        except (KeyError,ValueError,IndexError,AttributeError):
            title=('%s | %s %s'%(name,values['date'],values['time']))[:100]
        marker=self.event_marker()
        desc=self.description_with_links(settings['description'].format(**values)[:4400],user,hashtags)+'\n\n'+marker
        ev={'username':user,'room_id':observation['room_id'],'session_key':key,'marker':marker,
            'nickname':name,'live_title':live_title,'title':title,'description':desc,
            'privacy':settings['privacy'],'created_at':time.time(),'note':'','adult_only':self._adult_account(user),
            'broadcast_id':None,'create_pending':False,'phase':'planned','bound':False,'was_live':False,
            'closing':False,'last_poll':0,'offline_since':None,'offline_count':0,
            'start_window_since':0,'start_restarts':0}
        def change(d):d['events'][key]=ev
        self.journal.change(change);return True
    def ensure_broadcast(self,key):
        ev=self.journal.read()['events'][key]
        if not ev['broadcast_id']:
            if ev['create_pending']:
                found=self.reconcile('liveBroadcasts',ev['marker'])
                if not found:raise RuntimeError('إنشاء حدث سابق غير محسوم؛ لا نكرر POST لمنع التراكم. يلزم مراجعة إذا استمر')
                self.event_update(key,broadcast_id=found['id'],create_pending=False,phase='created')
            else:
                self.event_update(key,create_pending=True,phase='creating')
                body={'snippet':{'title':ev['title'],'description':ev['description'],
                    'scheduledStartTime':(datetime.now(timezone.utc)+timedelta(seconds=30)).isoformat()},
                    'status':dict({'privacyStatus':ev['privacy']},**({'selfDeclaredMadeForKids':False} if self._adult_account(ev['username']) else {})),
                    'contentDetails':{'enableAutoStart':False,'enableAutoStop':False,'enableDvr':True,
                                      'recordFromStart':True,'monitorStream':{'enableMonitorStream':False}}}
                try:r=self.api.call('liveBroadcasts','POST',{'part':'snippet,status,contentDetails'},body)
                except APIError as e:
                    if e.status and 400<=e.status<500:self.event_update(key,create_pending=False,phase='planned')
                    raise
                if not r.get('id'):raise RuntimeError('استجابة إنشاء الحدث غير محسومة')
                self.event_update(key,broadcast_id=r['id'],create_pending=False,phase='created')
        ev=self.journal.read()['events'][key];remote=self.remote('liveBroadcasts',ev['broadcast_id'])
        if not remote:return None
        if not ev.get('resume_trusted') and ev['marker'] not in remote.get('snippet',{}).get('description','').splitlines():
            raise RuntimeError('علامة ملكية حدث التطبيق تغيرت؛ توقف آمن دون تعديل الحدث')
        if remote.get('status',{}).get('privacyStatus')!=ev['privacy']:
            raise RuntimeError('خصوصية الحدث في يوتيوب لا تطابق المطلوبة؛ راجع قيود مشروع API قبل النشر')
        if remote.get('status',{}).get('lifeCycleStatus') not in ('complete','revoked') and not ev['bound']:
            stream_id=(self.journal.read()['streams'].get(ev['username']) or {}).get('id')
            if remote.get('contentDetails',{}).get('boundStreamId')!=stream_id:
                self.api.call('liveBroadcasts/bind','POST',{'part':'id,contentDetails','id':ev['broadcast_id'],'streamId':stream_id})
            self.event_update(key,bound=True,phase='bound')
        return remote
    def archive_event(self,key,outcome):
        owned=self.journal.read()['events'].get(key) or {}
        user=owned.get('username')
        def change(d):
            ev=d['events'].pop(key,None)
            if ev is None:return
            d['history'].append({'session_key':ev['session_key'],'broadcast_id':ev['broadcast_id'],
                'title':ev['title'],'username':ev['username'],'nickname':ev.get('nickname',''),
                'channel_id':(d.get('channel') or {}).get('id'),'note':ev.get('note','')})
            d['history'][-1].update(outcome=outcome,ended_at=time.time())
            del d['history'][:-40]
        self.journal.change(change)
        self.stop_sender(key)
        if user:
            self._sender_sticky.pop(user,None)
            self._sender_gop.pop(user,None)
            self._sender_pending.pop(user,None)
            hub.release_light(user)
    def finish_event(self,key):
        ev=self.journal.read()['events'].get(key)
        if not ev:return True
        self.event_update(key,closing=True,phase='closing')
        if not self.stop_sender(key):return False
        ev=self.journal.read()['events'].get(key)
        if not ev:return True
        if not ev['broadcast_id']:
            if ev['create_pending']:
                found=self.reconcile('liveBroadcasts',ev['marker'])
                if not found:raise RuntimeError('حدث غير محسوم عند الإنهاء؛ لا ننشئ أو نحذف بالتخمين')
                self.event_update(key,broadcast_id=found['id'],create_pending=False)
            else:self.archive_event(key,'cancelled_before_create');return True
        ev=self.journal.read()['events'][key]
        remote=self.remote('liveBroadcasts',ev['broadcast_id'])
        if not remote:self.archive_event(key,'missing');return True
        status=remote.get('status',{}).get('lifeCycleStatus')
        if ev['marker'] not in remote.get('snippet',{}).get('description','').splitlines():
            # العلامة اختفت من الوصف بعد أن بثّنا إليه بنجاح (أرجح تعديل يدوي في الاستوديو).
            # الرفع هنا كان يجعل الحدث عالقًا في closing للأبد ويحرق مقعدًا من السقف — لذا:
            # بث حقيقي (was_live) ⇒ نُرسل الإنهاء ونتقاعل؛ غير مبدوء ⇒ أرشفة محلية دون مساس
            # بالبث البعيد (الحارس ضد بثّ الغير يبقى صارمًا: لا حذف ولا تعديل بلا علامة).
            if ev.get('was_live') and status in ('live','testing'):
                self.api.call('liveBroadcasts/transition','POST',{'part':'id,status','id':ev['broadcast_id'],'broadcastStatus':'complete'})
                self.log(ev['username'],'[WARN] علامة ملكية الحدث اختفت من الوصف (تعديل يدوي في الاستوديو؟)؛ أُرسل إنهاء البث لأن جلستنا بثّت إليه فعليًا')
                self.archive_event(key,'completed_marker_lost');return True
            self.log(ev['username'],'[WARN] علامة ملكية الحدث اختفت والحالة %s؛ أُرشفة محليًا دون مساس بالبث البعيد'%status)
            self.archive_event(key,'marker_mismatch_'+str(status));return True
        if status in ('complete','revoked'):
            self.archive_event(key,status);return True
        if status in ('live','testing'):
            self.api.call('liveBroadcasts/transition','POST',{'part':'id,status','id':ev['broadcast_id'],'broadcastStatus':'complete'})
            self.event_note(key,'طلب إنهاء الحدث أُرسل؛ التحقق من اكتماله');return False
        # Never delete an event which actually started, even if local state missed the transition.
        # liveStarting يُدرَج هنا أيضًا: بثٌ اتصل به المُرسِل ثم مات قبل إطار واحد يبقى
        # liveStarting مدةً طويلة على يوتيوب — بلا هذا الفرع يسقط الإنهاء في «انتظار
        # اكتمال الانتقال» إلى ما لا نهاية ومقعد من السقف محروق (قياس 16:00: 24+ دقيقة).
        if status in ('created','ready','liveStarting') and not ev['was_live'] and not remote.get('snippet',{}).get('actualStartTime'):
            self.api.call('liveBroadcasts','DELETE',{'id':ev['broadcast_id']})
            self.archive_event(key,'empty_deleted');return True
        if status=='liveStarting':
            self.api.call('liveBroadcasts/transition','POST',{'part':'id,status','id':ev['broadcast_id'],'broadcastStatus':'complete'})
            self.event_note(key,'طلب إنهاء حدث بدأ فعليًا أُرسل من liveStarting؛ التحقق من اكتماله');return False
        self.event_note(key,'انتظار اكتمال انتقال حالة الحدث قبل إنهائه');return False

    # ---------- senders ----------
    def clear_pacing(self, user=None, why='قرار المشغّل'):
        """يُلغي تأجيل إعادة الاتصال (العقاب الآلي) — صراحةً وفي الاتجاهين.

        العقاب وُضع ليمنع الآلة من النقر على حافة ترفض، لا ليمنع الإنسان من قرار. بلا هذا المفتاح
        كان «تفعيل الأتمتة» أثناء النافذة يبتلعه retry_at ويظهر للمستخدم كأن زرّه لم يعمل.
        """
        keys = list(self.retry_at)
        dropped = 0
        for key in keys:
            if user is None:
                self.retry_at.pop(key, None); dropped += 1
            else:
                ev = self.journal.read()['events'].get(key) or {}
                if ev.get('username') == user:
                    self.retry_at.pop(key, None); dropped += 1
        if user is None:
            self.hammer.clear()
        else:
            self.hammer.pop(user, None)
        if dropped:
            self.log(user or 'system', '[WATCHDOG] أُلغي تأجيل إعادة الاتصال (%d حدث) — %s' % (dropped, why))
        return dropped

    def _broadcast_active(self):
        """هل يوجد بث فعلي الآن؟ عند الشك نجيب «نعم»: التنظيف لا يجوز أن يخمّن.

        نشاط = حدث في السجل، أو خيط إشراف/FFmpeg حيّ، أو ناشر عند RelayHub.
        حدث محفوظ بلا مرسل (بث يوتيوب قابل للاستئناف) يبقى نشاطًا: إنهاؤه شأن
        دورة حياة الحدث نفسها، لا مكنسة الخمول.
        """
        try:
            if self.journal.read().get('events'):return True
        except Exception:
            return True
        for entry in list(self.senders.values()):
            try:
                if entry.get('thread') and entry['thread'].is_alive():return True
                snd=entry.get('sender')
                if snd and snd.alive():return True
            except Exception:
                return True
        try:
            if hub.active_count():return True
        except Exception:
            pass
        return False

    def idle_housekeeping(self, now=None):
        """تصفير بقايا التكيّف المتراكمة بعد غياب بث كامل مستمر — مرة في كل خمول.

        ما يُمسح: حالة ذاكرة متطايرة فقط (أوضاع ترميز لاصقة ومقاساتها، تثبيتات
        جودة، قوائم مصادر غير مستقرة، رصد محفوظ، عدّادات تأجيل/جوع، وجهات RTMPS
        المحفوظة في الذاكرة لتُعاد قراءتها طازجة من YouTube API عند البث التالي).
        ما لا يُمسّ أبدًا: ربط القناة، مصادر الاستقبال القابلة لإعادة الاستخدام،
        إعدادات المشغّل، سجل الأحداث، أو أي توكن — حذف ملف السجل نفسه كان سيضيّع
        الربط ويحوّل «تنظيفًا» إلى كسر. الرصد يستمر أثناء ذلك وبعده بلا توقف.
        """
        if self.idle_reset_seconds<=0:return False
        now=time.monotonic() if now is None else float(now)
        if self._broadcast_active():
            self._idle_since=None;self._idle_cleaned=False
            return False
        if self._idle_since is None:
            self._idle_since=now;return False
        idle_for=now-self._idle_since
        if self._idle_cleaned or idle_for<self.idle_reset_seconds:return False
        cleared=[]
        for name in ('_sender_sticky','_sender_gop','_sender_pending','_rendition_pin',
                     '_quality_fallback','_unstable','_held','_skip_hold','_loop_miss',
                     'starve','hammer','retry','retry_at','_offline_logged','_live_confirm'):
            store=getattr(self,name,None)
            if isinstance(store,(dict,set)) and store:
                store.clear();cleared.append(name)
        if self.destinations:
            self.destinations.clear();cleared.append('destinations')
        self._ingest_routes.clear();self._ingest_preferred.clear();self._ingest_open_failures.clear();self._ingest_route_blocked.clear();self._publish_wait.clear()
        try:
            for user in list(hub.light_reservations):
                hub.release_light(user)
        except Exception:
            pass
        try:self.journal.change(lambda d:d.update(last_idle_clean=time.time()))
        except Exception:pass
        self._idle_cleaned=True
        try:log_event('system','IDLE_AUTOCLEAN',{'idle_seconds':int(idle_for),
                                                  'cleared_stores':len(cleared)})
        except Exception:pass
        self.log('system','[IDLE] لا بث منذ %.0f ث؛ نُظّفت بقايا حالة التكيّف المتراكمة '
                          'تلقائيًا (%d مخزنًا) والرصد مستمر 24/7 — ربط القناة والإعدادات '
                          'والتوكنات لم تُمس'% (idle_for,len(cleared)))
        return True

    def _event_key_for_user(self,user):
        for key,ev in self.journal.read()['events'].items():
            if ev.get('username')==user and not ev.get('closing'):
                return key
        return None

    def _remember_sender_mode(self,user,mode,width=0,height=0):
        """Persist a per-event adaptive mode/canvas across FFmpeg and Space recovery."""
        user=str(user or '')
        if not user:return
        mode=str(mode or 'matchgop')
        self._sender_sticky[user]=mode
        self._sender_pending.pop(user,None)
        try:width,height=int(width or 0),int(height or 0)
        except (TypeError,ValueError):width=height=0
        if width>=32 and height>=32:
            self._sender_gop[user]=(width,height)
        key=self._event_key_for_user(user)
        if key:
            fields={'sender_mode':mode,'sender_pending_mode':'','sender_pending_reason':''}
            if width>=32 and height>=32:
                fields.update(sender_canvas_width=width,sender_canvas_height=height)
            self.event_update(key,**fields)

    def _remember_pending_sender_mode(self,user,mode,reason):
        """Persist a requested format fallback while all bounded encode slots are busy."""
        user=str(user or '')
        if not user:return
        mode=str(mode or 'matchgop');reason=str(reason or '')[:180]
        self._sender_pending[user]=(mode,reason)
        key=self._event_key_for_user(user)
        if key:self.event_update(key,sender_pending_mode=mode,sender_pending_reason=reason)

    def _clear_sender_mode(self,user):
        """A verified copy probe ended the transcode: forget it everywhere.

        Without this, the journal's per-event sender_mode re-applied matchgop
        to every later FFmpeg of the event, so one health-triggered transcode
        burned CPU until the broadcast ended.  An operator-forced mode is a
        deliberate lock and is never cleared by a probe.
        """
        user=str(user or '')
        if not user:return
        if self.forced_mode(user):return
        self._sender_sticky.pop(user,None)
        self._sender_pending.pop(user,None)
        self._sender_gop.pop(user,None)
        key=self._event_key_for_user(user)
        if key:
            self.event_update(key,sender_mode='',sender_pending_mode='',sender_pending_reason='',
                              sender_canvas_width=0,sender_canvas_height=0)
        try:hub.release_light(user)
        except Exception:pass
        self.log(user,'[RECOVERY] عودة موثّقة إلى COPY — نُسي وضع الترميز لهذا الحدث')

    def _start_supervision(self,key,user,ev,life):
        """مُشرف بدء يوتيوب (v2.42): حدثٌ قبل التأكيد المباشر ونحن ندفع إليه فعلًا منذ
        أكثر من YOUTUBE_START_CONFIRM_SECONDS بلا انتقال إلى live يعني أن مرحلة البدء
        علِقت — حادثة On ‏2026-10-21T23:45Z: دفع متواصل ~19د وصحة الاستقبال عالقة عند
        ok مع «Bad secondary stream» مضاعفة، ولم يظهر البث للمشاهدين حتى أغلق المذيع
        وفتح من جديد فبدأ مرسِل طازج فقبل يوتيوب خلال 15ث. إعادة تشغيل المرسِل هنا
        تفعل ما فعله فتح المذيع من جديد — فتح الاستقبالين (أساسي+احتياطي) من الصفر —
        دون انتظار المذيع، وبحدّ محاولات حتى لا تتحول إلى عاصفة إعادة تشغيل."""
        try:confirm=max(30.0,float(os.getenv('YOUTUBE_START_CONFIRM_SECONDS','150')))
        except (TypeError,ValueError):confirm=150.0
        try:max_restarts=max(0,int(os.getenv('YOUTUBE_START_RESTART_MAX','3')))
        except (TypeError,ValueError):max_restarts=3
        if max_restarts<=0:return
        entry=self.senders.get(key)
        sender=entry.get('sender') if entry else None
        pushing=False
        if sender is not None:
            try:pushing=bool(sender.alive())
            except Exception:pushing=False
        if not pushing:
            # لا دفع فعليًا الآن: استرداد المصدر/الناشر له مساراته الخاصة؛ النافذة لا تُحتسب.
            if ev.get('start_window_since'):
                self.event_update(key,start_window_since=0)
            return
        now=time.time();since=float(ev.get('start_window_since') or 0)
        if not since:
            self.event_update(key,start_window_since=now);return
        if now-since<confirm:return
        attempts=int(ev.get('start_restarts') or 0)
        if attempts>=max_restarts:
            self.event_note(key,'تأخر تأكيد بدء يوتيوب رغم إعادة تشغيل الإرسال؛ نُبقي الدفع وننتظر تأكيد يوتيوب')
            return
        self.event_update(key,start_window_since=now,start_restarts=attempts+1)
        log_event(user,'START_RECOVERY',{'life_cycle':life,'attempt':attempts+1,
                                         'max_attempts':max_restarts,'waited_seconds':int(now-since)})
        self.log(user,'[START-RECOVERY] يوتيوب لم يؤكد بدء الحدث بعد %dث (%s) رغم الدفع المتواصل؛ '
                      'إعادة تشغيل الإرسال لفتح الاستقبالين من جديد (محاولة %d/%d)'
                      %(int(now-since),life,attempts+1,max_restarts))
        self.retry_at.pop(key,None)
        self.stop_sender(key)
        self.start_sender(key)
        self.event_note(key,'أُعيد تشغيل الإرسال لاستكمال بدء يوتيوب (محاولة %d من %d)'%(attempts+1,max_restarts))

    def start_sender(self,key):
        # عقاب الوتيرة يجب أن يصمد أمام نقرات tick(): أي أن إعادة الاتصال المؤجّلة بسبب رفض
        # الوجهة (187) لا تُبطلها دورة رصد جاءت بعد 15 ث. بدون هذا القفل يبقى التأجيل شكليًا
        # لأن tick/drive_event يستدعيان start_sender كل دورة.
        until=self.retry_at.get(key)
        if until and time.monotonic()<until:
            left=int(round(until-time.monotonic()))
            # الصمت هنا هو بالضبط «بالانتظار بلا سبب» الذي شكا منه المستخدم: القفل صحيح لكن يجب
            # أن يُرى. الكتابة مقنَّنة (كل 20 ث) لأن tick() يستدعي هذه الدالة كل دورة رصد.
            if time.monotonic()-float(self._gate_note_at.get(key) or 0)>=20:
                self._gate_note_at[key]=time.monotonic()
                self.event_note(key,'إعادة الاتصال مؤجّلة %d ث (الوجهة أغلقت الاتصال ثلاث مرات والمصدر '
                                    'يرسل)؛ «إيقاف ثم تفعيل الأتمتة» تُلغي التأجيل فورًا'%left)
            return
        if until:
            # النافذة انتهت الآن: بلا هذا المسح تبقى الملاحظة مجمدة على آخر قيمة كُتبت داخل
            # النافذة («مؤجّلة 17 ث» ظهرت في ثلاث عينات متباعدة بعد انتهاء نافذة 40 ث) —
            # والبوابة لم تعد تعيد كتابتها ولا الاستقرار يمسحها إن لم يتحقق بعد. مسحٌ واحد
            # بصمت، ثم يتكفل استقرار أول 25 ث بما تبقى من ملاحظات أخرى.
            self.retry_at.pop(key,None)
            self._gate_note_at.pop(key,None)
            self.event_note(key,'')
            _u=(self.journal.read()['events'].get(key) or {}).get('username')
            if _u:self.log(_u,'[WATCHDOG] انتهت نافذة التأجيل؛ مُسح القفل والملاحظة المجمدة وعادت المحاولة')
        # FIX B: guard against 187 storm — don't push to RTMPS before YouTube ingest exists
        # Previously called unconditionally from tick()/drive_event before broadcast was bound/ready,
        # causing 7 ffmpeg failures in 5 min and 5:22 late start (~116s waste).
        entry=self.senders.get(key)
        if entry and entry['thread'].is_alive():return
        ev=self.journal.read()['events'].get(key)
        if not ev or ev.get('closing'):return
        # Must be bound and have a destination; otherwise RTMPS will reject with 187
        if not ev.get('bound') or not ev.get('broadcast_id'):
            return
        if ev.get('youtube_status') in ('complete','revoked','created'):
            return
        # FIX: tick() prunes destinations of accounts that vanished, and start_sender used to be
        # called with a destination that had just been dropped — the thread died and the event
        # went silent with no FFmpeg at all. Re-ensure the stream once, then fail visibly.
        destination=self.destinations.get(ev['username'])
        if not destination:
            try:self.ensure_stream(ev['username'])
            except Exception as e:
                # OAuth ingest failed: video path may still use env RTMPS.
                env=env_rtmp_destination()
                if env:
                    destination=env
                    self.log(ev['username'],'[RELAY] OAuth ingest unavailable; using env RTMPS (metadata may be skipped)')
                else:
                    self.log(ev['username'],self.safe_error(e));return
            else:
                destination=self.destinations.get(ev['username'])
        if not destination:
            destination=env_rtmp_destination()
        if not destination:
            self.event_note(key,'عنوان إرسال غير مهيأ — اضبط YOUTUBE_RTMP_URL+YOUTUBE_STREAM_KEY أو OAuth')
            return
        env=env_rtmp_destination()
        using_env=bool(env and destination==env)
        if using_env and hub.env_key_busy(except_user=ev['username']):
            self.log(ev['username'],'[RELAY] @%s skipped: env RTMPS already used by another broadcaster'%ev['username'])
            self.event_note(key,'مفتاح RTMPS البيئي مشغول بمذيع آخر؛ لن نخلط بثّين على نفس المفتاح')
            return
        if hub.at_capacity(except_user=ev['username']):
            self.log(ev['username'],'[RELAY] @%s waiting: at MAX_CONCURRENT_RELAYS=%d'%(ev['username'], max_concurrent_relays()))
            return
        if hub.busy(ev['username']):
            return
        # لا نلمس entry هنا: بعد موت خيط الإرسال تُبقي tick() القيد الميت في self.senders،
        # و`entry['candidate']=None` على قيد ميت كان يرمي TypeError عند كل دورة مشغّل
        # (هذا تحديدًا ما جمّد حدث viggoo313 على phase=bound مع output_seconds=0)،
        # والمرسل نفسه يحفظ مرشّحه الحالي في Sender.current_candidate — لا حاجة للقيد.
        stop=threading.Event();sender=Sender(self.ffmpeg,self.log,self.headers_for)
        u=ev['username']
        sender.on_sticky=self._remember_sender_mode
        sender.on_sticky_pending=self._remember_pending_sender_mode
        sender.on_sticky_clear=self._clear_sender_mode
        self._arm_format_lock(u,sender,ev.get('room_id'))
        forced=self.forced_mode(u)
        saved_mode=str(ev.get('sender_mode') or self._sender_sticky.get(u) or '')
        pending=self._sender_pending.get(u)
        pending_mode=str(ev.get('sender_pending_mode') or (pending[0] if pending else '') or '')
        pending_reason=str(ev.get('sender_pending_reason') or (pending[1] if pending else '') or '')
        selected_mode=self.send_mode_setting() or os.getenv('YOUTUBE_SEND_MODE','auto').strip().lower()
        explicit_mode=selected_mode if selected_mode in ('matchgop','fixed720','fixed1080') else ''
        requested_mode=forced or saved_mode or explicit_mode
        use_pending=False
        if requested_mode:
            if not hub.reserve_light(u):
                self.event_note(key,'ينتظر خانة ترميز موثوقة؛ لن نرجع إلى COPY غير المستقر لهذا الحساب')
                self.log(u,'[RELAY] @%s waiting: %s needs a free YOUTUBE_LIGHT_MAX slot'%(u,requested_mode))
                return
        elif pending_mode:
            if hub.reserve_light(u):
                requested_mode=pending_mode
                use_pending=True
            else:
                sender.pending_sticky=(pending_mode,pending_reason)
        if forced:
            saved_mode=forced
            self._sender_sticky[u]=forced
            if pending_mode:
                self._sender_pending.pop(u,None)
                self.event_update(key,sender_pending_mode='',sender_pending_reason='')
        elif use_pending:
            saved_mode=pending_mode
            self._sender_pending.pop(u,None)
            self._remember_sender_mode(u,pending_mode,ev.get('sender_canvas_width',0),ev.get('sender_canvas_height',0))
        elif (explicit_mode or saved_mode) and pending_mode:
            self._sender_pending.pop(u,None)
            self.event_update(key,sender_pending_mode='',sender_pending_reason='')
        if saved_mode:
            self._sender_sticky[u]=saved_mode
            sender.sticky_mode=saved_mode
            sender.sticky_since=time.monotonic()
            # Only an operator-forced mode is locked against copy probes; a
            # health/format-triggered sticky must be able to earn its way back.
            sender.sticky_operator_locked=bool(forced)
            gw,gh=self._sender_gop.get(u,(ev.get('sender_canvas_width',0),ev.get('sender_canvas_height',0)))
            sender._gop_w,sender._gop_h=int(gw or 0),int(gh or 0)
        elif pending_mode and not use_pending and not explicit_mode:
            sender.pending_sticky=(pending_mode,pending_reason)
        sender.set_probe(self.codec_probe)
        # حين تبدأ الحافة بقبولنا فعلًا يُمسح العقاب وأثره — لا يُتركان حتى أول انقطاع لاحق
        sender.on_stable=lambda u=ev['username']: self.mark_stream_stable(u)
        sender.mode_override=self.send_mode_setting() or None
        if forced:
            self.log(u,'[RELAY] @%s forced reliability mode: %s (stable H.264/AAC/GOP)'%(u,forced))
        thread=threading.Thread(target=self.sender_loop,
            args=(key,ev['username'],ev['room_id'],destination,stop,sender),daemon=True)
        self.senders[key]={'thread':thread,'stop':stop,'sender':sender}
        if not hub.occupy(ev['username'],'oauth',sender=sender,thread=thread,room_id=ev.get('room_id') or '',title=ev.get('title') or '',dest='env' if using_env else 'oauth'):
            self.senders.pop(key,None)
            self.log(ev['username'],'[RELAY] @%s skipped duplicate session'%ev['username'])
            return
        self.log(ev['username'], '[RESTART] جلسة إرسال جديدة للحساب (خيط إشراف أُقلع من الصفر)')
        thread.start()
    def restart_dead_senders(self):
        """Restart a dead FFmpeg supervisor without waiting for the full scan interval.

        Production 3e6f1b8: active_relays dropped 1→0 for ~10s then recovered on the
        next tick. A dead thread used to sit idle until YOUTUBE_SCAN_SECONDS.
        """
        n=0
        for key, entry in list(self.senders.items()):
            th=entry.get('thread'); snd=entry.get('sender')
            try:
                ff=bool(snd and snd.alive())
            except Exception:
                ff=False
            if th and th.is_alive() and ff:
                entry.pop('idle_since', None)
                continue
            if th and th.is_alive() and not ff:
                ev=self.journal.read()['events'].get(key) or {}
                if not ev or ev.get('closing'):
                    continue
                since=float(entry.get('idle_since') or 0)
                if not since:
                    entry['idle_since']=time.monotonic()
                    continue
                # A brand-new supervisor may legitimately spend tens of seconds probing
                # several signed renditions before FFmpeg exists.  A supervisor that has
                # already received media and then lost its child should recover quickly.
                try:snap=snd.snapshot() if snd else {}
                except Exception:snap={}
                had_media=bool(snap.get('last_source_at') or snap.get('output_seconds') or
                               getattr(snd,'last_exit_code',None) is not None)
                idle_limit=(max(3.0,float(os.getenv('YOUTUBE_DEAD_FFMPEG_RECYCLE_SECONDS','5')))
                            if had_media else
                            max(30.0,float(os.getenv('YOUTUBE_SUPERVISOR_START_SECONDS','120'))))
                if time.monotonic()-since<idle_limit:
                    continue
                self.log(ev.get('username') or key,
                         '[RELAY] @%s sender thread without FFmpeg for %.0fs; recycle'%
                         (ev.get('username'),idle_limit))
                if not self.stop_sender(key):
                    continue
                self.start_sender(key); n+=1
                continue
            try:
                if snd and snd.alive():
                    continue
            except Exception:
                pass
            ev=self.journal.read()['events'].get(key) or {}
            if not ev or ev.get('closing'):
                continue
            # A first TikTok offline blip used to skip restart for the whole end_grace
            # (40s) while FFmpeg was already dead — YouTube spinner with no publisher.
            if ev.get('offline_since') and int(ev.get('offline_count') or 0)>=2:
                continue
            n+=1
            self.log(ev.get('username') or key,'[RELAY] @%s sender thread dead; restart now'%(ev.get('username') or key))
            self.start_sender(key)
        return n
    def stop_sender(self,key):
        entry=self.senders.get(key)
        if not entry:return True
        entry['stop'].set()
        entry['sender'].terminate()
        user=(self.journal.read()['events'].get(key) or {}).get('username')
        if entry['thread'].is_alive():
            entry['thread'].join(timeout=3)
            if entry['thread'].is_alive():
                # A network read can outlive its advertised timeout.  Keeping that stopped
                # supervisor in `senders`/RelayHub blocked every replacement forever: the
                # production symptom was LIVE + YouTube noData + no FFmpeg PID for 14+ min.
                # The stop flag fences the old loop (it checks it before every new send), so
                # detach its dead FFmpeg slot and let a fresh supervisor recover the event.
                self.log(user or key,'[WATCHDOG] sender did not exit in 3s; detach stopped supervisor and recover')
        self.senders.pop(key,None)
        if user:hub.release(user,'oauth')
        return True
    def sender_loop(self,key,user,room_id,destination,stop,sender):
        """Supervise one FFmpeg push: fail over between renditions, back off on repeated
        failure, refresh the ranked sources when a signed URL has expired, and reconnect at
        once when the source resolution changed. Exponential backoff replaces the fixed 15s
        loop so a persistent fault stops hammering TikTok and YouTube."""
        while not stop.is_set() and not self.shutdown.is_set():
            try:
                try:obs=self._observe(user, allow_hold=user not in self._skip_hold)
                except Exception as e:
                    # A TikTok fault (403/429, or no held observation to fall back on) says nothing
                    # about the stream we are already pushing. Ending the sender here is what turned
                    # a rate limit into 'فقدان المصدر' until the viewer left and came back — so a
                    # healthy FFmpeg keeps running and we simply retry at the next cadence.
                    self.log(user,'[MONITOR] تعذر تحديث مصدر الإرسال (رصد تيك توك)؛ نُبقي ما يعمل — '+self.safe_error(e)[:120])
                    if sender.alive():
                        if stop.wait(self._backoff(user)):return
                        continue
                    raise
                st=obs.get('status')
                try: pushing=bool(sender.alive())
                except Exception: pushing=False
                if st=='live':
                    self._loop_miss.pop(user, None)
                else:
                    if st=='unknown':
                        note='تيك توك لا يرجع مصادر لهذا الخادم الآن؛ الحدث محفوظ والمحاولة كل دورة رصد'
                        if (self.journal.read()['events'].get(key) or {}).get('note')!=note:
                            self.event_note(key,note)
                    if pushing:
                        self.log(user,'[MONITOR] @%s TikTok said %s; FFmpeg still pushing — wait for confirm'%(user, st or 'unknown'))
                        if stop.wait(self._backoff(user)):return
                        continue
                    # Idle + one empty observe used to return immediately, occupy a new
                    # supervisor, and flash YouTube. Confirm twice (engine-level, any user).
                    if not self.sender_exit_on_observe(user, st, False):
                        self.log(user,'[MONITOR] @%s TikTok %s while FFmpeg idle; confirm before exit'%(user, st or 'unknown'))
                        if stop.wait(self._backoff(user)):return
                        continue
                    # Confirmed empty observe used to return here → occupy a new
                    # supervisor (rst++) and flash YouTube. drive_event already
                    # finish_event after count+grace; keep this thread until then.
                    if st=='offline':
                        self.log(user,'[OFFLINE] تيك توك بلا مصدر مؤكد؛ نبقي المشرف حتى يغلق الحدث — لا جلسة FFmpeg جديدة')
                    if stop.wait(self._backoff(user)):return
                    continue
                new_room=str(obs.get('room_id') or '')
                if new_room and room_id and new_room!=str(room_id):
                    self.log(user,'[MONITOR] @%s room changed; keep YouTube event and refresh source'%user)
                    room_id=new_room
                session_started=time.monotonic()
                candidates=self._select_source(user,obs)
                prev=getattr(sender,'current_candidate',None) or {}
                pin=self._source_pin(prev) if self._source_pin(prev).strip('|') else (self._rendition_pin.get(user) or '')
                if pin.strip('|') and candidates:
                    same=[c for c in candidates if self._source_pin(c)==pin]
                    if same:
                        rest=[c for c in candidates if c not in same]
                        candidates=same+rest
                    else:
                        # The exact rendition vanished. Prefer same-or-lower pixels, but do not
                        # leave YouTube with no publisher merely to preserve a quality label.
                        old_pixels=self._source_pixels(prev)
                        lower=[c for c in candidates if not old_pixels or
                               (self._source_pixels(c) and self._source_pixels(c)<=old_pixels)]
                        higher=[c for c in candidates if c not in lower]
                        candidates=lower+higher
                        self.log(user,'[SOURCE] المصدر المثبت اختفى؛ نجرب جودة مساوية/أقل بدل ترك يوتيوب متوقفًا')
                if not candidates:
                    self.log(user,'لا مرشح فيديو صالح لهذه الدورة؛ سيُحدَّث المصدر تلقائيًا')
                    stop.wait(self._backoff(user));continue
                sent=False
                stalled=False
                for candidate in candidates:
                    if stop.is_set() or self.shutdown.is_set():return
                    # الوجهة تُقرأ في كل دورة: لو تغيّر مفتاح الاستقبال (إعادة استخدام المصدر أو
                    # إعادة ربط للحدث) بقي هذا الخيط يطرق الباب القديم بمفتاح قديم إلى الأبد.
                    destination = self.destinations.get(user) or destination
                    dests = self.ingest_destinations(user) or ([destination] if destination else [])
                    if dests: destination = dests[0]
                    try:
                        self.log(user,'[RELAY] @%s starting (%s)'%(user,self._source_brief(candidate)))
                        sender.telemetry_context={'event_key':key,'room_id':room_id,
                                                  'broadcast_id':(self.journal.read()['events'].get(key) or {}).get('broadcast_id','')}
                        if sender.send(user,candidate,destination,stop,
                                       refresh=lambda: self._refresh_flv(user,getattr(sender,'current_candidate',None)),
                                       extra_destinations=dests[1:]):
                            sent=True
                            self._rendition_pin[user]=self._source_pin(getattr(sender,'current_candidate',None) or candidate)
                            sender.lock_gold(candidate)
                            gw,gh=int(getattr(sender,'_gop_w',0) or 0), int(getattr(sender,'_gop_h',0) or 0)
                            if gw>=16 and gh>=16:
                                self._sender_gop[user]=(gw,gh)
                            if sender.sticky_mode:
                                self._sender_sticky[user]=sender.sticky_mode
                    except RelayStartError as e:
                        self.log(user,'[RELAY] @%s start failed; trying fallback (%s)'%(user,self.safe_error(e)[:90]))
                        if candidate is not None:self.mark_unstable(user,candidate,'start failed')
                        continue
                    except SourceStalled as e:
                        if getattr(sender,'last_failure_side','') == 'output':
                            # The source meter also ages while FFmpeg is blocked opening/writing
                            # RTMPS. Do not poison TikTok candidates or jump to HLS for a YouTube
                            # output failure; _note_early_exit refreshes/normalizes that side.
                            self.log(user,'[WATCHDOG] @%s RTMPS output stalled (%s)'%
                                     (user,self.safe_error(e)[:100]))
                            stalled=False
                            break
                        # Signed URLs in the hold cache are stale once bytes stop. Drop the
                        # hold so the next observe is honest (real Offline vs PK blip).
                        self._held.pop(user, None)
                        self._skip_hold.add(user)
                        self.starve[user]=int(self.starve.get(user) or 0)+1
                        ran=time.monotonic()-session_started
                        self.log(user,'[WATCHDOG] @%s data stalled (%s)'%(user,self.safe_error(e)[:100]))
                        stalled=True
                        self._skip_probe_once[user]=True
                        self.retry[user]=self.retry_min
                        break
                    except Exception as e:
                        self.log(user,'تعثر إرسال الفيديو؛ نفس الحدث سيُستخدم — '+self.safe_error(e)[:160])
                    if sent or getattr(sender,'last_failure_side','') == 'output':break
                self._note_early_exit(user, sender, time.monotonic() - session_started)
                if stalled:
                    # المصدر صامت الآن: دورة قصيرة ثم رصد جديد، لا نقر متواصل على CDN ميت.
                    if stop.wait(0.5):return
                    continue
                paced=float(self._publish_wait.get(user,0) or 0)
                # تهدئة النشر تسبق حتى «أُرسل بنجاح»: جلسة سلّمت ثم ماتت بخرج ميت تحتاج
                # تحرير مقعد يوتيوب مثلها مثل التي لم تُسلّم — وإلا عادت العاصفة من باب sent.
                self.retry[user]=paced if paced else (self.retry_min if sent else min(self.retry_max,self._backoff(user)*2))
                if sent and sender.alive():
                    # FFmpeg owns the connection now; only watch for it ending.
                    sender.wait_until(lambda:sender.alive(),stop)
                    self.retry[user]=self.retry_min
            except Exception as e:self.log(user,'تعذر تحديث مصدر الإرسال؛ لا ننشئ حدثًا إضافيًا — '+self.safe_error(e)[:160])
            gap=float(getattr(sender,'last_source_gap',0) or 0)
            output_side=getattr(sender,'last_failure_side','') == 'output'
            wait=0.5 if gap>=8 and not output_side else self._backoff(user)
            if stop.wait(wait):return
    def mark_stream_stable(self, user):
        """الحافة تقبل التدفق: تُرمى نافذة العقاب وملاحظتها وعدّادها. تُستدعى من المرسل عند أول
        ≥25 ث مُسلَّمة، ومن `_note_early_exit` عند جلسة عاشت ≥25 ث — مسار واحد حتى لا يتباعد
        التعريف: ما دام الإرسال يصل، لا يجوز أن تبقى على اللوحة كلمة «مؤجّلة».
        """
        # 25 ث مُسلَّمة تُثبت أن المسار الحالي يكفي: يُلغى تناوب النقل الذي فرضه الجوع
        self.starve.pop(user, None)
        self._skip_hold.discard(user)
        # مسار أثبت نفسه: تُنسى إخفاقات الفتح وحظر المسارات (قد يتعافى البديل لاحقًا)
        self._ingest_open_failures.pop(user, None)
        self._ingest_route_blocked.pop(user, None)
        self._publish_wait.pop(user, None)
        cleared = 0
        for k in list(self.retry_at):
            if self.journal.read()['events'].get(k, {}).get('username') == user:
                self.retry_at.pop(k, None)
                cleared += 1
        # المسح مشروط ببادئة كتابتنا: ملاحظات الرصد/الإنهاء ملك أصحابها لا نحن
        for k, ev in self.journal.read()['events'].items():
            if ev.get('username') == user and str(ev.get('note') or '').startswith('إعادة الاتصال مؤجّلة'):
                self.event_note(k, '')
                cleared += 1
        if self.hammer.pop(user, None) is not None:
            cleared += 1
        if cleared:
            self.retry[user] = self.retry_min
            self.log(user, '[WATCHDOG] الاستقبال يقبل التدفق؛ مُسح تأجيل العقاب وأثره من اللوحة (النوافذ: %d)' % cleared)
        return cleared

    def _format_lock_room(self,user):
        try:return str((self.journal.read().get('streams',{}).get(user) or {}).get('format_lock_room') or '')
        except Exception:return ''

    def _note_format_instability(self,user,sender):
        """قفل تطبيع محفوظ على مستوى (حساب، غرفة): الجسر وثّق GOP/DTS مضطربًا على
        هذا المرسل، لكن start_sender يبني مرسلًا جديدًا عند كل إعادة إشراف فيُنسى
        قفل مثيله (مقيس: 18_x200 رجع copy بعد إعادة بناء فماتت جلسته). الحفظ في
        سجلّ القنوات يجعل أول جلسة بعد أي إعادة بناء تبدأ مطبّعة. الفكّ مشروط:
        جلسة COPY نظيفة ≥25 ث على نفس الغرفة (فحص حاكم البطء عادة) تعني أن المصدر
        تصالح. غرفة جديدة = صفحة بيضاء دائمًا."""
        try:unstable=bool(getattr(sender,'format_unstable',False))
        except Exception:unstable=False
        room=''
        for ev in self.journal.read().get('events',{}).values():
            if ev.get('username')==user and ev.get('room_id'):room=str(ev['room_id'])
        if not room:return
        if unstable:
            if self._format_lock_room(user)!=room:
                self.streams_change(user,format_lock_room=room)
                self.log(user,'[FORMAT] وُثّق اضطراب صيغة على هذه الغرفة؛ حُفظ قفل التطبيع في السجلّ فلا يُنسى بإعادة بناء الناشر')
            return
        if self._format_lock_room(user)==room:
            try:snap=sender.snapshot() or {}
            except Exception:snap={}
            if str(snap.get('send_mode') or '')=='copy' and float(snap.get('output_seconds') or 0)>=25:
                self.streams_change(user,format_lock_room='')
                self.log(user,'[FORMAT] جلسة COPY مستقرة ≥25 ث على نفس الغرفة؛ فُكّ قفل التطبيع المحفوظ')

    def _arm_format_lock(self,user,sender,room):
        if room and self._format_lock_room(user)==str(room):
            sender.format_unstable=True
            self.log(user,'[FORMAT] قفل تطبيع محفوظ لهذه الغرفة من اضطراب سابق؛ نبدأ مطبّعًا بدل إعادة اكتشافه بموت جلسات')
            return True
        return False

    def _note_early_exit(self, user, sender, lasted):
        """وتيرة إعادة الاتصال عند رفض الوجهة: يوتيوب يقفل الاتصال بعد ثوانٍ من كل محاولة
        (رمز 187 أو قطعه من الخادم) — هذا رفض عند حافة الاستقبال لا صمت مصدر، والنقر كل 15ث
        كان يُبقي الحدث «noData» ويحرق الوقت بلا فائدة. نُبطئ النقر تصاعديًا حتى 120ث، ونُصفّر
        العدّ عند أول جلسة دامت ≥25ث (الاستقبال صار يقبلنا). صمت المصدر له مسار آخر: `stalled`."""
        code = getattr(sender, 'last_exit_code', None)
        output_side = getattr(sender, 'last_failure_side', '') == 'output'
        if code is None and not output_side:
            return                              # لم تخرج العملية وحدَها: لا حكم على الوجهة
        self._note_format_instability(user, sender)
        gap = float(getattr(sender, 'last_source_gap', 0.0) or 0.0)
        if gap >= float(os.getenv('YOUTUBE_SOURCE_GAP_SUSPECT_SECONDS', '8')) and not output_side:
            # جوع مصدر لا رفض وجهة: التأجيل هنا يطيل أمد الصمت الذي يراه المشاهدون. نُسرّع
            # الرصد بدل ذلك (رابط FLV موقّع جديد) ونُبقي الوتيرة الطبيعية.
            # جوعٌ موثّق بالقياس يزيد عدّاد التناوب: بعد جوعين يُقدَّم مرشح غير FLV (انظر _select_source)
            self.starve[user] = int(self.starve.get(user) or 0) + 1
            was = self.hammer.pop(user, None)
            for k in list(self.retry_at):
                self.retry_at.pop(k, None)
            if was is not None or gap:
                self.log(user, '[WATCHDOG] المصدر كان صامتًا %.0f ث قبل القفل (رمز %s): الجوع من جهة تيك توك — '
                               'نُسرّع رصد رابط جديد بدل تأجيل إعادة الاتصال%s'
                         % (gap, code, '؛ أُلغي تأجيل سابق' if was is not None else ''))
            self.retry[user] = self.retry_min
            return
        if not output_side:
            self._publish_wait.pop(user,None)
        if output_side and self._never_opened(sender):
            # مسار لم يفتح الاتصال أصلًا (TLS/وصول، لا إطار واحد): عقوبات «الوجهة أغلقت
            # بعد بدء النشر» لا تنطبق — العنوان غير قابل للوصول من هنا الآن. محاولة فتح
            # ثانية مُهدَّأة، ثم تدوير قسري إلى المسار الآخر وحظر هذا المسار.
            opens=int(self._ingest_open_failures.get(user,0) or 0)+1
            self._ingest_open_failures[user]=opens
            if opens>=2 and self.rotate_ingest_route(user):
                self.hammer.pop(user,None)
                for k,ev in self.journal.read()['events'].items():
                    if ev.get('username')==user and str(ev.get('note') or '').startswith('إعادة الاتصال مؤجّلة'):
                        self.event_note(k,'')
                self._pace_publish(user,2)
                return
            if opens==1:
                self._pace_publish(user,1)
                self.log(user,'[WATCHDOG] مسار الاستقبال الحالي لم يفتح الاتصال أصلًا (لا إطار مُرسل)؛ محاولة فتح ثانية مُهدَّأة قبل الحكم على المسار')
                return
            # تعذّر التدوير (تغيّرت الملكية؟): يكمل مسار العقوبات الطبيعي أدناه
        if lasted >= 25:
            # نفس الدالة التي يستدعيها المرسل وهو يعمل: نسخة واحدة من التعافي لا نسختان.
            # A confirmed output failure still becomes attempt #1 after clearing old history;
            # otherwise every receiver drop after a long run is forgotten and a 10-second
            # reconnect storm can never reach the normalization path.
            self.mark_stream_stable(user)
            if not output_side:
                return
        n = self.hammer.get(user, 0) + 1
        self.hammer[user] = n
        if output_side and n == 1:
            sender.trace_rtmp=True  # Redacted handshake evidence on the next startup.
            # First confirmed output-side failure: re-read the API-owned ingest/key before
            # changing codecs. This is cheap, safe, and rules out stale in-memory routing.
            self.destinations.pop(user, None)
            try:
                self.ensure_stream(user)
                self.log(user, '[WATCHDOG] فشل خرج RTMPS؛ أُعيدت قراءة عنوان الاستقبال ومفتاحه من YouTube API')
            except Exception as e:
                self.log(user, '[WATCHDOG] تعذر تحديث عنوان الاستقبال بعد فشل الخرج: '+self.safe_error(e)[:100])
        if output_side and n == 2 and self.switch_ingest_route(user):
            self._pace_publish(user,2)
            return
        if output_side and (n == 2 or (n == 3 and self._ingest_preferred.get(user))):
            try:snap=sender.snapshot() or {}
            except Exception:snap={}
            mode=str(snap.get('send_mode') or sender.send_mode() or '')
            if float(snap.get('source_bytes') or 0) > 0 and mode in ('','auto','copy'):
                if sender.request_sticky('matchgop', user,
                        'تكرر رفض/انسداد خرج RTMPS مع وصول المصدر — توحيد H.264/AAC وGOP قبل المحاولة التالية'):
                    self._sender_sticky[user]='matchgop'
                    self._pace_publish(user,n)
                    self.log(user, '[RECOVERY] سيُعاد الإرسال فورًا بـ matchgop ثابت بدل تكرار COPY المرفوض')
                    return
        # حالة الحدث تُبدّل الحكم: إن لم يكن قد شُغِّل بعد (ready/created) فالحافة لا تقبل نشرًا
        # على حدث متوقف — الإغلاق عند ~12 ث هنا عرض لا علة، وتجديد المفتاح لن يغيّر شيئًا.
        _evs = [ev for ev in self.journal.read()['events'].values() if ev.get('username') == user]
        not_started = any(str(ev.get('youtube_status') or '') in ('ready', 'created') and not ev.get('was_live')
                          for ev in _evs)
        if not_started and n >= 3:
            for k, ev in self.journal.read()['events'].items():
                if ev.get('username') == user:
                    # بنفس بادئة ملاحظاتنا حتى يمسحها mark_stream_stable عند أول تدفق مقبول
                    self.event_note(k, 'إعادة الاتصال مؤجّلة: الحدث لم يُشغَّل على يوتيوب بعد (حاله %s) — '
                                       'الحافة لا تقبل نشرًا على حدث متوقف؛ شغِّله من Studio أو سيُشغَّل '
                                       'تلقائيًا عند streamStatus=active' % (ev.get('youtube_status') or '؟'))
            if n == 3:
                self.log(user, '[WATCHDOG] الحدث لم يبدأ بعد (youtube_status=%s): لا نُجدّد المفتاح — النشر '
                               'لا يُقبل قبل تشغيل الحدث؛ سيُعاد المحاولة بوتيرة أبطأ حتى يبدأ'
                         % (_evs[0].get('youtube_status') if _evs else '؟'))
        if n == 3 and not not_started and (output_side or gap < float(os.getenv('YOUTUBE_SOURCE_GAP_SUSPECT_SECONDS', '8'))):
            # المصدر يرسل والوجهة ما زالت تقفل: الشكّ في المفتاح لا في البث. نُجهّل العنوان ليُعاد
            # قراءته من YouTube API في start_sender — قراءة واحدة، بلا إنشاء ولا تعديل حالة الحدث.
            if self.destinations.pop(user, None):
                # لا نكتفي بالتجهيل: start_sender يرجع مبكرًا ما دام الخيط حيًا، فالمسؤول عن
                # إعادة القراءة هنا هو الخيط نفسه. قراءة واحدة من liveStreams تُعيد العنوان
                # والمفتاح؛ فشلها لا يُلغي المحاولة (السبب قد يكون الحافة نفسها).
                try:
                    self.ensure_stream(user)
                    self.log(user, '[WATCHDOG] ثلاث إغلاقات والمصدر يرسل: جُدِّد عنوان الاستقبال '
                                   'ومفتاحه من YouTube API (' + str(len(self.destinations.get(user) or '')) + ' حرفًا)')
                except Exception as e:
                    self.log(user, '[WATCHDOG] تعذر تجديد عنوان الاستقبال: ' + self.safe_error(e)[:120])
        if n >= 3:
            # تهدئة مقعد الاستقبال بسقف 20 ث (كانت تتصاعد 20/40/80/120 فتطيل غياب
            # المشاهدين دقائق بعد أن يكون المصدر قد عاد منذ زمن).
            wait = self._pace_publish(user, n)        # يقفل start_sender من tick() نفسه
            self.log(user, '[WATCHDOG] الوجهة أغلقت الاتصال بعد %.0f ث (رمز %s) — المرة %d: تأجيل إعادة الاتصال إلى %d ث بدل النقر على حافة ترفض%s'
                     % (lasted, code, n, int(self._backoff(user)),
                        '؛ السبب المعلوم: الحدث لم يُشغَّل بعد' if not_started else ''))
        elif output_side:
            self._pace_publish(user, n)
        return

    def _backoff(self,user):
        """Current supervisor wait for this account (never longer than YOUTUBE_RETRY_MAX)."""
        return max(self.retry_min,min(self.retry_max,float(self.retry.get(user,self.retry_min) or self.retry_min)))
    @staticmethod
    def _source_magic(media):
        return b'#EXTM3U' if media=='hls' else b'FLV'
    def probe(self,user,candidate):
        """Validate the payload and, for FLV, read its real decoder canvas when readily available.

        An FLV rendition must start with the 'FLV' signature, an HLS one with '#EXTM3U'.
        TikTok's rendition label can describe a different size from the AVC/HEVC configuration
        actually served. The existing pre-start HTTP probe already opens the source, so parse its
        first decoder record here instead of locking ``matchgop`` to that unreliable label.

        The return remains truthy/falsy for existing callers. A mapping with ``width``, ``height``
        and ``codec`` is returned when a real (>=32px) configuration arrives within the bounded
        prefix; plain True preserves the old signature-only behavior when it does not.
        """
        media=(candidate or {}).get('media') or 'flv'
        want=self._source_magic(media);got=bytearray()
        r=requests.get(candidate['url'],impersonate='chrome',
            headers=source_http_headers(candidate.get('url'),user,self.headers_for),stream=True,timeout=20)
        try:
            r.raise_for_status()
            if media=='hls':
                for chunk in r.iter_content():
                    got+=chunk
                    if len(got)>=len(want):return bytes(got).startswith(b'#EXTM3U')
                return False

            try:max_bytes=max(4096,int(os.getenv('YOUTUBE_FLV_PROBE_BYTES','262144')))
            except (TypeError,ValueError):max_bytes=262144
            try:probe_seconds=max(0.2,float(os.getenv('YOUTUBE_FLV_PROBE_SECONDS','4')))
            except (TypeError,ValueError):probe_seconds=4.0
            # Observational parser only: probing must not duplicate STREAM_CONFIG or bitrate
            # events in the persistent operational log. The real sender has its own bridge.
            bridge=FLVBridge(user=user,event_logger=lambda *args:None)
            deadline=time.monotonic()+probe_seconds;seen=0
            for chunk in r.iter_content():
                if not chunk:continue
                seen+=len(chunk)
                if len(got)<len(want):got+=chunk[:len(want)-len(got)]
                if len(got)>=len(want) and bytes(got[:len(want)])!=want:return False
                try:bridge.feed(chunk)
                except (ValueError,IndexError):
                    # A valid signature with a truncated prefix retains the old fallback: the
                    # sender will try the candidate and its watchdog will classify any failure.
                    return bytes(got[:len(want)])==want
                size=bridge.video_size
                if size and min(size)>=32:
                    return {'width':int(size[0]),'height':int(size[1]),
                            'codec':str(bridge.video_codec or '')}
                if seen>=max_bytes or time.monotonic()>=deadline:break
            return len(got)>=len(want) and bytes(got[:len(want)])==want
        finally:r.close()
    def codec_probe(self,candidate):
        """ffprobe the real payload; TikTok's labels describe the block, not what is served now.

        Returns {'video':name,'audio':name} or None when the probe is impossible — the relay must
        then keep its current mode rather than guess at a mismatch and burn CPU for nothing.
        """
        url=(candidate or {}).get('url')
        if not (url and self.ffprobe):return None
        args=[self.ffprobe,'-v','error','-show_entries','stream=codec_type,codec_name',
            '-of','csv=p=0','-analyzeduration','3000000','-probesize','5000000']
        if url.startswith(('http://','https://')):
            # Local paths reject HTTP-only options, exactly like FFmpeg does.
            args+=['-reconnect','1','-rw_timeout','10000000']
            hdr=''.join('%s: %s\r\n'%(k,v) for k,v in
                source_http_headers(url,(candidate or {}).get('user'),self.headers_for).items() if v)
            if hdr:args+=['-headers',hdr]
        try:
            r=subprocess.run(args+['-i',url],capture_output=True,text=True,timeout=45)
        except Exception:return None
        found={}
        # ffprobe orders csv fields alphabetically ("h264,video"), so parse by value, not index.
        for line in (r.stdout or '').splitlines():
            parts=[x.strip() for x in line.split(',') if x.strip()]
            kind=next((i for i,x in enumerate(parts) if x in ('video','audio')),None)
            if kind is None or len(parts)<2:continue
            name=next((x for i,x in enumerate(parts) if i!=kind),'')
            if name and not found.get(parts[kind]):found[parts[kind]]=name
        return found if found.get('video') else None
    @staticmethod
    def _source_key(c):
        return '|'.join([str(c.get('quality_name') or ''), str(c.get('media') or ''),
                         str(c.get('codec') or ''), str(c.get('resolution') or '')])
    @staticmethod
    def _source_pin(c):
        c=c or {}
        return '|'.join([str(c.get('quality_name') or c.get('label') or '').strip().lower(),
                         str(c.get('width') or ''),str(c.get('height') or ''),str(c.get('media') or '')])
    @staticmethod
    def _source_pixels(c):
        try:return max(0,int((c or {}).get('width') or 0))*max(0,int((c or {}).get('height') or 0))
        except (TypeError,ValueError):return 0
    @staticmethod
    def _codec_family(c):
        text=(str((c or {}).get('codec') or '')+' '+str((c or {}).get('label') or '')).lower()
        if any(x in text for x in ('h265','hevc','hvc1','265')):return 'h265'
        if any(x in text for x in ('h264','avc','264')):return 'h264'
        return ''
    @staticmethod
    def _source_brief(c):
        return str(c.get('brief') or c.get('label') or 'source')
    def mark_unstable(self,user,candidate,why=''):
        key=self._source_key(candidate)
        self._unstable.setdefault(user,set()).add(key)
        self.log(user,'[SOURCE] @%s source %s unstable%s'%(user,self._source_brief(candidate),(' — '+why) if why else ''))
    def _refresh_flv(self,user,current=None):
        """Splice a fresh same-codec FLV into the existing FFmpeg/RTMP publisher.

        Prefer a fresh URL for the pinned rendition. If TikTok still returns the exact stalled
        URL, fall down to the nearest lower rendition instead of freezing viewers or reopening
        YouTube. After a long stable interval, a later natural refresh may restore the preferred
        rendition. HLS and H.264↔H.265 changes cannot be spliced into this open FFmpeg map.
        """
        # A normal CDN EOF is not evidence that its signed URL expired. The manager
        # already refreshes live observations continuously. Try a recent verified same-codec
        # source first instead of blocking this publisher on 20s metadata requests while
        # YouTube starves. Stale/absent/incompatible snapshots still force a fresh lookup.
        obs=None
        held=self._held.get(user)
        family=self._codec_family(current)
        if held and self.hold_seconds>0 and time.monotonic()-held[0]<=min(45.0,self.hold_seconds):
            cached=held[1] or {}
            if cached.get('status')=='live' and any(
                    c.get('url') and c.get('media')!='hls' and
                    (not family or self._codec_family(c)==family)
                    for c in self.video_sources(cached.get('sources') or [])):
                obs=cached
        if obs is None:
            self._held.pop(user, None)
            self._skip_hold.add(user)
            try:
                obs=self._observe(user, force=True, bypass_throttle=True, allow_hold=False)
            except Exception:
                return None
        if (obs or {}).get('status')!='live':
            return None
        # We are already inside a three-second source gap. Probing every rendition serially can
        # add 15–60 seconds of black screen; the relay opens the selected URL immediately anyway.
        self._skip_probe_once[user]=True
        ordered=self._select_source(user, obs) or []
        family=self._codec_family(current)
        if family:
            ordered=[c for c in ordered if self._codec_family(c)==family]
            if not ordered:
                self.log(user,'[SOURCE] لا نُدخل تبدل H.264/H.265 في خريطة FFmpeg مفتوحة؛ ننتظر نفس الترميز')
                return None
        flv=[c for c in ordered if c.get('media')!='hls' and c.get('url')]
        if not flv:return None
        pin=self._source_pin(current)
        if not pin.strip('|'):pin=self._rendition_pin.get(user) or ''
        now=time.monotonic();state=self._quality_fallback.get(user) or {}
        try:upgrade_after=max(60.0,float(os.getenv('YOUTUBE_SOURCE_UPGRADE_SECONDS','300')))
        except (TypeError,ValueError):upgrade_after=300.0

        # Restore quality only while we already have to refresh a source. Deliberately do not
        # close a healthy lower feed just to gain pixels: continuity has priority over sharpness.
        if state and now-float(state.get('since') or now)>=upgrade_after:
            better=[c for c in flv if self._source_pin(c)==state.get('preferred_pin')]
            if better:
                chosen=better[0];self._quality_fallback.pop(user,None)
                self._rendition_pin[user]=self._source_pin(chosen)
                log_event(user,'SOURCE_CHANGE',{'reason':'stable_quality_restore',
                    'old_quality':str((current or {}).get('quality_name') or ''),
                    'new_quality':str(chosen.get('quality_name') or ''),
                    'old_width':(current or {}).get('width'),'old_height':(current or {}).get('height'),
                    'new_width':chosen.get('width'),'new_height':chosen.get('height'),
                    'codec':self._codec_family(chosen),'outbound_rtmp_reused':True})
                return chosen

        same=[c for c in flv if self._source_pin(c)==pin] if pin.strip('|') else []
        current_url=str((current or {}).get('url') or '')
        fresh_same=[c for c in same if str(c.get('url') or '')!=current_url]
        if fresh_same:
            chosen=fresh_same[0];self._rendition_pin[user]=self._source_pin(chosen)
            return chosen

        # The pinned URL itself is still the one that just stopped producing bytes. Choose the
        # best same-codec rendition that is no larger; only use a larger one when nothing else
        # exists, because some moving picture is safer than a dead publisher.
        alternatives=[c for c in flv if self._source_pin(c)!=pin]
        pixels=self._source_pixels(current)
        lower=[c for c in alternatives if not pixels or (self._source_pixels(c) and self._source_pixels(c)<pixels)]
        chosen=(lower or alternatives or same)[0] if (lower or alternatives or same) else None
        if not chosen:return None
        chosen_pin=self._source_pin(chosen)
        if chosen_pin!=pin:
            self._quality_fallback[user]={'preferred_pin':state.get('preferred_pin') or pin,
                                          'since':state.get('since') or now}
            self._rendition_pin[user]=chosen_pin
            log_event(user,'SOURCE_CHANGE',{'reason':'stalled_rendition_fallback',
                'old_quality':str((current or {}).get('quality_name') or ''),
                'new_quality':str(chosen.get('quality_name') or ''),
                'old_width':(current or {}).get('width'),'old_height':(current or {}).get('height'),
                'new_width':chosen.get('width'),'new_height':chosen.get('height'),
                'codec':self._codec_family(chosen),'outbound_rtmp_reused':True})
            self.log(user,'[SOURCE] المصدر المثبت صامت؛ هبوط إلى %s داخل جلسة يوتيوب نفسها'%self._source_brief(chosen))
        return chosen
    def _select_source(self,user,obs):
        """All relayable renditions, stable first. Never drop a working lower-quality source."""
        candidates=self.video_sources(obs.get('sources') or [])
        if not candidates:return []
        bad=self._unstable.get(user) or set()
        preferred=[];demoted=[]
        for c in candidates:
            (demoted if self._source_key(c) in bad else preferred).append(c)
        if int(self.starve.get(user) or 0) >= 1:
            _alt = next((c for c in preferred if c.get('media') != 'flv'), None)
            if not _alt:
                _alt = next((c for c in demoted if c.get('media') != 'flv'), None)
                if _alt:
                    demoted.remove(_alt)
            if _alt:
                if _alt in preferred: preferred.remove(_alt)
                preferred.insert(0, _alt)
                self.log(user, '[WATCHDOG] @%s FLV starved; trying fallback %s'%(user,str(_alt.get('media') or 'alt').upper()))
        ordered=preferred+demoted
        self.log(user,'[SOURCE] @%s selecting source (%d candidates)'%(user,len(ordered)))
        if self._skip_probe_once.pop(user, False):
            # After a stall, HTTP probe of every rendition took ~15s of relays=0 (measured).
            return [{**c,'user':user} for c in ordered]
        usable=[]
        for c in ordered:
            tagged={**c,'user':user}
            try:
                probed=self.probe(user,c)
                if probed:
                    if isinstance(probed,dict):
                        try:w,h=int(probed.get('width') or 0),int(probed.get('height') or 0)
                        except (TypeError,ValueError):w=h=0
                        if w>=32 and h>=32:
                            # Keep the rendition label/pin unchanged; these fields describe the
                            # actual decoder record and are used only for the constant canvas.
                            tagged['probed_width'],tagged['probed_height']=w,h
                            tagged['probed_codec']=str(probed.get('codec') or '')
                            try:declared=(int(c.get('width') or 0),int(c.get('height') or 0))
                            except (TypeError,ValueError):declared=(0,0)
                            if declared!=(w,h):
                                self.log(user,'[SOURCE] FLV config %sx%s يخالف وصف المرشح %sx%s؛ سيُثبَّت الخرج على المقاس الحقيقي'%(
                                    w,h,declared[0],declared[1]))
                    usable.append(tagged)
            except Exception as e:
                self._probe_note=self.safe_error(e)
                continue
        if not usable:
            self._probe_note='فحص كل المرشحين فشل؛ سيُجرَّب التتابع على أي حال'
            usable=[{**c,'user':user} for c in ordered]
        if usable:
            self.log(user,'[SOURCE] @%s selected %s'%(user,self._source_brief(usable[0])))
        return usable
    def _republish_allowed(self,key,entry):
        """True when the earlier broadcast of this very session is over (so re-publishing is right)."""
        if not self._history_on_channel(entry,self.journal.read().get('channel')):return True
        if time.time()-float(entry.get('ended_at') or 0)<float(os.getenv('YOUTUBE_REPUBLISH_AFTER','120')):
            return False                     # too soon: the old session may still be settling
        bid=entry.get('broadcast_id')
        if not bid:return True
        try:item=self.remote('liveBroadcasts',bid)
        except Exception:return False        # cannot verify: never risk a duplicate broadcast
        if not item:return True
        life=((item.get('status') or {}).get('lifeCycleStatus') or '')
        return life not in ('live','liveStarting','testing')

    def _resume_archived_event(self,user,obs,entry):
        """Re-open the journal event when YouTube is still live but FFmpeg is gone.

        History + enableAutoStop=false is a deadlock: the broadcast stays live,
        _republish_allowed refuses a second event, and nobody reattaches a publisher.
        Restore the same broadcast_id so the watch URL does not change.
        """
        if not self._history_on_channel(entry,self.journal.read().get('channel')):return False
        if not obs.get('room_id'):return False
        key=user+':'+str(obs.get('room_id') or '')
        if self.journal.read()['events'].get(key):
            return True
        bid=entry.get('broadcast_id')
        if not bid:return False
        try:item=self.remote('liveBroadcasts',bid)
        except Exception:return False
        if not item:return False
        life=((item.get('status') or {}).get('lifeCycleStatus') or '')
        if life in ('complete','revoked',''):
            return False
        stream_id=(self.journal.read()['streams'].get(user) or {}).get('id')
        bound_id=((item.get('contentDetails') or {}).get('boundStreamId') or '')
        if bound_id and stream_id and bound_id!=stream_id:
            return False
        if bound_id and not stream_id:
            return False
        desc=(item.get('snippet') or {}).get('description') or ''
        marker=''
        for line in desc.splitlines():
            s=line.strip()
            if s and ('-EVENT-' in s or '守護コード' in s):
                marker=s;break
        if not marker:
            marker=self.event_marker()
        bound=bool((item.get('contentDetails') or {}).get('boundStreamId'))
        title=(item.get('snippet') or {}).get('title') or entry.get('title') or user
        privacy=((item.get('status') or {}).get('privacyStatus') or 'public')
        ev={'username':user,'room_id':obs.get('room_id') or '','session_key':key,'marker':marker,
            'nickname':entry.get('nickname') or user,'live_title':'','title':title,'description':desc,
            'privacy':privacy,'created_at':time.time(),'note':'استئناف الإرسال على نفس حدث يوتيوب',
            'adult_only':self._adult_account(user),'broadcast_id':bid,'create_pending':False,
            'phase':'live' if life=='live' else ('bound' if bound else 'created'),
            'bound':bound,'was_live':life=='live','closing':False,'last_poll':0,
            'offline_since':None,'offline_count':0,'youtube_status':life,
            'start_window_since':0,'start_restarts':0,
            'resume_trusted':True}
        def change(d):
            d['events'][key]=ev
            d['history']=[h for h in d['history'] if h.get('session_key')!=key
                          or not self._history_on_channel(h,d.get('channel'))]
        self.journal.change(change)
        try:self.ensure_stream(user)
        except Exception as e:
            self.log(user,self.safe_error(e))
        self.log(user,'[RELAY] @%s resume same YouTube event after sender loss'%user)
        return True

    def _event_owns_ingest(self,key,ev,remote):
        """False (and archive locally) when this journal event is bound to another account's stream."""
        stream_id=(self.journal.read()['streams'].get(ev.get('username')) or {}).get('id')
        bound=((remote or {}).get('contentDetails') or {}).get('boundStreamId')
        if not stream_id or not bound or bound==stream_id:
            return True
        self.log(ev.get('username') or 'system',
                 '[RELAY] @%s event bound to another ingest; drop local copy, leave remote'%ev.get('username'))
        self.archive_event(key,'wrong_stream')
        return False

    def _find_open_broadcast(self,user):
        """A live/testing YouTube broadcast still bound to this account's stream."""
        stream_id=(self.journal.read()['streams'].get(user) or {}).get('id')
        # Without this user's own liveStream id, the first active broadcast on the
        # *channel* would match (another broadcaster, or another Space on the same
        # OAuth). That mixed two publishers onto one ingest. No id => do not resume.
        if not stream_id:
            return None
        try:
            items=self.api.items('liveBroadcasts',{
                'part':'id,snippet,status,contentDetails','broadcastStatus':'active','broadcastType':'all','maxResults':50})
        except Exception as e:
            self.log(user,'[RELAY] list active broadcasts failed: '+self.safe_error(e)[:120])
            return None
        open_life=('live','liveStarting','testing','ready')
        for i in items or []:
            life=((i.get('status') or {}).get('lifeCycleStatus') or '')
            if life not in open_life:
                continue
            bound=(i.get('contentDetails') or {}).get('boundStreamId')
            if bound!=stream_id:
                continue
            return i
        return None

    def nudge_live(self,user,obs):
        """Open or resume a YouTube event from an observation the monitor already has.

        The manager tick used to re-read TikTok and sometimes get offline while
        /health already showed LIVE with sources — then it waited forever.
        """
        if not obs or obs.get('status')!='live' or not obs.get('room_id'):
            return False
        if not self.video_sources(obs.get('sources') or []):
            return False
        with self.operations:
            d=self.journal.read()
            if not d.get('enabled'):
                return False
            if any(e.get('username')==user for e in d['events'].values()):
                return False
            if self.max_events>0 and len(d['events'])>=self.max_events:
                return False
            key=user+':'+str(obs['room_id'])
            entry=self._history_entry(key,d)
            if entry is not None:
                if not self._republish_allowed(key,entry):
                    if self._resume_archived_event(user,obs,entry):
                        return True
                    self._forget_history(key)
                    self.log(user,'[RELAY] @%s archived YouTube event not resumable; opening a new event'%user)
                else:
                    self._forget_history(key)
            found=self._find_open_broadcast(user)
            if found:
                fake={'broadcast_id':found.get('id'),'nickname':user,
                      'title':((found.get('snippet') or {}).get('title') or user)}
                if self._resume_archived_event(user,obs,fake):
                    return True
            try:
                self.ensure_stream(user)
                ok=bool(self.open_event(user,obs))
                if ok:
                    self.log(user,'[RELAY] @%s YouTube event opened from monitor LIVE'%user)
                return ok
            except Exception as e:
                self.log(user,self.safe_error(e))
                return False

    def _log_throttled(self,user,msg,every=120):
        # نفس فلسفة كتم السبام في app.py لكن للإمساك بالمصدر القديم: الرسالة المتطابقة
        # للحساب نفسه تُكتب مرة كل «every» ثانية يليها عدد ما كُتم — نوافذ الحرمان الطويلة
        # كانت تُغرق السجل بسطر كل ~33 ث (12 سطرًا في نافذة واحدة مرصودة).
        now=time.monotonic()
        # العمر داخل الرسالة يتغير كل استدعاء (100s⇒133s) فلا يكفي مقارنة السلسلة:
        # المفتاح هو الرسالة بعد تسوية كل الأرقام إلى N.
        key=''.join(ch if not ch.isdigit() else 'N' for ch in msg)
        st=self._hold_notes.get(user)
        if st and st[0]==key and now-st[1]<every:
            st[2]+=1;return
        out=msg+((' (كُتمت %d رسالة مطابقة خلال آخر %d ث)'%(st[2],every)) if st and st[2] else '')
        self._hold_notes[user]=[key,now,0]
        self.log(user,out)
    def _skip_note(self,user,text):
        # Log each distinct reason once per account: silence is what makes this class of
        # problem undiagnosable.
        last=getattr(self,'_skip_last',None) or {}
        if last.get(user)==text:return
        last[user]=text;self._skip_last=last;self.log(user,text)

    def _broadcast_open(self,key,ev):
        """True when YouTube still holds this broadcast open (so a re-attached encoder resumes
        the *same* watch URL instead of YouTube handing us a new one). The answer only changes
        when YouTube archives the broadcast, which takes minutes, so it is verified at most once
        per YOUTUBE_RESUME_CHECK seconds to stay inside the quota budget."""
        if not self.reuse or not ev.get('bound') or not ev.get('broadcast_id'):return False
        now=time.time()
        if now-float(ev.get('resume_check_at') or 0)<self.resume_check:return bool(ev.get('resume_ok'))
        try:item=self.remote('liveBroadcasts',ev['broadcast_id'])
        except Exception:
            # A transport error is not a verdict on the broadcast: keep the last known answer
            # (bounded anyway by YOUTUBE_REUSE_IDLE) instead of ending a resumable broadcast.
            self.event_update(key,resume_check_at=now)
            return bool(ev.get('resume_ok'))
        life=((item or {}).get('status') or {}).get('lifeCycleStatus') or ''
        ok=bool(item) and life not in ('complete','revoked')
        self.event_update(key,resume_check_at=now,resume_ok=ok,youtube_status=life or ev.get('youtube_status'))
        return ok

    # ---------- main loop ----------
    def tick(self):
        d=self.journal.read()
        accounts=list(self.accounts())
        # Destinations are in-memory but keyed by username forever: drop the ones whose
        # account was removed from the app, otherwise a deleted broadcaster leaks its
        # ingest URL+key here for the life of the process (and a re-added name could
        # inherit a stale destination if its reusable stream was replaced).
        for stale in [u for u in self.destinations if u not in accounts]:
            self.destinations.pop(stale,None)
        # Senders are keyed by session and normally stopped by finish_event. An event that was
        # archived on another path would leave its thread (and its FFmpeg child) behind forever.
        for stale in [k for k in self.senders if k not in d['events']]:
            if not self.senders[stale]['thread'].is_alive() and not self.senders[stale]['sender'].alive():
                self.senders.pop(stale,None)
        # 1) Close events that must close (user stop, disable, account removed).
        for key,ev in list(d['events'].items()):
            if ev.get('closing') or not d['enabled'] or ev['username'] not in accounts:
                try:self.finish_event(key)
                except Exception as e:self._event_error(key,e)
        d=self.journal.read()
        if not d['enabled']:
            self.set_status('تعطيل الأتمتة وإنهاء الأحداث الجارية' if d['events'] else 'الأتمتة معطلة')
            return
        # 2) Discover new live sessions, one event per account, up to the concurrency cap.
        cap=self.max_events;active=len(d['events']);capped=False
        for user in accounts:
            if cap>0 and active>=cap:capped=True;break
            if any(e['username']==user for e in d['events'].values()):continue
            # رفض الهوية (توكن منتهٍ) لا يُعالَج بوتيرة الرصد: كل دورة كانت تضرب تيك توك
            # برفض مؤكد (~10/د على خمسة حسابات) وتُغرق السجل حتى وهو مكبوت. إيقاف لكل
            # حساب بمقدار YOUTUBE_AUTH_PAUSE_SECONDS، يُمسح فورًا عند أول استجابة ليست
            # رفض هوية — فتأخر التقاط جلسة بعد تجديد التوكن لا يتجاوز الإيقاف نفسه.
            _ap=float(self.auth_pause.get(user) or 0)
            if _ap and time.monotonic()<_ap:continue
            try:obs=self._observe(user)
            except Exception as e:
                _err=self.safe_error(e)
                if 'رفض الجلسة' in _err:self.auth_pause[user]=time.monotonic()+float(os.getenv('YOUTUBE_AUTH_PAUSE_SECONDS','90'))
                else:self.auth_pause.pop(user,None)
                self._skip_note(user,'[MONITOR] تعذر رصد الجلسة: '+_err);continue
            self.auth_pause.pop(user,None)
            if obs['status']!='live':
                # هذا هو المسار الوحيد الذي كان بلا أثر في السجل — وهو نفسه المسار الذي
                # تخفي به تيك توك غرفةً حيّة عن IP مركز بيانات (قياس 12:15: الحساب حيّ
                # من مصدر محايد والـSpace صمت تام). سطر عند تغيّر الحالة فقط، لا عند كل دورة.
                if self.last_seen_status.get(user)!='offline':
                    self.log(user,'[MONITOR] تيك توك يقول إن الحساب غير مباشر الآن')
                self.last_seen_status[user]='offline'
                continue
            self.last_seen_status[user]=obs['status']
            key=user+':'+obs['room_id']
            if key in d['events']:continue
            entry=self._history_entry(key,d)
            if entry is not None:
                # The history entry stops a *duplicate* broadcast of one session. It must not
                # keep a broadcaster off the air after the earlier broadcast died: an app
                # restart archives the event while the streamer is still live, and the stream
                # then never returns to YouTube.
                if not self._republish_allowed(key,entry):
                    if self._resume_archived_event(user,obs,entry):
                        active+=1
                        continue
                    # Resume failed (API error, missing marker). Do not leave TikTok LIVE
                    # with no publisher: drop the history lock and open a new event.
                    self._forget_history(key)
                    self.log(user,'[RELAY] @%s archived YouTube event not resumable; opening a new event'%user)
                else:
                    self._forget_history(key)
                    self.log(user,'بثّ سابق لنفس الجلسة انتهى؛ نعيد نشر الجلسة الحالية على يوتيوب')
            # Fast confirmation: one extra fresh read in this same cycle (no extra interval).
            try:
                extra=self._observe(user,force=True,bypass_throttle=True)
            except Exception:
                extra=None
            if extra and extra.get('status')=='live' and extra.get('room_id')==obs.get('room_id'):
                obs=extra
            elif extra and extra.get('status')!='live':
                self.log(user,'[MONITOR] @%s LIVE candidate dropped (not confirmed)'%user)
                continue
            candidates=self.video_sources(obs['sources'])
            if not candidates:
                self._skip_note(user,'لا روابط فيديو متاحة لهذه الجلسة');continue
            # Do not HTTP-probe here: a 8–20s probe per rendition blocked every other
            # broadcaster's tick. sender_loop probes/selects in that account's thread.
            try:
                self._last_obs={'username':user,'room_id':obs.get('room_id')}
                found=self._find_open_broadcast(user)
                if found:
                    fake={'broadcast_id':found.get('id'),'nickname':user,
                          'title':((found.get('snippet') or {}).get('title') or user)}
                    if self._resume_archived_event(user,obs,fake):
                        active+=1
                        continue
                self.ensure_stream(user)
                if self.open_event(user,obs):active+=1
            except Exception as e:
                _e=e
                # 403 من يوتيوب (سقف البث/الصلاحية) ليست خطأً عابرًا: حدث مفتوح في planned
                # بلا مفتاح يعني مقعدًا محروقًا من السقف وحالة مربكة على اللوحة. ملاحظة صريحة
                # للمشغّل + إنهاء بنظام — والمذيع يُلتقط من جديد بحدث جديد في الدورة التالية.
                if isinstance(e,APIError) and e.status==403:
                    _lo=getattr(self,'_last_obs',{}) or {}
                    self._youtube_rejected(user,str(_lo.get('room_id') or next((ev.get('room_id') for ev in self.journal.read()['events'].values() if ev.get('username')==user),'')),e.reason)
                else:
                    self.log(user,self.safe_error(e))
        # 3) Drive every open event independently.
        for key in list(self.journal.read()['events'].keys()):
            try:self.drive_event(key)
            except APIError as e:
                # نفس معالج رفض 403: حالة الإنتاج 20:09 — الحدث planned بلا broadcast_id
                # وPOST liveBroadcasts يُرفض كل دورة مسح (سقف/صلاحية) بلا أي إغلاق.
                if getattr(e,'status',0)==403:
                    _ev=self.journal.read()['events'].get(key) or {}
                    self._youtube_rejected(str(_ev.get('username') or key),_ev.get('room_id'),getattr(e,'reason',''))
                else:self._event_error(key,e)
            except Exception as e:self._event_error(key,e)
        d=self.journal.read()
        if capped:self.set_status('بلغنا الحد الأقصى للأحداث المتزامنة ('+str(cap)+')؛ حسابات إضافية تنتظر فراغها')
        elif d['events']:self.set_status(str(len(d['events']))+' حدث/أحداث يوتيوب جارية')
        else:self.set_status('انتظار بث قابل للإرسال من الحسابات المفعلة')
    def no_source_wait(self,key,user,obs):
        """تصرّف الجلسة المباشرة التي لم تُرجع تيك توك مرشّحًا لها.

        هذه الجملة — «الجلسة مستمرة؛ انتظار المصدر المحدد للجودة» — كانت تتجمّد عليها
        البثوث عند الدخول في جولة PK أو الخروج منها: الاستجابة اللحظية لتيك توك بلا
        stream blocks، فنقرأ كاش الرصد (15ث) وننتظر دورة المشغّل كاملة (30ث) قبل أن
        نرى المصدر الجديد. هنا نقفز فوق الكاش برصدٍ طازج فورًا، ونعيد المحاولة بنافذة
        مقصّرة (YOUTUBE_SOURCE_RETRY / YOUTUBE_START_RETRY)، ولا ننهي حدث مذيعٍ متصل
        لأجل انتظار مصدر — الرابط لا يتغيّر ويوتيوب يبقى مستقبِلًا. يُرجع الرصد المستخدم
        (طازجًا إن ظهر مصدر) ليكمل drive_event بلا return.
        """
        ev=self.journal.read()['events'].get(key)
        if not ev:return obs
        if ev['was_live']:
            self.event_note(key,'لا مرشّحات من تيك توك الآن؛ رصد طازج وإعادة محاولة كل %dث — البث على يوتيوب مستمر'%self.source_retry)
            fresh=self._observe(user,force=True)
            if self.video_sources(fresh.get('sources') or []):
                self.log(user,'[LIVE] عاد مصدر تيك توك بعد لحظة الجولة؛ نُعيد ربط الإرسال')
                self.event_update(key,source_try_at=time.time(),resume_check_at=0,
                    note='ظهر مصدر تيك توك؛ نُعيد ربط الإرسال في الدورة التالية')
                return fresh
            return obs
        if time.time()-float(ev.get('created_at') or 0)>int(os.getenv('YOUTUBE_START_TIMEOUT','900')):
            self.event_update(key,closing=True);self.finish_event(key);return obs
        wait=max(5,int(os.getenv('YOUTUBE_START_RETRY',str(self.source_retry))))
        if time.time()-float(ev.get('source_try_at') or 0)>=wait:
            self.event_update(key,source_try_at=time.time())
            try:
                fresh=self._observe(user,force=True)
            except Exception as e:
                self.event_note(key,'لا مرشّحات بعد؛ رصد تيك توك فشل — '+self.safe_error(e)[:120]);return obs
            if self.video_sources(fresh.get('sources') or []):
                self.event_update(key,resume_check_at=0,note='ظهر مصدر تيك توك؛ نُعيد المحاولة في الدورة التالية')
                self.log(user,'ظهر مصدر بعد الانتظار (كان الحدث معلّقًا على «انتظار المصدر»)')
                return fresh
        self.event_note(key,'الجلسة مستمرة؛ انتظار المصدر المحدد للجودة (محاولة كل %dث)'%wait)
        return obs

    def drive_event(self,key):
        ev=self.journal.read()['events'].get(key)
        if not ev or ev.get('closing'):return
        user=ev['username']
        attention=self.needs_attention(key)
        allow_hold=user not in self._skip_hold
        entry=self.senders.get(key)
        pushing=False
        try:
            if entry and entry.get('sender'):
                pushing=bool(entry['sender'].alive())
                age=float((entry['sender'].snapshot() or {}).get('source_age') or 0)
                if age>=12:allow_hold=False
        except Exception:
            pushing=False
        obs=self._observe(user,force=attention or not allow_hold,bypass_throttle=attention,allow_hold=allow_hold)
        if obs['status']=='offline':
            ev=self.journal.read()['events'].get(key)
            if not ev:return
            count=int(ev.get('offline_count') or 0)+1;since=ev.get('offline_since') or time.time()
            self.event_update(key,offline_count=count,offline_since=since)
            gone=time.time()-float(since)
            # Do not kill FFmpeg on the first offline blip: YouTube then shows a loading
            # spinner until the next sender start (measured on strongarmor: 35s silence +
            # pid restart). Confirm with count+grace, then stop.
            if count>=2 and gone>=self.end_grace:
                if key not in self._offline_logged:
                    self._offline_logged.add(key)
                    self.log(user, '[OFFLINE] تيك توك أغلق الجلسة؛ أُوقف الإرسال ويُبقى الحدث للمراقبة')
                self.log(user,'[RELAY] @%s stopping (TikTok LIVE ended)'%user)
                self._unstable.pop(user,None)
                self._rendition_pin.pop(user,None)
                self._quality_fallback.pop(user,None)
                self._sender_sticky.pop(user,None)
                self._sender_gop.pop(user,None)
                self._sender_pending.pop(user,None)
                self._live_confirm.pop(user,None)
                self.finish_event(key)
                self.log(user,'[CLEANUP] @%s complete'%user)
                self.log(user,'[MONITOR] @%s waiting'%user)
            else:
                self.event_note(key,'تأكيد انتهاء جلسة تيك توك؛ مهلة قبل إنهاء يوتيوب')
                if pushing:
                    self.log(user,'[MONITOR] @%s TikTok offline blip; keep FFmpeg until confirmed'%user)
                else:
                    self.log(user,'[MONITOR] @%s TikTok offline; FFmpeg already idle — wait confirm'%user)
            return
        if obs['status']!='live':raise RuntimeError('حالة تيك توك غير مؤكدة؛ لا ننهي الحدث بسبب خطأ رصد')
        self._offline_logged.discard(key)        # عاد المصدر: يُسمح بوسم انتقال جديد عند الإغلاق التالي
        if obs['room_id']!=ev['room_id']:
            # The broadcaster restarted the stream: TikTok hands out a new room id. If YouTube
            # still holds our broadcast open we keep it and only move the encoder to the new
            # source, so the watch URL does not change. Otherwise the old path applies.
            # was_live is set a full poll after YouTube confirms 'live'; a rotation during that
            # window used to close the event outright (and closing it mid-PK means the viewers
            # lose the stream for good). A healthy running sender is just as good a proof that
            # this is the same ongoing show, so accept either.
            running=self.senders.get(key) is not None and self.senders[key]['thread'].is_alive()
            if (ev.get('was_live') or running) and self._broadcast_open(key,ev):
                self.stop_sender(key)
                self.event_update(key,room_id=obs['room_id'],reused=int(ev.get('reused') or 0)+1,
                    reuse_from=ev['room_id'],resume_check_at=0,
                    note='انتقلت جلسة تيك توك إلى غرفة جديدة؛ نُبقي نفس حدث يوتيوب ونعيد ربط الإرسال')
                self.log(user,'انتقلت جلسة تيك توك إلى غرفة جديدة ('+str(obs['room_id'])+' ← '+str(ev['room_id'])+')؛ نُبقي نفس حدث يوتيوب '+str(ev.get('broadcast_id')))
                ev=self.journal.read()['events'].get(key)
                if not ev:return
            else:
                self.event_update(key,closing=True);self.finish_event(key);return
        self.event_update(key,offline_since=None,offline_count=0)
        # FIX C: clear sticky transient error note once TikTok is reachable again (recovery)
        # Without this the 'التوقف عن الإنشاء لحماية الأحداث' message stayed 40 min.
        if self.is_fault_note(ev.get('note')):
            self._clear_stale_error_note(key)
            ev=self.journal.read()['events'].get(key)
            if not ev:return
        if not self.video_sources(obs['sources']):
            obs=self.no_source_wait(key,user,obs)
            if not self.video_sources(obs['sources']):return

        if user not in self.destinations:
            self.ensure_stream(user)
            # recovery: stream succeeded after transient failure -> clear sticky note
            ev=self.journal.read()['events'].get(key)
            if ev and self.is_fault_note(ev.get('note')):
                self._clear_stale_error_note(key)
                ev=self.journal.read()['events'].get(key)
        if not ev.get('bound'):
            remote=self.ensure_broadcast(key)
            if not remote:self.archive_event(key,'missing');return
            ev=self.journal.read()['events'].get(key)
            if not ev or not ev.get('bound'):
                return
            if not self._event_owns_ingest(key,ev,remote):
                return
            # FIX C: successful bind after transient TLS failure should clear the stuck note
            if self.is_fault_note(ev.get('note')):
                self._clear_stale_error_note(key)
                ev=self.journal.read()['events'].get(key)
            # FIX B: do NOT start sender here unconditionally. Fall through to gated check below
            # which verifies YouTube lifecycle is ready/testing/live. This prevents the 187 storm
            # that was caused by pushing to RTMPS before ingest existed (5:22 late, 116s waste).

        # ---------- gated sender start (FIX B) ----------
        ev=self.journal.read()['events'].get(key)
        if not ev or not ev.get('broadcast_id') or not ev.get('bound'):
            return
        # Respect 45s poll interval for quota, but also gate sender on lifecycle status
        # If we have a cached youtube_status we can gate without an extra API call
        needs_poll = time.time()-float(ev.get('last_poll') or 0) >= 45
        if needs_poll:
            self.event_update(key,last_poll=time.time())
            remote=self.remote('liveBroadcasts',ev['broadcast_id'])
            if not remote:
                self.event_update(key,closing=True);self.finish_event(key);return
            if not ev.get('resume_trusted') and ev['marker'] not in remote.get('snippet',{}).get('description','').splitlines():
                raise RuntimeError('تغيرت علامة الحدث؛ توقف آمن دون تعديل أحداث أخرى')
            if not self._event_owns_ingest(key,ev,remote):
                return
            life=remote.get('status',{}).get('lifeCycleStatus');self.event_update(key,youtube_status=life)
            ev=self.journal.read()['events'].get(key)
            # FIX C: successful remote fetch means transport recovered -> clear stuck error
            if self.is_fault_note(ev.get('note')):
                self._clear_stale_error_note(key)
                ev=self.journal.read()['events'].get(key)
        else:
            # Use cached status to gate sender without burning quota
            life=ev.get('youtube_status')
            # If status unknown or stale 'created', fetch once to avoid wrong gate
            if not life or life == 'created':
                remote=self.remote('liveBroadcasts',ev['broadcast_id'])
                if not remote:
                    self.event_update(key,closing=True);self.finish_event(key);return
                life=remote.get('status',{}).get('lifeCycleStatus');self.event_update(key,youtube_status=life)
                ev=self.journal.read()['events'].get(key)
                if self.is_fault_note(ev.get('note')):
                    self._clear_stale_error_note(key)
                    ev=self.journal.read()['events'].get(key)
            else:
                remote=None

        if life in ('complete','revoked'):
            self.event_update(key,closing=True);self.finish_event(key);return
        if life=='live':
            if not ev['was_live']:
                self.event_update(key,was_live=True,phase='live')
                self.log(user,'[LIVE] يوتيوب أكد أن الحدث مباشر: '+ev['broadcast_id'])
            if ev.get('start_window_since') or ev.get('start_restarts'):
                if int(ev.get('start_restarts') or 0)>0:
                    self.log(user,'[START-RECOVERY] أكد يوتيوب بدء الحدث بعد %d إعادة تشغيل للإرسال'
                                  %int(ev.get('start_restarts') or 0))
                    log_event(user,'START_CONFIRMED_AFTER_RECOVERY',
                              {'attempts':int(ev.get('start_restarts') or 0)})
                self.event_update(key,start_window_since=0,start_restarts=0)
            if str(ev.get('note') or '').startswith('يوتيوب يُكمل مرحلة بدء الحدث'):
                self.event_note(key,'')
            # Now safe to ensure sender is running; viewer already watching
            self.start_sender(key)
            self.stream_health(key,user,ev)
            return

        if life in ('liveStarting','testStarting'):
            # YouTube completes this transition only while ingest stays active. Stopping
            # FFmpeg here created a deadlock: liveStarting -> stop -> no frames -> never live.
            # Resume/keep the SAME owned publisher and poll; do not repeat transition POSTs
            # or apply the pre-start timeout to an already accepted transition.
            self.start_sender(key)
            self.event_update(key,phase='starting')
            _cur=self.journal.read()['events'].get(key) or {}
            if not str(_cur.get('note') or '').startswith('أُعيد تشغيل الإرسال'):
                self.event_note(key,'يوتيوب يُكمل مرحلة بدء الحدث؛ نُبقي الإرسال حتى تأكيد الحالة المباشرة')
            self.stream_health(key,user,ev)
            self._start_supervision(key,user,ev,life)
            return

        # life is expected to be 'ready' or 'testing' for a newly bound event
        if life not in ('ready','testing'):
            # 'created' etc. -> ingest not yet receivable, don't push (prevents 187)
            if life == 'created':
                self.event_note(key,'تم ربط الحدث؛ انتظار جاهزية الاستقبال قبل الإرسال')
            else:
                self.event_note(key,'انتظار تأكيد استقبال يوتيوب قبل بدء الحدث')
            self.stop_sender(key)
            return

        # life is ready/testing -> we need to push so streamStatus becomes active, then transition
        self.start_sender(key)
        self._start_supervision(key,user,ev,life)

        # Transition to live if YouTube already sees an active stream
        # Only when we did a full poll; otherwise defer transition to next poll
        if needs_poll:
            stream_id=(self.journal.read()['streams'].get(user) or {}).get('id')
            stream=self.remote('liveStreams',stream_id) if stream_id else None
            if stream and stream.get('status',{}).get('streamStatus')=='active' and life in ('ready','testing'):
                self.api.call('liveBroadcasts/transition','POST',{'part':'id,status','id':ev['broadcast_id'],'broadcastStatus':'live'})
                self.event_update(key,phase='starting');self.event_note(key,'يوتيوب يستقبل؛ طُلب بدء الحدث للعامة حسب الخصوصية')
            elif time.time()-ev['created_at']>int(os.getenv('YOUTUBE_START_TIMEOUT','900')) and not ev['was_live']:
                self.event_update(key,closing=True);self.finish_event(key)
            else:
                # keep waiting note, but ensure error note is cleared
                if self.is_fault_note(ev.get('note')):
                    self.event_update(key, note='انتظار تأكيد استقبال يوتيوب قبل بدء الحدث')
                elif not ev.get('note'):
                    self.event_note(key,'انتظار تأكيد استقبال يوتيوب قبل بدء الحدث')
    def stream_health(self,key,user,ev):
        """Read YouTube's own verdict on the inbound stream. The Live Streaming API reports
        exactly why viewers buffer (videoIngestionStarved), why the picture can be rejected
        (videoResolutionUnsupported / videoCodec) and why playback stalls (gopSizeLong /
        openGop). Surfacing it replaces guesswork with ground truth. Polled on a slower
        cadence than the life-cycle check so it stays inside the quota budget."""
        interval=max(15,int(os.getenv('YOUTUBE_HEALTH_INTERVAL','20')))
        if time.time()-float(ev.get('last_health') or 0)<interval:return
        stream_id=(self.journal.read()['streams'].get(user) or {}).get('id')
        if not stream_id:return
        self.event_update(key,last_health=time.time())
        stream=self.remote('liveStreams',stream_id)
        if not stream:return
        health=stream.get('status',{}).get('healthStatus') or {}
        issues=[]
        for i in (health.get('configurationIssues') or []):
            sev=i.get('severity','')
            if sev in ('warning','error'):
                issues.append('%s [%s] %s'%(i.get('type',''),sev,i.get('reason','')))
        text=' | '.join(issues)
        prev=ev.get('last_issues')
        status=str(health.get('status') or '')
        log_event(user,'YOUTUBE_HEALTH',{'status':status or 'unknown','issues':issues,
                                         'issue_count':len(issues)})
        _health_entry=self.senders.get(key)
        _health_sender=_health_entry['sender'] if _health_entry and _health_entry.get('sender') else None
        if _health_sender is not None and getattr(_health_sender,'telemetry_key',None):
            telemetry_event(_health_sender.telemetry_key,user,'YOUTUBE_HEALTH',{
                'status':status or 'unknown','issues':issues,'issue_count':len(issues)},
                dedupe_key='youtube_health')
        self.event_update(key,youtube_health=status,youtube_issues=text,last_issues=text)
        if text and text!=prev:
            self.log(user,'يوتيوب يشخّص البث: '+text)
        # Mode governor: transcoding is prescribed only for faults it can
        # actually repair.  GOP/codec/resolution faults and a noData that
        # persists while source bytes demonstrably flow are format faults.
        # videoIngestionStarved on its own is *data hunger* — re-encoding a
        # starved source cannot invent data and, measured live, it saturated
        # the CPU and made the starvation worse.  The one starved exception
        # is a copy whose declared picture is far larger than its declared
        # bitrate can feed (a 1440-class signal at 720-class bitrate): a
        # capped constant canvas repairs exactly that mismatch.
        # Per-sender only; does not restart the Space or other publishers.
        blob=(text+' '+status).lower()
        gop_bad=any(k in blob for k in ('gopsizelong','gopsizeover','opengop'))
        format_bad=gop_bad or any(k in blob for k in (
            'videocodec','videodecoder','videoresolution','resolutionunsupported',
            'codecunsupported','unsupportedcodec','unsupportedresolution'))
        nodata=status.lower()=='nodata'
        starved=any(k in blob for k in ('videoingestionstarved','videooutputlow','videobitratelow'))
        entry=self.senders.get(key)
        sender=entry['sender'] if entry and entry.get('thread') and entry['thread'].is_alive() else None
        if sender and (format_bad or nodata or starved):
            snap=sender.snapshot() or {}
            out=float(snap.get('output_seconds') or 0)
            mode=(snap.get('send_mode') or sender.send_mode() or '')
            if out>=20 and mode in ('','auto','copy') and not sender.sticky_mode:
                source_flowing=float(snap.get('source_bytes') or 0)>0
                oversized_copy=False
                if starved and not format_bad:
                    cand=getattr(sender,'current_candidate',None) or {}
                    try:
                        w=int(cand.get('width') or 0);h=int(cand.get('height') or 0)
                        rate=float(cand.get('bitrate') or 0)
                    except (TypeError,ValueError):
                        w=h=0;rate=0.0
                    oversized_copy=bool(w and h and max(w,h)>=1440 and 0<rate<3000)
                if format_bad or (nodata and source_flowing) or oversized_copy:
                    sender.request_sticky('matchgop', user, 'YouTube %s (out=%.0fs copy not ingesting for viewers)'%(status or text[:40], out))
    def run_manager(self):
        checked=False
        last_tick=0.0
        try:
            while not self.manager_stop.is_set():
                delay=self.scan
                try:
                    now=time.monotonic()
                    with self.operations:
                        if not checked:self.check_channel();checked=True
                        if now-last_tick>=self.scan:
                            self.tick()
                            last_tick=now
                        # Run the fast watchdog after *every* manager pass.  Previously the
                        # normal sleep landed exactly on the next scan, so this `else` branch
                        # was skipped forever when a supervisor thread lived but its FFmpeg
                        # child had died.  The event then remained live/noData indefinitely.
                        self.restart_dead_senders()
                        # مكنسة الخمول: بلا بث لفترة مستمرة تُصفَّر بقايا التكيّف
                        # المتراكمة مرة واحدة، والرصد نفسه لا يتوقف أبدًا (24/7).
                        # أي فشل فيها لا يجوز أن يقتل المدير فيُبتلع بصمت تشغيلي.
                        try:self.idle_housekeeping()
                        except Exception:pass
                    d=self.journal.read()
                    if not d['enabled'] and not d['events']:self.set_status('الأتمتة معطلة؛ لا إرسال ولا إنشاء أحداث')
                    def _dead_sender(e):
                        th=e.get('thread');snd=e.get('sender')
                        try:ff=bool(snd and snd.alive())
                        except Exception:ff=False
                        return not (th and th.is_alive() and ff)
                    dead=any(_dead_sender(e) for e in list(self.senders.values()))
                    remain=self.scan-(time.monotonic()-last_tick)
                    delay=2.0 if dead else max(1.0, min(self.scan, remain if remain>0 else self.scan))
                except Exception as e:
                    text=self.safe_error(e)
                    if not isinstance(e,(APIError,RuntimeError,ValueError)):text+=' ('+type(e).__name__+')'
                    self.set_status(text)
                    if text!=self.last_logged:self.log('youtube',text);self.last_logged=text
                    if isinstance(e,APIError) and (e.status in (401,403,429) or e.reason=='invalid_grant'):delay=300
                    else:delay=60
                self.manager_stop.wait(delay)
        finally:
            for key in list(self.senders):self.stop_sender(key)
            self.set_status('مدير الأحداث متوقف؛ حالة الجلسات محفوظة')
