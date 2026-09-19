"""One managed YouTube event per live TikTok session, several events at the same time.
Each event carries the name/title/hashtags of the TikTok account it relays, and each
account gets its own reusable ingestion stream so concurrent events never mix.
Fail closed on ambiguous remote creates."""
import os, re, threading, time, uuid
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from urllib.parse import urlparse
from curl_cffi import requests
from relay import Sender
from flv_bridge import FormatChanged, TimebaseReset
from youtube_api import GoogleAPI, Journal, APIError

class ManagedYouTube:
    def __init__(self,ffmpeg,observe,log,accounts,path,headers_for=None):
        self.ffmpeg=ffmpeg;self.observe=observe;self.log=log;self.accounts=accounts
        self.headers_for=headers_for or (lambda user:{})
        self.journal=Journal(path);self.api=GoogleAPI(self.journal)
        self.operations=threading.RLock()
        self.manager_thread=None;self.manager_stop=threading.Event()
        self.senders={}      # session_key -> {'thread','stop','sender'}
        self.destinations={} # username -> rtmps url (in-memory only, never persisted)
        self.scan=max(15,int(os.getenv('YOUTUBE_SCAN_SECONDS','30')))
        self.end_grace=max(30,int(os.getenv('YOUTUBE_END_GRACE','90')))
        # Reuse one YouTube broadcast when TikTok moves the streamer to a new session. The stream
        # key is persistent (isReusable) and the broadcast is created with enableAutoStop=false,
        # so the broadcast stays resumable and the watch URL does not change. YOUTUBE_REUSE_IDLE
        # is how long a broadcast with no source at all is held open before it is ended cleanly.
        self.reuse=str(os.getenv('YOUTUBE_REUSE_BROADCAST','1')).strip().lower() not in ('0','false','off','no')
        self.reuse_idle=max(120,int(os.getenv('YOUTUBE_REUSE_IDLE','600')))
        self.resume_check=max(30,int(os.getenv('YOUTUBE_RESUME_CHECK','60')))
        self.max_events=max(1,int(os.getenv('YOUTUBE_MAX_EVENTS','3')))
        self.last_logged=None;self.status_text='متوقف'
    def marker(self):return 'QUSAI-AUTO-'+self.journal.read()['instance']
    @staticmethod
    def video_sources(sources):
        mode=os.getenv('YOUTUBE_VIDEO_MODE','original').strip().lower()
        if mode=='h264':return [s for s in sources if any(c in s['label'].lower() for c in ('h264','avc'))]
        if mode!='original':raise RuntimeError('YOUTUBE_VIDEO_MODE يجب أن يكون original أو h264')
        supported=[s for s in sources if any(c in s['label'].lower() for c in ('h264','avc','h265','hevc'))]
        # Strict top source: no silent quality downgrade in original mode.
        return supported[:1]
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
        if isinstance(e,(APIError,RuntimeError,ValueError)):return str(e)
        # Keep the message generic (no raw network/traceback text can leak), but name the
        # exception class. Without it a KeyError from a stale saved template is
        # indistinguishable from any other internal fault and cannot be diagnosed.
        return 'خطأ داخلي في إدارة يوتيوب؛ التوقف عن الإنشاء لحماية الأحداث ('+type(e).__name__+')'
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
        note=ev.get('note') or ''
        if note and ('حماية الأحداث' in note or 'خطأ داخلي' in note or 'networkOrInvalidResponse' in note):
            self.event_update(key, note='')

    # ---------- channel / settings ----------
    def check_channel(self):
        result=self.api.call('channels',params={'part':'id,snippet','mine':'true'})
        channels=result.get('items',[])
        if len(channels)!=1:raise RuntimeError('لم نجد قناة واحدة مفوضة؛ أعد OAuth واختر قناة يوتيوب الصحيحة')
        channel={'id':channels[0]['id'],'title':channels[0]['snippet']['title']}
        old=self.journal.read()['channel']
        if old and old['id']!=channel['id']:raise RuntimeError('القناة المفوضة تغيرت؛ توقف آمن لحماية أحداث القناة السابقة')
        self.journal.change(lambda d:d.update(channel=channel))
        return channel
    def check(self):
        with self.operations:return self.check_channel()
    def settings(self,values):
        with self.operations:
            d=self.journal.read()
            if d['enabled'] or d['events']:
                raise ValueError('عطّل الأتمتة وانتظر إغلاق الأحداث قبل تعديل قوالب الأحداث')
            clean={k:str(values.get(k,'')).strip() for k in ('name','privacy','title','description')}
            if clean['privacy'] not in ('public','unlisted','private'):raise ValueError('خصوصية غير صالحة')
            if len(clean['name'])>80:raise ValueError('الاسم الاحتياطي حتى 80 حرفًا (الاسم الفعلي يُجلب من حساب تيك توك)')
            test={'name':'فلان','title':'بث تجريبي','hashtags':'#تجربة','date':'11-09-2026','time':'16:30:00','username':'example','room_id':'123',
                  'nickname':'فلان','live_title':'بث تجريبي'}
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
            events.append({'username':ev['username'],'nickname':ev.get('nickname',''),'room_id':ev['room_id'],
                'title':ev['title'],'phase':ev.get('phase'),'youtube_status':ev.get('youtube_status'),
                'closing':bool(ev.get('closing')),'broadcast_id':ev['broadcast_id'],'note':ev.get('note',''),
                'status':s.get('status',''),'source':s.get('source',''),'output_seconds':s.get('output_seconds',0),
                # YouTube's own verdict on the inbound stream, so the UI can show why
                # viewers buffer instead of us guessing at the cause.
                'youtube_health':ev.get('youtube_health',''),'youtube_issues':ev.get('youtube_issues','')})
        # Effective ingestion mode, including the automatic anti-flap fallback, so the
        # UI can show whether the constant-canvas protection has kicked in.
        try:
            probe_sender=Sender(self.ffmpeg,self.log,self.headers_for)
            send_mode=probe_sender.send_mode()
        except Exception:
            send_mode=os.getenv('YOUTUBE_SEND_MODE','copy')
        return {'status':self.status_text,'automatic':d['enabled'],'events':events,
                'video_mode':os.getenv('YOUTUBE_VIDEO_MODE','original'),'configured':self.api.configured(),
                'send_mode':send_mode,
                'watched_accounts':list(self.accounts()),'channel':d['channel'],'settings':d['settings'],
                'budget':d['budget'],'history_count':len(d['history']),'max_events':self.max_events}

    # ---------- enable / disable / lifecycle ----------
    def enable(self,expected_channel):
        if os.getenv('YOUTUBE_VIDEO_MODE','original').strip().lower() not in ('original','h264'):raise ValueError('YOUTUBE_VIDEO_MODE يجب أن يكون original أو h264')
        with self.operations:
            if not self.api.configured():raise ValueError('أسرار OAuth الثلاثة غير مكتملة')
            channel=self.check_channel()
            if not expected_channel or expected_channel!=channel['id']:raise ValueError('افحص الربط وأكّد القناة الصحيحة قبل التفعيل')
            if any(e.get('closing') for e in self.journal.read()['events'].values()):
                raise ValueError('توجد أحداث قيد الإنهاء؛ انتظر اكتمال تنظيفها')
            self.journal.change(lambda d:d.update(enabled=True));self.launch()
    def disable(self):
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
        self.manager_stop.set()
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
        stream=self.remote('liveStreams',self.journal.read()['streams'][user]['id'])
        if not stream or not any(m in stream.get('snippet',{}).get('description','').splitlines() for m in markers):
            raise RuntimeError('مصدر التطبيق مفقود أو هويته تغيرت؛ لا ننشئ مفاتيح بديلة تلقائيًا')
        ingest=stream.get('cdn',{}).get('ingestionInfo',{});key=ingest.get('streamName')
        secure=ingest.get('rtmpsIngestionAddress')
        if not secure:
            # YouTube's secure endpoint; streamName remains in memory only.
            secure='rtmps://a.rtmps.youtube.com:443/live2'
        p=urlparse(secure)
        if p.scheme!='rtmps' or not p.hostname or not p.hostname.endswith('.youtube.com') or not key:
            raise RuntimeError('لم يُرجع يوتيوب عنوان إرسال آمنًا صالحًا')
        self.destinations[user]=secure.rstrip('/')+'/'+key
        return stream

    # ---------- events ----------
    def open_event(self,user,observation):
        d=self.journal.read();key=user+':'+observation['room_id']
        if key in d['events'] or any(h['session_key']==key for h in d['history']):return False
        dt=datetime.now(ZoneInfo('Asia/Baghdad'));settings=d['settings']
        nickname=str(observation.get('nickname') or '').strip()
        live_title=str(observation.get('live_title') or '').strip()
        name=nickname or user
        title_value=live_title or (name+' — بث مباشر')
        hashtags=self.extract_hashtags(live_title)
        values={'name':name,'title':title_value,'hashtags':hashtags,'date':dt.strftime('%d-%m-%Y'),
                'time':dt.strftime('%H:%M:%S'),'username':user,'room_id':observation['room_id'],
                # Legacy aliases. Journals written by older builds keep their saved
                # templates, and those used {nickname}/{live_title}. Without these the
                # format() below raises KeyError, which safe_error() masks into a generic
                # "internal error" — so no event is ever created and nothing goes to air.
                'nickname':name,'live_title':live_title}
        title=settings['title'].format(**values)[:100];marker=self.marker()+'-EVENT-'+uuid.uuid4().hex
        desc=self.description_with_links(settings['description'].format(**values)[:4400],user,hashtags)+'\n\n'+marker
        ev={'username':user,'room_id':observation['room_id'],'session_key':key,'marker':marker,
            'nickname':name,'live_title':live_title,'title':title,'description':desc,
            'privacy':settings['privacy'],'created_at':time.time(),'note':'',
            'broadcast_id':None,'create_pending':False,'phase':'planned','bound':False,'was_live':False,
            'closing':False,'last_poll':0,'offline_since':None,'offline_count':0}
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
                    'status':{'privacyStatus':ev['privacy']},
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
        if ev['marker'] not in remote.get('snippet',{}).get('description','').splitlines():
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
        def change(d):
            ev=d['events'].pop(key,None)
            if ev is None:return
            d['history'].append({'session_key':ev['session_key'],'broadcast_id':ev['broadcast_id'],
                'title':ev['title'],'username':ev['username'],'nickname':ev.get('nickname','')})
            d['history'][-1].update(outcome=outcome,ended_at=time.time())
        self.journal.change(change)
        self.stop_sender(key)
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
        if ev['marker'] not in remote.get('snippet',{}).get('description','').splitlines():
            raise RuntimeError('لا يمكن إنهاء حدث لا يحمل علامة هذه الجلسة')
        status=remote.get('status',{}).get('lifeCycleStatus')
        if status in ('complete','revoked'):
            self.archive_event(key,status);return True
        if status in ('live','testing'):
            self.api.call('liveBroadcasts/transition','POST',{'part':'id,status','id':ev['broadcast_id'],'broadcastStatus':'complete'})
            self.event_note(key,'طلب إنهاء الحدث أُرسل؛ التحقق من اكتماله');return False
        # Never delete an event which actually started, even if local state missed the transition.
        if status in ('created','ready') and not ev['was_live'] and not remote.get('snippet',{}).get('actualStartTime'):
            self.api.call('liveBroadcasts','DELETE',{'id':ev['broadcast_id']})
            self.archive_event(key,'empty_deleted');return True
        self.event_note(key,'انتظار اكتمال انتقال حالة الحدث قبل إنهائه');return False

    # ---------- senders ----------
    def start_sender(self,key):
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
        destination=self.destinations.get(ev['username'])
        if not destination:raise RuntimeError('عنوان إرسال الحدث غير مهيأ')
        stop=threading.Event();sender=Sender(self.ffmpeg,self.log,self.headers_for)
        thread=threading.Thread(target=self.sender_loop,
            args=(key,ev['username'],ev['room_id'],destination,stop,sender),daemon=True)
        self.senders[key]={'thread':thread,'stop':stop,'sender':sender}
        thread.start()
    def stop_sender(self,key):
        entry=self.senders.get(key)
        if not entry:return True
        entry['stop'].set()
        entry['sender'].terminate()
        if entry['thread'].is_alive():
            entry['thread'].join(timeout=3)
            if entry['thread'].is_alive():return False
        self.senders.pop(key,None)
        return True
    def sender_loop(self,key,user,room_id,destination,stop,sender):
        restart_at=0.0
        while not stop.is_set():
            try:
                obs=self.observe(user)
                if obs['status']!='live' or obs['room_id']!=room_id:return
                sources=self.video_sources(obs['sources'])
                for candidate in sources:
                    if stop.is_set():return
                    try:
                        if sender.send(user,candidate,destination,stop):break
                    except TimebaseReset:
                        # The source restarted its clock (TikTok CDN edge switch / stream restart).
                        # Keeping the session would repeat the last frames and drop about half the
                        # audio packets; a fresh session is the only fix. Measured in the lab:
                        # 566/1130 audio packets lost without this, 1132/1130 with it.
                        self.log(user,'أعاد مصدر تيك توك تعيين طوابع الزمن؛ فتح جلسة إرسال جديدة لتفادي تكرار الصورة وضياع الصوت')
                        restart_at=time.monotonic();break
                    except FormatChanged:
                        # Source resolution/layout changed (PK round started or ended, app
                        # resumed). Reconnect straight away so YouTube re-detects the new size.
                        sender.note_format_change()
                        self.log(user,'تغيرت أبعاد صورة المصدر أثناء البث؛ إعادة الاتصال فورًا بمقاس جديد')
                        restart_at=time.monotonic();break
                    except Exception:self.log(user,'تعثر إرسال الفيديو؛ نفس الحدث سيُستخدم')
            except Exception:self.log(user,'تعذر تحديث مصدر الإرسال؛ لا ننشئ حدثًا إضافيًا')
            # Skip the idle wait right after a resolution change; otherwise keep polling.
            if restart_at and time.monotonic()-restart_at<30:restart_at=0.0;continue
            stop.wait(15)
    def probe(self,user,candidate):
        # Check a readable FLV header before creating any public scheduled event.
        r=requests.get(candidate['url'],impersonate='chrome',
            headers={'Referer':'https://www.tiktok.com/',**self.headers_for(user)},stream=True,timeout=20)
        try:
            r.raise_for_status();prefix=b''
            for chunk in r.iter_content():
                prefix+=chunk
                if len(prefix)>=3:return prefix[:3]==b'FLV'
            return False
        finally:r.close()
    def _probe_ok(self,user,candidate):
        # Why the probe failed matters: a blocked CDN edge, an expired URL and a non-FLV
        # answer all look identical from the outside, and without the reason the account
        # is skipped in silence (which is how a live stream ends up never broadcast).
        try:
            ok=self.probe(user,candidate)
            self._probe_note='' if ok else 'الرابط لا يبدأ بترويسة FLV'
            return ok
        except Exception as e:
            self._probe_note=self.safe_error(e);return False

    def _republish_allowed(self,key,entry):
        """True when the earlier broadcast of this very session is over (so re-publishing is right)."""
        if time.time()-float(entry.get('ended_at') or 0)<float(os.getenv('YOUTUBE_REPUBLISH_AFTER','120')):
            return False                     # too soon: the old session may still be settling
        bid=entry.get('broadcast_id')
        if not bid:return True
        try:item=self.remote('liveBroadcasts',bid)
        except Exception:return False        # cannot verify: never risk a duplicate broadcast
        if not item:return True
        life=((item.get('status') or {}).get('lifeCycleStatus') or '')
        return life not in ('live','liveStarting','testing')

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
            if active>=cap:capped=True;break
            if any(e['username']==user for e in d['events'].values()):continue
            try:obs=self.observe(user)
            except Exception as e:
                self._skip_note(user,'تعذر رصد الجلسة: '+self.safe_error(e));continue
            if obs['status']!='live':continue
            key=user+':'+obs['room_id']
            if key in d['events']:continue
            entry=next((h for h in d['history'] if h.get('session_key')==key),None)
            if entry is not None:
                # The history entry stops a *duplicate* broadcast of one session. It must not
                # keep a broadcaster off the air after the earlier broadcast died: an app
                # restart archives the event while the streamer is still live, and the stream
                # then never returns to YouTube.
                if not self._republish_allowed(key,entry):
                    self._skip_note(user,'هذه الجلسة نُشرت سابقًا وبثّها السابق ما زال قائمًا؛ لا نكررها');continue
                self.journal.change(lambda dd:dd.update(history=[h for h in dd['history'] if h.get('session_key')!=key]))
                self.log(user,'بثّ سابق لنفس الجلسة انتهى؛ نعيد نشر الجلسة الحالية على يوتيوب')
            candidates=self.video_sources(obs['sources'])
            if not candidates:
                self._skip_note(user,'لا روابط فيديو متاحة لهذه الجلسة');continue
            if not any(self._probe_ok(user,c) for c in candidates):
                self._skip_note(user,'فحص رابط الفيديو فشل: '+str(getattr(self,'_probe_note','') or 'بلا تفاصيل'));continue
            try:
                self.ensure_stream(user)
                if self.open_event(user,obs):active+=1
            except Exception as e:self.log(user,self.safe_error(e))
        # 3) Drive every open event independently.
        for key in list(self.journal.read()['events'].keys()):
            try:self.drive_event(key)
            except Exception as e:self._event_error(key,e)
        d=self.journal.read()
        if capped:self.set_status('بلغنا الحد الأقصى للأحداث المتزامنة ('+str(cap)+')؛ حسابات إضافية تنتظر فراغها')
        elif d['events']:self.set_status(str(len(d['events']))+' حدث/أحداث يوتيوب جارية')
        else:self.set_status('انتظار بث قابل للإرسال من الحسابات المفعلة')
    def drive_event(self,key):
        ev=self.journal.read()['events'].get(key)
        if not ev or ev.get('closing'):return
        user=ev['username']
        obs=self.observe(user)
        if obs['status']=='offline':
            self.stop_sender(key)
            ev=self.journal.read()['events'].get(key)
            if not ev:return
            count=int(ev.get('offline_count') or 0)+1;since=ev.get('offline_since') or time.time()
            self.event_update(key,offline_count=count,offline_since=since)
            gone=time.time()-float(since)
            # Reuse mode: a broadcast which already went live stays open (enableAutoStop=false)
            # so the streamer can come back — same session or a brand new one — on the same URL.
            # The old 90s rule still closes broadcasts YouTube has already archived, or ones that
            # were never public, and YOUTUBE_REUSE_IDLE keeps a sourceless event from lingering.
            if ev.get('was_live') and gone<self.reuse_idle and self._broadcast_open(key,ev):
                self.event_note(key,'المذيع غير متصل؛ نُبقي الحدث والرابط لإعادة الربط ('+str(int(max(0,self.reuse_idle-gone)//60))+' دقيقة متبقية)')
                return
            if count>=2 and gone>=self.end_grace:self.finish_event(key)
            else:self.event_note(key,'تأكيد انتهاء جلسة تيك توك؛ مهلة قبل إنهاء يوتيوب')
            return
        if obs['status']!='live':raise RuntimeError('حالة تيك توك غير مؤكدة؛ لا ننهي الحدث بسبب خطأ رصد')
        if obs['room_id']!=ev['room_id']:
            # The broadcaster restarted the stream: TikTok hands out a new room id. If YouTube
            # still holds our broadcast open we keep it and only move the encoder to the new
            # source, so the watch URL does not change. Otherwise the old path applies.
            if ev.get('was_live') and self._broadcast_open(key,ev):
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
        if ev.get('note') and ('حماية الأحداث' in ev['note'] or 'خطأ داخلي' in ev['note'] or 'networkOrInvalidResponse' in ev['note']):
            self._clear_stale_error_note(key)
            ev=self.journal.read()['events'].get(key)
            if not ev:return
        if not self.video_sources(obs['sources']):
            if not ev['was_live'] and time.time()-ev['created_at']>int(os.getenv('YOUTUBE_START_TIMEOUT','900')):
                self.event_update(key,closing=True);self.finish_event(key)
            else:self.event_note(key,'الجلسة مستمرة؛ انتظار المصدر المحدد للجودة')
            return
        if user not in self.destinations:
            self.ensure_stream(user)
            # recovery: stream succeeded after transient failure -> clear sticky note
            ev=self.journal.read()['events'].get(key)
            if ev and ev.get('note') and ('حماية الأحداث' in ev['note'] or 'خطأ داخلي' in ev['note']):
                self._clear_stale_error_note(key)
                ev=self.journal.read()['events'].get(key)
        if not ev.get('bound'):
            remote=self.ensure_broadcast(key)
            if not remote:self.archive_event(key,'missing');return
            ev=self.journal.read()['events'].get(key)
            if not ev or not ev.get('bound'):
                return
            # FIX C: successful bind after transient TLS failure should clear the stuck note
            if ev.get('note') and ('حماية الأحداث' in ev['note'] or 'خطأ داخلي' in ev['note']):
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
            if ev['marker'] not in remote.get('snippet',{}).get('description','').splitlines():
                raise RuntimeError('تغيرت علامة الحدث؛ توقف آمن دون تعديل أحداث أخرى')
            life=remote.get('status',{}).get('lifeCycleStatus');self.event_update(key,youtube_status=life)
            ev=self.journal.read()['events'].get(key)
            # FIX C: successful remote fetch means transport recovered -> clear stuck error
            if ev.get('note') and ('حماية الأحداث' in ev['note'] or 'خطأ داخلي' in ev['note'] or 'network' in ev['note']):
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
                if ev.get('note') and ('حماية الأحداث' in ev['note'] or 'خطأ داخلي' in ev['note']):
                    self._clear_stale_error_note(key)
                    ev=self.journal.read()['events'].get(key)
            else:
                remote=None

        if life in ('complete','revoked'):
            self.event_update(key,closing=True);self.finish_event(key);return
        if life=='live':
            if not ev['was_live']:
                self.event_update(key,was_live=True,phase='live')
                self.log(user,'يوتيوب أكد أن الحدث مباشر: '+ev['broadcast_id'])
            # Now safe to ensure sender is running; viewer already watching
            self.start_sender(key)
            self.stream_health(key,user,ev)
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
                if ev.get('note') and ('حماية الأحداث' in ev['note'] or 'خطأ داخلي' in ev['note']):
                    self.event_update(key, note='انتظار تأكيد استقبال يوتيوب قبل بدء الحدث')
                elif not ev.get('note'):
                    self.event_note(key,'انتظار تأكيد استقبال يوتيوب قبل بدء الحدث')
    def stream_health(self,key,user,ev):
        """Read YouTube's own verdict on the inbound stream. The Live Streaming API reports
        exactly why viewers buffer (videoIngestionStarved), why the picture can be rejected
        (videoResolutionUnsupported / videoCodec) and why playback stalls (gopSizeLong /
        openGop). Surfacing it replaces guesswork with ground truth. Polled on a slower
        cadence than the life-cycle check so it stays inside the quota budget."""
        interval=max(60,int(os.getenv('YOUTUBE_HEALTH_INTERVAL','180')))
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
        self.event_update(key,youtube_health=health.get('status',''),youtube_issues=text,last_issues=text)
        if text and text!=prev:
            self.log(user,'يوتيوب يشخّص البث: '+text)
    def run_manager(self):
        checked=False
        try:
            while not self.manager_stop.is_set():
                delay=self.scan
                try:
                    with self.operations:
                        if not checked:self.check_channel();checked=True
                        self.tick()
                    d=self.journal.read()
                    if not d['enabled'] and not d['events']:self.set_status('الأتمتة معطلة؛ لا إرسال ولا إنشاء أحداث')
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
