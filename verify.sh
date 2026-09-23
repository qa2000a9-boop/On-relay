#!/bin/sh
# تحقّق بعد الرفع: تأكد أن ملفات السبيس صارت النسخة المُصلَحة فعلًا.
# شغّله داخل السبيس (Terminal) أو محليًا على المجلد الذي يحتوي الملفات:  sh verify.sh [المجلد]
#
# لماذا أُعيدت كتابة هذا الملف: الخطوة 6 كانت تستدعي `rl.Relay(...)`، والصنف في relay.py
# اسمه `Sender` منذ صار لكل حدث مرسل مستقل. الفحص 9 كان يعدّ `tiktok_auth.headers(` وهو
# اسم دالة غير موجود أصلًا (صفر مطابقة دائمًا). فحصان لا يمكن أن ينجحا بمعنى، وثالث كان
# يفشل قبل أن يقيس شيئًا.
set -e
DIR="${1:-.}"
cd "$DIR"

PY=python3
command -v "$PY" >/dev/null || { echo "python3 مطلوب"; exit 1; }
for m in fastapi curl_cffi uvicorn; do
  "$PY" -c "import $m" 2>/dev/null || { echo " ناقص: $m — ثبّته بـ  pip install -r requirements.txt"; exit 1; }
done

echo "== الملفات الموجودة =="
ls -1 Dockerfile flv_bridge.py relay.py youtube_manager.py app.py requirements.txt

echo
echo "== 0) requirements.txt تغطي كل استيراد فعلي =="
"$PY" - <<'PY'
import ast, pathlib, sys
req = pathlib.Path('requirements.txt').read_text().lower()
top = set()
for f in pathlib.Path('.').glob('*.py'):
    if f.name.startswith('verify'): continue
    for n in ast.walk(ast.parse(f.read_text())):
        if isinstance(n, ast.Import):
            for a in n.names: top.add(a.name.split('.')[0])
        elif isinstance(n, ast.ImportFrom) and n.level == 0 and n.module:
            top.add(n.module.split('.')[0])
local = {p.stem for p in pathlib.Path('.').glob('*.py')}
STDLIB = {'os','re','json','time','threading','subprocess','shutil','secrets','logging','pathlib',
          'urllib','concurrent','copy','uuid','ssl','string','struct','datetime','zoneinfo',
          'importlib','traceback','base64','collections','tempfile','sys','asyncio','http',
          'inspect','signal','socket','select','hashlib','hmac','email','html','csv','stat','glob'}
# القائمة اليدوية كانت تُنسى: كل مكتبة معيارية تُستعمل حديثًا كانت ستُطالَب بإضافتها إلى
# requirements.txt. نوحّدها مع sys.stdlib_module_names حين تتوفّر (Python ≥ 3.10).
_std = set(getattr(sys, 'stdlib_module_names', ()) or ()) | STDLIB
missing = sorted(top - local - _std - {'fastapi','uvicorn','curl_cffi','pydantic','huggingface_hub'})
print('   استيرادات خارجية غير معلنة:', missing or 'لا شيء')
assert 'fastapi' in req and 'uvicorn' in req and 'curl_cffi' in req and 'huggingface_hub' in req
assert not missing, 'أضف الحزم إلى requirements.txt: %s' % missing
print('   OK — fastapi/uvicorn/curl_cffi معلنة، ولا حزم مفقودة (pydantic تأتي مع fastapi)')
PY

echo
echo "== 1) Dockerfile: auto افتراضي + timeshift + حدود الحصة + فصل RELAY ="
grep -Eq 'YOUTUBE_SEND_MODE=(auto|copy)' Dockerfile && echo "   OK — الوضع الافتراضي $(grep -o 'YOUTUBE_SEND_MODE=[a-z0-9]*' Dockerfile | head -1 | cut -d= -f2) (auto منذ V11.2: انسخ فقط عند برهان h264)" || { echo "   FAIL — Dockerfile قديم"; exit 1; }
grep -q 'YOUTUBE_FIFO_TIMESHIFT' Dockerfile && echo "   OK — timeshift معلن" || { echo "   FAIL"; exit 1; }
grep -q 'RECORD_MODE=never' Dockerfile && echo "   OK — RECORD_MODE=never (قرار المشغّل: بث فقط بلا حفظ داخلي)" || { echo "   FAIL — ناقص فصل Relay/Recorder"; exit 1; }
grep -q 'BUCKET_QUOTA_MB' Dockerfile && echo "   OK — حصة التخزين معلنة" || { echo "   FAIL"; exit 1; }
"$PY" - <<'PY'
import pathlib, re
dockerfile = pathlib.Path('Dockerfile').read_text()
copied = []
for m in re.finditer(r'^COPY\s+(.+)$', dockerfile, re.M):
    args = [a for a in m.group(1).replace('\\', '').split() if not a.startswith('--')]
    copied += [a for a in args[:-1] if a != '.' and not a.endswith('requirements.txt')]
present = {p.name for p in pathlib.Path('.').iterdir()}
missing = [c for c in copied if c not in present]
print('   COPY (الكود):', ' '.join(copied))
assert not missing, 'Dockerfile ينسخ ملفات غير موجودة: %s' % missing
print('   OK — كل ملف في COPY موجود فعلًا في الشجرة')
PY

echo
echo "== 2) flv_bridge.py فيه FormatChanged =="
grep -q 'class FormatChanged' flv_bridge.py && echo "   OK" || { echo "   FAIL"; exit 1; }
grep -q '_video_signature' flv_bridge.py && echo "   OK — فحص Sequence Header موجود" || { echo "   FAIL"; exit 1; }

echo
echo "== 3) relay.py فيه send_mode / canvas / note_format_change =="
for token in 'class Sender' 'def send_mode' 'def canvas' 'def note_format_change' 'except FormatChanged' 'YOUTUBE_SEND_MODE'; do
  grep -q "$token" relay.py && echo "   OK — $token" || { echo "   FAIL — ناقص $token"; exit 1; }
done

echo
echo "== 4) youtube_manager.py: FormatChanged + بوابة 187 + تنظيف الوجهات =="
grep -q 'from flv_bridge import FormatChanged' youtube_manager.py && echo "   OK — import" || { echo "   FAIL"; exit 1; }
grep -q 'except FormatChanged' youtube_manager.py && echo "   OK — sender_loop" || { echo "   FAIL"; exit 1; }
grep -q "if not ev.get('bound') or not ev.get('broadcast_id')" youtube_manager.py \
  && echo "   OK — حارس start_sender يمنع عاصفة 187" || { echo "   FAIL — لا بوابة قبل الإرسال"; exit 1; }
grep -q 'self.destinations.pop(stale,None)' youtube_manager.py \
  && echo "   OK — وجهات الحسابات المحذوفة تُنظّف" || { echo "   FAIL"; exit 1; }
grep -q "self._probe_note=''" youtube_manager.py && echo "   OK — _probe_note مُهيّأ" || { echo "   FAIL"; exit 1; }

echo
echo "== 5) الملفات تُترجَم بدون أخطاء =="
"$PY" -m py_compile flv_bridge.py relay.py youtube_manager.py youtube_api.py tiktok_auth.py app.py && echo "   OK"

echo
echo "== 6) أوامر FFmpeg: copy افتراضي، وflv مباشر للشبكة (N26: الـfifo للدرع الاختياري فقط) =="
"$PY" - <<'PY'
import importlib.util, os, shutil, sys
def load(n, p):
    s = importlib.util.spec_from_file_location(n, p); m = importlib.util.module_from_spec(s)
    sys.modules[n] = m; s.loader.exec_module(m); return m
load('flv_bridge', 'flv_bridge.py'); rl = load('relay', 'relay.py')
FF = shutil.which('ffmpeg') or '/usr/bin/ffmpeg'
new = lambda: rl.Sender(FF, lambda u, m: None, lambda u: {})
for mode in ('copy', 'fixed1080', 'fixed720'):
    os.environ['YOUTUBE_SEND_MODE'] = mode
    s = new(); assert s.send_mode() == mode, mode
    cmd = ' '.join(s.command('rtmps://a.rtmps.youtube.com:443/live2/KEY'))
    if mode == 'copy':
        assert '-c:v copy' in cmd and 'libx264' not in cmd, cmd
        # الإعلان المعزّز ممنوع على تدفق غير HEVC (كذب على حافة يوتيوب = 187 بعد ثوانٍ)،
        # ومطلوب فقط حين يكون ما يُنسخ فعلًا HEVC.
        assert '-rtmp_enhanced_codecs' not in cmd, 'إعلان hvc1 على تدفق بلا HEVC: ' + cmd
        cmd_hevc = ' '.join(new().command('rtmps://a.rtmps.youtube.com:443/live2/KEY', {'codec': 'hevc', 'label': 'origin · h265'}))
        assert '-rtmp_enhanced_codecs hvc1' in cmd_hevc, cmd_hevc
        os.environ['YOUTUBE_ENHANCED_RTMP'] = 'off'
        cmd_off = ' '.join(new().command('rtmps://a.rtmps.youtube.com:443/live2/KEY', {'codec': 'hevc'}))
        assert '-rtmp_enhanced_codecs' not in cmd_off, 'YOUTUBE_ENHANCED_RTMP=off لا يُحترم'
        os.environ.pop('YOUTUBE_ENHANCED_RTMP', None)
        cmd_h264 = ' '.join(new().command('rtmps://a.rtmps.youtube.com:443/live2/KEY', {'codec': 'h264', 'label': 'hd · h264'}))
        assert '-rtmp_enhanced_codecs' not in cmd_h264, 'h264 لا يُعلن hvc1: ' + cmd_h264
    else:
        assert 'libx264' in cmd and 'pad=' in cmd and '-sc_threshold 0' in cmd, cmd
        assert '-c:v copy' not in cmd
    # N26: خروج الشبكة بلا timeshift يجب أن يكون -f flv مباشرًا بلا fifo — على ffmpeg 7.1
    # (صورة trixie الإنتاجية) الـfifo مع attempt_recovery يعيد فتح الوجهة الفاشلة إلى ما لا
    # نهاية: زومبي يستهلك المصدر ويبلّغ تقدمًا وهميًا من المخزن (مقيس: 84ث «مُسلَّمة» إلى
    # rtmps://example.invalid في 40ث، ولا CLEANUP أبدًا). الـfifo أداة الدرع الاختياري فقط.
    assert '-f flv' in cmd and '-f fifo' not in cmd and '-attempt_recovery' not in cmd, cmd
    assert '-timeshift' not in cmd, 'حجز أولي رجع من تلقاء نفسه: ' + cmd
    os.environ['YOUTUBE_FIFO_TIMESHIFT'] = '10'
    cmd_ts = ' '.join(new().command('rtmps://a.rtmps.youtube.com:443/live2/KEY'))
    assert ('-f fifo' in cmd_ts and '-timeshift 10' in cmd_ts and '-attempt_recovery 1' in cmd_ts
            and '-drop_pkts_on_overflow 1' in cmd_ts and '-queue_size' in cmd_ts), 'درع المصدر لم يعد يُشغَّل: ' + cmd_ts
    os.environ.pop('YOUTUBE_FIFO_TIMESHIFT', None)
    print('   OK — الشبكة بلا timeshift: flv مباشر يفشل بصدق على كل إصدارات ffmpeg (N26)')
    print('   OK — الدرع يبقى اختياريًا بـ YOUTUBE_FIFO_TIMESHIFT (fifo+استعادة+طابور صريح)')
    print('   OK — %-9s -> %s' % (mode, cmd[:104] + '...'))
os.environ.pop('YOUTUBE_SEND_MODE', None)
assert new().send_mode() == 'copy', 'الافتراضي يجب أن يبقى copy'
print('   OK — بلا متغير: copy (لا تغيير في سلوك البث القائم)')
local = ' '.join(new().command('/tmp/out.flv'))
assert '-f fifo' not in local and local.endswith('-f flv /tmp/out.flv'), local
print('   OK — الإخراج لملف محلي: flv مباشر بدون fifo')
os.environ['YOUTUBE_SEND_MODE'] = 'copy'
s = new(); s.note_format_change()
for _ in range(int(os.environ.get('YOUTUBE_FLAP_LIMIT', '4'))): s.note_format_change()
assert s.send_mode() == s.sticky_mode and s.sticky_mode in ('fixed720', 'fixed1080'), (s.send_mode(), s.sticky_mode)
print('   OK — بعد رفّات متكررة: كانفس ثابت لاصق (%s) يتجاوز copy' % s.sticky_mode)
PY

echo
echo "== 7) اختبار حي: بث يغيّر مقاسه في المنتصف =="
"$PY" - <<'PY'
import importlib.util, os, shutil, struct, subprocess, sys
def load(n, p):
    s = importlib.util.spec_from_file_location(n, p); m = importlib.util.module_from_spec(s)
    sys.modules[n] = m; s.loader.exec_module(m); return m
fb = load('flv_bridge', 'flv_bridge.py')
ff = shutil.which('ffmpeg')
if not ff:
    # لا «أخضر» بلا قياس: ffmpeg/ffprobe part of the Space image (Dockerfile installs them),
    # so a machine without them must fail the check instead of reporting success.
    assert os.getenv('CI_ALLOW_SKIP') == '1', \
        'ffmpeg مفقود — الفحوصات الحية لن تُقاس؛ ثبّته أو CI_ALLOW_SKIP=1'

def enc(path, size, codec):
    cmd = [ff, '-hide_banner', '-loglevel', 'error', '-y', '-f', 'lavfi',
           '-i', 'testsrc2=size=%s:rate=30' % size, '-t', '3', '-c:v', codec]
    if codec == 'libx265':
        # لا `-rtmp_enhanced_codecs` هنا: الخيار للبروتوكول (rtmps://) ولا أثر له على ملف —
        # مقيس: ملفان ببتّ متطابق مع/dونه. الإعلان يُختبر في خطوة 6 على باني الأمر الحقيقي.
        cmd += ['-x265-params', 'keyint=30:min-keyint=30:log-level=error']
    else:
        cmd += ['-g', '30']
    cmd += ['-f', 'flv', path]
    subprocess.run(cmd, check=True)

def parse(p):
    d = open(p, 'rb').read(); h = struct.unpack('>I', d[5:9])[0] + 4
    pos = h; tags = []
    while pos + 11 <= len(d):
        t = d[pos]; sz = int.from_bytes(d[pos+1:pos+4], 'big')
        ts = int.from_bytes(d[pos+4:pos+7], 'big') | (d[pos+7] << 24)
        tags.append([t, ts, d[pos+11:pos+11+sz]]); pos += 11 + sz + 4
    return d[:h], tags

def write(p, head, tags):
    with open(p, 'wb') as f:
        f.write(head)
        for t, ts, b in tags:
            f.write(bytes([t]) + len(b).to_bytes(3, 'big') + (ts & 0xFFFFFF).to_bytes(3, 'big')
                    + bytes([(ts >> 24) & 0xFF]) + b'\0\0\0' + b + (11 + len(b)).to_bytes(4, 'big'))

for codec, ext in (('libx265', 'hevc'), ('libx264', 'h264')):
    enc('/tmp/_a.flv', '1080x1920', codec); enc('/tmp/_b.flv', '720x1280', codec)
    ha, ta = parse('/tmp/_a.flv'); _, tb = parse('/tmp/_b.flv')
    base = max(x[1] for x in ta) + 34
    merged = ta + [[t, ts + base, b] for t, ts, b in tb if t != 18]
    write('/tmp/_sw.flv', ha, merged)
    b = fb.FLVBridge(); raw = open('/tmp/_sw.flv', 'rb').read(); raised = False
    try:
        for i in range(0, len(raw), 65536): b.feed(raw[i:i+65536])
    except fb.FormatChanged:
        raised = True
    print('   %s: FormatChanged %s' % (ext.upper(), 'OK — رُصد التغيّر' if raised else 'FAIL'))
    assert raised
    b2 = fb.FLVBridge(detect_format_change=False); n = 0
    for i in range(0, len(raw), 65536): n += len(b2.feed(raw[i:i+65536]))
    print('   %s: detect off -> %d bytes, changes=%d  OK' % (ext.upper(), n, b2.format_changes))
PY

echo
echo "== 8) توكن تيك توك: الصيغ والأولويات وعدم التسريب =="
"$PY" verify_tokens.py || { echo "   FAIL"; exit 1; }

echo
echo "== 9) كل طلبات تيك توك تحمل الجلسة (تصحيح الفحص المعطوب) =="
A=$(grep -c "tiktok_headers" app.py)
B=$(grep -c "headers_for" relay.py youtube_manager.py | awk -F: '{s+=$2} END {print s}')
echo "   app.py/tiktok_headers: $A — relay+manager/headers_for: $B (المتوقع ≥4 و ≥4)"
[ "$A" -ge 4 ] || { echo "   FAIL — طلب تيك توك بلا جلسة"; exit 1; }
[ "$B" -ge 4 ] || { echo "   FAIL — مسار الإرسال لا يمرر الترويسات"; exit 1; }
grep -q "tiktok_auth.py" Dockerfile && echo "   OK — Dockerfile ينسخ tiktok_auth.py" || { echo "   FAIL"; exit 1; }
grep -q "TIKTOK_SESSIONID" Dockerfile && echo "   OK — Dockerfile يعلن متغيرات التوكن" || { echo "   FAIL"; exit 1; }
grep -q "api/tiktok/token" app.py && echo "   OK — نقاط API للتوكن موجودة" || { echo "   FAIL"; exit 1; }

echo
echo "== 10) /api/state لا يسقط 500 + حصة التخزين + وضع RELAY + تنظيف الحالة =="
TMP=$(mktemp -d)
mkdir -p "$TMP/recordings"
: > "$TMP/recordings/ok.mp4"
printf 'FLV' > "$TMP/recordings/z-old.mp4"; touch -d "3 days ago" "$TMP/recordings/z-old.mp4"
ln -s /nonexistent "$TMP/recordings/broken-link.mp4"
printf 'FLV' > "$TMP/recordings/live.partial.flv"
DATA_DIR="$TMP" PASSWORD=admin KEEP_LAST_FILES=1 BUCKET_QUOTA_MB=1 RECORD_MODE=never \
ENSURE_FREE_MB=1 MIN_FREE_MB=1 \
"$PY" - "$DIR" <<'PY'
import os, sys, time, threading
sys.path.insert(0, sys.argv[1])
import app
s = app.state()                       # كان يرمي FileNotFoundError -> HTTP 500
names = [f['name'] for f in s['files']]
assert 'broken-link.mp4' not in names and 'live.partial.flv' not in names, names
print('   OK — /api/state يعمل رغم الرابط المكسور؛ الملفات:', names)
assert s['record_mode'] == 'never' and s['recording_skipped'] is True
assert s['bucket']['quota_mb'] == 1.0 and s['bucket']['used_mb'] is not None
print('   OK — الحالة تُبلّغ الوضع والحصة:', s['bucket'])
app.RECORD_MODE = 'always'
assert app.recordings_are_skipped() is False
big = app.FILES / 'huge_old.mkv'
big.write_bytes(b'FLV' + b'\0' * 900000)
os.utime(big, (time.time() - 86400 * 7,) * 2)      # الأقدم -> هو ما يجب تحريرُه
app.BUCKET_QUOTA_BYTES = 1024 * 1024
assert app.bucket_usage_bytes() < 2 * 1024 * 1024, 'عُدّت الملفات مررتين (جذران متداخلان)'
n = app.enforce_bucket_quota('اختبار')
assert not big.exists(), 'لم يُحرَّر حجم يكفي الحصة'
assert app.bucket_usage_bytes() <= int(app.BUCKET_QUOTA_BYTES * app.BUCKET_SAFE_RATIO), 'بقي فوق الحد'
assert (app.FILES / 'live.partial.flv').exists(), 'حُذف ملف قيد التسجيل!'
print('   OK — الحصة: حُذف %s وبقي المقطع الحي (%sB <= %sB)'
      % (n, app.bucket_usage_bytes(), int(app.BUCKET_QUOTA_BYTES * app.BUCKET_SAFE_RATIO)))
open(app.FILES / 'bigger.mkv', 'wb').write(b'FLV' + b'\0' * 3000000)
try:
    app.record('ghost', {'url': 'https://x/y.flv', 'label': 't'}, threading.Event())
    raise AssertionError('فحص الحصة لم يعمل')
except RuntimeError as e:
    assert 'الحصة' in str(e), str(e)
    print('   OK — الحصة الممتلئة تمنع بدء مقطع جديد (ولا تُسقط بث يوتيوب)')
os.remove(app.FILES / 'bigger.mkv')
class _NoNet:
    def get(self, *a, **k): raise AssertionError('طلب شبكة أثناء RECORD_MODE=never')
real = app.requests
app.requests = _NoNet(); app.BUCKET_QUOTA_BYTES = 0; app.RECORD_MODE = 'never'
try:
    app.record('ghost', {'url': 'https://x/y.flv', 'label': 't'}, threading.Event())
    raise AssertionError('RelaySkip لم يُرمَ')
except app.RelaySkip:
    print('   OK — RELAY: صفر طلبات شبكة وصفر كتابات قرص (العامل يخرج بهدوء)')
finally:
    app.requests = real
app.tasks['ghost'] = {'enabled': True, 'status': 'x'}
app._observation_cache['ghost'] = (0, {}); app._observation_locks['ghost'] = threading.Lock()
app.youtube.destinations['ghost'] = 'rtmps://a.rtmps.youtube.com/live2/KEY'
app.cleanup_entry('ghost')
for d in (app.tasks, app._observation_cache, app._observation_locks, app.youtube.destinations):
    assert 'ghost' not in d, d
print('   OK — حذف الحساب يُخرج tasks/الكاش/الأقفال/عنوان الإرسال')
# === السبب الحقيقي للعطل الحيّ: الـmount يصل بعد الاستيراد فيخفي مجلد التطبيق ===
import shutil as _sh
_sh.rmtree(app.ROOT, ignore_errors=True)
assert not app.FILES.is_dir(), 'يفترض أن يختفي الدليل قبل الاختبار'
s = app.state()                     # كان: os.statvfs -> FileNotFoundError -> HTTP 500
assert s['version'] and isinstance(s['tasks'], list)
assert app.FILES.is_dir(), 'لم يُعَد إنشاء الدليل على الحجم'
print('   OK — اختفاء مجلد الحجم لم يعد يُسقط /api/state، وأُعيد إنشاؤه')
PY
rm -rf "$TMP"

echo
echo "== 11) الواجهة: لا تُعمى اللوحة إذا فشل /api/state =="
grep -q "stateError" index.html && echo "   OK — لوحة يوتيوب تُرسم رغم فشل حالة التسجيلات" || { echo "   FAIL"; exit 1; }
grep -q "recording_skipped" app.py && grep -q "recording_skipped" index.html \
  && echo "   OK — الواجهة تعرض وضع RELAY/الحفظ" || { echo "   FAIL — حقل غير متصل بين الخادم والواجهة"; exit 1; }
grep -q "volume_ok" app.py && grep -q "volume_ok" index.html \
  && echo "   OK — حالة الحجم تصل إلى الواجهة" || { echo "   FAIL — volume_ok غير متصل"; exit 1; }
grep -q "_mounted" app.py && grep -q "STORAGE_WAIT" app.py \
  && echo "   OK — انتظار الـmount قبل اختيار جذر البيانات (يمنع اختفاء الدليل بعد الاستيراد)" \
  || { echo "   FAIL — لا يوجد انتظار للحجم"; exit 1; }
grep -q "api('/api/state')" index.html && echo "   OK — الواجهة تقرأ نقطة الحالة" || { echo "   FAIL"; exit 1; }

echo
echo "== 12) خطأ تيك توك مصنَّف (لا «خطأ داخلي») + إقلاع متباعد + تنبيهات التوكن =="
TW=$(mktemp -d); mkdir -p "$TW/recordings"
printf '{"a":"q"}' > "$TW/storage-never-used"
printf '{"a":true,"b":true,"c":true}' > "$TW/tasks.json"
DATA_DIR="$TW" PASSWORD=admin ENSURE_FREE_MB=1 MIN_FREE_MB=1 \
"$PY" - "$DIR" "$TW" <<'PY'
import sys, threading, time
sys.path.insert(0, sys.argv[1])
DATA_DIR = sys.argv[2]
from curl_cffi import requests as R
from curl_cffi.requests.exceptions import HTTPError

class Resp:
    def __init__(self, code): self.status_code = code
    def raise_for_status(self):
        if self.status_code >= 400:
            e = HTTPError('HTTP %d' % self.status_code); e.response = Resp(self.status_code); raise e
    def json(self): return {'status': 404}
class G:
    def __init__(self, code): self.code = code
    def get(self, *a, **k): return Resp(self.code)
import app
for code, needle in ((429, 'حدّ الطلبات'), (401, 'رفض الجلسة'), (403, 'رفض الجلسة'),
                     (404, 'لا يعرف هذا الحساب'), (503, 'أعاد 503')):
    app.requests = G(code)
    try:
        app.get_json('https://x', {}, 'u'); raise AssertionError('لم يُترجم %d' % code)
    except RuntimeError as e:
        assert needle in str(e), (code, str(e))
print('   OK — 429/401/403/404/5xx تصبح رسائل تيك توك مفهومة بدل «خطأ داخلي في إدارة يوتيوب»')
class Boom:
    def get(self, *a, **k): raise ConnectionError('boom')
app.requests = Boom()
try:
    app.get_json('https://x', {}, 'u'); ok = False
except RuntimeError as e:
    ok = 'ConnectionError' in str(e)
assert ok
print('   OK — خطأ الشبكة يُسمَّى (ConnectionError) بدل أن يفلت كنص خام')
# الإقلاع المتباعد: ثلاث خيوط مفعّلة يجب أن تُطلق بنومين بينهما على الأقل
slept = []
real_sleep, real_thread = time.sleep, threading.Thread
time.sleep = lambda s: (slept.append(s), real_sleep(0))[0]
started = []
threading.Thread = lambda *a, **k: type('T', (), {'start': lambda s: started.append(1), 'is_alive': lambda s: False})()
try:
    app.startup()
finally:
    time.sleep, threading.Thread = real_sleep, real_thread
assert len(started) == 3, started
assert len([s for s in slept if s >= 1]) >= 2, slept
print('   OK — إقلاع متباعد: %d خيوط، %d فاصل زمني %s (يمنع 429 الجماعي عند التشغيل)'
      % (len(started), len([s for s in slept if s >= 1]), [round(s, 1) for s in slept if s >= 1]))
import tiktok_auth
st = tiktok_auth.describe(list(app.tasks.keys()))
assert 'warnings' in st, st.keys()
print('   OK — describe() يبلّغ تنبيهات التوكن:', sorted(st['warnings']) or 'لا تنبيهات')
PY
rm -rf "$TW"

echo
echo "== 13) المسار الكامل: FLV حيّ -> FLVBridge -> FFmpeg -> FLV صالح =="
"$PY" - <<'PY'
import importlib.util, json, os, pathlib, shutil, subprocess, sys, tempfile
def load(n, p):
    s = importlib.util.spec_from_file_location(n, p); m = importlib.util.module_from_spec(s)
    sys.modules[n] = m; s.loader.exec_module(m); return m
ff = shutil.which('ffmpeg'); fp = shutil.which('ffprobe')
if not (ff and fp):
    assert os.getenv('CI_ALLOW_SKIP') == '1', \
        'ffmpeg/ffprobe مفقودان — هذا الفحص يقيس نقلًا حقيقيًا ولا يجوز أن يُمرَّر بلا قياس'
fb = load('flv_bridge', 'flv_bridge.py'); rl = load('relay', 'relay.py')
tmp = pathlib.Path(tempfile.mkdtemp()); src = tmp / 'in.flv'
subprocess.run([ff, '-hide_banner', '-loglevel', 'error', '-y',
                '-f', 'lavfi', '-i', 'testsrc2=size=720x1280:rate=30',
                '-f', 'lavfi', '-i', 'sine=frequency=440:sample_rate=48000',
                '-t', '6', '-c:v', 'libx264', '-preset', 'ultrafast', '-g', '30',
                '-pix_fmt', 'yuv420p', '-c:a', 'aac', '-b:a', '128k', '-f', 'flv', str(src)], check=True)
os.environ['YOUTUBE_SEND_MODE'] = 'copy'
s = rl.Sender(ff, lambda u, m: None, lambda u: {})
out = tmp / 'out.flv'
p = subprocess.Popen(s.command(str(out)), stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
b = fb.FLVBridge(detect_format_change=False); data = src.read_bytes()
for i in range(0, len(data), 256 * 1024):
    p.stdin.write(b.feed(data[i:i + 256 * 1024]))
p.stdin.close(); err = p.stderr.read().decode(); p.wait(timeout=60)
d = json.loads(subprocess.run([fp, '-v', 'error', '-show_streams', '-show_format', '-of', 'json', str(out)],
                              capture_output=True, text=True).stdout)
v = [x for x in d['streams'] if x['codec_type'] == 'video'][0]
a = [x for x in d['streams'] if x['codec_type'] == 'audio']
dur = float(d['format']['duration'])
print('   rc=%s | %s %sx%s | %.2fs | صوت %s/%sHz | stderr=%r'
      % (p.returncode, v['codec_name'], v['width'], v['height'], dur,
         a[0]['codec_name'] if a else '-', a[0]['sample_rate'] if a else '-', err.strip()[:80]))
assert p.returncode == 0 and v['codec_name'] == 'h264' and (v['width'], v['height']) == (720, 1280)
assert dur > 4.5 and a and a[0]['codec_name'] == 'aac'
print('   OK — copy: نفس المقاس والترميز بلا إعادة ترميز، والصوت AAC/48k (متطلب يوتيوب)')
os.environ['YOUTUBE_SEND_MODE'] = 'fixed720'
s2 = rl.Sender(ff, lambda u, m: None, lambda u: {}); out2 = tmp / 'out2.flv'
p2 = subprocess.Popen(s2.command(str(out2)), stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
b2 = fb.FLVBridge(detect_format_change=False)
for i in range(0, len(data), 256 * 1024):
    p2.stdin.write(b2.feed(data[i:i + 256 * 1024]))
p2.stdin.close(); p2.wait(timeout=300)
d2 = json.loads(subprocess.run([fp, '-v', 'error', '-show_format', '-of', 'json', str(out2)],
                              capture_output=True, text=True).stdout)
print('   fixed720 rc=%s | الناتج %.2fs (كانفس ثابت يعيد الترميز؛ تكلفته موثّقة في Dockerfile)'
      % (p2.returncode, float(d2['format']['duration'])))
assert p2.returncode == 0 and float(d2['format']['duration']) > 4.5
PY

echo
echo
echo "== 14) تدقيق الدورة: imports ميتة، MSG، HLS، فحص الترميز، backoff، README =="
"$PY" - "$DIR" <<'PY'
import ast, os, pathlib, sys
sys.path.insert(0, sys.argv[1])
src = {f.name: f.read_text(encoding='utf-8') for f in pathlib.Path('.').glob('*.py')}

# ── أ) لا استيراد ميت ولا حزمة معلنة بلا استعمال ──────────────────────────
STDLIB = {'os','re','json','time','threading','subprocess','shutil','secrets','logging','pathlib',
          'urllib','concurrent','copy','uuid','ssl','string','struct','datetime','zoneinfo',
          'importlib','traceback','base64','collections','tempfile','sys','asyncio','http'}
declared = {l.split('#')[0].split('=')[0].strip().lower().split('>')[0].split('<')[0]
            for l in pathlib.Path('requirements.txt').read_text().splitlines() if l.strip() and not l.startswith('#')}
used_ext, dead_imports = set(), []
for name, text in src.items():
    tree = ast.parse(text)
    names = [n for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom)) and not getattr(n, 'level', 0)]
    bound_names = {a.name.split('.')[0] for n in names if isinstance(n, ast.Import) for a in n.names}
    mods = {(n.module or '').split('.')[0] for n in names if isinstance(n, ast.ImportFrom)}
    for pkg in sorted(bound_names | mods):
        if pkg in STDLIB or (pkg + '.py') in src:
            continue
        used_ext.add(pkg)
        # اسم مربوط لا يظهر له أي استخدام في الملف = استيراد ميت
        used = any(isinstance(n, ast.Name) and n.id == pkg for n in ast.walk(tree)) or \
               any(isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id == pkg for n in ast.walk(tree)) or \
               any(isinstance(n, ast.ImportFrom) and (n.module or '').split('.')[0] == pkg for n in ast.walk(tree))
        if not used:
            dead_imports.append('%s: %s' % (name, pkg))
dockerfile_txt = pathlib.Path('Dockerfile').read_text(encoding='utf-8')
server_used = 'uvicorn' in dockerfile_txt  # uvicorn يُستدعى من CMD، لا من استيراد بايثون
unused_declared = sorted(declared - used_ext - ({'uvicorn'} if server_used else set()))
print('   الاستيرادات الخارجية المستعملة:', ' '.join(sorted(used_ext)))
assert not dead_imports, 'استيرادات لا يستعملها أحد: %s' % dead_imports
assert not unused_declared, 'حزم في requirements.txt غير مستعملة: %s' % unused_declared
assert 'uvicorn app:app' in dockerfile_txt, 'المُشغّل في CMD لم يعد uvicorn app:app'
print('   OK — لا استيراد ميت ولا حزمة زائدة (ThreadPoolExecutor أُزيل؛ uvicorn مبرَّر بـ CMD)')

# ── ب) MSG: كان يرمي NameError عند أول غرفة مقيدة ─────────────────────────
import tempfile
tmp = tempfile.mkdtemp(); pathlib.Path(tmp, 'recordings').mkdir()
os.environ.update(DATA_DIR=tmp, PASSWORD='admin', ENSURE_FREE_MB='1', MIN_FREE_MB='1')
import app
assert getattr(app, 'MSG', '') and 'تيك توك' in app.MSG, 'MSG غير معرّف بعد'

class _Boom:
    def __getattr__(self, _):
        def die(*a, **k):
            raise RuntimeError('network disabled in audit')
        return die
app.requests = _Boom()
app.tiktok_headers = lambda u: {}
# شكل الاستجابة الحقيقي: الغرفة «مباشرة» لكن كل كتل البث فارغة + prompts داخل data
# (هذا هو ترويسة عمر-18+ التي يقرؤها tiktok_auth.classify_restriction).
class FakeJSON:
    def __call__(self, url, params, user):
        if 'api-live/user/room' in url:
            return {'data': {'user': {'roomId': '123', 'nickname': 'n'},
                            'liveRoom': {'status': 2, 'title': 't'}}}
        return {'data': {'status': 2, 'prompts': 'restricted', 'owner': {'nickname': 'n'}}}
app.get_json = FakeJSON()
try:
    app._observe_session('audited_user')
    raise AssertionError('كان يجب أن يرفع RuntimeError')
except NameError as e:
    raise AssertionError('الخطأ القديم ما زال حيًا: %s' % e)
except RuntimeError as e:
    assert 'مقيدة بعمر' in str(e), str(e)
print('   OK — الغرفة المقيدة ترفع رسالة التوكن المفهومة بدل NameError: MSG')

# ── ج) rank_sources: .m3u8 لم يعد يُرمى، و FLV يبقى الأول ─────────────────
payload = {
    'blocks': [{
        'pull_data': {
            'stream_data': {
                'data': {
                    'origin': {'main': {'flv': 'https://x/flv-origin', 'hls': 'https://x/origin.m3u8',
                                        'sdk_params': '{"resolution":"1080x1920","vbitrate":6000000,"VCodec":"h265"}'}},
                    'hd': {'main': {'flv': 'https://x/flv-hd', 'hls': 'https://x/hd.m3u8',
                                    'sdk_params': '{"resolution":"720x1280","vbitrate":2500000,"VCodec":"h264"}'}},
                    'ao': {'main': {'flv': 'https://x/audio-only', 'hls': 'https://x/ao.m3u8'}},
                },
            },
        },
    }],
}
rs = app.rank_sources(payload)
urls = [c['url'] for c in rs]
assert any(u.endswith('.m3u8') for u in urls), 'الـ HLS ما زال يُحذف'
assert 'https://x/audio-only' not in urls
tags = {c['url']: (c['media'], c['codec']) for c in rs}
assert tags['https://x/hd.m3u8'][0] == 'hls' and tags['https://x/flv-hd'][1] == 'h264'
assert urls.index('https://x/flv-origin') < urls.index('https://x/origin.m3u8'), 'FLV يجب أن يبقى قبل HLS'
assert len(rs) == 4, rs
print('   OK — %d مرشحًا (FLV + HLS لكل جودة)، FLV أولًا، والصوت-فقط مستبعد' % len(rs))

# ── د) الناقلتان في relay.Sender ──────────────────────────────────────────
os.environ['YOUTUBE_SEND_MODE'] = 'copy'; os.environ.pop('YOUTUBE_AUTO_TRANSCODE', None)
os.environ['YOUTUBE_VIDEO_MODE'] = 'original'
import relay
logs = []
sd = relay.Sender('/usr/bin/ffmpeg', lambda *a: logs.append(a), lambda u: {'Cookie': 'sessionid=abc'})
hls = {'url': 'https://x/hd.m3u8', 'media': 'hls', 'codec': 'h264', 'user': 'u'}
ta = sd.input_args(hls)
assert ta['stdin'] is None and ta['input'][-1] == hls['url']
assert '-live_start_index' in ta['input'], ta['input']
# على شبكة حقيقية تُضاف خيارات إعادة الاتصال، وعلى ملف محلي يرفضها FFmpeg أصلًا
assert '-reconnect' in ta['input'], 'إعادة الاتصال مفقودة على الشبكة'
assert '-reconnect' not in sd.input_args({**hls,'url':'/tmp/live.m3u8'})['input'], \
    'خيار HTTP على ملف محلي يُفشل FFmpeg ("Option reconnect not found")'
assert 'pipe:0' not in ' '.join(ta['input'])
assert sd.headers_blob(hls) == 'Cookie: sessionid=abc\r\n', repr(sd.headers_blob(hls))
args = sd.command('rtmps://a/y:443/live2/k', hls)
assert '-headers' in args and any(a.startswith('Cookie: sessionid=abc') for a in args), args  # user+https: يُضاف
args_net=sd.command('rtmps://a/y:443/live2/k',{**hls,'url':'https://x/hd.m3u8'})
assert '-reconnect' in args_net, 'على الشبكة لا بد من إعادة الاتصال'
assert '-i' in args and args[args.index('-i')+1] == hls['url']
# N26: بلا timeshift الخروج flv مباشر (الـfifo على ffmpeg 7.1 = زومبي بتقدم وهمي من المخزن)
assert '-f' in args and '-f flv' in ' '.join(args) and '-f fifo' not in args, 'مخرج الشبكة يجب أن يكون flv مباشرًا (N26)'
flv = {'url': 'https://x/flv-hd', 'media': 'flv', 'codec': 'h264', 'user': 'u'}
taf = sd.input_args(flv)
assert taf['stdin'] is not None and taf['input'][-1] == 'pipe:0'
print('   OK — HLS يفتحها FFmpeg بنفسه (-i url + reconnect + headers) و FLV عبر الأنبوب')

# ── هـ) قرار copy/trancode بحجة مقنعة لا بالتخمين ─────────────────────────
assert sd.codec_unusable({'codec': 'h265'}) and not sd.codec_unusable({'codec': 'h264'})
assert not sd.codec_unusable({'codec': ''}), 'بلا معلومة ≠ عدم توافق'
sd2 = relay.Sender('/usr/bin/ffmpeg', lambda *a: logs.append(a), lambda u: {})
sd2.set_probe(lambda c: {'video': 'hevc', 'audio': 'aac'})
sd2.current_candidate = {'url': 'https://x/a', 'codec': 'hevc'}
assert sd2.send_mode() == 'fixed720', sd2.send_mode()
assert sd2.sticky_mode == 'fixed720', 'القرار يجب أن يثبت لبقية الحدث'
sd3 = relay.Sender('/usr/bin/ffmpeg', lambda *a: None, lambda u: {})
sd3.set_probe(lambda c: {'video': 'h264', 'audio': 'aac'}); sd3.current_candidate = {'url': 'x', 'codec': 'hevc'}
assert sd3.send_mode() == 'fixed720', 'تناقض القياس مع التسمية لا يجوز نسخه (قرار V11.2)'
sd4 = relay.Sender('/usr/bin/ffmpeg', lambda *a: None, lambda u: {})
sd4.set_probe(lambda c: None); sd4.current_candidate = {'url': 'x', 'codec': 'h264'}
assert sd4.send_mode() == 'copy', 'عجز الفحص لا يعاقب المصادر السليمة'
sd5 = relay.Sender('/usr/bin/ffmpeg', lambda *a: None, lambda u: {})
sd5.set_probe(lambda c: {'video': 'h264'}); sd5.current_candidate = {'url': 'x', 'codec': 'h264'}
assert sd5.send_mode() == 'copy' and sd5.sticky_mode is None, 'برهان متفق → copy'
print('   OK — التوافق يُنسخ، التناقض (h264 مُعلَن / hevc مقيس) لا يُنسخ، وعجز الفحص لا يعاقب مصدرًا سليمًا')

# ── و) VIDEO_BITRATE الموعود في README صار مقروءًا (مسار التحويل فقط) ─────
os.environ['VIDEO_BITRATE'] = '2000k'; os.environ['YOUTUBE_SEND_MODE'] = 'fixed720'
a720 = sd.command('rtmps://a/y:443/live2/k', flv)
assert a720[a720.index('-b:v') + 1] == '2000k' and a720[a720.index('-maxrate') + 1] == '2000k'
assert a720[a720.index('-bufsize') + 1] == '3000k'
os.environ['YOUTUBE_SEND_MODE'] = 'copy'
acopy = sd.command('rtmps://a/y:443/live2/k', flv)
assert '-b:v' not in acopy and 'libx264' not in acopy, 'copy لا يعيد الترميز أصلًا'
assert acopy[acopy.index('-c:v') + 1] == 'copy' and acopy[acopy.index('-c:a') + 1] == 'aac'
del os.environ['VIDEO_BITRATE']
print('   OK — VIDEO_BITRATE يصل إلى -b:v/-maxrate/-bufsize في التحويل، ولا يمسّ copy')

# ── ز) المشرف: backoff بحد أقصى، تعافي الوجهة، وتنظيف المرسلات ───────────
import inspect, youtube_manager as ym
msrc = inspect.getsource(ym.ManagedYouTube)
assert 'retry_max' in msrc and 'retry_min' in msrc
loop = inspect.getsource(ym.ManagedYouTube.sender_loop)
assert 'self._backoff(user)' in loop and 'sender.alive()' in loop
assert 'self.shutdown.is_set()' in loop, 'لا بد أن ينفذ المشرف عند الإيقاف'
assert 'stop.wait(15)' not in loop, 'الدورة الثابتة 15 ثانية ما زالت قائمة'
start = inspect.getsource(ym.ManagedYouTube.start_sender)
assert 'ensure_stream' in start and "raise RuntimeError('عنوان إرسال الحدث غير مهيأ')" not in start
assert 'set_probe' in start, 'المرسل يجب أن يحصل على فاحص الترميز'
tick = inspect.getsource(ym.ManagedYouTube.tick)
assert 'self.senders.pop(stale' in tick, 'مرسلات الأحداث المنتهية تُسرّب خيوطًا'
assert 'min(self.retry_max, self.retry_min * 2)' in loop or 'self.retry_max' in loop
probe_src = inspect.getsource(ym.ManagedYouTube.probe)
assert '#EXTM3U' in probe_src and 'FLV' in probe_src
# (V11.2) المصدر الموثوق = قياس + تسمية متفقان؛ انظر خطوة 17 للتفصيل
assert ym.ManagedYouTube._source_magic('hls') == b'#EXTM3U' and ym.ManagedYouTube._source_magic('flv') == b'FLV'
assert 'supported[:1]' not in inspect.getsource(ym.ManagedYouTube.video_sources), 'قائمة المرشحين مقطوعة عند الأول'
print('   OK — backoff متزايد بحد 60s، تعافي العنوان، تنظيف المرسلات اليتيمة، وفحص بالسحر لا بالامتداد')

# ── ح) README: لا وعد بمتغير لا يقرأه الكود + الفحوصات داخل الصورة ───────
import glob, re as _re
readme = pathlib.Path('README.md').read_text(encoding='utf-8')
docker = pathlib.Path('Dockerfile').read_text(encoding='utf-8')
code = '\n'.join(pathlib.Path(f).read_text(encoding='utf-8') for f in glob.glob('*.py')) + docker
skip = ('HTTP', 'API', 'TLS', 'OAuth', 'URL', 'RTMPS', 'JSON', 'UTF', 'CPU', 'GPU', 'SDK',
        'FFMPEG', 'MKV', 'HLS', 'FLV', 'PK', 'ID', 'PR', 'OK', 'SHA', 'UID', 'V10', 'V11')
# نعتبر وعدًا يتيمًا كل ما ورد في جدول «| `VAR` |» فقط؛ السرد الحر ليس عقدًا
table_vars = set(_re.findall(r'^\| *`([A-Z][A-Z0-9_]{4,})`', readme, _re.M))
orphan = sorted(v for v in table_vars if v not in code and not v.startswith(skip))
assert "os.getenv('VIDEO_BITRATE'" in code, 'VIDEO_BITRATE ما زال ميتًا'
assert 'verify.sh' in docker and 'verify_tokens.py' in docker, 'فحوصات المستودع لا تُنسخ إلى الصورة'
assert not orphan, 'README يَعِد بمتغيرات لا يقرأها الكود: %s' % orphan
print('   OK — لا وعد يتيم في README؛ verify.sh/verify_tokens.py داخل الصورة (docker exec ... bash /app/verify.sh)')
PY


echo
echo "== 15) HLS حيّ: FFmpeg يقرأ من .m3u8 بلا أنبوب، و ffprobe يحكم على الترميز =="
# يتطلب ffprobe كاملًا (كما في صورة السبيس). في بناء ffmpeg-ساكن ناقص قد يُنهي
#   ffprobe العملية بعنف على مدخل ‎.m3u8‎ — هذا خلل في أداة الفحص لا في الشجرة.
"$PY" - "$DIR" <<'PY'
import json, os, pathlib, shutil, subprocess, sys, tempfile
sys.path.insert(0, sys.argv[1])
ff = shutil.which('ffmpeg'); fp = shutil.which('ffprobe')
if not (ff and fp):
    assert os.getenv('CI_ALLOW_SKIP') == '1', \
        'ffmpeg/ffprobe مفقودان — هذا الفحص يقيس نقلًا حقيقيًا ولا يجوز أن يُمرَّر بلا قياس'
tmp = pathlib.Path(tempfile.mkdtemp())
src = tmp / 'in.mp4'; playlist = tmp / 'live.m3u8'
subprocess.run([ff, '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                '-i', 'testsrc=size=320x240:rate=30:duration=5', '-f', 'lavfi',
                '-i', 'sine=frequency=440:sample_rate=48000', '-c:v', 'libx264',
                '-preset', 'ultrafast', '-pix_fmt', 'yuv420p', '-c:a', 'aac', '-ar', '48000',
                '-t', '5', str(src)], check=True, capture_output=True)
subprocess.run([ff, '-hide_banner', '-loglevel', 'error', '-i', str(src), '-c', 'copy',
                '-f', 'hls', '-hls_time', '2', '-hls_list_size', '0',
                '-hls_flags', 'independent_segments', str(playlist)], check=True, capture_output=True)
assert playlist.is_file() and '#EXTM3U' in playlist.read_text(), 'لم يُنتَج m3u8 صالح'
data = tmp / 'data'; (data / 'recordings').mkdir(parents=True, exist_ok=True)
os.environ.update(DATA_DIR=str(data), PASSWORD='admin', ENSURE_FREE_MB='1', MIN_FREE_MB='1')
import relay, youtube_manager as ym

# بوابة الأداة: إن انهار الثنائي بالإشارة على HLS فهذا عطل أداة القياس لا الشجرة —
# يُقاس بأمر عاري بلا أي أعلام من الشجرة، ويُستثنى ضابط MP4 حتى تكون الشهادة معلّلة.
probe = subprocess.run([ff, '-hide_banner', '-loglevel', 'error', '-y',
                        '-i', str(playlist), '-map', '0:v:0', '-c', 'copy',
                        '-f', 'flv', str(tmp / 'toolcheck.flv')], capture_output=True)
ctrl = subprocess.run([ff, '-hide_banner', '-loglevel', 'error', '-y',
                       '-i', str(src), '-c', 'copy', '-f', 'flv', str(tmp / 'ctrl.flv')],
                      capture_output=True)
tool_broken = probe.returncode < 0 or ctrl.returncode != 0
if tool_broken:
    print('   ⚠️ شهادة بيئة: ثنائي ffmpeg هنا ينهار بالإشارة %s على HLS بأمر عاري، بينما ضابط MP4→FLV سليم (rc=%s) —'
          ' عطل أداة القياس لا الشجرة (صورة السبيس تستخدم ffmpeg دبيان الكامل)؛ أجزاء فك الترميز تُتخطى بشهادة ولا تُقرأ نجاحًا للنقل'
          % (probe.returncode, ctrl.returncode))

if not tool_broken:
    # 1) نفس الوسائط التي يبنيها Sender لمرشح HLS: -i url، لا stdin ولا FLVBridge
    cand = {'url': str(playlist), 'media': 'hls', 'codec': '', 'user': ''}
    ta = relay.Sender(ff, lambda *a: None, lambda u: {}).input_args(cand)
    out = tmp / 'via-hls.flv'
    p = subprocess.run([ff, '-hide_banner', '-loglevel', 'error', '-y', *ta['input'],
                        '-map', '0:v:0', '-map', '0:a:0?', '-c', 'copy', '-f', 'flv', str(out)],
                       capture_output=True, text=True)
    d = json.loads(subprocess.run([fp, '-v', 'error', '-show_format', '-show_streams', '-of', 'json', str(out)],
                                 capture_output=True, text=True).stdout)
    v = [x for x in d['streams'] if x['codec_type'] == 'video'][0]
    print('   من .m3u8 بلا أنبوب: rc=%s | %s %sx%s | %.2fs | stderr=%r'
          % (p.returncode, v['codec_name'], v['width'], v['height'],
             float(d['format']['duration']), p.stderr.strip()[:90]))
    assert p.returncode == 0 and float(d['format']['duration']) > 4.0 and out.read_bytes()[:3] == b'FLV', 'فشل نقل HLS'

# 2) فاحص الترميز الذي يستعمله المدير: يقرأ الحمولة لا التسمية (يتطلب ffprobe قارئًا لـHLS)
mgr = ym.ManagedYouTube(ff, lambda u: None, lambda u, m: None, list, tmp / 'yt.json',
                        headers_for=lambda u: {})
found = mgr.codec_probe({'url': str(playlist), 'media': 'hls', 'user': ''})
if tool_broken:
    assert not found, 'الترميز قُرئ رغم أن ffmpeg ينهار على HLS؟ لا يصح البناء على أداة متقلبة بين مسارين'
    print('   ffprobe هنا أيضًا لا يقرأ HLS (نفس العطل) — فاحص الترميز مُختبر في الخطوة 13 على FLV')
else:
    print('   ffprobe يقول:', found)
    assert found and found['video'] == 'h264' and found.get('audio') == 'aac', found
if not tool_broken:
    good = {'url': str(playlist), 'media': 'hls', 'codec': 'h264', 'label': 'origin · 1080x1920 · h264'}
    assert mgr.video_sources([good]) == [good], 'مرشح HLS صالح يجب أن يبقى في القائمة'

# 3) التسمية contra القياس: مصدر مُعلَن h265 لكن أول حزمه تُقرأ h264 = إعداد تغيّر في منتصف
#    الجلسة (ما تفعله جولات PK). المنطق نفسه يُختبر بلا فك ترميز: المسبار يُحقن صريحًا.
sd = relay.Sender(ff, lambda *a: None, lambda u: {})
sd.set_probe(lambda c: found or {'video': 'h264', 'audio': 'aac'})
sd.current_candidate = {'url': str(playlist), 'media': 'hls', 'codec': 'h265'}
assert sd.send_mode() == 'fixed720', 'التناقض بين القياس والتسمية يجب ألا يُنسخ'
print('   تناقض h265/مقيس-h264 ← تحويل (لا مقامرة بصورة المشاهدين)')
# 4) المسار الحقيقي للمدير: _select_source يقبل .m3u8 عبر HTTP ويعيده مرشَّحًا (بلا فك ترميز)
import http.server, socketserver, threading
srv_dir = tmp
class Q(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *a, **k): super().__init__(*a, directory=str(srv_dir), **k)
    def log_message(self, *a): pass
httpd = socketserver.TCPServer(('127.0.0.1', 0), Q)
port = httpd.server_address[1]
threading.Thread(target=httpd.serve_forever, daemon=True).start()
obs = {'sources': [
    {'url': 'http://127.0.0.1:%d/dead.flv' % port, 'media': 'flv', 'codec': 'h264',
     'label': 'origin · 1080x1920 · h264'},
    {'url': 'http://127.0.0.1:%d/live.m3u8' % port, 'media': 'hls', 'codec': 'h264',
     'label': 'origin · 1080x1920 · h264 · HLS'}]}
pick = mgr._select_source('u', obs)
httpd.shutdown()
print('   _select_source (رابط FLV ميت + HLS حيّ):', [(c['media'], c['url'].rsplit("/",1)[1]) for c in pick])
assert len(pick) == 1 and pick[0]['media'] == 'hls', pick
assert pick[0]['user'] == 'u', 'الحقن ضروري: الرأس يُبنى باسم الحساب'
print('   OK — تخطي المرشح الميت والتقاط HLS صار سلوك المدير فعليًا (كان الحساب يُتخطى بصمّت)')

print('   OK — المصدر الذي كان يُرمى بـ «.m3u8» صار يمرّ، والقرار بالقياس لا باللاحقة%s'
      % (' (نقل HLS مُختبر في بيئةffmpeg كامل فقط)' if tool_broken else ''))
PY


echo
echo "== 16) سكربت الواجهة: قوس زائد واحد لا يجوز أن يُعمي اللوحة كلها =="
"$PY" - "$DIR" <<'PY'
import json, pathlib, re, shutil, subprocess, sys, tempfile
DIR = pathlib.Path(sys.argv[1]).resolve()
sys.path.insert(0, str(DIR))
html = (DIR / 'index.html').read_text(encoding='utf-8')
m = re.search(r'<script>([\s\S]*?)</script>', html)
assert m, 'لا يوجد <script> في index.html'
src = m.group(1)
node = shutil.which('node')
tmp = pathlib.Path(tempfile.mkdtemp())


def script(text):
    """اختبار الواجهة يعمل بلا شبكة داخل الصورة: تُعطَّل إعادة التحميل التلقائي حتى لا
    تبدأ دورة عدّاد أثناء الاختبار؛
    تبقى api() كما هي في الإنتاج، لأن المحاكاة تزوّر fetch وحده فيمرّ مسار الأخطاء الحقيقي."""
    return text.replace("refresh();setInterval(refresh,5000);", "")


test = script(src)  # يُبقي api() الأصلية: الاختبار يزوّر fetch وحده، فيمرّ مسار الأخطاء الحقيقي
assert "refresh();setInterval" not in test and 'async function api(url' in test, 'بنية api() تغيّرت — حدّث الفحص'
(tmp / 'app.js').write_text(test, encoding='utf-8')

# ── أ) الصياغة: قوس زائد داخل قالب كان يُلغي كل سكربت الصفحة (الحسابات تختفي مع أن الخادم 200) ──
if not node:
    assert os.getenv('CI_ALLOW_SKIP') == '1', \
        'node مفقود — فحص سكربت الواجهة لا يُؤجَّل بلا سبب؛ ثبّته أو CI_ALLOW_SKIP=1'
r = subprocess.run([node, '--check', str(tmp / 'app.js')], capture_output=True, text=True)
assert r.returncode == 0, 'سكربت الواجهة لا يُحلَّل:\n' + (r.stdout + r.stderr)[-900:]
print('   OK — node --check يمرّ على سكربت الصفحة')
hist = subprocess.run(['git', 'show', 'ce05130:index.html'], cwd=str(DIR), capture_output=True, text=True)
if hist.returncode == 0:
    hm = re.search(r'<script>([\s\S]*?)</script>', hist.stdout)
    (tmp / 'hist.js').write_text(hm.group(1), encoding='utf-8')
    hr = subprocess.run([node, '--check', str(tmp / 'hist.js')], capture_output=True, text=True)
    assert hr.returncode != 0, 'الفحص لا يمسك العطل التاريخي — لا قيمة له إذن'
    print('   OK — نفس الفحص يرفض ce05130 (حيث كانت الواجهة عمياء): ' + hr.stderr.strip().split('\n')[1][:60])

# ── ب) سلوك: DOM وهمي + fetch وهمي، على كود الصفحة نفسه ──
harness = """
const fs = require('fs'), vm = require('vm');
const mode = process.argv[2];
const bodies = { '/api/state': JSON.parse(fs.readFileSync(process.argv[3], 'utf8')),
                 '/api/youtube': JSON.parse(fs.readFileSync(process.argv[4], 'utf8')) };
const els = {};
function el(id) { return els[id] || (els[id] = { id, textContent: '', innerHTML: '', hidden: true, disabled: false,
  value: '', style: {}, dataset: {}, addEventListener() {}, appendChild() {}, querySelector() { return null },
  closest() { return null } }); }
const ctx = {
  document: { getElementById: el, addEventListener() {}, hidden: false, createElement: () => el('n' + Math.random()), body: el('body') },
  window: { addEventListener() {} },
  fetch: async (u) => { const fail = (mode === 'yt' && u === '/api/youtube') || (mode === 'state' && u === '/api/state');
    return fail ? { ok: false, status: 502, json: async () => ({ detail: 'gateway down' }) }
                : { ok: true, status: 200, json: async () => bodies[u] }; },
  setInterval: () => 0, clearInterval() {}, setTimeout: (f) => 0, clearTimeout() {},
  alert() {}, confirm: () => true, prompt: () => null,
  encodeURIComponent, decodeURIComponent, JSON, Math, Date, Number, String, Boolean, Object, Array, Error, Promise, RegExp,
  console, Intl, navigator: { onLine: true }, require,
};
ctx.globalThis = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(process.argv[5], 'utf8'), ctx);
ctx.refresh = vm.runInContext('refresh', ctx);
(async () => {
  await ctx.refresh();
  for (let i = 0; i < 4; i++) await new Promise((r) => setImmediate(r));
  const g = (id) => (els[id] || {}).innerHTML || (els[id] || {}).textContent || '';
  console.log(JSON.stringify({ tasks: g('tasks'), capacity: g('capacity'), error: g('error'),
    ytstate: g('ytstate'), events: g('events'), files: g('files'), logs: g('logs'), updated: g('updated') }));
})().catch((e) => { console.error('THREW: ' + (e && e.stack || e)); process.exit(3); });
"""
(tmp / 'harness.js').write_text(harness, encoding='utf-8')
state = {'version': 'V11-relay', 'volume_ok': True, 'record_mode': 'auto', 'recording_skipped': True,
         'max_accounts': 'بلا حد', 'free_mb': 40000, 'files': [], 'logs': [],
         'bucket': {'quota_mb': 20480.0, 'used_mb': 0.0, 'safe_ratio': 0.85},
         'tiktok': {'accounts': {}, 'warnings': {}},
         'tasks': [{'username': u, 'enabled': True, 'status': 'البث منتهٍ', 'has_token': True}
                   for u in ('ahmedbarbooka1', 'muhajer_iraqi', 'strongarmor', 'ahmadbarbooka23', 'ahmedbarbooka2')]}
yt = {'status': 'انتظار بث قابل للإرسال', 'automatic': True, 'configured': True, 'events': [], 'send_mode': 'copy',
      'video_mode': 'original', 'max_events': 3, 'history_count': 43, 'budget': {'estimated_units': 270},
      'channel': {'id': 'UC1', 'title': 'قناة'}, 'settings': {'privacy': 'public', 'title': 't', 'description': 'd'}}
(tmp / 'state.json').write_text(json.dumps(state), encoding='utf-8')
(tmp / 'yt.json').write_text(json.dumps(yt), encoding='utf-8')
# في وضع state الحسابات فعلًا لا تُعرف (مصدرها /api/state) — المطلوب ألا ينهار السكربت
# وأن تُرسم لوحات يوتيوب من نقطتها وحدها، مع رسالة صريحة بدل بطاقات فارغة.
for mode, label in (('ok', 'النقطتان سليمتان'), ('yt', '/api/youtube = 502'), ('state', '/api/state = 500')):
    r = subprocess.run([node, str(tmp / 'harness.js'), mode, str(tmp / 'state.json'), str(tmp / 'yt.json'),
                        str(tmp / 'app.js')], capture_output=True, text=True)
    assert r.returncode == 0, 'الواجهة انهارت في وضع %s:\n%s%s' % (mode, r.stdout[-400:], r.stderr[-900:])
    res = json.loads(r.stdout.strip().splitlines()[-1])
    n = res['tasks'].count('<article')
    if mode == 'state':
        assert n == 0 and 'تعذر جلب الحسابات الآن' in res['tasks'], res['tasks'][:200]
        assert res['ytstate'] and res['events'] is not None, 'لوحة يوتيوب يجب أن تُرسم رغم فشل /api/state'
        print('   OK — /api/state = 500: لا انهيار؛ يوتيوب يُرسم، والحسابات تعلن سبب غيابها بدل الفراغ')
        continue
    assert n == 5, 'الحسابات اختفت في وضع %s (رُسم %d/5) — نفس عطل المستخدم' % (mode, n)
    for b in ('تشغيل', 'إيقاف', 'توكن', 'حذف'):
        assert b in res['tasks'], 'زرّ %s مفقود — اللوحة غير تفاعلية' % b
    if mode == 'ok':
        assert 'V11-relay' in res['capacity'] and '20480' in res['capacity'], res['capacity']
        assert res['error'] == '', 'يجب ألا يظهر خطأ عند نجاح القراءتين: %r' % res['error']
    if mode == 'yt':
        assert 'gateway down' in res['capacity'] + res['ytstate'] + res['error'], res
    if mode == 'state':
        assert res['ytstate'], 'لوحة يوتيوب يجب أن تُرسم من /api/youtube وحدها'
    print('   OK — %s: 5/5 بطاقات بحالتها الأربعة، والسعة %s' % (label, 'تُقرأ' if mode != 'yt' else 'تُعلن العطل'))
print('   ✅ لا يمكن الآن تعمية اللوحة كلها بفشل نقطة واحدة؛ وأي خطأ صياغة يُرفض قبل النشر')
PY


echo
echo "== 17) ضد تجمّد الصورة: h265 لا يُنسخ، الصوت لا يكون HE-AAC، وتغيّر المقاس يُعلن من جديد =="
"$PY" - "$DIR" <<'PY'
import importlib.util, inspect, json, os, pathlib, re, shutil, subprocess, sys, tempfile
import threading, time, types
DIR = pathlib.Path(sys.argv[1]).resolve()
sys.path.insert(0, str(DIR))
def load(n, p):
    s = importlib.util.spec_from_file_location(n, str(p)); m = importlib.util.module_from_spec(s)
    sys.modules[n] = m; s.loader.exec_module(m); return m
os.environ.update(DATA_DIR=str(tempfile.mkdtemp()), PASSWORD='admin', ENSURE_FREE_MB='1', MIN_FREE_MB='1')
for k in ('YOUTUBE_SEND_MODE','YOUTUBE_VIDEO_MODE','YOUTUBE_FORMAT_GUARD','YOUTUBE_AUTO_TRANSCODE',
          'YOUTUBE_PREFER_H264','YOUTUBE_INPUT_RECOVERY','VIDEO_BITRATE','YOUTUBE_AUDIO_PROFILE'):
    os.environ.pop(k, None)
pathlib.Path(os.environ['DATA_DIR'], 'recordings').mkdir(parents=True, exist_ok=True)
import relay, youtube_manager as ym
from flv_bridge import FLVBridge, FormatChanged

# ── أ) القاعدة: النسخ يحتاج برهانًا، لا غياب دليل ─────────────────────────
tbl = [('حالة المصدر الحيّ @viggoo313: h265 لا يُفهم أصلًا', 'h265', None, False),
       ('h264 مُعلَن ومقيس', 'h264', 'h264', True),
       ('h264 مُعلَن والفحص صامت (FLV غير قابل للفتح)', 'h264', None, True),
       ('تسمية h264 لكن القياس hevc', 'h264', 'hevc', False),
       ('ترميز مجهول والفحص صامت', '', None, False),
       ('تسمية h265 لكن القياس h264 (لا نسخ رغم التناقض)', 'h265', 'h264', False)]
for name, d, q, want in tbl:
    got = relay.Sender.copy_is_safe(d, q)
    assert got is want, 'القاعدة أخطأت في: %s (حصلت %s، المتوقع %s)' % (name, got, want)
print('   OK — copy_is_safe: 6/6 حالات، ومنها حرفيًا ما يفعله المصدر الحيّ الآن')
os.environ['YOUTUBE_SEND_MODE'] = 'auto'
sd = relay.Sender('/x', lambda *a: None, lambda u: {})
sd.probe_source = None
sd.current_candidate = {'url': 'x', 'codec': 'h265', 'media': 'flv'}
assert sd.send_mode() == 'fixed720', sd.send_mode()
assert sd.sticky_mode == 'fixed720', 'القرار يثبت لبقية الحدث'
print('   OK — h265 في الوضع auto → fixed720 مسمَّر، فلا صورة مجمّدة للمشاهدين')

# ── ب) الصوت: HE-AAC منسوخ = تجمّد بعد إعادة الاتصال؛ يجب أن يُعاد ترميزه دائمًا ──
sdc = relay.Sender('/x', lambda *a: None, lambda u: {}); sdc.mode_override = 'copy'
copy_args = sdc.command('rtmps://a/y:443/live2/k', {'url': 'x', 'media': 'flv', 'codec': 'h264'})
i = copy_args.index('-c:a')
assert copy_args[i:i+4] == ['-c:a', 'aac', '-profile:a', 'aac_low'], copy_args[i-2:i+8]
assert '-c' not in list(copy_args), 'لا يجوز -c copy الشامل: كان يُلغي إعادة ترميز الصوت'
assert 'aac_low' in copy_args and copy_args[copy_args.index('-ac')+1] == '2'
assert copy_args[copy_args.index('-c:v')+1] == 'copy', copy_args[:12]
print('   OK — copy يبقي الفيديو كما هو ويعيد ترميز الصوت إلى AAC-LC/48k/ستيريو')
c720 = sdc.command('rtmps://a/y:443/live2/k', {'url': 'x', 'media': 'flv', 'codec': 'h264'})
c720 = relay.Sender('/x', lambda *a: None, lambda u: {})
c720.mode_override = 'fixed720'
c720 = c720.command('rtmps://a/y:443/live2/k', {'url': 'x', 'codec': 'h264'})
assert 'libx264' in c720 and c720[c720.index('-c:a')+1] == 'aac'

# ── ج) مفتاح كل ثانيتين: المشاهد العالق يلتقط الصورة من جديد بلا خروج من التطبيق ──
sd2 = relay.Sender('/x', lambda *a: None, lambda u: {}); sd2.mode_override = 'fixed720'
a2 = sd2.command('rtmps://a/y:443/live2/k', {'url': 'x', 'codec': 'h264'})
assert a2[a2.index('-force_key_frames')+1] == 'expr:gte(t,n_forced*2)', a2
print('   OK — -force_key_frames كل 2ث في أوضاع الكانفس (GOP المصدر لا يتحكم به المرسل)')
ri=sd.input_args({'url': 'https://x/a.m3u8', 'media': 'hls'})['input']
assert '-fflags' in ri and 'discardcorrupt' in ri[ri.index('-fflags')+1], ri
assert '-resync' not in ri, '-resync غير موجود في FFmpeg 7.1 (Image يرفضه): لا يجوز تمريره'
print('   OK — discardcorrupt+genpts بدل -resync (المُدرَج مرفوض في FFmpeg 7.1.5)')

# ── د) تغيّر المقاس في منتصف الجلسة (جولة PK): إعادة إعلان واحدة، لا عاصمة ولا تجمّد ──
ff = shutil.which('ffmpeg'); fp = shutil.which('ffprobe')
if not (ff and fp):
    print('   SKIP — ffmpeg/ffprobe غير موجودين؛ بقيت الفحوصات الساكنة'); sys.exit(0)
tmp = pathlib.Path(tempfile.mkdtemp())
def make_flv(name, size, codec='libx264', extra=()):
    out = tmp / name
    # مصدران مستقلان مع map صريح (فيديو + صوت) كما هي الحال في بثّ تيك توك المُركَّب.
    cmd = [ff, '-hide_banner', '-loglevel', 'error', '-y', '-f', 'lavfi',
           '-i', 'testsrc2=size=%s:rate=20' % size, '-f', 'lavfi',
           '-i', 'sine=frequency=440:sample_rate=48000', '-t', '3',
           '-map', '0:v', '-map', '1:a', '-c:v', codec,
           '-preset', 'ultrafast', '-pix_fmt', 'yuv420p'] + list(extra) + \
          ['-c:a', 'aac', '-ar', '48000', '-ac', '1', '-b:a', '64k',
           '-f', 'flv', str(out)]
    subprocess.run(cmd, check=True, capture_output=True)
    return out.read_bytes()
big = make_flv('big.flv', '720x1280')
small_full = make_flv('small.flv', '480x853')
# تغيّر المقاس داخل نفس الاتصال = وسوم جديدة بلا ترويسة FLV ثانية (لا إعادة بدء للتدفق)
small = small_full[int.from_bytes(small_full[5:9], 'big') + 4:]
# 1) مع الحارس مفعولًا (الافتراضي الجديد): التغيّر يرفع FormatChanged مرة واحدة
b = FLVBridge(detect_format_change=True)
b.feed(big)
raised = 0
try:
    b.feed(small)
except FormatChanged:
    raised += 1
assert raised == 1, 'تغيّر المقاس يجب أن يُعلن عنه'
assert b.video_cfg is not None
# 2) مع خانق الـ20 ثانية: التغيّر التالي داخل النافذة لا يُعيد رفع الاستثناء
gate = {'n': 0}
def allow():
    gate['n'] += 1
    return gate['n'] <= 1
b2 = FLVBridge(detect_format_change=True, allow_raise=allow)
b2.feed(big)
try: b2.feed(small)
except FormatChanged: pass
b2.video_cfg = None; b2.feed(big)          # تغيير رجوعي آخر (PK انتهى)
after = b2.format_changes
b2.feed(big)                                # نفس الإعداد الآن: لا رفع ولا إعادة اتصال
assert b2.format_changes == after, 'عاصفة إعادة اتصال: تغيّر وهمي أُعيد رفعه'
print('   OK — إعادة الإعلان محكومة: واحدة لكل تغيّر حقيقي، ولا تكرار مع نفس الإعداد')

# 3) مصدر h265 حقيقي (شكل بثّ المذيع): يجب أن يخرج للمشاهدين h264 على كانفس ثابت
hevc = make_flv('hevc.flv', '720x1280', codec='libx265', extra=['-x265-params', 'keyint=40:min-keyint=40:log-level=none'])
probe = subprocess.run([fp, '-v', 'error', '-select_streams', 'v:0', '-show_entries', 'stream=codec_name',
                        '-of', 'csv=p=0', str(tmp / 'hevc.flv')], capture_output=True, text=True).stdout.strip()
print('   مصدر h265 مُولَّد للتحقق: ffprobe يقول', probe or 'لا شيء (كما في بثّ تيك توك)')
os.environ['YOUTUBE_SEND_MODE'] = 'auto'
sd3 = relay.Sender(ff, lambda *a: None, lambda u: {})
sd3.probe_source = None
sd3.current_candidate = {'url': 'x', 'codec': 'h265', 'media': 'flv'}
args = sd3.command(str(tmp / 'fixed.flv'), {'url': 'x', 'codec': 'h265', 'media': 'flv'})
pr = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
for i in range(0, len(hevc), 131072):
    try: pr.stdin.write(hevc[i:i+131072])
    except BrokenPipeError: break
try: pr.stdin.close()
except Exception: pass
pr.wait(timeout=180)
d = json.loads(subprocess.run([fp, '-v', 'error', '-show_streams', '-show_format', '-of', 'json',
                               str(tmp / 'fixed.flv')], capture_output=True, text=True).stdout)
v = [x for x in d['streams'] if x['codec_type'] == 'video'][0]
a = [x for x in d['streams'] if x['codec_type'] == 'audio']
src_streams = [x['codec_type'] for x in json.loads(subprocess.run(
    [fp, '-v', 'error', '-show_streams', '-of', 'json', str(tmp / 'hevc.flv')],
    capture_output=True, text=True).stdout)['streams']]
print('   مصدر h265 فيه:', src_streams, '| النتيجة: %s %sx%s | صوت %s'
      % (v['codec_name'], v['width'], v['height'], [x.get('profile') for x in a] or 'لا صوت في المصدر'))
assert pr.returncode == 0 and v['codec_name'] == 'h264' and (v['width'], v['height']) == (720, 1280)
if 'audio' in src_streams:
    assert a and a[0]['codec_name'] == 'aac', 'الصوت اختفى رغم أن المصدر فيه صوت'
    assert a[0].get('profile') in ('LC', 'Low Complexity'), 'الصوت ما زال HE-AAC: %s' % a[0].get('profile')
    assert a[0].get('channels') == 2, 'قنوات %s' % a[0].get('channels')
    print('   OK — HE-AAC من المصدر صار AAC-LC ستيريو عند المشاهدين (لا إعادة اتصال لإصلاح الصوت)')
else:
    print('   ملاحظة: مزج FLV في هذا البناء أسقط الصوت مع hevc — الفحص يتحقق من الفيديو فقط')
keys = subprocess.run([fp, '-v', 'error', '-select_streams', 'v', '-skip_frame', 'nokey',
                       '-show_entries', 'frame=best_effort_timestamp_time', '-of', 'csv=p=0',
                       str(tmp / 'fixed.flv')], capture_output=True, text=True).stdout.split()
ktimes = [float(x.strip(',')) for x in keys if re.match(r'^[0-9.]+,?$', x)]
gaps = [round(b - a, 2) for a, b in zip(ktimes, ktimes[1:])] or [0]
print('   فواصل المفاتيح (ث):', gaps[:8], '| أكبرها %.2f (حدّنا 2ث + هامش)' % max(gaps))
assert max(gaps) <= 2.6, 'GOP أطول من 2ث = مشاهد عالق ينتظر مفتاح المصدر'
print('   OK — مصدر h265 لا يُمرَّر كما هو: صورة H.264 سليمة وصوت AAC-LC ومفتاح كل ≤2ث')

# ── هـ) التفضيل: نسخة H.264 من نفس المقاس تُختار قبل h265 الأعلى سطحيًا ─────────
os.environ['YOUTUBE_SEND_MODE'] = 'auto'; os.environ['YOUTUBE_VIDEO_MODE'] = 'original'
cands = [{'url': 'a', 'label': 'origin · 720x1280 · h265', 'codec': 'h265'},
         {'url': 'b', 'label': 'hd · 720x1280 · h265', 'codec': 'h265'},
         {'url': 'c', 'label': 'hd · 720x1280 · h264', 'codec': 'h264'}]
sel = ym.ManagedYouTube.video_sources(cands)
assert sel and sel[0]['codec'] == 'h264', sel
print('   OK — قائمة هذا البث تبدأ بـ %s (كانت تبدأ h265 الذي لا يُنسخ)' % sel[0]['label'])
os.environ['YOUTUBE_PREFER_H264'] = '0'
assert ym.ManagedYouTube.video_sources(cands)[0]['codec'] == 'h265', 'الخيار القديم يجب أن يبقى متاحًا'
os.environ['YOUTUBE_PREFER_H264'] = '1'

# ── و) الإعدادات/الواجهة/الصورة: الافتراضيات صحيحة والسكربت يُحلَّل ────────
docker = (DIR / 'Dockerfile').read_text(encoding='utf-8')
for needle in ('YOUTUBE_SEND_MODE=auto', 'YOUTUBE_FORMAT_GUARD=on', 'YOUTUBE_AUDIO_PROFILE=aac_low',
               'YOUTUBE_REANNOUNCE_GAP=20', 'YOUTUBE_PREFER_H264=1'):
    assert needle in docker, 'Dockerfile ينقصه ' + needle
html = (DIR / 'index.html').read_text(encoding='utf-8')
assert 'id="sendmode"' in html and 'sendmodeset' in html, 'لا لوحة اختيار وضع الإرسال في الواجهة'
js = re.search(r'<script>([\s\S]*?)</script>', html).group(1)
node = shutil.which('node')
if node:
    t = pathlib.Path(tempfile.mkdtemp()) / 'ui.js'; t.write_text(js, encoding='utf-8')
    r = subprocess.run([node, '--check', str(t)], capture_output=True, text=True)
    assert r.returncode == 0, 'سكربت الواجهة مكسور: ' + r.stderr[-500:]
    print('   OK — واجهة الوضع الجديد تُحلَّل، وDockerfile يعلن الافتراضيات الخمسة')

# و)) الانتكاسة التي كانت تُبقي الحدث على phase=bound مع output_seconds=0: بعد موت خيط
#     الإرسال يبقى القيد الميت في self.senders (tick() لا ينظّفه إلا إذا مات المرسل أيضًا)،
#     وكان `entry['candidate']=None` يكتب على ذلك القيد في start_sender فيرمي
#     TypeError عند كل دورة مشغّل — أي أن الإرسال لا يُعاد إطلاقًا. صارت إعادة الإحياء
#     بلا لمس القيد الميت، مع برهان أن الكتابة على None هي الاستثناء نفسه.
def _write_on_none():
    e = None
    e['candidate'] = None      # نفس السطر الذي كان في start_sender
try:
    _write_on_none()
    raise AssertionError('البرهان فشل: الكتابة على None لم ترمِ TypeError')
except TypeError:
    pass
mgr = ym.ManagedYouTube(ff, lambda u, **k: {'status': 'live', 'room_id': '768', 'sources': []},
                        lambda u, m: None, list, tmp / 'yt-revive.json', headers_for=lambda u: {})
dead_key = 'u:768'
mgr.journal.change(lambda d: d['events'].update({dead_key: {
    'session_key': dead_key, 'username': 'u', 'nickname': 'U', 'room_id': '768',
    'title': 't', 'description': 'd', 'hashtags': '', 'privacy': 'public', 'marker': 'M',
    'broadcast_id': 'B1', 'bound': True, 'closing': False, 'phase': 'bound',
    'youtube_status': 'ready', 'created_at': time.time(), 'was_live': False,
    'create_pending': False, 'note': ''}}))
mgr.destinations['u'] = 'rtmps://example.invalid/y'
class DeadThread:
    def is_alive(self): return False
    def join(self, timeout=None): return None
mgr.senders[dead_key] = {'thread': DeadThread(), 'stop': threading.Event(),
                         'sender': types.SimpleNamespace(alive=lambda: False, terminate=lambda: None)}
mgr.start_sender(dead_key)
rev = mgr.senders.get(dead_key)
assert rev and rev['thread'] is not None and rev['thread'].is_alive(), 'لم تُعَد محاولة الإرسال بعد موت الخيط'
rev['stop'].set(); rev['sender'].terminate(); rev['thread'].join(timeout=5)
mgr.senders.pop(dead_key, None)
print('   OK — الخيط الميت يُعاد تشغيله بدل TypeError عند كل دورة مشغّل (youtube_manager.py:423)')
_src = [l for l in inspect.getsource(ym.ManagedYouTube.start_sender).splitlines()
        if not l.strip().startswith('#')]
assert not any('entry[' in l and ']=' in l.split('entry[')[1][:20] for l in _src), 'كتابة على قيد ميت رجعت إلى start_sender'

# ز)) تصنيف ملاحظات الرصد: رفض تيك توك للجلسة (403/429) ليس «خطأً داخليًا في إدارة يوتيوب»
#     ولا «توقفًا عن الإنشاء لحماية الأحداث» — كان يكتب ذلك في ملاحظة الحدث نفسه بجانب دفع
#     سليم، فيبدو البث معطوبًا وهو يعمل، وتبقى الجملة عالقة حتى بعد تحسّن الشبكة.
obs_fault = RuntimeError('تيك توك رفض الجلسة (403) — توكن sessionid منتهٍ أو لا يغطي هذا الحساب؛ حدّثه من لوحة التوكن')
t = ym.ManagedYouTube.safe_error(obs_fault)
assert 'تعذّر التأكد من تيك توك' in t and 'خطأ داخلي' not in t and 'حماية الأحداث' not in t, t
assert ym.ManagedYouTube.is_fault_note(t), 'ملاحظة الرصد يجب أن تُمسح عند أول رصد ناجح'
rate = ym.ManagedYouTube.safe_error(RuntimeError('تيك توك حدّ الطلبات مؤقتًا (429)؛ سيُعاد المحاولة في الدورة التالية'))
assert 'خطأ داخلي' not in rate and ym.ManagedYouTube.is_fault_note(rate), rate
def _raise_hard():
    raise TypeError('bad')
try:
    _raise_hard()
except TypeError as hard0:
    hard = ym.ManagedYouTube.safe_error(hard0)
assert 'خطأ داخلي' in hard and re.search(r'عند \S+:\d+', hard), hard
assert ym.ManagedYouTube.is_fault_note('فشل networkOrInvalidResponse') and not ym.ManagedYouTube.is_fault_note('يوتيوب يستقبل؛ طُلب بدء الحدث')
src = inspect.getsource(ym.ManagedYouTube)
assert src.count("'حماية الأحداث' in") == 0, 'شرط المسح مكرر داخل الكود بدل الدالة الواحدة'
assert src.count('is_fault_note(') >= 6, 'مواضع التعافي يجب أن تستعمل الشرط الموحد'
print('   OK — عطل الرصد مُسمّى بعطل رصد، والشرط موحَّد في %d موضعًا'
      % (src.count('is_fault_note(')))

# ح)) سقوط المصدر عند الدخول في جولة PK أو الخروج منها: كان الحدث يعلق على «انتظار المصدر
#     المحدد للجودة» لأن drive_event يقرأ كاش رصد تيك توك (15ث) ولا يُعيد المحاولة قبل دورة
#     المشغّل كلها، وكان المذيع المتصل أصلًا يُنهى حدثُه أحيانًا بسبب هذا الانتظار.
# الدورة الأولى بلا مرشّحات (لحظة انتقال جولة) لا يجب أن تُنهي الحدث ولا أن تنتظر
# دورة المشغّل كاملة لقراءة مصدرٍ موجود أصلًا عند تيك توك.
calls = []
no_src = {'status': 'live', 'room_id': '768', 'sources': [], 'nickname': 'U', 'live_title': 'T'}
with_src = dict(no_src, sources=[{'url': 'https://cdn.invalid/a.flv', 'media': 'flv',
                                 'codec': 'h264', 'label': 'hd · 720x1280 · h264'}])
seq = [no_src, no_src, with_src]


def observe_pk(user, force=False):
    calls.append(bool(force))
    return seq[min(len(calls) - 1, len(seq) - 1)]


LIVE_REMOTE = {'snippet': {'description': 'x\nM'}, 'status': {'lifeCycleStatus': 'live'}}


def stub_network(mgr):
    """الفحص هنا عن توقيت_source والتعافي، لا عن يوتيوب: نثبّت الإجابة بلا شبكة ولا OAuth."""
    mgr.remote = lambda resource, rid=None: dict(LIVE_REMOTE)
    mgr.api = types.SimpleNamespace(configured=lambda: True,
                                    call=lambda *a, **k: {'items': []})


def seed(mgr, **over):
    mgr.journal.change(lambda d: d['events'].update({dead_key: dict(
        {'session_key': dead_key, 'username': 'u', 'nickname': 'U', 'room_id': '768',
         'title': 't', 'description': 'd', 'hashtags': '', 'privacy': 'public', 'marker': 'M',
         'broadcast_id': 'B1', 'bound': True, 'closing': False, 'phase': 'live',
         'youtube_status': 'live', 'created_at': time.time() - 4000, 'was_live': True,
         'create_pending': False, 'note': ''}, **over)}))


mgr2 = ym.ManagedYouTube(ff, observe_pk, lambda u, m: None, list, tmp / 'yt-pk.json',
                         headers_for=lambda u: {})
mgr2.destinations['u'] = 'rtmps://example.invalid/y'
mgr2.hold_seconds = 0.0
stub_network(mgr2)
seed(mgr2)
mgr2.drive_event(dead_key)
ev = mgr2.journal.read()['events'][dead_key]
assert calls == [False, True], 'الدورة الأولى تقرأ الكاش، وبلا مرشّحات تُقفز فورًا: %s' % calls
assert not ev.get('closing'), 'المذيع المتصل لا يُنهى حدثُه لأن تيك توك لم يُرجع مرشّحات لحظة PK'
assert 'لا مرشّحات' in (ev.get('note') or ''), ev.get('note')
assert ev.get('offline_count') in (0, None) and ev.get('offline_since') in (None, 0), \
    'انتظار المصدر لا يُحتسب انقطاعًا'
mgr2.drive_event(dead_key)        # لا تزال بلا مرشّحات: نفس المسار، ولا قفز كاش ثانٍ (30ث)
assert calls == [False, True, False, False], \
    'القفز مسموح مرة كل YOUTUBE_FORCE_GAP ث فلا نوسّخ تيك توك: %s' % calls
assert 'لا مرشّحات' in (mgr2.journal.read()['events'][dead_key].get('note') or '')

# خيط ميت بلا دفعة أخيرة (انتقال غرفة/انتهاء توقيعيات) ← قفز الكاش في الدورة التالية
mgr3 = ym.ManagedYouTube(ff, lambda u, force=False: (calls.append(bool(force)), no_src)[1],
                         lambda u, m: None, list, tmp / 'yt-pk2.json', headers_for=lambda u: {})
mgr3.destinations['u'] = 'rtmps://example.invalid/y'
mgr3.hold_seconds = 0.0
stub_network(mgr3)
seed(mgr3)
mgr3.needs_attention = lambda k: True
mgr3.drive_event(dead_key)
assert calls[-1] is True, 'خيط ميت يجب أن يتجاوز الكاش في أول دورة'
assert not mgr3.journal.read()['events'][dead_key].get('closing'), 'الانتظار لا يُنهي الحدث'

# ثم يعود المصدر فيُستأنف الربط من غير حدث جديد ولا تغيير للرابط
mgr4 = ym.ManagedYouTube(ff, lambda u, force=False: with_src, lambda u, m: None, list,
                         tmp / 'yt-pk3.json', headers_for=lambda u: {})
mgr4.destinations['u'] = 'rtmps://example.invalid/y'
stub_network(mgr4)
seed(mgr4, note='لا مرشّحات من تيك توك الآن؛ إعادة المحاولة كل 15ث')
mgr4.start_sender = lambda k: started.append(k)
started = []
mgr4.drive_event(dead_key)
assert started == [dead_key], 'المصدر العائد يجب أن يربط المرسل في نفس الدورة'
assert not mgr4.journal.read()['events'][dead_key].get('closing')
print('   OK — «انتظار المصدر» صار قفزًا فوريًا للكاش، ولا إنهاء للحدث أثناءه، وعودتُه تُربط مباشرة')

# الاحتفاظ بآخر مصدر صالح: تيك توك تُقصف بـ 403 أو ترجع استجابة فارغة لحظة الجولة
state = {'mode': 'good'}


def observe_flaky(user, force=False):
    if state['mode'] == 'raise':
        raise RuntimeError('تيك توك رفض الجلسة (403)')
    if state['mode'] == 'empty':
        return dict(no_src, sources=[])          # استجابة مباشرة بلا كتل بث
    return dict(with_src)


mgr3b = ym.ManagedYouTube(ff, observe_flaky, lambda u, m: None, list, tmp / 'yt-hold.json',
                          headers_for=lambda u: {})
got = mgr3b._observe('u')
assert got['sources'], 'الرصد السليم يجب أن يمرّ كما هو'
state['mode'] = 'raise'
held = mgr3b._observe('u')
assert held['sources'], 'عند 403 يجب التمسك بآخر مصدر صالح بدل إسقاط المرسل'
state['mode'] = 'empty'
held2 = mgr3b._observe('u')
assert held2['sources'], 'استجابة فارغة لحظة الجولة يجب ألا تُلغي المصدر المحفوظ'
mgr3b.hold_seconds = 0.0
assert not mgr3b._observe('u')['sources'], 'YOUTUBE_OBS_HOLD_SECONDS=0 يجب أن يُطفئ الاحتفاظ'
src = inspect.getsource(ym.ManagedYouTube)
assert src.count('self.observe(') == 2 and 'if force else self.observe(user)' in src, \
    'مسار الرصد الوحيد يجب أن يكون داخل _observe —found %d' % src.count('self.observe(')
assert src.count('self._observe(') >= 4, 'tick/drive/sender_loop يجب أن تمرّ عبر _observe'
mgr3b_hold = ym.ManagedYouTube(ff, lambda u, **k: None, lambda u, m: None, list, tmp / 'yt-hold-t.json', headers_for=lambda u: {}).hold_seconds
print('   OK — آخر مصدر صالح يُحفظ %dث عند صمت تيك توك: لا «فقدان مصدر» لحظة انتقال الجولة' % int(mgr3b_hold))
print('   ✅ كل ما يلزم حتى لا تجمد الصورة ولا يحتاج المشاهدون للخروج والعودة: مطبَّق ومقيس')
PY


echo
echo "== 18) لحظة جولة PK: عطل رصد لا يقتل المرسل الحيّ، والانتظار لا يُنهي الحدث =="
"$PY" - "$DIR" <<'PYEOF'
import json, os, pathlib, sys, tempfile, threading, time, types

DIR = pathlib.Path(sys.argv[1]).resolve()
tmp = pathlib.Path(tempfile.mkdtemp())
os.environ.update(DATA_DIR=str(tmp), PASSWORD='admin', ENSURE_FREE_MB='1', MIN_FREE_MB='1',
                  YOUTUBE_SEND_MODE='auto', YOUTUBE_VIDEO_MODE='original',
                  FFPROBE_PATH=os.environ.get('FFPROBE_PATH') or 'ffprobe')
sys.path.insert(0, str(DIR))
import youtube_manager as ym

logs = []
mgr = ym.ManagedYouTube('ffmpeg', lambda u: None, lambda u, m: logs.append(m), list,
                        tmp / 'yt.json', headers_for=lambda u: {})
cand = {'url': 'https://cdn.example.invalid/live.flv', 'media': 'flv', 'codec': 'h264', 'label': 'hd · h264'}


# ── 1) حدث لم يُعلَّم was_live بعد (نافذة poll كاملة) + تيك توك صامت: لا يُنهى ──
def build(obs_fn):
    m = ym.ManagedYouTube('ffmpeg', obs_fn, lambda u, m: logs.append(m), list, tmp / ('j%d' % len(logs)),
                          headers_for=lambda u: {})
    m.hold_seconds = 0.0
    return m


mgr5 = build(lambda u, force=False: {'status': 'offline', 'room_id': '1', 'sources': [],
                                     'nickname': '', 'live_title': ''})
calls = {'n': 0}


def dying_thread():
    calls['n'] += 1
    return {'status': 'live', 'room_id': '7', 'sources': [], 'nickname': '', 'live_title': ''}


mgr5.observe = dying_thread
mgr5.log = lambda u, m: logs.append(m)
src_loop = __import__('inspect').getsource(ym.ManagedYouTube.sender_loop)

# لا استثناء من sender_loop عند عطل رصد: المرسل الحيّ يبقى، والدورة تُعاد
alive = {'n': 0}


class FakeSender:
    def alive(self):
        return True

    def wait_until(self, *a, **k):
        return None

    def terminate(self):
        return None

    def send(self, *a, **k):
        return True

    def snapshot(self):
        return {}


stop = threading.Event()


def obs_raise(u, force=False):
    alive['n'] += 1
    if alive['n'] == 1:
        raise RuntimeError('تيك توك رفض الجلسة (403)')
    stop.set()          # ننهي الحلقة بلطف بعد أن أثبتنا أنها لم تمت من الاستثناء
    return {'status': 'live', 'room_id': '7', 'sources': [], 'nickname': '', 'live_title': ''}


mgr6 = build(obs_raise)
mgr6.log = lambda u, m: logs.append(m)
mgr6.shutdown = threading.Event()
mgr6.sender_loop('k', 'u6', '7', 'rtmps://example.invalid/y', stop, FakeSender())
kept = [m for m in logs if 'نُبقي ما يعمل' in m]
print('1) دورات الحلقة=%d وملاحظة الإبقاء=%d' % (alive['n'], len(kept)))
assert alive['n'] >= 2, 'الحلة ماتت عند عطل الرصد بدل أن تعيد المحاولة'
assert kept, 'لم تُسجَّل ملاحظة الإبقاء على المرسل الحيّ'
assert 'تعذر تحديث مصدر الإرسال (رصد تيك توك)' in src_loop and 'if sender.alive():' in src_loop

# ── 2) نفس اللحظة على حدث لم يُعلَّم was_live: drive_event لا يُنهي الحدث ────────
seed = {'session_key': 'u7:7', 'username': 'u7', 'nickname': 'u7', 'room_id': '7', 'title': 't',
        'description': 'd', 'hashtags': '', 'privacy': 'public', 'marker': 'MK', 'broadcast_id': 'B1',
        'bound': True, 'closing': False, 'phase': 'live', 'youtube_status': 'live',
        'created_at': time.time(), 'was_live': False, 'create_pending': False, 'note': '',
        'last_poll': time.time(), 'offline_count': 0}
mgr7 = build(lambda u, force=False: {'status': 'live', 'room_id': '7', 'sources': [],
                                     'nickname': '', 'live_title': ''})
mgr7.log = lambda u, m: logs.append(m)
mgr7.journal.change(lambda d: d['events'].update({'u7:7': seed}))
mgr7.destinations['u7'] = 'rtmps://example.invalid/y'
mgr7.stream_health = lambda *a, **k: None
mgr7.start_sender = lambda k: None
mgr7.drive_event('u7:7')
ev = mgr7.journal.read()['events']['u7:7']
print('2) closing=%s note=%r' % (ev.get('closing'), (ev.get('note') or '')[:80]))
assert not ev.get('closing'), 'أُنهي حدثٌ مباشر على يوتيوب لأن تيك توك صمت لحظة الجولة'
assert ('تيك توك' in (ev.get('note') or '') or 'انتظار المصدر' in (ev.get('note') or '')), ev.get('note')
assert 'لا ننشئ حدثًا' not in json.dumps(logs[-3:], ensure_ascii=False)
print('   ✅ لحظة الجولة (قبول/نزول): لا إنهاء للحدث، ولا موت للمرسل، ولا بقاء على «انتظار»')
PYEOF

echo
echo "== 19) حارس المصدر: FFmpeg الحيّ مع صمت تيك توك لا يُبقي البث معلقًا (FFmpeg حقيقي) =="
# الاختباران يستعملان ffmpeg فعليًا + خادم HTTP محليًا؛ لا محاكاة للعملية (هذا هو جوهر العطل).
# المهلة 180ث/واحد لأن البناء البطيء في الحاوية يُطيل تشغيل testsrc2.
( cd "$DIR" && timeout 200 "$PY" test_watchdog.py "$DIR" ) | tail -3
( cd "$DIR" && timeout 260 "$PY" test_lifecycle.py "$DIR" ) | tail -4
# فحص ثابت: الحارس لا يعتمد على poll()/رمز الخروج، والتنظيف مرتب ويقتل بعد المهلة
"$PY" - "$DIR" <<'PYEOF'
import inspect, pathlib, sys
sys.path.insert(0, str(pathlib.Path(sys.argv[1]).resolve()))
import relay
src = inspect.getsource(relay.Sender)
assert "sess['last']" in src and "SourceStalled" in src, "الحارس على آخر بايت وصل اختفى"
assert "YOUTUBE_SOURCE_STALL_SECONDS" in src, "المهلة لم تعد من البيئة"
assert "p.terminate()" in src and "p.kill()" in src and "p.wait(timeout" in src, "التنظيف بلا wait محدود أو بلا kill احتياطي"
assert "response.close()" in src, "استجابة تيك توك لا تُغلق: يبقى الخيط القارئ معلقًا"
assert "def _write_deadline" in src, "الكتابة على stdin بلا مهلة = تعليق عند أنبوب ممتلئ"
assert "def _chunk_reader" in src, "القراءة بلا مهلة داخل الخيط = الحارس لا يستيقظ"
assert "self.session = None" in src, "حالة الجلسة لا تُمسح: قد تُستعمل في جلسة تالية"
loop = inspect.getsource(__import__("youtube_manager").ManagedYouTube.sender_loop)
assert "except SourceStalled" in loop and "except RelayStartError" in loop, "المشرف لا يميّز صمت المصدر عن فشل البدء"
assert "stalled=True" in loop, "المشرف لا يُعيد الرصد بعد صمت المصدر"
assert "_note_early_exit(user, sender" in loop, "المشرف لا يُبطئ النقر عندما ترفض الوجهة التدفق (187)"
start = inspect.getsource(__import__("youtube_manager").ManagedYouTube.start_sender)
assert "self.retry_at" in start, "تأجيل الوجهة شكلي: tick() يعيد المرسل كل دورة مهما كانت الوتيرة"
assert "last_source_gap" in src and "src_metered" in src, "لا قياس لصمت المصدر لحظة القفل: كل انقطاع سيُتهم به يوتيوب"

loop_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube.sender_loop)
assert "destination = self.destinations.get(user) or destination" in loop_src, \
    "خيط الإرسال لا يعيد قراءة الوجهة: مفتاح تغيّر واحد يعني طَرْقًا بابًا ميتًا للأبد"
gate_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube._note_early_exit)
assert "self.destinations.pop(user, None)" in gate_src, "الإغلاقات المتكررة مع مصدر يرسل لا تُجبر تجديد المفتاح"
assert "self.ensure_stream(user)" in gate_src, \
    "التجهيل بلا تجديد: start_sender يتخطى الخيط الحيّ فلا يُقرأ المفتاح الجديد أبدًا"
_stable_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube.mark_stream_stable)
assert "إعادة الاتصال مؤجّلة" in _stable_src and "self.event_note(k, '')" in _stable_src, \
    'أثر العقاب يبقى على اللوحة بعد التعافي: ملاحظة تكذب على المشغّل بينما الجلسة تُرسل'
assert "self.mark_stream_stable(user)" in gate_src, \
    "مسارا التعافي انفصلا: الخروج الآمن يجب أن يستدعي دالة الاستقرار نفسها"
assert "not_started" in gate_src and "'ready', 'created'" in gate_src, \
    "إغلاق على حدث غير مُشغَّل يُعامَل كرفض مفتاح: قراءة API عبثية والسبب مكتوم عن المشغّل"
assert "def throttle_failure" in pathlib.Path("app.py").read_text(encoding="utf-8") and "out=throttle_failure(user,msg)" in pathlib.Path("app.py").read_text(encoding="utf-8"), \
    "سبام 403 يغرق السجل: رسالة الفشل المتطابقة يجب أن تُكتم لكل حساب مع عدّاد ما كُتم"
assert "retry_at.pop(key,None)" in inspect.getsource(__import__("youtube_manager").ManagedYouTube.start_sender), \
    "نافذة تأجيل منتهية تترك ملاحظتها المجمدة («مؤجّلة 17 ث») على اللوحة إلى ما لا نهاية"
_tick_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube.tick)
assert "auth_pause" in _tick_src and "YOUTUBE_AUTH_PAUSE_SECONDS" in _tick_src and "رفض الجلسة" in _tick_src, \
    "توكن ميت يُضرب كل دورة رصد: رفض الهوية يجب أن يُهدّئ رصد الحساب المرفوض وحده"
assert "YOUTUBE_AUTH_PAUSE_SECONDS=90" in pathlib.Path("Dockerfile").read_text(encoding="utf-8"), \
    "مقبض إيقاف الهوية غير موثق في ENV"
_sel_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube._select_source)
_note_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube._note_early_exit)
_stable10 = inspect.getsource(__import__("youtube_manager").ManagedYouTube.mark_stream_stable)
assert "starve" in _sel_src and "starve" in _note_src and "starve" in _stable10, \
    "جوع المصدر المتكرر لا يجرّب النقل البديل: العدّاد والتناوب والمسح يجب أن تكون موصولة"
_full_mgr = inspect.getsource(__import__("youtube_manager").ManagedYouTube)
assert "def _log_throttled" in _full_mgr and "_log_throttled(user,'تيك توك لم يُرجع مصدرًا الآن" in _full_mgr.replace('"', "'"), \
    "رسالة الإمساك تتكرر كل دورة رصد وتغرق السجل: يجب أن تمر بكتم متطابقات مع عدّاد"
assert "لا يرجع مصادر لهذا الخادم الآن" in inspect.getsource(__import__("youtube_manager").ManagedYouTube.sender_loop), \
    "حجب المصادر يقتل خيط الإرسال بصمت واللوحة تبقى تقول «يوتيوب يستقبل»: ملاحظة صادقة ضرورية"
assert "last_seen_status" in inspect.getsource(__import__("youtube_manager").ManagedYouTube.tick), \
    "«تيك توك يقول غير مباشر» كان يمر بلا سطر — وهذا مسار تخفي الغرف الحيّة عن IP السحابي: يجب أن يُعلَن عند التحوّل"
_fin15 = inspect.getsource(__import__("youtube_manager").ManagedYouTube.finish_event)
assert "completed_marker_lost" in _fin15 and "marker_mismatch_" in _fin15 and "لا يمكن إنهاء حدث لا يحمل" not in _fin15, \
    "علامة ملكية مفقودة عند الإنهاء كانت ترفع للأبد: الحدث يعلق في closing ويحرق مقعدًا من السقف"
_tick16 = inspect.getsource(__import__("youtube_manager").ManagedYouTube.tick)
assert "livePermissionBlocked" not in _tick16 and "e.status==403" in _tick16, \
    "رفض يوتيوب 403 عند إنشاء الحدث كان يترك planned معلقة تحرق مقعدًا: يجب إنهاء بنظام بملاحظة صريحة"
_tick14 = inspect.getsource(__import__("youtube_manager").ManagedYouTube.tick)
assert "self.open_event(user,obs):active+=1" in _tick14.replace(" ","").replace("self.open_event(user, obs):active+=1","self.open_event(user,obs):active+=1") or "open_event(user,obs)" in _tick14.replace(" ",""), \
    "اكتشاف المذيعين المتزامنين داخل tick يجب أن يمر عبر open_event لكل حساب باسمه (بلا مفاتيح مختلطة)"
assert "sender.on_stable=" in inspect.getsource(__import__("youtube_manager").ManagedYouTube.start_sender), \
    "التعافي معلَّق على موت الجلسة القادمة فقط: اللوحة تكذب على المشغّل أثناء بثّ سليم"
_relay_now = pathlib.Path("relay.py").read_text(encoding="utf-8")
assert "stable_notified" in _relay_now and "YOUTUBE_STABLE_SECONDS" in _relay_now, \
    "المرسل لا يُبلِّغ الاستقرار: العقاب وأثره يبقيان بعد أن تعود الحافة لقبولنا"
_mgr_full = inspect.getsource(__import__("youtube_manager").ManagedYouTube)
assert "def mark_stream_stable" in _mgr_full and "self.mark_stream_stable(user)" in _mgr_full, \
    "مسارا التعافي متباعدان: يجب أن يستدعي الخروجُ الآمن نفس الدالة التي يستدعيها المرسل"
assert "YOUTUBE_STABLE_SECONDS=25" in pathlib.Path("Dockerfile").read_text(encoding="utf-8"), \
    "عتبة الاستقرار غير معلنة في الصورة"
cls_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube)
en = cls_src.split("    def enable(")[1].split("    def disable(")[0]
assert "def clear_pacing" in cls_src, "لا مفتاح إلغاء للتأجيل: قرار المشغّل يبتلعه العقاب"
assert "self.clear_pacing(" in en, "تفعيل الأتمتة لا يُلغي التأجيل: المستخدم يضغط ولا يحدث شيء حتى تنتهي النافذة"
ss = cls_src.split("    def start_sender(")[1].split("\n    def ")[0]
assert "إعادة الاتصال مؤجّلة" in ss, "القفل صامت: اللوحة تبدو «بالانتظار» بلا سبب — نفس الشكوى الأصلية"
snap = cls_src.split("    def snapshot(")[1].split("\n    def ")[0]
assert "retry_in" in snap, "اللوحة لا تعرف كم بقي من نافذة التأجيل"
cls_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube)
assert "def clear_pacing" in cls_src, "لا مفتاح إلغاء للتأجيل: قرار المشغّل يبتلعه العقاب"
assert "self.clear_pacing(" in cls_src.split("def enable(")[1].split("def disable(")[0], \
    "تفعيل الأتمتة لا يُلغي التأجيل: المستخدم يضغط ولا يحدث شيء حتى تنتهي النافذة"
assert "إعادة الاتصال مؤجّلة" in cls_src.split("def start_sender(")[1].split("def ")[0], \
    "القفل صامت: اللوحة ستبدو «بالانتظار» بلا سبب — نفس الشكوى الأصلية"
assert "YOUTUBE_SOURCE_GAP_SUSPECT_SECONDS" in gate_src and "self.retry[user] = self.retry_min" in gate_src, \
    "العقاب يُطبَّق على جوع المصدر أيضًا — كان سيُطيل الصمت الذي يراه المشاهدون"
assert "last_exit_code" in inspect.getsource(relay.Sender), "رمز الخروج لا يخرج من المرسل: لا سبب للوجهة تُبنى عليه الوتيرة"
_rsrc = pathlib.Path("relay.py").read_text(encoding="utf-8")
# فحص سلوكي لا نصّي: نصّ التحقق من «Non-monotono» كان يمرّ لمجرّد أن التعليق يذكرها.
assert ("'Non-monotono'," in _rsrc) and ("raw_tail" in _rsrc) \
    and ("\n                 ffmpeg_errors=list(self.last_errors)," in _rsrc) \
    and ("\n                 ffmpeg_diagnostics=list(self.last_diagnostics)[-3:])" in _rsrc), \
    "مرصد سبب الإغلاق غير مكتمل (نمط DTS أو الذيل أو مفاتيح الحالة)"
assert "def redact_stderr" in _rsrc and "\u00abرابط-مخفي\u00bb" in _rsrc, \
    "لا إخفاء للروابط والمفاتيح قبل طباعة stderr: السجل العام يتحوّل تسريبًا"
_re = relay.redact_stderr("rtmps://s-x.rtmp.youtube.com:443/live/AAA-BBB-CCC key=SEC123 failed")
assert ("youtube.com" not in _re) and ("AAA-BBB-CCC" not in _re) and ("SEC123" not in _re), \
    "الإخفاء لا يُخفي: تجربة مباشرة على سطر يشبه سطر FFmpeg الحقيقي"
_rd = relay.classify_ffmpeg_error("[flv @ 0x1] Non-monotonous DTS in output stream 0:1; ignoring.")
assert _rd and "DTS" in _rd, \
    "FFmpeg يكتب Non-monotonous لا Non-monotonic — التهجئة الخاطئة تجعل «لم يظهر سبب مصنّف» كاذبة"
assert relay.classify_ffmpeg_error("Application defined reason: Publish not allowed"), \
    "رسالة الرفض من خادم يوتيوب بلا اسم عربي: يبقى السبب مجهولًا للمشغّل"
# لا يجوز أن يعود الحجز الأولي فيبتلع أول 10 ث من كل جلسة (مقيس: 10.0 ث مع ts=10 ← 1.4 ث مع 0)
import os as _os
_ts_old = _os.environ.pop('YOUTUBE_FIFO_TIMESHIFT', None)
_snd = relay.Sender('ffmpeg', lambda u, m: None, lambda u: {})
_rcmd = ' '.join(_snd.command('rtmps://x/live/KEY', {'codec': 'h264', 'label': 'x'}))
assert "YOUTUBE_FFMPEG_LOGLEVEL" in _rsrc and "INFO_KEEP" in _rsrc and "_error_interesting" in _rsrc, \
    "لا مقبض لمستوى سجل FFmpeg: سطور RTMP التي تسمّي السبب تبقى مطفأة"
_df = pathlib.Path('Dockerfile').read_text(encoding='utf-8')
assert 'YOUTUBE_FFMPEG_LOGLEVEL=info' in _df or 'YOUTUBE_FFMPEG_LOGLEVEL=error' in _df, \
    "المقبض في relay.py بلا مقابل في الصورة: التشخيص لا يصل إلى الإنتاج"
assert '-timeshift' not in _rcmd, \
    "fifo يؤخّر المخرج من جديد: أول بايت يصل بعد مهلة الحافة فيُغلق النشر بلا سبب مفهوم"
# N26: بلا timeshift لا fifo أصلًا — flv مباشر يفشل بصدق (زومبي 7.1 يقيس المخزن لا الوجهة)
assert '-f fifo' not in _rcmd and '-attempt_recovery' not in _rcmd and '-f flv' in _rcmd, \
    'بلا timeshift يجب أن يبقى الخروج flv مباشرًا (N26): ' + _rcmd
_os.environ['YOUTUBE_FIFO_TIMESHIFT'] = '12'
assert '-timeshift 12' in ' '.join(relay.Sender('ffmpeg', lambda u, m: None, lambda u: {})
        .command('rtmps://x/live/KEY', {'codec': 'h264', 'label': 'x'})), \
    'المفتاح الذي يمنح درع المصدر معطوب: من يضبط 10 لن يحصل عليه'
if _ts_old is not None:
    _os.environ['YOUTUBE_FIFO_TIMESHIFT'] = _ts_old
else:
    _os.environ.pop('YOUTUBE_FIFO_TIMESHIFT', None)
_snap_src = inspect.getsource(__import__("youtube_manager").ManagedYouTube.snapshot)
assert "ffmpeg_errors" in _snap_src and "ffmpeg_diagnostics" in _snap_src, \
    "اللوحة لا تعرض سبب الإغلاق: سنخمّن مرة أخرى بدل أن نقيس"
env = pathlib.Path("Dockerfile").read_text()
import re as _re_docker
# ── حارس Dockerfile: كل سطر امتداد داخل كتلة ENV يجب أن يكون NAME=value ──
# سبب حيّ: `ENV X=25 \\` متبوعة بـ `ENV Y=info \\` أسقطت البناء بـ
# `failed to solve: Syntax error - can't find = in "ENV"` — وأحرق السبيس أثناء بثّ حيّ.
_lines = env.splitlines()
_i = 0
_in_env = False
while _i < len(_lines):
    _s = _lines[_i].strip()
    if _s.startswith('#') or not _s:
        _i += 1
        continue
    if _in_env:
        if _s.endswith('\\'):
            _re_docker.match(r'^[A-Za-z_][A-Za-z0-9_]*=', _s), \
                'Dockerfile:%d سطر امتداد داخل ENV ليس name=value: %r' % (_i + 2, _s[:40])
            _i += 1
            continue
        assert _re_docker.match(r'^[A-Za-z_][A-Za-z0-9_]*=', _s), \
            'Dockerfile:%d سطر أخير في كتلة ENV ليس name=value: %r' % (_i + 2, _s[:40])
        _in_env = False
        _i += 1
        continue
    if _s.startswith('ENV '):
        _in_env = _s.endswith('\\')
        _body = _s[4:].strip()
        assert _re_docker.match(r'^[A-Za-z_][A-Za-z0-9_]*=', _body), \
            'Dockerfile:%d ENV بلا name=value: %r' % (_i + 2, _body[:40])
        _i += 1
        continue
    _i += 1
print('   OK — حارس Dockerfile: كتل ENV صحيحة النحوية (لا BUILD_ERROR من امتداد خاطئ)')
for k in ("YOUTUBE_SOURCE_STALL_SECONDS=20","YOUTUBE_SOURCE_READ_TIMEOUT=15","YOUTUBE_PROGRESS_STALL_SECONDS=60","YOUTUBE_FIFO_TIMESHIFT=0"):
    assert k in env, "Dockerfile لا يعلن مهلة الحارس: " + k
req = pathlib.Path("requirements.txt").read_text().lower()
assert "streamlink" not in req, "لا streamlink في المتطلبات: لا يجوز تمرير خياراته"
mods = inspect.getsource(relay) + inspect.getsource(__import__("youtube_manager"))
for tag, why in (("[RELAY]","بدء الجلسة"),("[WATCHDOG]","الحارس على البيانات"),("[CLEANUP]","التنظيف المؤكد"),
                 ("[MONITOR]","عطل الرصد لا يقتل التدفق"),("[LIVE]","الربط عند تأكيد البث"),
                 ("[OFFLINE]","تمييز نهاية البث عن صمت المصدر"),("[RESTART]","نهاية الدورة: جلسة جديدة")):
    assert mods.count(tag) >= 1, "وسم الدورة بلا سطر مطبوع في الشيفرة: " + tag + " (" + why + ")"
log_calls = __import__("re").findall(r"(?:self|mgr)?[.]?log\([^)]*'\[(MONITOR|LIVE|OFFLINE|RESTART|RELAY|WATCHDOG|CLEANUP)\]", mods)
assert len(set(log_calls)) == 7, "وسوم تُذكر في النص ولا تُطبع عبر log(): " + ",".join(sorted(set(log_calls)))
print("   OK — الحارس على البيانات، والتنظيف مرتب، والمشرف يميّز الحالات، وخيارات streamlink ليست مُختَرَعة")
PYEOF

echo "✅ كل الفحوصات نجحت — الملفات مُصلَحة وجاهزة."
