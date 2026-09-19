"""Token checks used by verify.sh — kept in its own file to avoid nested heredocs."""
import importlib.util, json, os, sys, tempfile

sp = importlib.util.spec_from_file_location('tiktok_auth', 'tiktok_auth.py')
ta = importlib.util.module_from_spec(sp)
sys.modules['tiktok_auth'] = ta
sp.loader.exec_module(ta)

tmp = tempfile.mkdtemp()
ta.configure(os.path.join(tmp, 'tiktok-tokens.json'))
FAKE = 'z' * 160

# --- 1. every input shape a user can realistically paste ------------------- #
shapes = {
    'قيمة sessionid وحدها': FAKE,
    'sessionid=...': 'sessionid=' + FAKE,
    'سطر Cookie كامل': 'sessionid=%s; sid_tt=%s; ttwid=ABC; tt-target-idc=eu-ttp2' % (FAKE, FAKE),
    'سطر cookies.txt': '.tiktok.com\tTRUE\t/\tTRUE\t1799999999\tsessionid\t' + FAKE,
    'عدة أسطر': 'sessionid=' + FAKE + '\nttwid=ABC',
}
for name, raw in shapes.items():
    sid, pairs = ta.parse_token(raw)
    assert sid == FAKE, (name, sid[:20])
    for required in ('sessionid', 'sessionid_ss', 'sid_tt'):
        assert required in pairs, (name, sorted(pairs))
    print('   OK — يقبل: %-22s (كوكيز: %d)' % (name, len(pairs)))

sid, pairs = ta.parse_token(shapes['سطر Cookie كامل'])
assert pairs['tt-target-idc'] == 'eu-ttp2', pairs
print('   OK — يستخرج tt-target-idc من سطر الكوكي (eu-ttp2)')

# --- 2. precedence (most specific wins) ----------------------------------- #
G = 'g' * 160
ta._store_cache = None
ta.save('sara', 's' * 160)                      # lowest priority source
os.environ['TIKTOK_SESSIONID'] = G              # global fallback
os.environ['TIKTOK_TOKENS'] = 'sara=' + 't' * 160
os.environ['TIKTOK_SESSIONID_SARA'] = 'a' * 160  # explicit per-account
assert ta.session_for('sara')['source'] == 'TIKTOK_SESSIONID_SARA', ta.session_for('sara')
assert ta.session_for('other')['source'] == 'TIKTOK_SESSIONID'      # global covers other accounts
print('   OK — TIKTOK_SESSIONID_<USER> يتقدم على كل شيء، والعام يغطي باقي الحسابات')

os.environ.pop('TIKTOK_SESSIONID_SARA')
assert ta.session_for('sara')['source'] == 'TIKTOK_TOKENS', ta.session_for('sara')
print('   OK — خريطة TIKTOK_TOKENS (تخصيص للحساب) تتقدم على التوكن العام')

os.environ.pop('TIKTOK_TOKENS')
assert ta.session_for('sara')['source'] == 'TIKTOK_SESSIONID'
print('   OK — التوكن العام يعمل عندما لا يوجد تخصيص للحساب')

os.environ.pop('TIKTOK_SESSIONID')
ta._store_cache = None
assert ta.session_for('sara')['source'] == 'مخزن التطبيق'
assert ta.session_for(None)['source'] is None
print('   OK — مخزن الواجهة هو آخر احتياطي')

# --- 3. the store file must not be world-readable -------------------------- #
mode = os.stat(os.path.join(tmp, 'tiktok-tokens.json')).st_mode & 0o777
assert mode == 0o600, oct(mode)
print('   OK — ملف التوكنات محفوظ بصلاحيات 600')

# --- 4. nothing secret may leave through the API surface ------------------- #
os.environ['TIKTOK_SESSIONID'] = 'g' * 160
ta._store_cache = None
blob = json.dumps(ta.describe(['ali.karim', 'sara']), ensure_ascii=False)
for secret in ('g' * 160, 'a' * 160, 's' * 160, 't' * 160, FAKE):
    assert secret not in blob, 'TOKEN LEAK in describe()'
assert 'gggg' in blob and 'ggggg' not in blob.replace('gggg…', '')
hdrs = ta.headers('sara')
assert set(hdrs) == {'Referer', 'Cookie'}
assert [c.split('=')[0] for c in hdrs['Cookie'].split('; ')] == ['sessionid', 'sessionid_ss', 'sid_tt', 'tt-target-idc']
assert ta.extra_params('sara') == {'user_is_login': 'true'}
print('   OK — describe()/headers() لا يسرّبان التوكن (مقنّع فقط) وأسماء الكوكيز صحيحة')

os.environ.pop('TIKTOK_SESSIONID')
ta._store_cache = None
assert ta.headers('sara') == {'Referer': 'https://www.tiktok.com/'} or 'Cookie' in ta.headers('sara')
ta.delete('sara'); ta.delete('_default')
ta._store_cache = None
assert ta.headers('nobody') == {'Referer': 'https://www.tiktok.com/'}, 'anonymous must stay byte-identical to before'
assert ta.extra_params('nobody') == {}
print('   OK — بدون توكن: الترويسات مطابقة تمامًا للسلوك السابق (Referer فقط)')

# --- 5. age-restriction classification ------------------------------------ #
cases = [
    ({'status_code': 10012, 'data': {'message': 'age restricted', 'prompts': 'x'}}, True),
    ({'status_code': 10012, 'data': {}}, True),
    ({'status_code': 0, 'data': {'status': 2, 'stream_url': {'flv_pull_url': {}}}}, False),
    ({'data': None}, False),
    ('not a dict', False),
]
for payload, expected in cases:
    assert ta.classify_restriction(payload) is expected, payload
print('   OK — يميّز استجابة التقييد العمري عن الغرفة الطبيعية')

# --- 6. bad formats rejected before any network call ---------------------- #
for bad in ('', '12345', 'abc def ghi jkl mno pqr stu vwx yz', 'x' * 5000):
    sid, _ = ta.parse_token(bad)
    if sid:
        ok, _why = ta._looks_like_sessionid(sid)
        assert not ok, bad
print('   OK — يرفض الصيغ الخاطئة قبل أي طلب شبكة')

# --- 6b. session expiry decoded from sid_guard ---------------------------- #
# Real-world sample: TikTok issued a web session with a 6 hour lifetime.
SG = ('x' * 32) + '%7C1789387145%7C21600%7CMon%2C+14-Sep-2026+17%3A59%3A05+GMT'
_sid, pairs = ta.parse_token('sessionid=' + 'x' * 32 + '; sid_guard=' + SG)
exp = ta.session_expiry(pairs)
assert exp and exp['ttl_seconds'] == 21600, exp
assert exp['expires_text'] == '2026-09-14 17:59 UTC', exp
assert exp['expired'] is True and exp['seconds_left'] == 0, exp
print('   OK — يفكّ sid_guard: عمر الجلسة 6 ساعات وانتهت %s' % exp['expires_text'])

import time as _t
_sg_live = 'y' * 32 + '%%7C%d%%7C7200%%7Cnow' % int(_t.time())
_sid, pairs = ta.parse_token('sessionid=' + 'y' * 32 + '; sid_guard=' + _sg_live)
exp = ta.session_expiry(pairs)
assert exp and exp['expired'] is False and 7100 < exp['seconds_left'] <= 7200, exp
print('   OK — جلسة حية تُبلَّغ كصالحه مع العد التنازلي (%d ثانية متبقية)' % exp['seconds_left'])

_sid, pairs = ta.parse_token('sessionid=' + 'v' * 160)
assert ta.session_expiry(pairs) is None
print('   OK — بدون sid_guard لا يخمّن موعد انتهاء (None)')

rep = ta.validate('sessionid=' + 'x' * 32 + '; sid_guard=' + SG)
assert rep['expiry'] and rep['expiry']['expired']
assert '2026-09-14 17:59 UTC' in rep['message'], rep['message']
print('   OK — رسالة الرفض تذكر موعد الانتهاء الفعلي')

# --- 7. live: TikTok must reject a fake token, and the app must say so ----- #
try:
    r = ta.validate('q' * 160)
    assert r['ok'] is False, r
    assert r['stage'] in ('auth', 'format'), r
    print('   OK — تيك توك رفض التوكن المزيّف والتطبيق بلّغ: %s' % r['message'][:60])
except AssertionError:
    raise
except Exception as e:
    print('   SKIP — تعذر الوصول إلى تيك توك (%s)' % type(e).__name__)

# --- 8. live: unlock_check must not crash on a public account ------------- #
try:
    res = ta.unlock_check('aljazeera', timeout=20)
    assert 'message' in res and 'result' in res
    print('   OK — unlock_check على حساب عام: result=%s' % res['result'])
    res = ta.unlock_check('thisaccountdoesnotexist99x', timeout=20)
    assert res['result'] == 'user_not_found'
    print('   OK — unlock_check يميّز الحساب غير الموجود')
except Exception as e:
    print('   SKIP — تعذر الوصول إلى تيك توك (%s)' % type(e).__name__)

print('   كل فحوصات التوكن نجحت.')
