"""Guest (LinkMic / co-host) detection from host rooms.

Uses the public room WebSocket through piratetok-live-py (no API key, no signing
server). A guest is treated as "on stage" while the guest's userId keeps appearing
in link_mic_method events of a watched host room. The signal expires after
GUEST_ACTIVE_SECONDS of silence.

Hosts to watch come from GUEST_WATCH_HOSTS (comma separated). Guests are matched
against the accounts that are enabled in this project. A guest does not need to be
listed as a host; the host room where the guest appears must be listed.
"""
import os, re, threading, time

DEFAULT_ACTIVE_SECONDS = 120.0


def parse_hosts(raw):
    out = []
    for h in re.split(r'[,\s;]+', raw or ''):
        h = h.strip().lstrip('@').lower()
        if h and h not in out:
            out.append(h)
    return out


def _active_seconds():
    try:
        return max(30.0, float(os.getenv('GUEST_ACTIVE_SECONDS', str(DEFAULT_ACTIVE_SECONDS))))
    except ValueError:
        return DEFAULT_ACTIVE_SECONDS


class GuestWatch:
    def __init__(self, hosts, log=None, active_seconds=None):
        self.hosts = list(hosts or [])
        self.active_seconds = float(active_seconds) if active_seconds else _active_seconds()
        self._log = log or (lambda user, msg: None)
        self._lock = threading.Lock()
        self._seen = {}     # guest uid -> (host, last_ts)
        self._uids = {}     # username -> (uid, looked_up_ts)
        self._names = {}    # uid -> username
        self._stop = threading.Event()
        self._threads = []
        self._profiles = None
        self.running = False

    # ---- identity -------------------------------------------------------
    def _profile_cache(self):
        if self._profiles is None:
            from piratetok_live import ProfileCache
            self._profiles = ProfileCache()
        return self._profiles

    def uid_for(self, username):
        """TikTok numeric userId for a username (cached). Empty string when unknown."""
        username = (username or '').strip().lstrip('@').lower()
        if not username:
            return ''
        now = time.time()
        with self._lock:
            hit = self._uids.get(username)
            if hit and (hit[0] or now - hit[1] < 600):
                return hit[0]
        uid = ''
        try:
            uid = str(self._profile_cache().fetch(username).user_id or '')
        except Exception as e:
            self._log('system', '[GUEST] profile lookup failed for @%s: %s' % (username, type(e).__name__))
        with self._lock:
            self._uids[username] = (uid, now)
            if uid:
                self._names[uid] = username
        return uid

    # ---- signal ---------------------------------------------------------
    def _label(self, uid):
        with self._lock:
            return self._names.get(uid) or ('id…' + uid[-4:])

    def _mark(self, uid, host):
        now = time.time()
        with self._lock:
            prev = self._seen.get(uid)
            self._seen[uid] = (host, now)
        if not prev or now - prev[1] > self.active_seconds:
            self._log('system', '[GUEST] @%s guest activity detected on @%s' % (self._label(uid), host))

    def active_host(self, username):
        """Host name if @username is currently a guest on a watched host, else ''."""
        if not self.running:
            return ''
        uid = self.uid_for(username)
        if not uid:
            return ''
        with self._lock:
            hit = self._seen.get(uid)
        if hit and time.time() - hit[1] <= self.active_seconds:
            return hit[0]
        return ''

    # ---- watchers -------------------------------------------------------
    def _run_host(self, host):
        from piratetok_live import TikTokLiveClient, EventType
        host_uid = ''
        while not self._stop.is_set():
            try:
                if not host_uid:
                    host_uid = self.uid_for(host)
                client = TikTokLiveClient(host).cdn_eu()

                def on_link(evt, host=host, host_uid=host_uid):
                    d = evt.data if isinstance(evt.data, dict) else {}
                    uid = str(d.get('userId') or '')
                    if uid and uid != '0' and uid != host_uid:
                        self._mark(uid, host)

                client.on(EventType.link_mic_method)(on_link)
                self._log('system', '[GUEST] watching host @%s' % host)
                client.run()
                self._log('system', '[GUEST] @%s watcher ended; reconnecting' % host)
            except Exception as e:
                self._log('system', '[GUEST] @%s watcher error: %s' % (host, type(e).__name__))
            self._stop.wait(30)

    def start(self):
        if not self.hosts:
            self._log('system', '[GUEST] GUEST_WATCH_HOSTS empty; guest detection off')
            return False
        try:
            import piratetok_live  # noqa: F401
        except Exception as e:
            self._log('system', '[GUEST] piratetok unavailable (%s); guest detection off' % type(e).__name__)
            return False
        self.running = True
        for h in self.hosts:
            t = threading.Thread(target=self._run_host, args=(h,), daemon=True, name='guest-' + h[:24])
            t.start()
            self._threads.append(t)
        return True

    def stop(self):
        self._stop.set()
