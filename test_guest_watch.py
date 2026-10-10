#!/usr/bin/env python3
"""Unit checks for guest_watch.GuestWatch (no network)."""
import sys, time, pathlib

ROOT = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else '.').resolve()
sys.path.insert(0, str(ROOT))
import guest_watch
from guest_watch import GuestWatch, parse_hosts

assert parse_hosts(' @Talolil, muhajer_iraqi ;talolil\n') == ['talolil', 'muhajer_iraqi'], 'host parsing'
assert parse_hosts('') == []

logs = []
g = GuestWatch(['talolil'], log=lambda u, m: logs.append(m), active_seconds=60)
g.running = True
uids = {'ahmadfamouss': '7577974697217475597', 'talolil': '6923684579661169666'}
g.uid_for = lambda name: uids.get((name or '').lstrip('@').lower(), '')

# Not seen yet
assert g.active_host('ahmadfamouss') == ''

# Guest seen on talolil -> active
g._mark('7577974697217475597', 'talolil')
assert g.active_host('ahmadfamouss') == 'talolil', 'guest should be active after event'
assert g.active_host('@AhmadFamouss') == 'talolil', 'username normalisation'

# Unrelated account stays inactive
assert g.active_host('someone_else') == ''

# Silence longer than active_seconds -> inactive
with g._lock:
    host, _ = g._seen['7577974697217475597']
    g._seen['7577974697217475597'] = (host, time.time() - 61)
assert g.active_host('ahmadfamouss') == '', 'guest should expire after silence'

# Not running -> never active
g.running = False
g._mark('7577974697217475597', 'talolil')
assert g.active_host('ahmadfamouss') == ''

# Host userId must be ignored by the watcher callback logic (checked via uid compare)
assert GuestWatch(['x']).start() in (False, True)  # must not crash when piratetok is missing or present

print('PASS  guest_watch: join/expire/normalise/hosts')
