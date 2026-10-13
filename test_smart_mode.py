#!/usr/bin/env python3
"""Smart mode-governor contract.

The production failures behind these tests: a health-triggered matchgop
stayed latched for a whole event (journal re-applied it to every FFmpeg),
HEVC sources were excluded from copy recovery, a pure data-starved verdict
prescribed CPU-burning transcoding, and a 960x1920 transcode saturated the
host.  The governor must copy what YouTube can ingest, transcode only what
copy cannot fix, cap the fallback canvas, and earn its way back to copy.
"""
import os
import pathlib
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from relay import Sender
from youtube_manager import ManagedYouTube


class CopyRecoveryTests(unittest.TestCase):
    def make_sender(self, candidate):
        sender = Sender('/bin/true', lambda *a: None)
        sender.sticky_mode = 'matchgop'
        sender.sticky_since = time.monotonic() - 600
        sender._last_light_output = 120.0
        sender.current_candidate = candidate
        return sender

    def env(self):
        return patch.dict(os.environ, {
            'YOUTUBE_SEND_MODE': 'auto', 'YOUTUBE_COPY_RECOVERY_SECONDS': '60',
            'YOUTUBE_COPY_RECOVERY_MAX_FAILS': '2',
        })

    def test_hevc_source_may_probe_copy(self):
        with self.env():
            sender = self.make_sender({'codec': 'h265', 'label': 'origin · 960x1920 · HEVC'})
            self.assertEqual(sender.send_mode(), 'copy')
            self.assertTrue(sender._recovering_copy)

    def test_h264_source_may_probe_copy(self):
        with self.env():
            sender = self.make_sender({'codec': 'h264', 'label': 'hd · 720x1280 · H264'})
            self.assertEqual(sender.send_mode(), 'copy')

    def test_unknown_codec_never_probes_copy(self):
        with self.env():
            sender = self.make_sender({'codec': 'vp9', 'label': 'vp9'})
            self.assertEqual(sender.send_mode(), 'matchgop')

    def test_operator_locked_mode_never_probes_copy(self):
        with self.env():
            sender = self.make_sender({'codec': 'h264', 'label': 'h264'})
            sender.sticky_operator_locked = True
            self.assertEqual(sender.send_mode(), 'matchgop')

    def test_recent_or_unproven_light_run_does_not_probe(self):
        with self.env():
            sender = self.make_sender({'codec': 'h264', 'label': 'h264'})
            sender.sticky_since = time.monotonic()
            self.assertEqual(sender.send_mode(), 'matchgop')
            sender = self.make_sender({'codec': 'h264', 'label': 'h264'})
            sender._last_light_output = 3.0
            self.assertEqual(sender.send_mode(), 'matchgop')


class CanvasCapTests(unittest.TestCase):
    def test_matchgop_canvas_is_capped_at_720_class(self):
        # 960x1920 must fit inside the 720x1280 box (aspect preserved -> the
        # canvas is 640x1280), never re-encode at the full 1920 height.
        sender = Sender('/bin/true', lambda *a: None)
        sender.mode_override = 'matchgop'
        args = sender.command('out.flv', {'codec': 'h265', 'width': 960, 'height': 1920})
        vf = args[args.index('-vf') + 1]
        self.assertIn('pad=640:1280', vf)
        self.assertNotIn('1920', vf)

    def test_safe_size_mapping_still_applies(self):
        # Pre-existing rule: a 640x1280 picture is normalized onto the
        # YouTube-healthy 720x1280 canvas (640-wide copy measured Studio-black).
        sender = Sender('/bin/true', lambda *a: None)
        sender.mode_override = 'matchgop'
        args = sender.command('out.flv', {'codec': 'h264', 'width': 640, 'height': 1280})
        vf = args[args.index('-vf') + 1]
        self.assertIn('scale=w=720:h=1280', vf)


class FakeThread:
    def is_alive(self):
        return True


class FakeSender:
    def __init__(self, candidate):
        self.sticky_mode = None
        self.current_candidate = candidate
        self.sticky_requests = []
        self.telemetry_key = None

    def snapshot(self):
        return {'output_seconds': 60.0, 'source_bytes': 500000, 'send_mode': 'copy'}

    def send_mode(self):
        return 'copy'

    def request_sticky(self, mode, user, reason):
        self.sticky_requests.append((mode, user, reason))
        self.sticky_mode = mode
        return True


class HealthGovernorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='smart-health-')
        self.addCleanup(self.tmp.cleanup)
        self.manager = ManagedYouTube('/bin/true', lambda u: None, lambda *a: None,
                                      lambda: ['alice'], pathlib.Path(self.tmp.name) / 'journal.json')
        self.key = 'alice:room'
        self.manager.journal.change(lambda d: d['streams'].update({'alice': {'id': 'STREAM'}}))

    def run_health(self, status, issues, candidate):
        sender = FakeSender(candidate)
        self.manager.senders[self.key] = {'thread': FakeThread(), 'sender': sender}
        self.manager.remote = lambda resource, rid: {
            'status': {'healthStatus': {'status': status, 'configurationIssues': issues}}}
        self.manager.stream_health(self.key, 'alice', {'last_health': 0})
        return sender

    def test_pure_starved_does_not_prescribe_transcode(self):
        sender = self.run_health('bad', [
            {'type': 'videoIngestionStarved', 'severity': 'error', 'reason': 'Video output low'}],
            {'codec': 'h264', 'width': 640, 'height': 1280, 'bitrate': 1200})
        self.assertEqual(sender.sticky_requests, [])

    def test_oversized_signalled_copy_may_transcode(self):
        sender = self.run_health('bad', [
            {'type': 'videoIngestionStarved', 'severity': 'error', 'reason': 'Video output low'}],
            {'codec': 'h264', 'width': 720, 'height': 1440, 'bitrate': 1000})
        self.assertEqual(len(sender.sticky_requests), 1)

    def test_gop_fault_still_transcodes(self):
        sender = self.run_health('bad', [
            {'type': 'gopSizeLong', 'severity': 'error', 'reason': 'GOP too long'}],
            {'codec': 'h264', 'width': 640, 'height': 1280, 'bitrate': 1200})
        self.assertEqual(len(sender.sticky_requests), 1)


class ManagerClearTests(unittest.TestCase):
    def test_verified_copy_clears_journaled_mode(self):
        tmp = tempfile.TemporaryDirectory(prefix='smart-clear-')
        self.addCleanup(tmp.cleanup)
        manager = ManagedYouTube('/bin/true', lambda u: None, lambda *a: None,
                                 lambda: ['alice'], pathlib.Path(tmp.name) / 'journal.json')
        key = 'alice:room'
        event = {'username': 'alice', 'session_key': key, 'room_id': 'room',
                 'broadcast_id': 'VIDEO', 'title': 't', 'nickname': 'Alice',
                 'phase': 'live', 'youtube_status': 'live', 'closing': False}
        manager.journal.change(lambda d: d['events'].update({key: event}))
        manager._remember_sender_mode('alice', 'matchgop', 960, 1920)
        self.assertEqual(manager.journal.read()['events'][key]['sender_mode'], 'matchgop')
        manager._clear_sender_mode('alice')
        ev = manager.journal.read()['events'][key]
        self.assertEqual(ev['sender_mode'], '')
        self.assertNotIn('alice', manager._sender_sticky)
        self.assertNotIn('alice', manager._sender_gop)


class FormatLockTests(unittest.TestCase):
    """مصدر بفاصل إطارات مفتاحية مضطرب (قياس الجسر) لا يُنسخ: يُطبَّع حتى نهاية
    جلسة الناشر، لأن يوتيوب يشترط GOP ثابتًا ~2 ث والنسخ يمرّر الاضطراب كما هو."""

    def test_keyframe_instability_locks_auto_to_matchgop(self):
        sender = Sender('/bin/true', lambda *a: None)
        sender.current_candidate = {'codec': 'h264', 'label': 'hd · 720x1440 · H264'}
        with patch.dict(os.environ, {'YOUTUBE_SEND_MODE': 'auto'}):
            self.assertEqual(sender.send_mode(), 'copy')
            sender.format_unstable = True
            self.assertEqual(sender.send_mode(), 'matchgop')

    def test_bridge_keyframe_change_sets_the_lock(self):
        sender = Sender('/bin/true', lambda *a: None)
        with patch('relay.log_event', lambda *a, **k: None):
            sender._bridge_event('alice', 'KEYFRAME_CHANGE',
                                 {'old_interval_ms': 1900.0, 'new_interval_ms': 400.0})
        self.assertTrue(sender.format_unstable)

    def test_lock_blocks_copy_recovery_probe(self):
        sender = Sender('/bin/true', lambda *a: None)
        sender.sticky_mode = 'matchgop'
        sender.sticky_since = time.monotonic() - 600
        sender._last_light_output = 120.0
        sender.current_candidate = {'codec': 'h264', 'label': 'hd · 720x1280 · H264'}
        sender.format_unstable = True
        with patch.dict(os.environ, {'YOUTUBE_SEND_MODE': 'auto',
                                      'YOUTUBE_COPY_RECOVERY_SECONDS': '60'}):
            self.assertEqual(sender.send_mode(), 'matchgop')

    def test_operator_forced_copy_is_respected(self):
        sender = Sender('/bin/true', lambda *a: None)
        sender.mode_override = 'copy'
        sender.format_unstable = True
        sender.current_candidate = {'codec': 'h264', 'label': 'hd · 720x1440 · H264'}
        with patch.dict(os.environ, {'YOUTUBE_SEND_MODE': 'auto'}):
            self.assertEqual(sender.send_mode(), 'copy')


if __name__ == '__main__':
    unittest.main(argv=[sys.argv[0]], verbosity=2)
