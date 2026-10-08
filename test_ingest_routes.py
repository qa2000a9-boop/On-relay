#!/usr/bin/env python3
"""Secure primary/backup ingest and diagnostic redaction; no real keys or cloud calls."""
import os
import pathlib
import sys
import tempfile
import unittest
from urllib.parse import urlparse
from unittest.mock import patch
ROOT=pathlib.Path(sys.argv[1]).resolve() if len(sys.argv)>1 else pathlib.Path(__file__).parent
sys.path.insert(0,str(ROOT))
from youtube_manager import ManagedYouTube
from relay import Sender,redact_stderr,ffmpeg_output_failure,classify_ffmpeg_error

class IngestRouteTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.mgr=ManagedYouTube('/bin/true',lambda u:None,lambda *a:None,lambda:['alice'],
                               pathlib.Path(self.tmp.name)/'journal.json')
        self.mgr.journal.change(lambda d:d.update(channel={'id':'CHANNEL'},streams={'alice':{'id':'STREAM'}}))
        self.primary='rtmps://a.rtmps.youtube.com/live2/test-ingest-only'
        self.backup='rtmps://b.rtmps.youtube.com:443/live2/test-ingest-only?backup=1'
        self.mgr._ingest_routes['alice']={'urls':[self.primary,self.backup], 'channel_id':'CHANNEL','stream_id':'STREAM'}
        self.mgr.destinations['alice']=self.primary

    def test_backup_query_follows_key_not_the_other_way_around(self):
        url=self.mgr.secure_ingest_url('rtmps://b.rtmps.youtube.com:443/live2?backup=1','test-key')
        p=urlparse(url);self.assertEqual(p.path,'/live2/test-key');self.assertEqual(p.query,'backup=1')

    def test_plaintext_foreign_and_userinfo_addresses_are_rejected(self):
        for address in ('rtmp://a.rtmp.youtube.com/live2','rtmps://attacker.invalid/live2',
                        'rtmps://youtube.com.attacker.invalid/live2','rtmps://user:password@a.rtmps.youtube.com/live2'):
            with self.assertRaises(RuntimeError):self.mgr.secure_ingest_url(address,'test-key')

    def test_route_switch_preserves_key_event_and_quota_state(self):
        before=self.mgr.journal.read()
        self.assertTrue(self.mgr.switch_ingest_route('alice'))
        self.assertEqual(self.mgr.destinations['alice'],self.backup)
        self.assertEqual(self.mgr.journal.read(),before)

    def test_route_is_not_reused_after_channel_or_stream_change(self):
        self.mgr.journal.change(lambda d:d.update(channel={'id':'DIFFERENT_CHANNEL'}))
        self.assertFalse(self.mgr.switch_ingest_route('alice'))
        self.mgr.journal.change(lambda d:d.update(channel={'id':'CHANNEL'},streams={'alice':{'id':'DIFFERENT_STREAM'}}))
        self.assertFalse(self.mgr.switch_ingest_route('alice'))

    def test_no_second_route_means_no_change(self):
        self.mgr._ingest_routes['alice']['urls']=[self.primary]
        self.assertFalse(self.mgr.switch_ingest_route('alice'))
        self.assertEqual(self.mgr.destinations['alice'],self.primary)

class DiagnosticTests(unittest.TestCase):
    def test_publish_command_hides_playpath_even_without_url(self):
        for text in ("Sending publish command for 'SECRET-STREAM-NAME'", "Sending play command for 'SECRET-STREAM-NAME'",
                     'Proto=rtmps, fname=SECRET-STREAM-NAME, app=live2'):
            self.assertNotIn('SECRET-STREAM-NAME',redact_stderr(text))

    def test_debug_success_messages_are_not_output_failures(self):
        for line in ('NetStream.Publish.Start','FCPublish stream...', '[out#0/flv] Output stream created'):
            self.assertFalse(ffmpeg_output_failure(line))
        self.assertIsNone(classify_ffmpeg_error('NetStream.Publish.Start'))

    def test_real_output_failures_still_classify(self):
        for line in ('NetStream.Publish.BadName','[out#0/flv] Error opening output: End of file',
                     'Broken pipe','Failed to publish stream'):
            self.assertTrue(ffmpeg_output_failure(line))

    def test_handshake_trace_is_opt_in_and_local_file_stays_normal(self):
        s=Sender('/bin/true',lambda *a:None);s.mode_override='copy';s.trace_rtmp=True
        with patch.dict(os.environ,{'YOUTUBE_FFMPEG_LOGLEVEL':'info'}):
            args=s.command('rtmps://a.rtmps.youtube.com/live2/test-key',{'codec':'h264'})
            self.assertEqual(args[args.index('-loglevel')+1],'debug')
            local=s.command('out.flv',{'codec':'h264'})
            self.assertEqual(local[local.index('-loglevel')+1],'info')

if __name__=='__main__':unittest.main(argv=[sys.argv[0]],verbosity=2)
