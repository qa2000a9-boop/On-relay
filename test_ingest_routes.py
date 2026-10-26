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
                     'Broken pipe','Failed to publish stream',
                     '[vf#0:0 @ 0x55] Error sending frames to consumers: Connection timed out',
                     '[af#0:0 @ 0x55] Error sending frames to consumers: Connection reset by peer'):
            self.assertTrue(ffmpeg_output_failure(line))

    def test_source_network_timeouts_are_not_output_failures(self):
        # A TikTok HTTP/HLS read timeout must still follow the source-recovery path.
        for line in ('[https @ 0x55] Connection timed out',
                     '[in#0/hls @ 0x55] Connection reset by peer'):
            self.assertFalse(ffmpeg_output_failure(line))

    def test_handshake_trace_is_opt_in_and_local_file_stays_normal(self):
        s=Sender('/bin/true',lambda *a:None);s.mode_override='copy';s.trace_rtmp=True
        with patch.dict(os.environ,{'YOUTUBE_FFMPEG_LOGLEVEL':'info'}):
            args=s.command('rtmps://a.rtmps.youtube.com/live2/test-key',{'codec':'h264'})
            self.assertEqual(args[args.index('-loglevel')+1],'debug')
            local=s.command('out.flv',{'codec':'h264'})
            self.assertEqual(local[local.index('-loglevel')+1],'info')

class _FakeSender:
    """أصغر مرسل يراه _note_early_exit: فشل خرج لم يفتح الاتصال أصلًا."""
    def __init__(self,phase='opening',output=0.0):
        self.last_exit_code=187;self.last_failure_side='output';self.last_source_gap=0.0
        self._snap={'output_seconds':output,'rtmp_phase':phase,'source_bytes':309046,'send_mode':'copy'}
    def snapshot(self):return dict(self._snap)
    def send_mode(self):return 'copy'
    def request_sticky(self,*a,**k):return False

class IngestFallbackTests(unittest.TestCase):
    """حادثة 2026-10-14: البديل b.rtmps لا يفتح TLS من المساحة، والتفضيل المحفوظ
    كان يُعيد تثبيته في كل تجديد فلا يبدأ الحدث أبدًا. الرجوع للأساسي بعد فتحين فاشلين."""
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.mgr=ManagedYouTube('/bin/true',lambda u:None,lambda *a:None,lambda:['alice'],
                               pathlib.Path(self.tmp.name)/'journal.json')
        self.mgr.journal.change(lambda d:d.update(channel={'id':'CHANNEL'},streams={'alice':{'id':'STREAM'}}))
        self.primary='rtmps://a.rtmps.youtube.com/live2/test-ingest-only'
        self.backup='rtmps://b.rtmps.youtube.com:443/live2/test-ingest-only?backup=1'
        self.mgr._ingest_routes['alice']={'urls':[self.primary,self.backup], 'channel_id':'CHANNEL','stream_id':'STREAM'}
        self.mgr.destinations['alice']=self.backup
        self.mgr._ingest_preferred['alice']=1

    def test_never_opened_classification(self):
        self.assertTrue(ManagedYouTube._never_opened(_FakeSender('opening')))
        self.assertTrue(ManagedYouTube._never_opened(_FakeSender('handshake')))
        self.assertTrue(ManagedYouTube._never_opened(_FakeSender('')))
        self.assertFalse(ManagedYouTube._never_opened(_FakeSender('publish')))   # رفض نشر لا فشل فتح
        self.assertFalse(ManagedYouTube._never_opened(_FakeSender('accepted')))
        self.assertFalse(ManagedYouTube._never_opened(_FakeSender('opening',output=3.0)))  # وصل خرج فعلًا

    def test_second_open_failure_falls_back_to_primary_and_blocks_backup(self):
        s=_FakeSender()
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.destinations['alice'],self.backup)  # فرصة فتح ثانية أولًا
        self.assertEqual(self.mgr._ingest_open_failures.get('alice'),1)
        self.mgr.hammer['alice']=3  # عقوبة متراكمة على البديل الميت يجب أن تذهب معه
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.destinations['alice'],self.primary)
        self.assertEqual(self.mgr._ingest_preferred['alice'],0)
        self.assertIn(1,self.mgr._ingest_route_blocked.get('alice') or set())
        self.assertNotIn('alice',self.mgr.hammer)
        self.assertNotIn('alice',self.mgr._ingest_open_failures)

    def test_blocked_backup_is_not_switched_back_to(self):
        s=_FakeSender()
        self.mgr._note_early_exit('alice',s,11.0)
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertFalse(self.mgr.switch_ingest_route('alice'))
        self.assertEqual(self.mgr.destinations['alice'],self.primary)

    def test_stable_stream_forgives_blocked_route(self):
        s=_FakeSender()
        self.mgr._note_early_exit('alice',s,11.0)
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertIn(1,self.mgr._ingest_route_blocked.get('alice') or set())
        self.mgr.mark_stream_stable('alice')
        self.assertFalse(self.mgr._ingest_route_blocked.get('alice'))
        self.assertTrue(self.mgr.switch_ingest_route('alice'))  # يُجرَّب من جديد في حادثة قادمة

    def test_publish_rejection_on_backup_is_not_counted_as_open_failure(self):
        self.mgr._note_early_exit('alice',_FakeSender('publish'),11.0)
        self.assertFalse(self.mgr._ingest_open_failures.get('alice'))
        self.assertEqual(self.mgr._ingest_preferred['alice'],1)  # مسار الرفض الطبيعي لا الرجوع الفوري

    def test_open_failure_on_primary_counts_then_rotates_to_backup(self):
        # التماثل (v2.31): فشل الفتح على الأساسي يُدوَّر إلى الاحتياطي بعد مرتين أيضًا
        self.mgr.destinations['alice']=self.primary
        self.mgr._ingest_preferred['alice']=0
        s=_FakeSender('opening')
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.destinations['alice'],self.primary)
        self.assertEqual(self.mgr._ingest_open_failures.get('alice'),1)
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.destinations['alice'],self.backup)
        self.assertEqual(self.mgr._ingest_preferred['alice'],1)
        self.assertIn(0,self.mgr._ingest_route_blocked.get('alice') or set())

class PublishDisciplineTests(unittest.TestCase):
    """انضباط النشر: اتصال أسرع من تحرير مقعد يوتيوب يُرفض فيولّد عاصفة 187.
    تهدئة 10/15/20 بسقف — عودة سريعة بلا نقر على حافة ترفض."""
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.mgr=ManagedYouTube('/bin/true',lambda u:None,lambda *a:None,lambda:['alice'],
                               pathlib.Path(self.tmp.name)/'journal.json')
        self.mgr.journal.change(lambda d:d.update(channel={'id':'CHANNEL'},streams={'alice':{'id':'STREAM'}}))
        self.primary='rtmps://a.rtmps.youtube.com/live2/test-ingest-only'
        self.backup='rtmps://b.rtmps.youtube.com:443/live2/test-ingest-only?backup=1'
        self.mgr._ingest_routes['alice']={'urls':[self.primary,self.backup], 'channel_id':'CHANNEL','stream_id':'STREAM'}
        self.mgr.destinations['alice']=self.primary
        self.mgr._ingest_preferred['alice']=0

    def test_pacing_grows_then_caps_at_twenty(self):
        s=_FakeSender('accepted',output=5.0)
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.retry['alice'],10.0)
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.retry['alice'],15.0)
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.retry['alice'],20.0)
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertEqual(self.mgr.retry['alice'],20.0)  # لا تصاعد 40/80/120 بعد اليوم

    def test_stable_stream_clears_pacing(self):
        self.mgr._publish_wait['alice']=20.0
        self.mgr.mark_stream_stable('alice')
        self.assertNotIn('alice',self.mgr._publish_wait)

    def test_source_side_death_is_not_paced(self):
        s=_FakeSender('accepted',output=5.0);s.last_failure_side='source'
        self.mgr._publish_wait['alice']=20.0
        self.mgr._note_early_exit('alice',s,11.0)
        self.assertNotIn('alice',self.mgr._publish_wait)  # رجوع المصدر سريع دائمًا

class DualIngestTests(unittest.TestCase):
    """v2.41: النشر المتزامن على الاستقبالين هو الوفرة الرسمية. موت ساق واحدة
    (152 ثم عاصفة 187، 2026-10-21) لا يجوز أن يوقف البث ما دامت الأخرى حيّة."""
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.mgr=ManagedYouTube('/bin/true',lambda u:None,lambda *a:None,lambda:['alice'],
                               pathlib.Path(self.tmp.name)/'journal.json')
        self.mgr.journal.change(lambda d:d.update(channel={'id':'CHANNEL'},streams={'alice':{'id':'STREAM'}}))
        self.primary='rtmps://a.rtmps.youtube.com/live2/test-ingest-only'
        self.backup='rtmps://b.rtmps.youtube.com:443/live2/test-ingest-only?backup=1'
        self.mgr._ingest_routes['alice']={'urls':[self.primary,self.backup],
            'channel_id':'CHANNEL','stream_id':'STREAM'}
        self.mgr.destinations['alice']=self.primary

    def test_destinations_are_simultaneous_pair_in_preference_order(self):
        self.assertEqual(self.mgr.ingest_destinations('alice'),[self.primary,self.backup])
        self.assertTrue(self.mgr.switch_ingest_route('alice'))
        self.assertEqual(self.mgr.ingest_destinations('alice'),[self.backup,self.primary])

    def test_destinations_fall_back_to_single_after_ownership_change(self):
        self.mgr.journal.change(lambda d:d.update(channel={'id':'OTHER'}))
        self.assertEqual(self.mgr.ingest_destinations('alice'),[self.primary])

    def test_destinations_single_when_dual_disabled(self):
        with patch.dict(os.environ,{'YOUTUBE_DUAL_INGEST':'off'}):
            self.assertEqual(self.mgr.ingest_destinations('alice'),[self.primary])

    def test_command_tee_fans_out_to_both_legs(self):
        s=Sender('/bin/true',lambda *a:None);s.mode_override='copy'
        args=s.command(self.primary,{'codec':'h264'},extra_destinations=[self.backup])
        joined=' '.join(args)
        self.assertIn('tee',args)
        self.assertIn(self.primary,joined);self.assertIn(self.backup,joined)
        self.assertEqual(joined.count('onfail=ignore'),2)
        self.assertTrue(args[-1].endswith(self.backup))  # الوجهة داخل المواصفة لا بعدها
        self.assertNotIn('rtmp_enhanced_codecs',joined)  # h264: لا إعلان معزّز

    def test_command_tee_advertises_hvc1_on_each_leg_for_hevc(self):
        s=Sender('/bin/true',lambda *a:None);s.mode_override='copy'
        args=s.command(self.primary,{'codec':'h265'},extra_destinations=[self.backup])
        self.assertEqual(' '.join(args).count('rtmp_enhanced_codecs=hvc1'),2)

    def test_transcoded_tee_uses_global_video_header_on_both_flv_legs(self):
        # Production evidence: YouTube resolutionMismatch / Bad secondary stream
        # while one x264 sender fed primary+backup through tee. FFmpeg #11527
        # documents the matching aspect-ratio symptom and the global-header fix.
        s=Sender('/bin/true',lambda *a:None);s.mode_override='matchgop'
        args=s.command(self.primary,{'codec':'h264','width':540,'height':960},
                       extra_destinations=[self.backup])
        self.assertIn('tee',args)
        self.assertEqual(args[args.index('-flags:v')+1],'+global_header')

    def test_copy_tee_does_not_add_encoder_only_global_header_flag(self):
        s=Sender('/bin/true',lambda *a:None);s.mode_override='copy'
        args=s.command(self.primary,{'codec':'h264'},extra_destinations=[self.backup])
        self.assertIn('tee',args)
        self.assertNotIn('-flags:v',args)

    def test_command_single_destination_is_unchanged(self):
        s=Sender('/bin/true',lambda *a:None);s.mode_override='copy'
        args=s.command(self.primary,{'codec':'h264'})
        self.assertEqual(args[-1],self.primary)
        self.assertNotIn('tee',args)

    def test_dual_legs_need_two_distinct_safe_urls(self):
        self.assertEqual(Sender._dual_legs(self.primary,[]),[])
        self.assertEqual(Sender._dual_legs(self.primary,[self.primary]),[])
        self.assertEqual(Sender._dual_legs(self.primary,[self.backup]),
                         [self.primary,self.backup])
        with patch.dict(os.environ,{'YOUTUBE_DUAL_INGEST':'0'}):
            self.assertEqual(Sender._dual_legs(self.primary,[self.backup]),[])

if __name__=='__main__':unittest.main(argv=[sys.argv[0]],verbosity=2)
