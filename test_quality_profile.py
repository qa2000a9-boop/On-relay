"""HD output must not inherit a persisted SD matchgop canvas."""
import os, unittest
from unittest.mock import patch
from relay import Sender
from youtube_manager import ManagedYouTube

class QualityProfileTests(unittest.TestCase):
    def test_specific_profile_does_not_change_other_accounts(self):
        with patch.dict(os.environ, {'YOUTUBE_ACCOUNT_SEND_MODES':'{"muhajer_iraqi":"fixed720"}',
             'YOUTUBE_FORCE_TRANSCODE_USERS':'muhajer_iraqi,other',
             'YOUTUBE_FORCE_TRANSCODE_MODE':'matchgop'}):
            self.assertEqual(ManagedYouTube.forced_mode('@MUHAJER_IRAQI'),'fixed720')
            self.assertEqual(ManagedYouTube.forced_mode('other'),'matchgop')
            self.assertEqual(ManagedYouTube.forced_mode('unlisted'),'')
    def test_invalid_configuration_retains_legacy_policy(self):
        for value in ('bad', '[]', '{"other":"copy"}'):
            with patch.dict(os.environ, {'YOUTUBE_ACCOUNT_SEND_MODES':value,
                 'YOUTUBE_FORCE_TRANSCODE_USERS':'other','YOUTUBE_FORCE_TRANSCODE_MODE':'matchgop'}):
                self.assertEqual(ManagedYouTube.forced_mode('other'),'matchgop')
    def test_fixed720_ignores_old_sd_canvas_for_all_sources(self):
        with patch.dict(os.environ, {'VIDEO_BITRATE':'','YOUTUBE_X264_PRESET':'ultrafast'}):
            s=Sender('/bin/true',lambda *a:None)
            s.sticky_mode='fixed720';s._no_copy_recovery=True
            s._gop_w,s._gop_h=360,640
            for w,h in ((360,640),(720,1280),(1080,1920)):
                c={'width':w,'height':h,'codec':'h264','media':'flv'}
                cmd=s.command('/tmp/test.flv',c)
                self.assertIn('scale=w=720:h=1280',cmd[cmd.index('-vf')+1])
                self.assertEqual(cmd[cmd.index('-b:v')+1],'4000k')
                self.assertEqual(s.snapshot()['output_resolution'],'720x1280')
    def test_unlisted_matchgop_still_keeps_canvas(self):
        s=Sender('/bin/true',lambda *a:None)
        s.lock_gold({'width':360,'height':640})
        self.assertEqual(s.lock_gold({'width':1080,'height':1920}),(360,640))

if __name__=='__main__':unittest.main()
