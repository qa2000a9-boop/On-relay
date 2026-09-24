"""Streaming legacy HEVC FLV (codec-id 12) -> Enhanced FLV hvc1.
Only tag headers/container fields are changed. Encoded video payload, CTS and DTS
are preserved. H.264 and already-enhanced FLV tags pass through unchanged.
No whole-recording buffering, decoding, rescaling or frame-rate conversion.

Extra guard for YouTube ingestion:
FormatChanged is raised the moment a *different* video decoder configuration
record (AVCDecoderConfigurationRecord / HEVCDecoderConfigurationRecord, i.e.
SPS/PPS or VPS/SPS/PPS) shows up in the middle of a session. That is exactly
what a phone does when the layout changes (solo <-> PK round) or when the
encoder restarts after the app was backgrounded and resumed.

Why it matters: `ffmpeg -c:v copy` cannot detect an input parameter change, so
it silently forwards the new frames while the FLV it already sent to YouTube
declares the old width/height in onMetaData and in the first sequence header.
YouTube then stretches/re-locks the picture -> fast zoom in-out, stutter,
a long "repeated clip", freeze, black flash. The caller restarts the sender on
this exception; the fresh RTMPS session re-declares the new size cleanly
(a ~1-3 s gap instead of minutes of broken video).

This is pure byte inspection of tag headers: no decoding, no re-encoding, no
rescaling, so the original picture quality and the original source are untouched.

Reconnect (same FFmpeg stdin): a new TikTok FLV starts with a file header and
timestamps that reset to 0. Emitting either into a live copy session is what
kills the YouTube ingest (Non-monotonous DTS / second FLV signature). reconnect()
drops the second file header, skips a duplicate sequence header and script tag,
and shifts tag timestamps so DTS stays strictly increasing.
"""
class FormatChanged(Exception):
    """Source video decoder configuration changed mid-stream."""

def _video_signature(body):
    """Fingerprint of a video sequence header, or None if `body` is not one."""
    if not body:return None
    if body[0]&0x80:                                    # Enhanced RTMP
        if body[0]&0x0F:return None                     # PacketType 0 == sequence header
        return bytes(body[1:5])+body[5:]                # FourCC + decoder config record
    if (body[0]&15)==7 and len(body)>1 and body[1]==0:  # legacy AVC sequence header
        return b'avc1'+body[5:]
    return None

def _tag_ts(header):
    return (header[7] << 24) | (header[4] << 16) | (header[5] << 8) | header[6]

def _set_tag_ts(header, ts):
    ts = max(0, int(ts)) & 0xFFFFFFFF
    header[4] = (ts >> 16) & 0xFF
    header[5] = (ts >> 8) & 0xFF
    header[6] = ts & 0xFF
    header[7] = (ts >> 24) & 0xFF


class FLVBridge:
    def __init__(self,detect_format_change=True,allow_raise=None):
        """allow_raise: optional callback consulted before tearing the session down.

        Without it a single mid-session reconfiguration raised on every following tag: the
        sender died, reconnected, saw the same new signature, died again — which is how a PK
        round turned into a minute of black screen instead of one 1-2 s gap.
        """
        self.buffer=bytearray();self.header_done=False;self.converted_tags=0
        self.detect_format_change=detect_format_change
        self.allow_raise=allow_raise
        self.video_cfg=None;self.format_changes=0
        self.skip_file_header=False
        self.skip_script=False
        self.skip_same_cfg=False
        self.last_out_ts=None
        self.ts_bias=0
        self.ts_bias_pending=False
    def reconnect(self):
        """Prepare to splice a new TikTok FLV into the same FFmpeg stdin.

        Does not reset video_cfg: a real layout change still raises FormatChanged.
        """
        self.buffer=bytearray()
        self.header_done=False
        self.skip_file_header=True
        self.skip_script=True
        self.skip_same_cfg=True
        self.ts_bias_pending=self.last_out_ts is not None
    def feed(self,chunk):
        self.buffer.extend(chunk);output=bytearray()
        if not self.header_done:
            if len(self.buffer)<9:return b''
            if self.buffer[:3]!=b'FLV':raise ValueError('Source is not FLV')
            header_size=int.from_bytes(self.buffer[5:9],'big')+4
            if not 13<=header_size<=1048576:raise ValueError('Invalid FLV header size')
            if len(self.buffer)<header_size:return b''
            if not self.skip_file_header:
                output.extend(self.buffer[:header_size])
            del self.buffer[:header_size];self.header_done=True
        offset=0
        while len(self.buffer)-offset>=11:
            header=bytearray(self.buffer[offset:offset+11]);size=int.from_bytes(header[1:4],'big');total=11+size+4
            if len(self.buffer)-offset<total:break
            body=bytes(self.buffer[offset+11:offset+11+size]);tag_type=header[0]
            if tag_type & 0x20:raise ValueError('Filtered/encrypted FLV tag is unsupported')
            kind = tag_type & 31
            if kind==18 and self.skip_script:
                offset+=total
                continue
            if kind==9 and body and not (body[0]&0x80) and (body[0]&15)==12:
                if len(body)<5:raise ValueError('Truncated HEVC FLV video header')
                frame=(body[0]>>4)&7;packet=body[1]
                if packet==0: # HEVC configuration record, no composition time in SequenceStart
                    body=bytes([0x80|(frame<<4)])+b'hvc1'+body[5:]
                elif packet==1: # CodedFrames includes the same signed 24-bit composition offset
                    body=bytes([0x80|(frame<<4)|1])+b'hvc1'+body[2:]
                elif packet==2:
                    body=bytes([0x80|(frame<<4)|2])+b'hvc1'+body[5:]
                else:raise ValueError('Unsupported legacy HEVC packet type')
                self.converted_tags+=1
            if kind==9:
                signature=_video_signature(body)
                if signature is not None:
                    if self.video_cfg is None:self.video_cfg=signature
                    elif signature!=self.video_cfg:
                        self.format_changes+=1
                        # Always remember the new configuration, but only interrupt the push when
                        # the caller allows it: one deliberate reconnect per actual change.
                        self.video_cfg=signature
                        if self.detect_format_change and (self.allow_raise is None or self.allow_raise()):
                            raise FormatChanged('video decoder configuration changed mid-stream')
                    elif self.skip_same_cfg:
                        offset+=total
                        continue
            raw_ts=_tag_ts(header)
            if self.ts_bias_pending:
                self.ts_bias=(self.last_out_ts or 0)+40-raw_ts
                self.ts_bias_pending=False
            out_ts=raw_ts+self.ts_bias
            if self.last_out_ts is not None and out_ts<=self.last_out_ts:
                out_ts=self.last_out_ts+1
            _set_tag_ts(header, out_ts)
            self.last_out_ts=out_ts
            header[1:4]=len(body).to_bytes(3,'big')
            output.extend(header);output.extend(body);output.extend((11+len(body)).to_bytes(4,'big'))
            offset+=total
        if offset:del self.buffer[:offset]
        if len(self.buffer)>17*1024*1024:raise ValueError('FLV packet buffer exceeds limit')
        return bytes(output)
