"""Byte-only FLV bridge for uninterrupted H.264/HEVC stream copy.

Legacy HEVC FLV codec-id 12 tags are rewritten to Enhanced RTMP ``hvc1``;
H.264 and already-enhanced tags otherwise pass through. Encoded access units,
keyframe flags and composition offsets are untouched. Continuous-source DTS is
preserved; reconnect applies only one constant offset to keep the timeline open.

A replacement AVCDecoderConfigurationRecord (SPS/PPS) or
HEVCDecoderConfigurationRecord (VPS/SPS/PPS) is deliberately emitted in the
same stream before the following coded frame. FFmpeg's FLV demuxer transports a
replacement as ``AV_PKT_DATA_NEW_EXTRADATA`` and its FLV muxer writes another
sequence header, so restarting FFmpeg/RTMPS would be both unnecessary and
viewer-visible. The complete newest record is authoritative; combining old and
new parameter sets can leave conflicting parameter-set IDs and is not done.

``reconnect()`` splices a refreshed TikTok HTTP-FLV into the existing FFmpeg
stdin: it removes the second file header and startup metadata, suppresses only
the redundant startup decoder record, and shifts DTS monotonically. A genuinely
new decoder record is never suppressed.

References:
- Enhanced RTMP v2, ExVideoTagHeader/SequenceStart/CodedFrames (Veovera VSO)
- FFmpeg 7.1 ``flvdec.c``/``flvenc.c`` NEW_EXTRADATA handling
- GStreamer bugs 797255/797256 (stream headers/caps changes in streamable FLV)
"""
class FormatChanged(Exception):
    """Compatibility name; decoder-configuration changes no longer raise it."""

def _video_signature(body):
    """Return ``FourCC + decoder config`` for a video SequenceStart, else None."""
    if not body:return None
    if body[0]&0x80:                                    # Enhanced RTMP
        if body[0]&0x0F:return None                     # PacketType 0 == SequenceStart
        if len(body)<6:raise ValueError('Truncated Enhanced RTMP sequence header')
        return bytes(body[1:5])+body[5:]
    if (body[0]&15)==7 and len(body)>1 and body[1]==0:  # legacy AVC sequence header
        if len(body)<6:raise ValueError('Truncated AVC sequence header')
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
    def __init__(self,detect_format_change=False,allow_raise=None):
        """Create a streaming bridge.

        ``detect_format_change`` and ``allow_raise`` remain accepted for callers from older
        releases, but are intentionally non-operative: decoder-record replacement is a normal
        streamable-FLV event and must not tear down the publisher.
        """
        self.buffer=bytearray();self.header_done=False;self.converted_tags=0
        self.detect_format_change=bool(detect_format_change)  # compatibility/observability only
        self.allow_raise=allow_raise
        self.video_cfg=None;self.video_codec=None;self.format_changes=0;self.codec_changes=0
        self.skip_file_header=False
        self.skip_script=False
        self.skip_same_cfg=False
        self.last_out_ts=None
        self.ts_bias=0
        self.ts_bias_pending=False
    def reconnect(self):
        """Prepare to splice a new TikTok FLV into the same FFmpeg stdin.

        ``video_cfg`` stays live so an identical startup record can be omitted while a changed
        record is forwarded through the already-open publisher.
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
                    previous=self.video_cfg
                    changed=previous is not None and signature!=previous
                    if changed:
                        self.format_changes+=1
                        if signature[:4]!=previous[:4]:self.codec_changes+=1
                    self.video_cfg=signature
                    self.video_codec=signature[:4].decode('ascii','replace')
                    # Only the first identical record after reconnect is redundant. A changed
                    # record is emitted now, before any dependent coded frame in this input.
                    if self.skip_same_cfg:
                        self.skip_same_cfg=False
                        if previous is not None and not changed:
                            offset+=total
                            continue
            raw_ts=_tag_ts(header)
            if self.ts_bias_pending:
                self.ts_bias=(self.last_out_ts or 0)+40-raw_ts
                self.ts_bias_pending=False
            out_ts=raw_ts+self.ts_bias
            _set_tag_ts(header, out_ts)
            # Equal DTS across audio/video (or config/frame) is valid and must not be rewritten.
            # Only reconnect() adds one constant bias; last_out_ts tracks the emitted maximum.
            self.last_out_ts=out_ts if self.last_out_ts is None else max(self.last_out_ts,out_ts)
            header[1:4]=len(body).to_bytes(3,'big')
            output.extend(header);output.extend(body);output.extend((11+len(body)).to_bytes(4,'big'))
            offset+=total
        if offset:del self.buffer[:offset]
        if len(self.buffer)>17*1024*1024:raise ValueError('FLV packet buffer exceeds limit')
        return bytes(output)
