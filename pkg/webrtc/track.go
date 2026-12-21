package webrtc

import (
	"sync"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

const PlayoutDelayURI = "http://www.webrtc.org/experiments/rtp-hdrext/playout-delay"

// playoutDelayPayload encodes MIN=0 ms, MAX=100 ms (10 x 10 ms units) in the
// 24-bit Chromium playout-delay header extension format:
//   - MIN=0 ms keeps latency minimal when jitter is low.
//   - MAX=100 ms caps adaptive jitter-buffer growth while still giving WebRTC
//     players ~3 frames of breathing room to absorb Wi-Fi jitter bursts without
//     hard-freezing playback.
var playoutDelayPayload = []byte{0x00, 0x00, 0x0A}

type Track struct {
	kind           string
	id             string
	streamID       string
	sequence       uint16
	ssrc           uint32
	playoutDelayID   uint8
	playoutDelayExts []rtp.Extension
	writer           webrtc.TrackLocalWriter
	sender         *core.Sender // asked for a keyframe on PLI/FIR
	mu             sync.Mutex
	// G.711 timestamps survive replacing a sender with a new input format.
	audioTimestamp uint32
}

func NewTrack(kind string) *Track {
	return &Track{
		kind:     kind,
		id:       "go2rtc-" + kind,
		streamID: "go2rtc",
	}
}

func (t *Track) Bind(context webrtc.TrackLocalContext) (webrtc.RTPCodecParameters, error) {
	t.mu.Lock()
	t.ssrc = uint32(context.SSRC())
	t.writer = context.WriteStream()
	t.playoutDelayID = 0
	t.playoutDelayExts = nil
	if t.kind == core.KindVideo {
		for _, ext := range context.HeaderExtensions() {
			if ext.URI == PlayoutDelayURI && ext.ID > 0 && ext.ID <= 14 {
				var hdr rtp.Header
				if hdr.SetExtension(uint8(ext.ID), playoutDelayPayload) == nil {
					t.playoutDelayID = uint8(ext.ID)
					t.playoutDelayExts = hdr.Extensions
				}
				break
			}
		}
	}
	t.mu.Unlock()

	for _, parameters := range context.CodecParameters() {
		// return first parameters
		return parameters, nil
	}

	return webrtc.RTPCodecParameters{}, nil
}

func (t *Track) Unbind(context webrtc.TrackLocalContext) error {
	t.mu.Lock()
	t.writer = nil
	t.playoutDelayID = 0
	t.playoutDelayExts = nil
	t.mu.Unlock()
	return nil
}

func (t *Track) ID() string {
	return t.id
}

func (t *Track) RID() string {
	return "" // don't know what it is
}

func (t *Track) StreamID() string {
	return t.streamID
}

func (t *Track) Kind() webrtc.RTPCodecType {
	return webrtc.NewRTPCodecType(t.kind)
}

func (t *Track) WriteRTP(payloadType uint8, packet *rtp.Packet) error {
	return t.writeRTP(payloadType, packet, 0)
}

// frameSize is nonzero for G.711 and G.722; all other codecs retain their
// original RTP timestamps.
func (t *Track) writeRTP(payloadType uint8, packet *rtp.Packet, frameSize int) (err error) {
	// using mutex because Unbind https://github.com/AlexxIT/go2rtc/issues/994
	t.mu.Lock()

	// in case when we start WriteRTP before Track.Bind
	if t.writer != nil {
		// important to have internal counter if input packets from different sources
		t.sequence++

		header := packet.Header
		header.SSRC = t.ssrc
		header.PayloadType = payloadType
		header.SequenceNumber = t.sequence
		if frameSize != 0 {
			header.Timestamp = t.audioTimestamp
			t.audioTimestamp += uint32(len(packet.Payload) / frameSize)
		}
		if len(t.playoutDelayExts) != 0 {
			header.Extension = true
			header.ExtensionProfile = 0xBEDE
			header.Extensions = t.playoutDelayExts
		}
		_, err = t.writer.WriteRTP(&header, packet.Payload)
	}

	t.mu.Unlock()
	return
}

func (t *Track) setSender(sender *core.Sender) {
	t.mu.Lock()
	t.sender = sender
	t.mu.Unlock()
}

// requestKeyframe asks the source of the track for a keyframe, the source is
// looked up on each call, because AddTrack can bind the sender to a new one
func (t *Track) requestKeyframe() {
	t.mu.Lock()
	sender := t.sender
	t.mu.Unlock()

	if sender != nil {
		sender.RequestKeyframe()
	}
}
