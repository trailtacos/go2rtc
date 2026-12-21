package webrtc

import (
	"bytes"
	"strings"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

type stubTrackWriter struct {
	headers []rtp.Header
}

func (w *stubTrackWriter) WriteRTP(header *rtp.Header, payload []byte) (int, error) {
	clone := *header
	if len(header.Extensions) > 0 {
		clone.Extensions = append([]rtp.Extension(nil), header.Extensions...)
	}
	w.headers = append(w.headers, clone)
	return len(payload), nil
}

func (w *stubTrackWriter) Write(b []byte) (int, error) {
	return len(b), nil
}

type stubTrackContext struct {
	webrtc.TrackLocalContext
	ssrc   webrtc.SSRC
	writer webrtc.TrackLocalWriter
	exts   []webrtc.RTPHeaderExtensionParameter
}

func (c *stubTrackContext) CodecParameters() []webrtc.RTPCodecParameters {
	return []webrtc.RTPCodecParameters{{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264, ClockRate: 90000},
		PayloadType:        96,
	}}
}
func (c *stubTrackContext) HeaderExtensions() []webrtc.RTPHeaderExtensionParameter { return c.exts }
func (c *stubTrackContext) SSRC() webrtc.SSRC                                      { return c.ssrc }
func (c *stubTrackContext) WriteStream() webrtc.TrackLocalWriter                   { return c.writer }

func TestPlayoutDelayNegotiatedInSDP(t *testing.T) {
	t.Parallel()

	api, err := NewAPI()
	if err != nil {
		t.Fatal(err)
	}
	serverPC, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	conn := NewConn(serverPC)
	conn.Mode = core.ModePassiveConsumer
	defer conn.Close()

	// Simulate a Chrome-like browser that offers playout-delay on video.
	browserME := &webrtc.MediaEngine{}
	if err := browserME.RegisterDefaultCodecs(); err != nil {
		t.Fatal(err)
	}
	if err := browserME.RegisterHeaderExtension(
		webrtc.RTPHeaderExtensionCapability{URI: PlayoutDelayURI},
		webrtc.RTPCodecTypeVideo,
	); err != nil {
		t.Fatal(err)
	}
	browserPC, err := webrtc.NewAPI(webrtc.WithMediaEngine(browserME)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer browserPC.Close()

	if _, err := browserPC.AddTransceiverFromKind(
		webrtc.RTPCodecTypeVideo,
		webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly},
	); err != nil {
		t.Fatal(err)
	}

	offer := createOffer(t, browserPC)
	if !strings.Contains(offer, PlayoutDelayURI) {
		t.Fatalf("browser offer missing %s", PlayoutDelayURI)
	}
	if err := conn.SetOffer(offer); err != nil {
		t.Fatal(err)
	}

	media := conn.getMedia("0", core.DirectionSendonly)
	codec := getCodec(media, core.CodecH264)
	camera := core.NewReceiver(
		&core.Media{Kind: core.KindVideo, Direction: core.DirectionRecvonly},
		&core.Codec{Name: core.CodecH264, ClockRate: 90000, PayloadType: 96},
	)
	if err := conn.AddTrack(media, codec, camera); err != nil {
		t.Fatal(err)
	}

	answer, err := conn.GetCompleteAnswer(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(answer, PlayoutDelayURI) {
		t.Fatalf("SDP answer did not negotiate %s:\n%s", PlayoutDelayURI, answer)
	}
}

func TestTrackWriteRTPAttachesPlayoutDelayWithoutMutatingCaller(t *testing.T) {
	writer := &stubTrackWriter{}
	ctx := &stubTrackContext{
		ssrc:   0x12345678,
		writer: writer,
		exts: []webrtc.RTPHeaderExtensionParameter{
			{URI: PlayoutDelayURI, ID: 5},
		},
	}

	// Video track attaches playout-delay extension.
	vtrack := NewTrack(core.KindVideo)
	if _, err := vtrack.Bind(ctx); err != nil {
		t.Fatal(err)
	}
	pkt := &rtp.Packet{
		Header:  rtp.Header{Timestamp: 90000},
		Payload: []byte{0x65, 0x01},
	}
	if err := pkt.Header.SetExtension(2, []byte{0xAA}); err != nil {
		t.Fatal(err)
	}
	pkt.Header.ExtensionProfile = 0x1000

	if err := vtrack.WriteRTP(96, pkt); err != nil {
		t.Fatal(err)
	}
	if len(writer.headers) != 1 {
		t.Fatalf("got %d written packets, want 1", len(writer.headers))
	}
	got := writer.headers[0].GetExtension(5)
	if !bytes.Equal(got, playoutDelayPayload) {
		t.Fatalf("playout-delay payload = %x, want %x", got, playoutDelayPayload)
	}
	// Verify 12-bit MIN=0ms, 12-bit MAX=100ms (10 * 10ms units).
	minMs := (int(got[0])<<4 | int(got[1])>>4) * 10
	maxMs := ((int(got[1])&0x0F)<<8 | int(got[2])) * 10
	if minMs != 0 || maxMs != 100 {
		t.Fatalf("decoded playout-delay = min %dms, max %dms; want min 0ms, max 100ms", minMs, maxMs)
	}
	if writer.headers[0].ExtensionProfile != 0xBEDE {
		t.Fatalf("ExtensionProfile = 0x%x, want 0xBEDE", writer.headers[0].ExtensionProfile)
	}
	// Caller's packet must remain unmodified.
	if !bytes.Equal(pkt.Header.GetExtension(2), []byte{0xAA}) || pkt.Header.GetExtension(5) != nil || pkt.Header.ExtensionProfile != 0x1000 {
		t.Fatalf("caller packet header mutated: %+v", pkt.Header)
	}

	// Unbind clears playoutDelayID.
	_ = vtrack.Unbind(ctx)
	if vtrack.playoutDelayID != 0 {
		t.Fatalf("playoutDelayID not cleared on Unbind: %d", vtrack.playoutDelayID)
	}

	// Audio track must NOT attach playout-delay even if extension ID is present.
	awriter := &stubTrackWriter{}
	actx := &stubTrackContext{ssrc: 1, writer: awriter, exts: ctx.exts}
	atrack := NewTrack(core.KindAudio)
	if _, err := atrack.Bind(actx); err != nil {
		t.Fatal(err)
	}
	if err := atrack.WriteRTP(111, &rtp.Packet{Payload: []byte{0x01}}); err != nil {
		t.Fatal(err)
	}
	if len(awriter.headers) != 1 || awriter.headers[0].Extension {
		t.Fatalf("audio track unexpectedly attached header extension: %+v", awriter.headers)
	}
}

type discardTrackWriter struct{}

func (discardTrackWriter) WriteRTP(*rtp.Header, []byte) (int, error) { return 0, nil }
func (discardTrackWriter) Write(b []byte) (int, error)               { return len(b), nil }

func TestTrackWriteRTPPlayoutDelayZeroAllocs(t *testing.T) {
	pkt := &rtp.Packet{Header: rtp.Header{Timestamp: 90000}, Payload: []byte{0x65, 0x01}}

	baseTrack := NewTrack(core.KindVideo)
	if _, err := baseTrack.Bind(&stubTrackContext{ssrc: 1, writer: discardTrackWriter{}}); err != nil {
		t.Fatal(err)
	}
	baseAllocs := testing.AllocsPerRun(100, func() {
		_ = baseTrack.WriteRTP(96, pkt)
	})

	pdTrack := NewTrack(core.KindVideo)
	if _, err := pdTrack.Bind(&stubTrackContext{
		ssrc:   1,
		writer: discardTrackWriter{},
		exts:   []webrtc.RTPHeaderExtensionParameter{{URI: PlayoutDelayURI, ID: 5}},
	}); err != nil {
		t.Fatal(err)
	}
	pdAllocs := testing.AllocsPerRun(100, func() {
		_ = pdTrack.WriteRTP(96, pkt)
	})

	if pdAllocs > baseAllocs {
		t.Fatalf("WriteRTP with playout-delay allocated %.1f times/op vs %.1f baseline", pdAllocs, baseAllocs)
	}
}
