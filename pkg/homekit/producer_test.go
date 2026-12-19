package homekit

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/pion/rtp"
)

func TestNilClientStop(t *testing.T) {
	var c *Client
	if err := c.Stop(); err != nil {
		t.Fatalf("nil Client.Stop() returned error: %v", err)
	}
}

func TestAudioToMediaOpusRFC7587(t *testing.T) {
	cfg := []camera.AudioCodecConfiguration{
		{
			CodecType: camera.AudioCodecTypeOpus,
			CodecParams: []camera.AudioCodecParameters{
				{Channels: 1, SampleRate: []byte{camera.AudioCodecSampleRate16Khz}},
			},
		},
	}

	media := audioToMedia(cfg)
	if len(media.Codecs) != 1 {
		t.Fatalf("got %d codecs, want 1", len(media.Codecs))
	}
	c := media.Codecs[0]
	if c.Name != core.CodecOpus || c.ClockRate != 48000 || c.Channels != 2 {
		t.Fatalf("got %+v, want OPUS/48000/2", c)
	}

	// Verify trackToAudio preserves native HAP 16kHz mono for Opus.
	track := core.NewReceiver(media, c)
	negotiated := trackToAudio(track, &cfg[0])
	if negotiated.CodecType != camera.AudioCodecTypeOpus ||
		negotiated.CodecParams[0].Channels != 1 ||
		negotiated.CodecParams[0].SampleRate[0] != camera.AudioCodecSampleRate16Khz {
		t.Fatalf("unexpected HAP audio negotiation: %+v", negotiated)
	}
}

func TestOpusTimestampScaler(t *testing.T) {
	var got []uint32
	h := opusTimestampScaler(16000, func(p *rtp.Packet) {
		got = append(got, p.Timestamp)
	})

	// 20ms frames at 16 kHz = +320 ticks -> +960 ticks at 48 kHz
	h(&rtp.Packet{Header: rtp.Header{Timestamp: 1000}})
	h(&rtp.Packet{Header: rtp.Header{Timestamp: 1320}})
	// Simulate 1 dropped packet (+640 ticks at 16 kHz -> +1920 ticks at 48 kHz)
	h(&rtp.Packet{Header: rtp.Header{Timestamp: 1960}})

	want := []uint32{3000, 3960, 5880}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got[%d]=%d, want %d (all=%v)", i, got[i], want[i], got)
		}
	}
}
