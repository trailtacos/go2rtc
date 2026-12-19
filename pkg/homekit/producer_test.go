package homekit

import (
	"encoding/base64"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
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

func TestAccessoryCacheAndClone(t *testing.T) {
	videoTLV, err := tlv8.Marshal(camera.SupportedVideoStreamConfiguration{
		Codecs: []camera.VideoCodecConfiguration{
			{
				CodecType: camera.VideoCodecTypeH264,
				CodecParams: []camera.VideoCodecParameters{
					{ProfileID: []byte{1}, Level: []byte{2}, PacketizationMode: 0},
				},
				VideoAttrs: []camera.VideoCodecAttributes{
					{Width: 768, Height: 1024, Framerate: 30},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	audioTLV, err := tlv8.Marshal(camera.SupportedAudioStreamConfiguration{
		Codecs: []camera.AudioCodecConfiguration{
			{
				CodecType: camera.AudioCodecTypeOpus,
				CodecParams: []camera.AudioCodecParameters{
					{Channels: 1, SampleRate: []byte{camera.AudioCodecSampleRate16Khz}},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	statusBusy, _ := tlv8.Marshal(camera.StreamingStatus{Status: camera.StreamingStatusInUse})
	statusFree, _ := tlv8.Marshal(camera.StreamingStatus{Status: camera.StreamingStatusAvailable})

	acc := &hap.Accessory{
		AID: 1,
		Services: []*hap.Service{
			{
				Type: "110",
				IID:  10,
				Characters: []*hap.Character{
					{Type: camera.TypeSupportedVideoStreamConfiguration, IID: 11, Value: base64.StdEncoding.EncodeToString(videoTLV)},
					{Type: camera.TypeSupportedAudioStreamConfiguration, IID: 12, Value: base64.StdEncoding.EncodeToString(audioTLV)},
					{Type: camera.TypeStreamingStatus, IID: 13, Value: base64.StdEncoding.EncodeToString(statusBusy)},
				},
			},
			{
				Type: "110",
				IID:  20,
				Characters: []*hap.Character{
					{Type: camera.TypeStreamingStatus, IID: 23, Value: base64.StdEncoding.EncodeToString(statusFree)},
				},
			},
			{
				Type: "113", // Speaker
				IID:  30,
			},
		},
	}

	const devID = "AA:BB:CC:DD:EE:FF"
	accessoryCache.Store(devID, acc.Clone())
	t.Cleanup(func() { accessoryCache.Delete(devID) })

	// GetMedias must succeed from cache with no live HAP connection.
	client := &Client{hap: &hap.Client{DeviceID: devID}}
	medias := client.GetMedias()
	if len(medias) != 4 {
		t.Fatalf("got %d medias, want 4 (video, audio, jpeg, speaker): %v", len(medias), medias)
	}
	if !client.accCached || client.acc == nil {
		t.Fatalf("expected accCached=true and non-nil acc")
	}

	// Mutating the client's cloned accessory must not mutate the cached copy.
	client.acc.Services[0].Characters[0].Value = "mutated"
	cached, _ := accessoryCache.Load(devID)
	if cached.(*hap.Accessory).Services[0].Characters[0].Value == "mutated" {
		t.Fatal("accessory clone shared mutable Character pointer with cache")
	}

	// GetFreeStreamFromAccessory(refreshStatus=false) should select slot 2 without I/O.
	stream := &camera.Stream{}
	if err := stream.GetFreeStreamFromAccessory(client.acc, false); err != nil {
		t.Fatalf("GetFreeStreamFromAccessory failed: %v", err)
	}
}
