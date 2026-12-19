package homekit

import (
	"encoding/base64"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
)

func TestReuseAccessoryForFreeStream(t *testing.T) {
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
		},
	}

	client := &Client{hap: &hap.Client{DeviceID: "AA:BB:CC:DD:EE:FF"}, acc: acc}
	medias := client.GetMedias()
	if len(medias) != 3 {
		t.Fatalf("got %d medias, want 3: %v", len(medias), medias)
	}

	stream := &camera.Stream{}
	if err := stream.GetFreeStreamFromAccessory(client.acc); err != nil {
		t.Fatalf("GetFreeStreamFromAccessory failed: %v", err)
	}
}
