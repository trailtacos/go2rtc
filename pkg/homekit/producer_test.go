package homekit

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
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
			{
				Type: "113", // Speaker
				IID:  30,
			},
		},
	}

	// GetMedias and GetFreeStreamFromAccessory reuse the single fetched accessory without extra HAP I/O.
	client := &Client{hap: &hap.Client{DeviceID: "AA:BB:CC:DD:EE:FF"}, acc: acc}
	medias := client.GetMedias()
	if len(medias) != 4 {
		t.Fatalf("got %d medias, want 4 (video, audio, jpeg, speaker): %v", len(medias), medias)
	}

	stream := &camera.Stream{}
	if err := stream.GetFreeStreamFromAccessory(client.acc); err != nil {
		t.Fatalf("GetFreeStreamFromAccessory failed: %v", err)
	}
}

func TestSpropCacheAndExtract(t *testing.T) {
	// Main profile (0x4D), constraint_set1_flag=1 (0x40), level 4.0 (0x28).
	sampleSPS := []byte{0x67, 0x4D, 0x40, 0x28, 0x9A, 0x64}
	samplePPS := []byte{0x68, 0xEE, 0x3C, 0x80}

	// 1. Single-NALU extraction + forbidden_zero_bit rejection.
	var sps, pps []byte
	if extractRTPParamSets([]byte{0xE7, 0x4D, 0x40, 0x28}, &sps, &pps) {
		t.Fatal("expected forbidden_zero_bit=1 packet to be rejected")
	}
	if !extractRTPParamSets(sampleSPS, &sps, &pps) || !bytes.Equal(sps, sampleSPS) {
		t.Fatalf("single-NALU SPS extract failed: got %x", sps)
	}
	if !extractRTPParamSets(samplePPS, &sps, &pps) || !bytes.Equal(pps, samplePPS) {
		t.Fatalf("single-NALU PPS extract failed: got %x", pps)
	}

	// 2. STAP-A bundled SPS + PPS extraction.
	stapA := []byte{24}
	stapA = binary.BigEndian.AppendUint16(stapA, uint16(len(sampleSPS)))
	stapA = append(stapA, sampleSPS...)
	stapA = binary.BigEndian.AppendUint16(stapA, uint16(len(samplePPS)))
	stapA = append(stapA, samplePPS...)

	sps, pps = nil, nil
	if !extractRTPParamSets(stapA, &sps, &pps) || !bytes.Equal(sps, sampleSPS) || !bytes.Equal(pps, samplePPS) {
		t.Fatalf("STAP-A extract failed: sps=%x pps=%x", sps, pps)
	}

	// 3. Cached sprop injection in GetMedias is isolated by resolution and round-trips cleanly.
	videoTLV, err := tlv8.Marshal(camera.SupportedVideoStreamConfiguration{
		Codecs: []camera.VideoCodecConfiguration{
			{
				CodecType: camera.VideoCodecTypeH264,
				CodecParams: []camera.VideoCodecParameters{
					{ProfileID: []byte{0, 1}, Level: []byte{0, 2}, PacketizationMode: 0},
				},
				VideoAttrs: []camera.VideoCodecAttributes{
					{Width: 768, Height: 1024, Framerate: 30},
					{Width: 600, Height: 800, Framerate: 30},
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

	const devID = "11:22:33:44:55:66"
	acc := &hap.Accessory{
		AID: 1,
		Services: []*hap.Service{
			{
				Type: "110",
				IID:  10,
				Characters: []*hap.Character{
					{Type: camera.TypeSupportedVideoStreamConfiguration, IID: 11, Value: base64.StdEncoding.EncodeToString(videoTLV)},
					{Type: camera.TypeSupportedAudioStreamConfiguration, IID: 12, Value: base64.StdEncoding.EncodeToString(audioTLV)},
				},
			},
		},
	}
	sprop := base64.StdEncoding.EncodeToString(sampleSPS) + "," + base64.StdEncoding.EncodeToString(samplePPS)
	key768 := devID + "|768x1024"
	spropCache.Store(key768, sprop)
	t.Cleanup(func() { spropCache.Delete(key768) })

	c768 := &Client{hap: &hap.Client{DeviceID: devID}, acc: acc, MaxWidth: 768, MaxHeight: 1024}
	medias768 := c768.GetMedias()
	fmtp768 := medias768[0].Codecs[0].FmtpLine
	if !strings.Contains(fmtp768, "sprop-parameter-sets="+sprop) {
		t.Fatalf("expected sprop-parameter-sets in FmtpLine, got %q", fmtp768)
	}
	gotSPS, gotPPS := h264.GetParameterSet(fmtp768)
	if !bytes.Equal(gotSPS, sampleSPS) || !bytes.Equal(gotPPS, samplePPS) {
		t.Fatalf("GetParameterSet mismatch: got sps=%x pps=%x", gotSPS, gotPPS)
	}

	// Verify trackToVideo preserves Main profile (1) even with constraint_set1_flag=1 (4D4028).
	track := core.NewReceiver(medias768[0], medias768[0].Codecs[0])
	neg := trackToVideo(track, &c768.videoConfig.Codecs[0], 768, 1024)
	if neg.CodecParams[0].ProfileID[0] != camera.VideoCodecProfileMain {
		t.Fatalf("got ProfileID=%d, want Main (%d)", neg.CodecParams[0].ProfileID[0], camera.VideoCodecProfileMain)
	}

	// A different resolution (600x800) must NOT receive 768x1024's cached SPS/PPS.
	c600 := &Client{hap: &hap.Client{DeviceID: devID}, acc: acc, MaxWidth: 600, MaxHeight: 800}
	medias600 := c600.GetMedias()
	if strings.Contains(medias600[0].Codecs[0].FmtpLine, "sprop-parameter-sets=") {
		t.Fatalf("600x800 unexpectedly received 768x1024 sprop: %q", medias600[0].Codecs[0].FmtpLine)
	}
}

func TestStopUnusedTracks(t *testing.T) {
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly}
	codec := &core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}

	c := &Client{}

	track1 := core.NewReceiver(media, codec)
	track2 := core.NewReceiver(media, codec)
	if err := c.AddTrack(media, codec, track1); err != nil {
		t.Fatalf("AddTrack(track1) failed: %v", err)
	}
	if err := c.AddTrack(media, codec, track2); err != nil {
		t.Fatalf("AddTrack(track2) failed: %v", err)
	}

	s1, s2 := c.Senders[0], c.Senders[1]
	t.Cleanup(func() {
		track1.Close()
		track2.Close()
		s1.Close()
		s2.Close()
	})

	// Closing track1 detaches s1 (like a disconnected talkback viewer), while track2 stays attached.
	track1.Close()

	c.StopUnusedTracks()

	if len(c.Senders) != 1 || c.Senders[0] != s2 {
		t.Fatalf("got senders %v, want only active sender %v", c.Senders, s2)
	}
	if s1.State() != "closed" {
		t.Fatalf("detached sender state = %q, want closed", s1.State())
	}
	if s2.State() != "connected" {
		t.Fatalf("active sender state = %q, want connected", s2.State())
	}

	// Closing track2 leaves no senders after pruning.
	track2.Close()
	c.StopUnusedTracks()

	if len(c.Senders) != 0 {
		t.Fatalf("got %d senders after closing all tracks, want 0", len(c.Senders))
	}
	if s2.State() != "closed" {
		t.Fatalf("second sender state = %q, want closed", s2.State())
	}
}

func TestBackchannelRepeatedTalkAdvancesTimestampMonotonically(t *testing.T) {
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly}
	codec := &core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}

	c := &Client{audioSession: &srtp.Session{}}

	// Talk #1: send two 20ms Opus frames (48 kHz +960 -> 16 kHz +320).
	track1 := core.NewReceiver(media, codec)
	if err := c.AddTrack(media, codec, track1); err != nil {
		t.Fatal(err)
	}
	s1 := c.Senders[0]
	track1.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 14350, Timestamp: 100000}, Payload: []byte{0xF8, 0x01}})
	track1.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 14351, Timestamp: 100960}, Payload: []byte{0xF8, 0x02}})
	track1.Close()
	c.StopUnusedTracks()
	s1.Wait()

	c.audioTxMu.Lock()
	tsAfterTalk1 := c.audioOutTS
	// Simulate a 2-second pause before Talk #2.
	c.audioLastSend = time.Now().Add(-2 * time.Second)
	c.audioTxMu.Unlock()

	if tsAfterTalk1 != 640 {
		t.Fatalf("tsAfterTalk1 = %d, want 640", tsAfterTalk1)
	}

	// Talk #2: brand-new WebRTC track with unrelated random seq & timestamp.
	track2 := core.NewReceiver(media, codec)
	if err := c.AddTrack(media, codec, track2); err != nil {
		t.Fatal(err)
	}
	s2 := c.Senders[0]
	track2.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 5000, Timestamp: 999999}, Payload: []byte{0xF8, 0x03}})
	track2.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: 5001, Timestamp: 1000959}, Payload: []byte{0xF8, 0x04}})
	track2.Close()
	c.StopUnusedTracks()
	s2.Wait()

	c.audioTxMu.Lock()
	tsAfterTalk2 := c.audioOutTS
	c.audioTxMu.Unlock()

	// After a ~2s pause (~32000 ticks @ 16 kHz) + 1 frame (+320), TS must advance well past 640.
	if tsAfterTalk2 < tsAfterTalk1+30000 || tsAfterTalk2 > tsAfterTalk1+40000 {
		t.Fatalf("tsAfterTalk2 = %d, expected ~%d (after 2s pause + 20ms frame)", tsAfterTalk2, tsAfterTalk1+32320)
	}
}

func TestGetTrackStoresLateAudioReceiver(t *testing.T) {
	audioMedia := &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionRecvonly,
		Codecs:    []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}},
	}
	c := &Client{
		Connection: core.Connection{Medias: []*core.Media{audioMedia}},
	}

	// Simulate audioSession.OnReadRTP installed before any audio consumer joined.
	var received []*rtp.Packet
	onRead := opusTimestampScaler(16000, func(packet *rtp.Packet) {
		if tr := c.audioTrack.Load(); tr != nil {
			tr.WriteRTP(packet)
		}
	})

	// Packet arriving before GetTrack is safely ignored while scaler tracks clock.
	onRead(&rtp.Packet{Header: rtp.Header{Timestamp: 320}, Payload: []byte{0xF8, 0x01}})

	// Late audio consumer attaches via GetTrack.
	tr, err := c.GetTrack(audioMedia, audioMedia.Codecs[0])
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{}, 1)
	sink := core.NewSender(audioMedia, audioMedia.Codecs[0])
	sink.Handler = func(p *rtp.Packet) {
		received = append(received, p)
		done <- struct{}{}
	}
	sink.HandleRTP(tr)
	defer sink.Close()

	// Next packet immediately reaches the late-attached receiver with scaled 48 kHz TS.
	onRead(&rtp.Packet{Header: rtp.Header{Timestamp: 640}, Payload: []byte{0xF8, 0x02}})
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for late-attached audio packet")
	}
	if len(received) != 1 || received[0].Timestamp != 1920 {
		t.Fatalf("got %d packets (ts=%v), want 1 packet with ts=1920", len(received), received)
	}
}
