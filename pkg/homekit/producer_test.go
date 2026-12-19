package homekit

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
)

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

	// 3. Cached sprop injection is isolated by resolution and round-trips cleanly.
	videoCodecsCfg := []camera.VideoCodecConfiguration{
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
	}

	const devID = "11:22:33:44:55:66"
	sprop := base64.StdEncoding.EncodeToString(sampleSPS) + "," + base64.StdEncoding.EncodeToString(samplePPS)
	key768 := devID + "|768x1024"
	spropCache.Store(key768, sprop)
	t.Cleanup(func() { spropCache.Delete(key768) })

	c768 := &Client{hap: &hap.Client{DeviceID: devID}, MaxWidth: 768, MaxHeight: 1024}
	m768 := videoToMedia(videoCodecsCfg)
	c768.applyCachedSprop(m768)
	fmtp768 := m768.Codecs[0].FmtpLine
	if !strings.Contains(fmtp768, "sprop-parameter-sets="+sprop) {
		t.Fatalf("expected sprop-parameter-sets in FmtpLine, got %q", fmtp768)
	}
	gotSPS, gotPPS := h264.GetParameterSet(fmtp768)
	if !bytes.Equal(gotSPS, sampleSPS) || !bytes.Equal(gotPPS, samplePPS) {
		t.Fatalf("GetParameterSet mismatch: got sps=%x pps=%x", gotSPS, gotPPS)
	}

	// Verify trackToVideo preserves Main profile (1) even with constraint_set1_flag=1 (4D4028).
	track := core.NewReceiver(m768, m768.Codecs[0])
	neg := trackToVideo(track, &videoCodecsCfg[0], 768, 1024)
	if neg.CodecParams[0].ProfileID[0] != camera.VideoCodecProfileMain {
		t.Fatalf("got ProfileID=%d, want Main (%d)", neg.CodecParams[0].ProfileID[0], camera.VideoCodecProfileMain)
	}

	// A different resolution (600x800) must NOT receive 768x1024's cached SPS/PPS.
	c600 := &Client{hap: &hap.Client{DeviceID: devID}, MaxWidth: 600, MaxHeight: 800}
	m600 := videoToMedia(videoCodecsCfg)
	c600.applyCachedSprop(m600)
	if strings.Contains(m600.Codecs[0].FmtpLine, "sprop-parameter-sets=") {
		t.Fatalf("600x800 unexpectedly received 768x1024 sprop: %q", m600.Codecs[0].FmtpLine)
	}
}
