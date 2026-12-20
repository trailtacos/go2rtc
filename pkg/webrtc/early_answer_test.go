package webrtc

import (
	"strings"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// TestEarlyAnswerThenLateAddTrack verifies that GetAnswerWithHints lets ICE and
// DTLS finish before AddTrack binds real media tracks, and that packets flow
// immediately once AddTrack attaches to the already-connected PeerConnection.
func TestEarlyAnswerThenLateAddTrack(t *testing.T) {
	t.Parallel()

	api, err := NewAPI()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	conn := NewConn(pc)
	conn.Mode = core.ModePassiveConsumer
	defer conn.Close()

	browser, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer browser.Close()

	gotAudio := make(chan struct{}, 1)
	browser.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		for {
			if _, _, err := remote.ReadRTP(); err != nil {
				return
			}
			select {
			case gotAudio <- struct{}{}:
			default:
			}
		}
	})

	connected := make(chan struct{})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		if state == webrtc.PeerConnectionStateConnected {
			select {
			case <-connected:
			default:
				close(connected)
			}
		}
	})

	if _, err := browser.AddTransceiverFromKind(
		webrtc.RTPCodecTypeAudio,
		webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly},
	); err != nil {
		t.Fatal(err)
	}

	if err := conn.SetOffer(createOffer(t, browser)); err != nil {
		t.Fatal(err)
	}

	media := conn.getMedia("0", core.DirectionSendonly)
	if media == nil {
		t.Fatal("missing sendonly audio media")
	}
	opusCodec := getCodec(media, core.CodecOpus)
	if opusCodec == nil {
		t.Fatal("missing opus codec in offer")
	}

	// Answer BEFORE AddTrack (simulating slow camera startup).
	answer, err := conn.GetAnswerWithHints(map[string]*core.Codec{"0": opusCodec})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(answer, "a=sendonly") {
		t.Fatalf("expected sendonly in early answer:\n%s", answer)
	}

	// Wait for local candidates and connect ICE + DTLS before any track is added.
	gatherDone := webrtc.GatheringCompletePromise(pc)
	<-gatherDone
	fullAnswer := pc.LocalDescription().SDP

	if err := browser.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer,
		SDP:  fullAnswer,
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-connected:
	case <-time.After(10 * time.Second):
		t.Fatal("ICE/DTLS did not connect before AddTrack")
	}

	// Now simulate the camera becoming ready and binding its track late.
	camera := core.NewReceiver(
		&core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly},
		&core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2, PayloadType: 111},
	)
	if err := conn.AddTrack(media, opusCodec, camera); err != nil {
		t.Fatalf("late AddTrack failed: %v", err)
	}

	timeout := time.After(5 * time.Second)
	for seq := uint16(1); ; seq++ {
		camera.WriteRTP(&rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    111,
				SequenceNumber: seq,
				Timestamp:      uint32(seq) * 960,
				SSRC:           0x11223344,
			},
			Payload: []byte{0xFC, 0xFF, 0xFE},
		})
		select {
		case <-gotAudio:
			return
		case <-timeout:
			t.Fatal("timed out waiting for late-bound RTP audio")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestEarlyAnswerMismatchReturnsError(t *testing.T) {
	t.Parallel()

	api, err := NewAPI()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	conn := NewConn(pc)
	conn.Mode = core.ModePassiveConsumer
	defer conn.Close()

	browser, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer browser.Close()

	if _, err := browser.AddTransceiverFromKind(
		webrtc.RTPCodecTypeAudio,
		webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly},
	); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetOffer(createOffer(t, browser)); err != nil {
		t.Fatal(err)
	}

	media := conn.getMedia("0", core.DirectionSendonly)
	opusCodec := getCodec(media, core.CodecOpus)
	pcmuCodec := getCodec(media, core.CodecPCMU)
	if opusCodec == nil || pcmuCodec == nil {
		t.Fatal("expected opus and pcmu in browser offer")
	}

	if _, err := conn.GetAnswerWithHints(map[string]*core.Codec{"0": opusCodec}); err != nil {
		t.Fatal(err)
	}

	// Adding a different codec than hinted must fail so caller invalidates cache.
	camera := core.NewReceiver(
		&core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly},
		&core.Codec{Name: core.CodecPCMU, ClockRate: 8000, PayloadType: 0},
	)
	if err := conn.AddTrack(media, pcmuCodec, camera); err == nil {
		t.Fatal("expected codec mismatch error, got nil")
	}
}
