package homekit

import (
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
)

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
