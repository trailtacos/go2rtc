package homekit

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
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
