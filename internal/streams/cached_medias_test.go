package streams

import (
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

func TestStreamCachedMediasLifecycle(t *testing.T) {
	s := NewStream("stub://cam")

	if got := s.CachedMedias(); got != nil {
		t.Fatalf("expected nil before first run, got %v", got)
	}

	s.cacheMedias([]*core.Media{
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}},
		},
		{
			Kind:      core.KindAudio,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}},
		},
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{{Name: core.CodecJPEG, ClockRate: 90000}},
		},
	})

	// Idle stream returns cached medias (excluding JPEG).
	got := s.CachedMedias()
	if len(got) != 2 {
		t.Fatalf("len(CachedMedias) = %d, want 2", len(got))
	}
	if got[0].Codecs[0].Name != core.CodecH264 || got[1].Codecs[0].Name != core.CodecOpus {
		t.Fatalf("unexpected cached codecs: %+v %+v", got[0].Codecs, got[1].Codecs)
	}

	// Merging backchannel preserves existing medias and adds sendonly audio.
	s.cacheMedias([]*core.Media{
		{
			Kind:      core.KindAudio,
			Direction: core.DirectionSendonly,
			Codecs:    []*core.Codec{{Name: core.CodecOpus}},
		},
	})
	if got := s.CachedMedias(); len(got) != 3 {
		t.Fatalf("len(CachedMedias) after merge = %d, want 3", len(got))
	}

	// Active/started producer suppresses early-answer cache (sync path is already instant).
	s.producers[0].mu.Lock()
	s.producers[0].state = stateStart
	s.producers[0].mu.Unlock()
	if got := s.CachedMedias(); got != nil {
		t.Fatalf("expected nil while producer started, got %v", got)
	}

	s.producers[0].mu.Lock()
	s.producers[0].state = stateNone
	s.producers[0].mu.Unlock()
	if got := s.CachedMedias(); len(got) != 3 {
		t.Fatalf("expected cached medias back when idle, got %d", len(got))
	}

	// Invalidate clears cache.
	s.InvalidateCachedMedias()
	if got := s.CachedMedias(); got != nil {
		t.Fatalf("expected nil after invalidate, got %v", got)
	}

	// SetSource also clears cache.
	s.cacheMedias([]*core.Media{
		{Kind: core.KindVideo, Direction: core.DirectionRecvonly, Codecs: []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}}},
	})
	s.SetSource("stub://cam2")
	if got := s.CachedMedias(); got != nil {
		t.Fatalf("expected nil after SetSource, got %v", got)
	}
}

type stubInfoConsumer struct {
	core.Connection
}

func (c *stubInfoConsumer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	sender := core.NewSender(media, codec)
	sender.Bind(track)
	c.Senders = append(c.Senders, sender)
	return nil
}

type stubCacheProducer struct {
	core.Connection
	stopCh chan struct{}
}

func (p *stubCacheProducer) Start() error {
	<-p.stopCh
	return nil
}

func (p *stubCacheProducer) Stop() error {
	select {
	case <-p.stopCh:
	default:
		close(p.stopCh)
	}
	return p.Connection.Stop()
}

func TestAddConsumerPopulatesCachedMedias(t *testing.T) {
	HandleFunc("stubcache", func(url string) (core.Producer, error) {
		return &stubCacheProducer{
			Connection: core.Connection{
				Medias: []*core.Media{{
					Kind:      core.KindVideo,
					Direction: core.DirectionRecvonly,
					Codecs:    []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}},
				}},
			},
			stopCh: make(chan struct{}),
		}, nil
	})

	s := NewStream("stubcache://test")
	cons := &stubInfoConsumer{
		Connection: core.Connection{
			Medias: []*core.Media{{
				Kind:      core.KindVideo,
				Direction: core.DirectionSendonly,
				Codecs:    []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}},
			}},
		},
	}

	if err := s.AddConsumer(cons); err != nil {
		t.Fatalf("AddConsumer failed: %v", err)
	}
	// While running, CachedMedias returns nil.
	if got := s.CachedMedias(); got != nil {
		t.Fatalf("expected nil while running, got %v", got)
	}

	// Remove consumer immediately (delay=0) to stop producer and return to idle.
	s.removeConsumer(cons, 0)

	got := s.CachedMedias()
	if len(got) != 1 || got[0].Codecs[0].Name != core.CodecH264 {
		t.Fatalf("expected cached H264 after AddConsumer + idle, got %+v", got)
	}
}
