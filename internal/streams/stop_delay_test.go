package streams

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type lingerTestProducer struct {
	core.Connection
	done    chan struct{}
	stopped atomic.Int32
}

func (p *lingerTestProducer) Start() error {
	<-p.done
	return nil
}
func (p *lingerTestProducer) Stop() error {
	if p.stopped.Add(1) == 1 {
		close(p.done)
	}
	return p.Connection.Stop()
}

type lingerTestConsumer struct {
	core.Connection
}

func (c *lingerTestConsumer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	sender := core.NewSender(media, codec)
	sender.Bind(track)
	c.Senders = append(c.Senders, sender)
	return nil
}

func TestRemoveConsumerStopDelayKeepsProducerWarm(t *testing.T) {
	prev := stopDelay
	stopDelay = 80 * time.Millisecond
	t.Cleanup(func() { stopDelay = prev })

	vCodec := &core.Codec{Name: core.CodecH264, ClockRate: 90000}
	prodConn := &lingerTestProducer{
		done: make(chan struct{}),
		Connection: core.Connection{
			Medias: []*core.Media{{
				Kind:      core.KindVideo,
				Direction: core.DirectionRecvonly,
				Codecs:    []*core.Codec{vCodec},
			}},
		},
	}

	s := &Stream{
		producers: []*Producer{{
			url:   "test://linger",
			conn:  prodConn,
			state: stateMedias,
		}},
	}

	newCons := func() *lingerTestConsumer {
		return &lingerTestConsumer{
			Connection: core.Connection{
				Medias: []*core.Media{{
					Kind:      core.KindVideo,
					Direction: core.DirectionSendonly,
					Codecs:    []*core.Codec{vCodec},
				}},
			},
		}
	}

	c1 := newCons()
	if err := s.AddConsumer(c1); err != nil {
		t.Fatal(err)
	}

	// Disconnect c1, reconnect c2 well within stopDelay: producer must stay alive.
	s.RemoveConsumer(c1)
	time.Sleep(20 * time.Millisecond)
	if prodConn.stopped.Load() != 0 {
		t.Fatalf("producer stopped before stopDelay elapsed")
	}

	c2 := newCons()
	if err := s.AddConsumer(c2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if prodConn.stopped.Load() != 0 {
		t.Fatalf("producer stopped even though c2 reconnected")
	}

	// Disconnect c2 and wait past stopDelay: producer must stop cleanly.
	s.RemoveConsumer(c2)
	time.Sleep(130 * time.Millisecond)
	if prodConn.stopped.Load() != 1 {
		t.Fatalf("producer stops = %d, want 1 after stopDelay", prodConn.stopped.Load())
	}
}
