package streams

import (
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type Stream struct {
	producers    []*Producer
	consumers    []core.Consumer
	cachedMedias []*core.Media
	mu           sync.Mutex
	pending      atomic.Int32
	stopTimer    *time.Timer
}

func NewStream(source any) *Stream {
	switch source := source.(type) {
	case string:
		return &Stream{
			producers: []*Producer{NewProducer(source)},
		}
	case []string:
		s := new(Stream)
		for _, str := range source {
			s.producers = append(s.producers, NewProducer(str))
		}
		return s
	case []any:
		s := new(Stream)
		for _, src := range source {
			str, ok := src.(string)
			if !ok {
				log.Error().Msgf("[stream] NewStream: Expected string, got %v", src)
				continue
			}
			s.producers = append(s.producers, NewProducer(str))
		}
		return s
	case map[string]any:
		return NewStream(source["url"])
	case nil:
		return new(Stream)
	default:
		panic(core.Caller())
	}
}

// getProducers returns a stable slice without holding the stream lock during
// producer operations, which may themselves acquire locks or perform I/O.
func (s *Stream) getProducers() []*Producer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.producers)
}

func (s *Stream) snapshot() ([]*Producer, []core.Consumer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.producers), slices.Clone(s.consumers)
}

func (s *Stream) Sources() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	sources := make([]string, 0, len(s.producers))
	for _, prod := range s.producers {
		sources = append(sources, prod.source())
	}
	return sources
}

func (s *Stream) SetSource(source string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cachedMedias = nil
	for _, prod := range s.producers {
		prod.SetSource(source)
	}
}

// CachedMedias returns a snapshot of media descriptors observed from previous
// runs of this stream, or nil if no cache exists or any producer is already
// active (in which case synchronous AddConsumer is already instantaneous).
func (s *Stream) CachedMedias() []*core.Media {
	for _, prod := range s.getProducers() {
		if prod.started() {
			return nil
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.cachedMedias) == 0 {
		return nil
	}
	out := make([]*core.Media, len(s.cachedMedias))
	for i, m := range s.cachedMedias {
		out[i] = m.Clone()
	}
	return out
}

// InvalidateCachedMedias clears cached producer media descriptors so the next
// consumer negotiates synchronously against live producers.
func (s *Stream) InvalidateCachedMedias() {
	s.mu.Lock()
	s.cachedMedias = nil
	s.mu.Unlock()
}

func (s *Stream) cacheMedias(medias []*core.Media) {
	if len(medias) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range medias {
		if m == nil || len(m.Codecs) == 0 {
			continue
		}
		var filtered []*core.Codec
		for _, c := range m.Codecs {
			if c == nil || c.Name == core.CodecJPEG || c.Name == core.CodecRAW {
				continue
			}
			filtered = append(filtered, c.Clone())
		}
		if len(filtered) == 0 {
			continue
		}
		var existing *core.Media
		for _, cm := range s.cachedMedias {
			if cm.Kind == m.Kind && cm.Direction == m.Direction {
				existing = cm
				break
			}
		}
		if existing == nil {
			s.cachedMedias = append(s.cachedMedias, &core.Media{
				Kind:      m.Kind,
				Direction: m.Direction,
				Codecs:    filtered,
			})
			continue
		}
		for _, fc := range filtered {
			dup := false
			for _, ec := range existing.Codecs {
				if ec.Name == fc.Name && ec.ClockRate == fc.ClockRate && ec.Channels == fc.Channels {
					dup = true
					break
				}
			}
			if !dup {
				existing.Codecs = append(existing.Codecs, fc)
			}
		}
	}
}

func (s *Stream) RemoveConsumer(cons core.Consumer) {
	s.removeConsumer(cons, stopDelay)
}

// RemoveConsumerForProducer removes an internal producer-input consumer
// (such as FFmpeg's stdin pipe) and stops unused upstream producers immediately.
func (s *Stream) RemoveConsumerForProducer(cons core.Consumer) {
	s.removeConsumer(cons, 0)
}

func (s *Stream) removeConsumer(cons core.Consumer, delay time.Duration) {
	_ = cons.Stop()

	s.mu.Lock()
	for i, consumer := range s.consumers {
		if consumer == cons {
			s.consumers = append(s.consumers[:i], s.consumers[i+1:]...)
			break
		}
	}
	if delay > 0 {
		if s.stopTimer != nil {
			s.stopTimer.Stop()
		}
		s.stopTimer = time.AfterFunc(delay, s.stopProducers)
		s.mu.Unlock()
		s.pruneUnusedTracks()
		return
	}
	s.mu.Unlock()

	s.stopProducers()
}

func (s *Stream) pruneUnusedTracks() {
	for _, producer := range s.getProducers() {
		producer.mu.Lock()
		producer.pruneSenders()
		if conn, ok := producer.conn.(interface{ StopUnusedTracks() }); ok {
			conn.StopUnusedTracks()
		}
		producer.mu.Unlock()
	}
}

func (s *Stream) AddProducer(prod core.Producer) {
	producer := &Producer{conn: prod, state: stateExternal, url: "external"}
	s.mu.Lock()
	s.producers = append(s.producers, producer)
	s.mu.Unlock()
}

func (s *Stream) RemoveProducer(prod core.Producer) {
	s.mu.Lock()
	for i, producer := range s.producers {
		if producer.connection() == prod {
			s.producers = append(s.producers[:i], s.producers[i+1:]...)
			break
		}
	}
	s.mu.Unlock()
}

func (s *Stream) stopProducers() {
	if s.pending.Load() > 0 {
		log.Trace().Msg("[streams] skip stop pending producer")
		return
	}

	// Never hold the stream lock while waiting for a producer lock. A
	// producer may be attaching its own input consumer during Dial.
	for _, producer := range s.getProducers() {
		producer.mu.Lock()
		if s.pending.Load() == 0 {
			producer.stopUnusedLocked()
		}
		producer.mu.Unlock()
	}
}

func (s *Stream) MarshalJSON() ([]byte, error) {
	producers, consumers := s.snapshot()
	var info = struct {
		Producers []*Producer     `json:"producers"`
		Consumers []core.Consumer `json:"consumers"`
	}{
		Producers: producers,
		Consumers: consumers,
	}
	return json.Marshal(info)
}
