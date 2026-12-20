package streams

import (
	"encoding/json"
	"net/url"
	"sync"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// These tests mutate package state and must not run in parallel.
func resetTestStreams(t *testing.T) {
	t.Helper()
	oldStreams, oldHandlers, oldRedirects := streams, handlers, redirects
	t.Cleanup(func() {
		streams, handlers, redirects = oldStreams, oldHandlers, oldRedirects
	})
	streams = map[string]*Stream{}
	handlers = map[string]Handler{}
	redirects = map[string]Redirect{}
}

func TestProducerMetadataDuringDial(t *testing.T) {
	resetTestStreams(t)
	p := NewProducer("race:camera")
	HandleFunc("race", func(string) (core.Producer, error) {
		// Dial holds p.mu while calling the handler. Metadata must remain
		// readable here (for example during an FFmpeg loopback request).
		if got := p.source(); got != "race:camera" {
			t.Fatalf("source = %q", got)
		}
		if _, err := json.Marshal(p); err != nil {
			t.Fatal(err)
		}
		return &testProducer{}, nil
	})
	if err := p.Dial(); err != nil {
		t.Fatal(err)
	}
	p.stopUnused()
}

func TestStreamConcurrentSerialization(t *testing.T) {
	resetTestStreams(t)
	HandleFunc("race", func(string) (core.Producer, error) { return &testProducer{}, nil })
	s, err := New("camera", "race:camera")
	if err != nil {
		t.Fatal(err)
	}
	p := s.producers[0]
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			if _, err := Patch("camera", "race:other"); err != nil {
				t.Error(err)
				return
			}
			if err := p.Dial(); err != nil {
				t.Error(err)
				return
			}
			p.stopUnused()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			prod, cons := &testProducer{}, &testConsumer{}
			s.AddProducer(prod)
			s.AddInternalConsumer(cons)
			s.RemoveInternalConsumer(cons)
			s.RemoveProducer(prod)
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			if _, err := json.Marshal(s); err != nil {
				t.Error(err)
				return
			}
			_ = AppendDOT(nil, s)
			_ = GetAllSources()
		}
	}()
	close(start)
	wg.Wait()
}

func TestStreamAlias(t *testing.T) {
	resetTestStreams(t)
	HandleFunc("rtsp", func(url string) (core.Producer, error) { return nil, nil }) // bypass HasProducer

	// create stream with some source
	stream1, err := New("from_yaml", "rtsp://example.com/does_not_matter")
	if err != nil {
		t.Fatal(err)
	}
	if len(streams) != 1 {
		t.Fatalf("len(streams) = %d, want 1", len(streams))
	}

	// ask another unnamed stream that links go2rtc
	query, err := url.ParseQuery("src=rtsp://localhost:8554/from_yaml?video")
	if err != nil {
		t.Fatal(err)
	}
	stream2, err := GetOrPatch(query)
	if err != nil {
		t.Fatal(err)
	}

	// check stream is same
	if stream1 != stream2 {
		t.Fatalf("different streams: %p and %p", stream1, stream2)
	}
	if Get(query.Get("src")) != stream1 {
		t.Fatal("alias does not resolve to the original stream")
	}
	if len(streams) != 2 {
		t.Fatalf("len(streams) = %d, want 2", len(streams))
	}
}

func TestStreamTemplate(t *testing.T) {
	resetTestStreams(t)
	HandleFunc("rtsp", func(url string) (core.Producer, error) { return nil, nil })   // bypass HasProducer
	HandleFunc("ffmpeg", func(url string) (core.Producer, error) { return nil, nil }) // bypass HasProducer

	// config from yaml
	stream1, err := New("camera.from_hass", "ffmpeg:{input}#video=copy")
	if err != nil {
		t.Fatal(err)
	}
	// request from hass
	stream2, err := Patch("camera.from_hass", "rtsp://example.com")
	if err != nil {
		t.Fatal(err)
	}

	if stream1 != stream2 {
		t.Fatalf("different streams: %p and %p", stream1, stream2)
	}
	if got := stream1.producers[0].url; got != "ffmpeg:rtsp://example.com#video=copy" {
		t.Fatalf("source = %q, want ffmpeg:rtsp://example.com#video=copy", got)
	}
}

type cleanupTestProducer struct {
	core.Connection
	onStop func()
}

func (p *cleanupTestProducer) Start() error { return nil }

func (p *cleanupTestProducer) Stop() error {
	p.onStop()
	return p.Connection.Stop()
}

func TestStopProducersDoesNotHoldStreamLock(t *testing.T) {
	s := NewStream(nil)
	conn := &cleanupTestProducer{onStop: func() {
		// Stop may call back into the same stream to detach an input.
		if !s.mu.TryLock() {
			t.Error("stream lock held during producer stop")
			return
		}
		s.mu.Unlock()
	}}
	p := &Producer{conn: conn, state: stateTracks}
	s.producers = []*Producer{p}

	s.stopProducers()

	if p.state != stateNone {
		t.Fatal("producer was not stopped")
	}
}

func TestStopProducersRechecksPending(t *testing.T) {
	s := NewStream(nil)
	first := &Producer{
		conn: &cleanupTestProducer{onStop: func() {
			// A consumer starts matching before cleanup reaches the next producer.
			s.pending.Add(1)
		}},
		state: stateTracks,
	}
	second := &Producer{conn: &testProducer{}, state: stateTracks}
	s.producers = []*Producer{first, second}

	s.stopProducers()
	if first.state != stateNone || second.state != stateTracks {
		t.Fatal("cleanup stopped a producer during consumer negotiation")
	}

	// The next cleanup can stop the unused producer once matching finishes.
	s.pending.Add(-1)
	s.stopProducers()
	if second.state != stateNone {
		t.Fatal("unused producer was not stopped after negotiation")
	}
}

func TestNewPreservesIdenticalStream(t *testing.T) {
	resetTestStreams(t)
	HandleFunc("test", func(string) (core.Producer, error) { return &testProducer{}, nil })

	s1, err := New("cam", "test:a", "test:b")
	if err != nil {
		t.Fatal(err)
	}

	// Re-registering the same name with identical sources must keep the same
	// Stream instance so active consumers/producers are not orphaned.
	s2, err := New("cam", "test:a", "test:b")
	if err != nil {
		t.Fatal(err)
	}
	if s2 != s1 {
		t.Fatal("expected New with identical sources to preserve existing Stream")
	}

	// Changing sources must replace the stream with the new configuration.
	s3, err := New("cam", "test:a", "test:c")
	if err != nil {
		t.Fatal(err)
	}
	if s3 == s1 {
		t.Fatal("expected New with different sources to replace Stream")
	}
}

func TestNewLoopbackFFmpegAlias(t *testing.T) {
	resetTestStreams(t)
	HandleFunc("rtsp", func(string) (core.Producer, error) { return &testProducer{}, nil })
	HandleFunc("ffmpeg", func(string) (core.Producer, error) { return &testProducer{}, nil })
	RedirectFunc("rtsp", func(source string) (string, error) {
		return "rtsp://127.0.0.1:8554/" + source[5:], nil
	})

	target, err := New("porch_doorbell", "rtsp://10.0.0.10/cam")
	if err != nil {
		t.Fatal(err)
	}

	// HA Generic Camera registers ffmpeg:rtsp://127.0.0.1:8554/<stream> + self-transcode fallback.
	alias, err := New(
		"generic_doorbell",
		"ffmpeg:rtsp://127.0.0.1:8554/porch_doorbell",
		"ffmpeg:generic_doorbell#audio=opus#query=log_level=debug",
	)
	if err != nil {
		t.Fatal(err)
	}
	if alias != target {
		t.Fatalf("expected loopback ffmpeg wrapper to alias target stream (%p != %p)", alias, target)
	}

	// Transcoding options on the loopback URL must NOT alias.
	transcoded, err := New("transcoded_doorbell", "ffmpeg:rtsp://127.0.0.1:8554/porch_doorbell#video=h264")
	if err != nil {
		t.Fatal(err)
	}
	if transcoded == target {
		t.Fatal("expected loopback ffmpeg with transcode options to create its own stream")
	}

	// A different port on localhost (e.g. another RTSP server) must NOT alias.
	otherPort, err := New("other_port", "ffmpeg:rtsp://127.0.0.1:554/porch_doorbell")
	if err != nil {
		t.Fatal(err)
	}
	if otherPort == target {
		t.Fatal("expected loopback RTSP on non-go2rtc port not to alias")
	}

	// Streams loaded directly from YAML before rtsp.Init() must also alias once
	// the RTSP redirect is registered.
	resetTestStreams(t)
	yamlTarget := NewStream("rtsp://10.0.0.10/cam")
	streams["porch_doorbell"] = yamlTarget
	streams["generic_from_yaml"] = NewStream([]string{
		"ffmpeg:rtsp://127.0.0.1:8554/porch_doorbell",
		"ffmpeg:generic_from_yaml#audio=opus#query=log_level=debug",
	})
	RedirectFunc("rtsp", func(source string) (string, error) {
		return "rtsp://127.0.0.1:8554/" + source[5:], nil
	})
	if got := Get("generic_from_yaml"); got != yamlTarget {
		t.Fatalf("expected YAML loopback stream to alias target (%p != %p)", got, yamlTarget)
	}
}
