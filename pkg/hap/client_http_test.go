package hap

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type writeCountConn struct {
	net.Conn
	writes atomic.Int32
}

func (c *writeCountConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

func TestClientDoCoalescesRequestIntoSingleWrite(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	defer s.Close()

	counted := &writeCountConn{Conn: c}
	client := &Client{
		DeviceAddress: "10.0.100.112:38677",
		Conn:          counted,
	}

	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 4096)
		n, err := s.Read(buf)
		if err != nil {
			done <- err
			return
		}
		if !strings.Contains(string(buf[:n]), `"iid":12`) {
			done <- http.ErrBodyReadAfterClose
			return
		}
		_, err = s.Write([]byte("HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"))
		done <- err
	}()

	req, err := http.NewRequest("PUT", "http://10.0.100.112:38677/characteristics", bytes.NewBufferString(`{"characteristics":[{"aid":1,"iid":12,"value":"abc"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", MimeJSON)

	res, err := client.Do(req)
	if err != nil {
		t.Fatalf("Client.Do: %v", err)
	}
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", res.StatusCode)
	}
	if err := <-done; err != nil {
		t.Fatalf("server error: %v", err)
	}
	if got := counted.writes.Load(); got != 1 {
		t.Fatalf("Conn.Write calls = %d, want 1", got)
	}
}

func TestClientDoSerializesConcurrentRequests(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	defer s.Close()

	client := &Client{
		DeviceAddress: "10.0.100.112:38677",
		Conn:          c,
	}

	go func() {
		r := bufio.NewReader(s)
		for range 2 {
			req, err := http.ReadRequest(r)
			if err != nil {
				return
			}
			body := req.URL.Path
			_, _ = s.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: " + string(rune('0'+len(body))) + "\r\n\r\n" + body))
		}
	}()

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, path := range []string{"/a", "/b"} {
		wg.Add(1)
		go func(p string) {
			defer wg.Done()
			res, err := client.Get(p)
			if err != nil {
				errs <- err
				return
			}
			var got bytes.Buffer
			_, _ = got.ReadFrom(res.Body)
			if got.String() != p {
				errs <- http.ErrBodyNotAllowed
			}
		}(path)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Client.Do error: %v", err)
	}
}

func TestWriteEventCoalescesSingleWrite(t *testing.T) {
	var writes int
	var got bytes.Buffer
	w := writerFunc(func(p []byte) (int, error) {
		writes++
		return got.Write(p)
	})

	body := `{"characteristics":[{"aid":1,"iid":10,"value":true}]}`
	res := &http.Response{
		StatusCode:    http.StatusOK,
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": []string{MimeJSON}},
		ContentLength: int64(len(body)),
		Body:          io.NopCloser(strings.NewReader(body)),
	}
	if err := WriteEvent(w, res); err != nil {
		t.Fatalf("WriteEvent: %v", err)
	}
	if writes != 1 {
		t.Fatalf("WriteEvent writes = %d, want 1", writes)
	}
	out := got.String()
	if !strings.HasPrefix(out, "EVENT/1.0 200 OK\r\n") || !strings.HasSuffix(out, body) {
		t.Fatalf("unexpected event wire format: %q", out)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
