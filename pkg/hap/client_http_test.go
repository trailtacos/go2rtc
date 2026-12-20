package hap

import (
	"bytes"
	"net"
	"net/http"
	"strings"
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
