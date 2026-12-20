package hap

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
)

// packetConn never combines packets in a Read call.
type packetConn struct {
	net.Conn
	packets []string
	written bytes.Buffer
}

func (c *packetConn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	for len(c.packets) != 0 {
		n := copy(b, c.packets[0])
		c.packets[0] = c.packets[0][n:]
		if c.packets[0] == "" {
			c.packets = c.packets[1:]
		}
		if n != 0 {
			return n, nil
		}
	}
	return 0, io.EOF
}

func (c *packetConn) Write(b []byte) (int, error) {
	return c.written.Write(b)
}

func TestGetAccessoriesChunked(t *testing.T) {
	for _, size := range []int{16, 4096} {
		t.Run(fmt.Sprintf("buffer=%d", size), func(t *testing.T) {
			conn := &packetConn{packets: []string{
				"HTTP/1.1 200 OK\r\nContent-Type: application/hap+json\r\nTransfer-Encoding: chunked\r\n\r\n" +
					"1b\r\n{\"accessories\":[{\"aid\":1}]}\r\n",
				// Last chunk in a separate packet.
				"0\r\n\r\n",
				"HTTP/1.1 200 OK\r\nContent-Type: application/hap+json\r\nContent-Length: 27\r\n\r\n" +
					"{\"accessories\":[{\"aid\":2}]}",
			}}
			c := &Client{Conn: conn, reader: bufio.NewReaderSize(conn, size)}

			// The second request must not consume the last chunk of the first response.
			for _, want := range []uint8{1, 2} {
				got, err := c.GetAccessories()
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != 1 || got[0] == nil || got[0].AID != want {
					t.Fatalf("accessories = %v, want one accessory with aid %d", got, want)
				}
			}
		})
	}
}

func TestPutCharacterWithResponse(t *testing.T) {
	t.Run("inline write-response", func(t *testing.T) {
		body := `{"characteristics":[{"aid":1,"iid":42,"status":0,"value":"resp-b64"}]}`
		conn := &packetConn{packets: []string{
			fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", len(body), body),
		}}
		c := &Client{DeviceAddress: "127.0.0.1:1", Conn: conn, reader: bufio.NewReader(conn)}
		char := &Character{IID: 42, Value: "req-b64", Perms: []string{"pr", "pw", "wr"}}

		got, err := c.PutCharacterWithResponse(char)
		if err != nil {
			t.Fatalf("PutCharacterWithResponse: %v", err)
		}
		if !got {
			t.Fatal("expected got=true from write-response")
		}
		if char.Value != "resp-b64" {
			t.Fatalf("char.Value = %v, want resp-b64", char.Value)
		}
		if !strings.Contains(conn.written.String(), `"r":true`) {
			t.Fatalf("expected request body to include \"r\":true, got: %s", conn.written.String())
		}
	})

	t.Run("204 fallback when no body", func(t *testing.T) {
		conn := &packetConn{packets: []string{
			"HTTP/1.1 204 No Content\r\n\r\n",
		}}
		c := &Client{DeviceAddress: "127.0.0.1:1", Conn: conn, reader: bufio.NewReader(conn)}
		char := &Character{IID: 42, Value: "req-b64", Perms: []string{"pr", "pw", "wr"}}

		got, err := c.PutCharacterWithResponse(char)
		if err != nil {
			t.Fatalf("PutCharacterWithResponse: %v", err)
		}
		if got {
			t.Fatal("expected got=false on 204 No Content")
		}
		if char.Value != "req-b64" {
			t.Fatalf("char.Value = %v, want unchanged req-b64", char.Value)
		}
	})

	t.Run("non-zero status error", func(t *testing.T) {
		body := `{"characteristics":[{"aid":1,"iid":42,"status":-70402}]}`
		conn := &packetConn{packets: []string{
			fmt.Sprintf("HTTP/1.1 207 Multi-Status\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", len(body), body),
		}}
		c := &Client{DeviceAddress: "127.0.0.1:1", Conn: conn, reader: bufio.NewReader(conn)}
		char := &Character{IID: 42, Value: "req-b64", Perms: []string{"pr", "pw", "wr"}}

		got, err := c.PutCharacterWithResponse(char)
		if err == nil || got {
			t.Fatalf("got=(%v, %v), want (false, error)", got, err)
		}
	})

	t.Run("without wr permission skips r flag", func(t *testing.T) {
		conn := &packetConn{packets: []string{
			"HTTP/1.1 204 No Content\r\n\r\n",
		}}
		c := &Client{DeviceAddress: "127.0.0.1:1", Conn: conn, reader: bufio.NewReader(conn)}
		char := &Character{IID: 42, Value: "req-b64", Perms: []string{"pr", "pw"}}

		got, err := c.PutCharacterWithResponse(char)
		if err != nil {
			t.Fatalf("PutCharacterWithResponse: %v", err)
		}
		if got {
			t.Fatal("expected got=false without wr perm")
		}
		if strings.Contains(conn.written.String(), `"r":true`) {
			t.Fatalf("did not expect \"r\":true when wr not in perms: %s", conn.written.String())
		}
	})
}
