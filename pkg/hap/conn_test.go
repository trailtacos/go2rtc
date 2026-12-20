package hap

import (
	"bufio"
	"bytes"
	"net"
	"testing"
)

func TestConnWriteCoalescesMultiFrameAndRoundTrips(t *testing.T) {
	cRaw, sRaw := net.Pipe()
	defer cRaw.Close()
	defer sRaw.Close()

	counted := &writeCountConn{Conn: cRaw}
	sharedKey := bytes.Repeat([]byte{0x42}, 32)

	cli, err := NewConn(counted, bufio.NewReadWriter(bufio.NewReader(counted), bufio.NewWriterSize(counted, 16*1024)), sharedKey, true)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewConn(sRaw, bufio.NewReadWriter(bufio.NewReader(sRaw), bufio.NewWriterSize(sRaw, 16*1024)), sharedKey, false)
	if err != nil {
		t.Fatal(err)
	}

	// 5 KB exceeds both 1024B HAP chunk size and the legacy 4096B bufio.Writer,
	// yet fits in 16 KB so it must flush in a single underlying net.Conn.Write.
	want := bytes.Repeat([]byte("hello-homekit-frame-"), 256) // 5120 bytes
	gotCh := make(chan []byte, 1)
	errCh := make(chan error, 1)
	go func() {
		out := make([]byte, 0, len(want))
		buf := make([]byte, packetSizeMax)
		for len(out) < len(want) {
			n, err := srv.Read(buf)
			if err != nil {
				errCh <- err
				return
			}
			out = append(out, buf[:n]...)
		}
		gotCh <- out
	}()

	if n, err := cli.Write(want); err != nil || n != len(want) {
		t.Fatalf("cli.Write = (%d, %v), want (%d, nil)", n, err, len(want))
	}

	select {
	case err := <-errCh:
		t.Fatalf("srv.Read failed: %v", err)
	case got := <-gotCh:
		if !bytes.Equal(got, want) {
			t.Fatalf("roundtrip mismatch: got %d bytes, want %d bytes", len(got), len(want))
		}
	}

	if gotWrites := counted.writes.Load(); gotWrites != 1 {
		t.Fatalf("underlying Conn.Write calls = %d, want 1", gotWrites)
	}
}
