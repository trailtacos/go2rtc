package homekit

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
)

func TestHAPPoolReuseAndExpiry(t *testing.T) {
	t.Cleanup(resetHAPPool)
	resetHAPPool()

	c1, s1 := net.Pipe()
	defer s1.Close()

	h1 := &hap.Client{DeviceAddress: "10.0.100.112:38677", Conn: c1}
	acc1 := &hap.Accessory{AID: 1}
	putPooledHAP("homekit://test-1", h1, acc1)

	got, gotAcc := takePooledHAP("homekit://test-1")
	if got != h1 || gotAcc != acc1 {
		t.Fatalf("takePooledHAP = (%v, %v), want (%v, %v)", got, gotAcc, h1, acc1)
	}
	if got2, _ := takePooledHAP("homekit://test-1"); got2 != nil {
		t.Fatal("expected pool entry to be popped after take")
	}

	// Replacing an existing entry closes the older connection.
	c2, s2 := net.Pipe()
	defer s2.Close()
	h2 := &hap.Client{DeviceAddress: "10.0.100.112:38677", Conn: c2}
	putPooledHAP("homekit://test-1", h1, acc1)
	putPooledHAP("homekit://test-1", h2, acc1)

	buf := make([]byte, 1)
	if _, err := s1.Read(buf); err == nil {
		t.Fatal("expected replaced pooled connection to be closed")
	}

	// Expired entry is closed and discarded on take.
	hapPoolMu.Lock()
	entry := hapPool["homekit://test-1"]
	entry.lastUsed = time.Now().Add(-hapPoolMaxIdle - time.Second)
	hapPool["homekit://test-1"] = entry
	hapPoolMu.Unlock()

	if got3, _ := takePooledHAP("homekit://test-1"); got3 != nil {
		t.Fatal("expected expired pooled client to be discarded")
	}
	if _, err := s2.Read(buf); err == nil {
		t.Fatal("expected expired pooled connection to be closed")
	}
}

func TestDialUsesPooledHAPWithoutNetwork(t *testing.T) {
	t.Cleanup(resetHAPPool)
	resetHAPPool()

	c1, s1 := net.Pipe()
	defer c1.Close()
	defer s1.Close()

	pooled := &hap.Client{DeviceAddress: "10.0.100.112:38677", Conn: c1}
	acc := &hap.Accessory{AID: 1}
	key := "homekit://10.0.100.112:38677?device_id=AA:BB:CC:DD:EE:FF"
	putPooledHAP(key, pooled, acc)

	client, err := Dial(key, nil)
	if err != nil {
		t.Fatalf("Dial with pooled conn: %v", err)
	}
	if !client.reused || client.hap != pooled || client.acc != acc {
		t.Fatalf("expected reused pooled client+acc, got reused=%v hap=%v acc=%v", client.reused, client.hap, client.acc)
	}
}

func TestGetMediasReusedStaleRedials(t *testing.T) {
	t.Cleanup(resetHAPPool)
	resetHAPPool()

	videoB64, err := tlv8.MarshalBase64(camera.SupportedVideoStreamConfiguration{
		Codecs: []camera.VideoCodecConfiguration{
			{
				CodecType:   camera.VideoCodecTypeH264,
				CodecParams: []camera.VideoCodecParameters{{ProfileID: []byte{1}, Level: []byte{2}}},
				VideoAttrs:  []camera.VideoCodecAttributes{{Width: 768, Height: 1024, Framerate: 30}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	audioB64, err := tlv8.MarshalBase64(camera.SupportedAudioStreamConfiguration{
		Codecs: []camera.AudioCodecConfiguration{
			{
				CodecType:   camera.AudioCodecTypeOpus,
				CodecParams: []camera.AudioCodecParameters{{Channels: 1, SampleRate: []byte{1}}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	accJSON := fmt.Sprintf(`{"accessories":[{"aid":1,"services":[{"iid":10,"type":"110","characteristics":[{"iid":11,"type":"114","format":"tlv8","value":%q},{"iid":12,"type":"115","format":"tlv8","value":%q}]}]}]}`, videoB64, audioB64)

	// Stale connection immediately closes when read.
	staleC, staleS := net.Pipe()
	_ = staleS.Close()

	// Fresh connection serves /accessories once.
	freshC, freshS := net.Pipe()
	defer freshC.Close()
	defer freshS.Close()

	go func() {
		r := bufio.NewReader(freshS)
		req, err := http.ReadRequest(r)
		if err != nil {
			return
		}
		_, _ = io.ReadAll(req.Body)
		_, _ = fmt.Fprintf(freshS, "HTTP/1.1 200 OK\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", len(accJSON), accJSON)
	}()

	redials := 0
	client := &Client{
		Connection: core.Connection{Source: "homekit://10.0.100.112:38677"},
		hap:        &hap.Client{DeviceAddress: "10.0.100.112:38677", Conn: staleC},
		reused:     true,
		dialHAP: func(string) (*hap.Client, error) {
			redials++
			return &hap.Client{DeviceAddress: "10.0.100.112:38677", Conn: freshC}, nil
		},
	}

	medias := client.GetMedias()
	if redials != 1 {
		t.Fatalf("redials = %d, want 1", redials)
	}
	if len(medias) < 2 {
		t.Fatalf("expected video+audio medias after stale redial, got %d", len(medias))
	}
	if client.reused {
		t.Fatal("expected reused=false after transparent redial")
	}
}

func TestHAPPoolDiscardsPeerClosedTCPConn(t *testing.T) {
	t.Cleanup(resetHAPPool)
	resetHAPPool()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			accepted <- conn
		}
	}()

	cliConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	srvConn := <-accepted

	h := &hap.Client{DeviceAddress: ln.Addr().String(), Conn: cliConn}
	acc := &hap.Accessory{AID: 1}
	putPooledHAP("homekit://tcp-alive", h, acc)

	// Alive idle TCP connection must be reused.
	got, _ := takePooledHAP("homekit://tcp-alive")
	if got != h {
		t.Fatal("expected alive pooled TCP client to be returned")
	}

	// Put it back, then close the peer side (FIN) while idle.
	putPooledHAP("homekit://tcp-alive", h, acc)
	_ = srvConn.Close()
	time.Sleep(20 * time.Millisecond)

	if got2, _ := takePooledHAP("homekit://tcp-alive"); got2 != nil {
		t.Fatal("expected peer-closed pooled TCP client to be discarded")
	}
}
