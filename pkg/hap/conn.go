package hap

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap/chacha20poly1305"
	"github.com/AlexxIT/go2rtc/pkg/hap/hkdf"
)

type Conn struct {
	conn net.Conn
	rw   *bufio.ReadWriter
	wmu  sync.Mutex

	encryptKey []byte
	decryptKey []byte
	encryptCnt uint64
	decryptCnt uint64

	//ClientID  string
	SharedKey []byte

	// Reusable scratch buffers to avoid per-frame heap allocations.
	// Read fields are owned by the single reader; write fields are guarded by wmu.
	readVerify [VerifySize]byte
	readNonce  [NonceSize]byte
	readCipher [packetSizeMax + Overhead]byte
	writeFrame [VerifySize + packetSizeMax + Overhead]byte
	writeNonce [NonceSize]byte

	recv int
	send int
}

func (c *Conn) MarshalJSON() ([]byte, error) {
	conn := core.Connection{
		ID:         core.ID(c),
		FormatName: "homekit",
		Protocol:   "hap",
		RemoteAddr: c.conn.RemoteAddr().String(),
		Recv:       c.recv,
		Send:       c.send,
	}
	return json.Marshal(conn)
}

func NewConn(conn net.Conn, rw *bufio.ReadWriter, sharedKey []byte, isClient bool) (*Conn, error) {
	key1, err := hkdf.Sha512(sharedKey, "Control-Salt", "Control-Read-Encryption-Key")
	if err != nil {
		return nil, err
	}

	key2, err := hkdf.Sha512(sharedKey, "Control-Salt", "Control-Write-Encryption-Key")
	if err != nil {
		return nil, err
	}

	c := &Conn{
		conn: conn,
		rw:   rw,

		SharedKey: sharedKey,
	}

	if isClient {
		c.encryptKey, c.decryptKey = key2, key1
	} else {
		c.encryptKey, c.decryptKey = key1, key2
	}

	return c, nil
}

const (
	// packetSizeMax is the max length of encrypted packets
	packetSizeMax = 0x400

	VerifySize = 2
	NonceSize  = 8
	Overhead   = 16 // chacha20poly1305.Overhead
)

func (c *Conn) Read(b []byte) (n int, err error) {
	if cap(b) < packetSizeMax {
		return 0, errors.New("hap: read buffer is too small")
	}

	if _, err = io.ReadFull(c.rw, c.readVerify[:]); err != nil {
		return
	}

	n = int(binary.LittleEndian.Uint16(c.readVerify[:]))
	if n > packetSizeMax {
		return 0, errors.New("hap: invalid packet size")
	}

	ciphertext := c.readCipher[:n+Overhead]
	if _, err = io.ReadFull(c.rw, ciphertext); err != nil {
		return
	}

	setTCPQuickAck(c.conn)

	binary.LittleEndian.PutUint64(c.readNonce[:], c.decryptCnt)
	c.decryptCnt++

	_, err = chacha20poly1305.DecryptAndVerify(c.decryptKey, b[:0], c.readNonce[:], ciphertext, c.readVerify[:])

	c.recv += n
	return
}

func (c *Conn) Write(b []byte) (n int, err error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()

	verify := c.writeFrame[:VerifySize]

	for len(b) > 0 {
		size := len(b)
		if size > packetSizeMax {
			size = packetSizeMax
		}

		binary.LittleEndian.PutUint16(verify, uint16(size))

		binary.LittleEndian.PutUint64(c.writeNonce[:], c.encryptCnt)
		c.encryptCnt++

		_, err = chacha20poly1305.EncryptAndSeal(c.encryptKey, c.writeFrame[VerifySize:VerifySize], c.writeNonce[:], b[:size], verify)
		if err != nil {
			return
		}

		if _, err = c.rw.Write(c.writeFrame[:VerifySize+size+Overhead]); err != nil {
			return
		}

		b = b[size:]
		n += size
	}

	err = c.rw.Flush()

	c.send += n
	return
}

func (c *Conn) Close() error {
	return c.conn.Close()
}

// NetConn returns the underlying network connection wrapped by this encrypted HAP Conn.
func (c *Conn) NetConn() net.Conn {
	return c.conn
}

func (c *Conn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *Conn) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}
