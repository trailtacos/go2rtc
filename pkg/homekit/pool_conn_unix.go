//go:build unix

package homekit

import (
	"net"
	"syscall"
)

// connAlive performs a non-blocking 1-byte MSG_PEEK on the underlying TCP
// socket to verify an idle pooled HAP connection is still open and quiet.
// EAGAIN/EWOULDBLOCK means the socket is open with no unexpected data;
// EOF (n==0), error, or unexpected unread bytes all mark the socket unusable.
func connAlive(c net.Conn) bool {
	if c == nil {
		return false
	}
	if unwrapper, ok := c.(interface{ NetConn() net.Conn }); ok {
		c = unwrapper.NetConn()
	}
	sc, ok := c.(syscall.Conn)
	if !ok {
		return true
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return false
	}
	alive := false
	readErr := raw.Read(func(fd uintptr) bool {
		var buf [1]byte
		n, _, recvErr := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		if recvErr == syscall.EAGAIN || recvErr == syscall.EWOULDBLOCK {
			alive = true
		} else if n == 0 && recvErr == nil {
			alive = false // peer closed (FIN/EOF)
		} else {
			alive = false // socket error or unsolicited unread data
		}
		return true
	})
	return readErr == nil && alive
}
