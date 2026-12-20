//go:build linux

package hap

import (
	"net"
	"syscall"
)

// setTCPQuickAck disables Linux's 40ms delayed ACK timer for the next ACK
// cycle on a HAP TCP socket (Linux resets TCP_QUICKACK on subsequent reads).
func setTCPQuickAck(c net.Conn) {
	if c == nil {
		return
	}
	if unwrapper, ok := c.(interface{ NetConn() net.Conn }); ok {
		c = unwrapper.NetConn()
	}
	sc, ok := c.(syscall.Conn)
	if !ok {
		return
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_QUICKACK, 1)
	})
}
