//go:build !unix

package homekit

import "net"

func connAlive(c net.Conn) bool {
	return c != nil
}
