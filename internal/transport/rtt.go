package transport

import (
	"fmt"
	"net"
	"time"

	"churro/internal/protocol"
)

func MeasureAndCheckRTT(conn net.Conn, maxRTT time.Duration, timeout time.Duration) (time.Duration, error) {
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return 0, err
	}
	defer conn.SetDeadline(time.Time{}) // clear deadline once probe finishes

	start := time.Now()
	if err := protocol.WriteFrame(conn, protocol.Frame{
		Type:    protocol.MsgPing,
		Payload: []byte("rtt"),
	}); err != nil {
		return 0, fmt.Errorf("send ping: %w", err)
	}

	for {
		f, err := protocol.ReadFrame(conn)
		if err != nil {
			return 0, fmt.Errorf("read pong: %w", err)
		}
		if f.Type == protocol.MsgPong {
			rtt := time.Since(start)
			if maxRTT > 0 && rtt > maxRTT {
				return rtt, fmt.Errorf("rtt %s exceeds max-rtt %s", rtt.Round(time.Millisecond), maxRTT.Round(time.Millisecond))
			}
			return rtt, nil
		}
	}
}