package transport

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"churro/internal/protocol"
)

type PeerConn struct {
	Conn net.Conn
	wmu  sync.Mutex
}

func DialRelay(ctx context.Context, relayAddr string, timeout time.Duration) (*PeerConn, error) {
	var d net.Dialer
	if timeout > 0 {
		d.Timeout = timeout
	}
	conn, err := d.DialContext(ctx, "tcp", relayAddr)
	if err != nil {
		return nil, err
	}
	return &PeerConn{Conn: conn}, nil
}

func (p *PeerConn) WriteFrame(f protocol.Frame) error {
	p.wmu.Lock()
	defer p.wmu.Unlock()
	return protocol.WriteFrame(p.Conn, f)
}

func (p *PeerConn) ReadFrame() (protocol.Frame, error) {
	return protocol.ReadFrame(p.Conn)
}

func (p *PeerConn) Close() error {
	return p.Conn.Close()
}

// MeasureRTT sends a ping and waits for a pong, ignoring any stray frames while probing.
// Call this once the receiver has joined and the relay has bridged the two peers.
func (p *PeerConn) MeasureRTT(maxRTT time.Duration, probeTimeout time.Duration) (time.Duration, error) {
	if probeTimeout > 0 {
		_ = p.Conn.SetDeadline(time.Now().Add(probeTimeout))
		defer p.Conn.SetDeadline(time.Time{})
	}

	start := time.Now()
	if err := p.WriteFrame(protocol.Frame{
		Type:    protocol.MsgPing,
		Payload: []byte("rtt"),
	}); err != nil {
		return 0, fmt.Errorf("send ping: %w", err)
	}

	for {
		f, err := p.ReadFrame()
		if err != nil {
			return 0, fmt.Errorf("read pong: %w", err)
		}
		switch f.Type {
		case protocol.MsgPong:
			rtt := time.Since(start)
			if maxRTT > 0 && rtt > maxRTT {
				return rtt, fmt.Errorf("rtt %s exceeds max-rtt %s", rtt.Round(time.Millisecond), maxRTT.Round(time.Millisecond))
			}
			return rtt, nil
		case protocol.MsgPing:
			_ = p.WriteFrame(protocol.Frame{
				Type:    protocol.MsgPong,
				Payload: f.Payload,
			})
		}
	}
}

// StartKeepalive sends periodic MsgPing frames until ctx is cancelled or a write fails.
func (p *PeerConn) StartKeepalive(ctx context.Context, interval time.Duration, onErr func(error)) {
	if interval <= 0 {
		interval = 20 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.WriteFrame(protocol.Frame{
				Type:    protocol.MsgPing,
				Payload: []byte("keepalive"),
			}); err != nil {
				if onErr != nil {
					onErr(err)
				}
				return
			}
		}
	}
}