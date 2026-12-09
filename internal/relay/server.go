package relay

import (
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"churro/internal/protocol"
)

const (
	DefaultPairTimeout    = 15 * time.Second
	DefaultSessionTTL     = 10 * time.Minute
	DefaultFrameIO time.Duration = 2 * time.Minute // reset per frame so active streams keep moving
)

type waitingSession struct {
	conn      net.Conn
	mu        sync.Mutex
	createdAt time.Time
}

func (w *waitingSession) writeFrame(f protocol.Frame) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return protocol.WriteFrame(w.conn, f)
}

type Server struct {
	mu         sync.Mutex
	waiting    map[string]*waitingSession
	sessionTTL time.Duration
	pairWait   time.Duration
	frameIO    time.Duration
}

type Option func(*Server)

func WithSessionTTL(d time.Duration) Option {
	return func(s *Server) {
		if d > 0 {
			s.sessionTTL = d
		}
	}
}

func WithFrameTimeout(d time.Duration) Option {
	return func(s *Server) {
		if d > 0 {
			s.frameIO = d
		}
	}
}

func NewServer(opts ...Option) *Server {
	s := &Server{
		waiting:    make(map[string]*waitingSession),
		sessionTTL: DefaultSessionTTL,
		pairWait:   DefaultPairTimeout,
		frameIO:    DefaultFrameIO,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer ln.Close()

	go s.reapExpiredSessions()

	log.Printf("churro relay listening on %s (session TTL: %s)", addr, s.sessionTTL)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept error: %v", err)
			continue
		}
		go s.handleConn(conn)
	}
}

func (s *Server) reapExpiredSessions() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		now := time.Now()
		var expired []*waitingSession

		s.mu.Lock()
		for code, sess := range s.waiting {
			if now.Sub(sess.createdAt) > s.sessionTTL {
				delete(s.waiting, code)
				expired = append(expired, sess)
			}
		}
		s.mu.Unlock()

		for _, sess := range expired {
			_ = sess.writeFrame(protocol.Frame{
				Type:    protocol.MsgError,
				Payload: []byte("session expired"),
			})
			_ = sess.conn.Close()
		}
	}
}

func (s *Server) handleConn(conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(s.pairWait))

	first, err := protocol.ReadFrame(conn)
	if err != nil {
		_ = conn.Close()
		return
	}

	code := string(first.Payload)
	if code == "" {
		_ = protocol.WriteFrame(conn, protocol.Frame{
			Type:    protocol.MsgError,
			Payload: []byte("empty session code"),
		})
		_ = conn.Close()
		return
	}

	switch first.Type {
	case protocol.MsgHello:
		s.registerSender(code, conn)
	case protocol.MsgJoin:
		s.pairReceiver(code, conn)
	default:
		_ = protocol.WriteFrame(conn, protocol.Frame{
			Type:    protocol.MsgError,
			Payload: []byte(fmt.Sprintf("unexpected first message: %d", first.Type)),
		})
		_ = conn.Close()
	}
}

func (s *Server) registerSender(code string, sender net.Conn) {
	// Clear short handshake deadline while waiting for receiver, but reapExpiredSessions enforces TTL.
	_ = sender.SetDeadline(time.Time{})

	entry := &waitingSession{
		conn:      sender,
		createdAt: time.Now(),
	}

	s.mu.Lock()
	old, exists := s.waiting[code]
	s.waiting[code] = entry
	s.mu.Unlock()

	if exists && old != nil {
		_ = old.writeFrame(protocol.Frame{
			Type:    protocol.MsgError,
			Payload: []byte("replaced by new sender session"),
		})
		_ = old.conn.Close()
	}
	
	log.Printf("sender waiting on code %q", code)
}

func (s *Server) pairReceiver(code string, receiver net.Conn) {
	s.mu.Lock()
	sender, ok := s.waiting[code]
	if ok {
		delete(s.waiting, code)
	}
	s.mu.Unlock()

	if !ok {
		_ = protocol.WriteFrame(receiver, protocol.Frame{
			Type:    protocol.MsgError,
			Payload: []byte("session code not found or expired"),
		})
		_ = receiver.Close()
		return
	}

	log.Printf("paired sender and receiver on code %q", code)
	s.bridgeConns(sender.conn, receiver)
}

func (s *Server) bridgeConns(a, b net.Conn) {
	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			_ = a.Close()
			_ = b.Close()
		})
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		s.forwardFrames(a, b, closeBoth)
	}()

	go func() {
		defer wg.Done()
		s.forwardFrames(b, a, closeBoth)
	}()

	wg.Wait()
}

func (s *Server) forwardFrames(src, dst net.Conn, onDone func()) {
	defer onDone()
	for {
		_ = src.SetReadDeadline(time.Now().Add(s.frameIO))
		f, err := protocol.ReadFrame(src)
		if err != nil {
			if err != io.EOF {
				log.Printf("read error from %s: %v", src.RemoteAddr(), err)
			}
			return
		}

		_ = dst.SetWriteDeadline(time.Now().Add(s.frameIO))
		if err := protocol.WriteFrame(dst, f); err != nil {
			log.Printf("write error to %s: %v", dst.RemoteAddr(), err)
			return
		}
	}
}