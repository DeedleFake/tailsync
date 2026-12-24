package peer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"

	"deedles.dev/tailsync/internal/proto"
)

// StreamHandler is invoked for each inbound application stream after the first
// message has been decoded. Ping is handled internally and never reaches the
// handler.
//
// The peer accept path always closes stream when the handler returns. Handlers
// may Close earlier; Close is idempotent. Do not use stream after the handler
// returns.
type StreamHandler func(ctx context.Context, s *Session, first proto.Message, stream net.Conn)

// Session is one persistent QUIC connection to a peer after a successful Hello.
type Session struct {
	nodeID  string
	localID string
	addr    string // dial-back host:port
	dialer  bool
	qconn   *quic.Conn
	log     *slog.Logger

	// healthy is true while heartbeats succeed; false after failure (until Close).
	healthy atomic.Bool
	closed  atomic.Bool

	// mu serializes Close's closed flag with stream registration so
	// streamWG.Add never races after Wait.
	mu          sync.Mutex
	onClose     func(*Session)
	serveCtx    context.Context
	serveCancel context.CancelFunc

	// streamWG tracks in-flight inbound stream handlers; Close waits so
	// Manager.Close does not return while handlers still run.
	streamWG  sync.WaitGroup
	closeOnce sync.Once
}

// SessionForTest builds a healthy session with no QUIC connection for unit tests
// that exercise Healthy/Closed/Invalidate without a live transport.
func SessionForTest(nodeID, localID string) *Session {
	return newSession(nodeID, localID, "", true, nil, slog.Default(), nil)
}

// newSession builds a session with a serve context ready so Close is always
// safe before startServe (Install/activate races).
func newSession(nodeID, localID, addr string, dialer bool, qconn *quic.Conn, log *slog.Logger, onClose func(*Session)) *Session {
	s := &Session{
		nodeID:  nodeID,
		localID: localID,
		addr:    addr,
		dialer:  dialer,
		qconn:   qconn,
		log:     log,
		onClose: onClose,
	}
	s.serveCtx, s.serveCancel = context.WithCancel(context.Background())
	s.healthy.Store(true)
	return s
}

func (s *Session) NodeID() string { return s.nodeID }
func (s *Session) Addr() string   { return s.addr }
func (s *Session) Healthy() bool  { return s.healthy.Load() && !s.closed.Load() }
func (s *Session) Closed() bool   { return s.closed.Load() }

func (s *Session) setOnClose(f func(*Session)) {
	s.mu.Lock()
	s.onClose = f
	s.mu.Unlock()
}

// OpenStream opens a bidirectional application stream for one op.
// Context cancel/deadline on the open call does not tear down the session
// (short notify timeouts must not kill healthy peers). Connection-level
// failures Invalidate so discovery can replace the session.
func (s *Session) OpenStream(ctx context.Context) (net.Conn, error) {
	if s.Closed() {
		return nil, net.ErrClosed
	}
	str, err := s.qconn.OpenStreamSync(ctx)
	if err != nil {
		if !IsSoftStreamErr(err) {
			s.Invalidate()
		}
		return nil, fmt.Errorf("open stream: %w", err)
	}
	return &streamConn{str: str, qconn: s.qconn}, nil
}

// IsSoftStreamErr reports caller-side cancel/timeout that should not tear down
// the peer connection (heartbeat handles soft unreachability).
func IsSoftStreamErr(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded)
}

func (s *Session) markUnhealthy() { s.healthy.Store(false) }

// Invalidate marks the session unhealthy and closes it so discovery can
// replace it. Idempotent. Do not use it for soft cancel/timeout (see
// IsSoftStreamErr); use it for mid-stream framing/connection failures.
func (s *Session) Invalidate() {
	s.markUnhealthy()
	s.Close()
}

// Close tears down the QUIC connection (not the shared PacketConn) and waits
// for in-flight stream handlers. Idempotent.
func (s *Session) Close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed.Store(true)
		s.healthy.Store(false)
		onClose := s.onClose
		s.onClose = nil
		s.mu.Unlock()

		s.serveCancel()
		if s.qconn != nil {
			_ = s.qconn.CloseWithError(0, "")
		}
		s.streamWG.Wait()
		if onClose != nil {
			onClose(s)
		}
	})
}

// spawnStreamHandler starts an inbound stream handler, or drops the stream if
// Close has already begun.
func (s *Session) spawnStreamHandler(conn net.Conn, onStream StreamHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		_ = conn.Close()
		return
	}
	s.streamWG.Go(func() { s.handleInboundStream(conn, onStream) })
}

// startServe accepts inbound streams until ctx is done or the connection dies.
func (s *Session) startServe(ctx context.Context, onStream StreamHandler) {
	if s.Closed() {
		return
	}
	stop := context.AfterFunc(ctx, s.serveCancel)
	go func() {
		defer stop()
		defer s.Close()
		for {
			str, err := s.qconn.AcceptStream(s.serveCtx)
			if err != nil {
				if s.serveCtx.Err() == nil && !s.Closed() {
					s.log.Debug("session accept stream ended", "peer", s.nodeID, "err", err)
				}
				return
			}
			s.spawnStreamHandler(&streamConn{str: str, qconn: s.qconn}, onStream)
		}
	}()
}

func (s *Session) handleInboundStream(conn net.Conn, onStream StreamHandler) {
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(5 * time.Minute))
	msg, err := proto.Decode(conn)
	if err != nil {
		if err != io.EOF {
			s.log.Debug("inbound stream decode", "peer", s.nodeID, "err", err)
		}
		return
	}
	if msg.Header.Type == proto.TypePing {
		_ = proto.Encode(conn, proto.NewPong())
		return
	}
	if onStream != nil {
		onStream(s.serveCtx, s, msg, conn)
	}
}

// startHeartbeat sends periodic Ping streams; failures Invalidate.
func (s *Session) startHeartbeat(ctx context.Context, interval, timeout time.Duration) {
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.serveCtx.Done():
				return
			case <-t.C:
				if s.Closed() {
					return
				}
				if err := s.ping(ctx, timeout); err != nil {
					s.log.Debug("heartbeat failed", "peer", s.nodeID, "err", err)
					s.Invalidate()
					return
				}
			}
		}
	}()
}

// ping exchanges Ping/Pong on a new stream. Unlike OpenStream, any failure
// (including timeout) is a hard health failure.
func (s *Session) ping(ctx context.Context, timeout time.Duration) error {
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	str, err := s.qconn.OpenStreamSync(pctx)
	if err != nil {
		return fmt.Errorf("open stream: %w", err)
	}
	conn := &streamConn{str: str, qconn: s.qconn}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	if err := proto.Encode(conn, proto.NewPing()); err != nil {
		return err
	}
	msg, err := proto.Decode(conn)
	if err != nil {
		return err
	}
	if msg.Header.Type != proto.TypePong {
		return fmt.Errorf("expected pong, got %q", msg.Header.Type)
	}
	return nil
}
