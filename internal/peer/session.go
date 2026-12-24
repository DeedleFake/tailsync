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

type StreamHandler func(ctx context.Context, s *Session, first proto.Message, stream net.Conn)

type Session struct {
	nodeID  string
	localID string
	addr    string
	dialer  bool
	qconn   *quic.Conn
	log     *slog.Logger

	healthy atomic.Bool
	closed  atomic.Bool

	mu          sync.Mutex
	onClose     func(*Session)
	serveCtx    context.Context
	serveCancel context.CancelFunc

	streamWG  sync.WaitGroup
	closeOnce sync.Once
}

func SessionForTest(nodeID, localID string) *Session {
	return newSession(nodeID, localID, "", true, nil, slog.Default(), nil)
}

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

func IsSoftStreamErr(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded)
}

func (s *Session) markUnhealthy() { s.healthy.Store(false) }

func (s *Session) Invalidate() {
	s.markUnhealthy()
	s.Close()
}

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

func (s *Session) spawnStreamHandler(conn net.Conn, onStream StreamHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		_ = conn.Close()
		return
	}
	s.streamWG.Go(func() { s.handleInboundStream(conn, onStream) })
}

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
