package peer

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/quic-go/quic-go"

	"deedles.dev/tailsync/internal/proto"
)

const defaultHandshakeTimeout = 30 * time.Second

func outboundHandshake(ctx context.Context, qconn *quic.Conn, localID string, localPort int, timeout time.Duration) (remoteID string, remotePort int, err error) {
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	str, err := qconn.OpenStreamSync(hctx)
	if err != nil {
		return "", 0, fmt.Errorf("open handshake stream: %w", err)
	}
	defer func() {
		_ = str.Close()
		str.CancelRead(0)
	}()

	_ = str.SetDeadline(time.Now().Add(timeout))
	if err := proto.Encode(str, proto.NewHello(localID, localPort)); err != nil {
		return "", 0, fmt.Errorf("encode hello: %w", err)
	}
	msg, err := proto.Decode(str)
	if err != nil {
		return "", 0, fmt.Errorf("hello response: %w", err)
	}
	switch msg.Header.Type {
	case proto.TypeHelloOK:
		if msg.Header.Version != proto.Version {
			return "", 0, fmt.Errorf("unsupported version %d", msg.Header.Version)
		}
		if msg.Header.NodeID == "" {
			return "", 0, fmt.Errorf("empty remote node id")
		}
		if msg.Header.NodeID == localID {
			return "", 0, fmt.Errorf("connected to self")
		}
		return msg.Header.NodeID, msg.Header.Port, nil
	case proto.TypeAlreadyConnected:
		return msg.Header.NodeID, msg.Header.Port, errAlreadyConnected
	case proto.TypeError:
		return "", 0, fmt.Errorf("hello error: %s", msg.Header.Error)
	default:
		return "", 0, fmt.Errorf("unexpected hello response %q", msg.Header.Type)
	}
}

var errAlreadyConnected = fmt.Errorf("already connected")

func inboundHandshake(
	ctx context.Context,
	qconn *quic.Conn,
	localID string,
	localPort int,
	timeout time.Duration,
	decide func(remoteID string) bool,
	verify func(ctx context.Context, remoteID string) error,
) (remoteID string, remotePort int, accepted bool, err error) {
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	str, err := qconn.AcceptStream(hctx)
	if err != nil {
		return "", 0, false, fmt.Errorf("accept handshake stream: %w", err)
	}
	defer func() {
		_ = str.Close()
		str.CancelRead(0)
	}()

	_ = str.SetDeadline(time.Now().Add(timeout))
	msg, err := proto.Decode(str)
	if err != nil {
		return "", 0, false, fmt.Errorf("decode hello: %w", err)
	}
	if msg.Header.Type != proto.TypeHello {
		_ = proto.Encode(str, proto.NewError("expected hello"))
		return "", 0, false, fmt.Errorf("expected hello, got %q", msg.Header.Type)
	}
	if msg.Header.Version != proto.Version {
		_ = proto.Encode(str, proto.NewError(fmt.Sprintf("unsupported version %d", msg.Header.Version)))
		return "", 0, false, fmt.Errorf("unsupported version %d", msg.Header.Version)
	}
	remoteID = msg.Header.NodeID
	remotePort = msg.Header.Port
	if remoteID == "" {
		_ = proto.Encode(str, proto.NewError("empty node id"))
		return "", 0, false, fmt.Errorf("empty remote node id")
	}
	if remoteID == localID {
		_ = proto.Encode(str, proto.NewError("connected to self"))
		return remoteID, remotePort, false, fmt.Errorf("connected to self")
	}

	if !decide(remoteID) {
		_ = proto.Encode(str, proto.NewAlreadyConnected(localID, localPort))
		return remoteID, remotePort, false, nil
	}
	if verify != nil {
		if verr := verify(hctx, remoteID); verr != nil {
			_ = proto.Encode(str, proto.NewError("identity mismatch"))
			return remoteID, remotePort, false, verr
		}
	}
	if err := proto.Encode(str, proto.NewHelloOK(localID, localPort)); err != nil {
		return remoteID, remotePort, false, fmt.Errorf("encode hello_ok: %w", err)
	}
	return remoteID, remotePort, true, nil
}

func dialBackAddr(remoteAddr string, advertisedPort, localDefault int) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil || host == "" {
		return ""
	}
	port := advertisedPort
	if port <= 0 {
		port = localDefault
	}
	if port <= 0 {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}
