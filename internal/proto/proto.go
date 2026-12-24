package proto

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"deedles.dev/tailsync/internal/index"
)

const Version = 2

const MaxMessageSize = 64 << 20

type Type string

const (
	// Hello, HelloOK, and AlreadyConnected run on the first stream of a
	// connection only. AlreadyConnected rejects a redundant connection.
	TypeHello            Type = "hello"
	TypeHelloOK          Type = "hello_ok"
	TypeAlreadyConnected Type = "already_connected"
	TypeManifest         Type = "manifest"
	TypeManifestReq      Type = "manifest_req"
	TypeFileReq          Type = "file_req"
	TypeFileData         Type = "file_data"
	TypeDeltaReq         Type = "delta_req"
	TypeDelta            Type = "delta"
	// TypeNotify is a best-effort wake-up with optional hints in Entries.
	// The receiver pulls a manifest; correctness never depends on notify.
	TypeNotify   Type = "notify"
	TypeNotifyOK Type = "notify_ok"
	TypeError    Type = "error"
	TypePing     Type = "ping"
	TypePong     Type = "pong"
)

// Header is the JSON envelope of every message. A binary payload of
// PayloadLen bytes follows it.
type Header struct {
	Type       Type   `json:"type"`
	PayloadLen int    `json:"payload_len,omitempty"`
	NodeID     string `json:"node_id,omitempty"`
	Version    int    `json:"version,omitempty"`
	// Port is the sender's listen port, for dial-back when the QUIC source
	// port is ephemeral.
	Port      int           `json:"port,omitempty"`
	Path      string        `json:"path,omitempty"`
	Hash      string        `json:"hash,omitempty"`
	Size      int64         `json:"size,omitempty"`
	Error     string        `json:"error,omitempty"`
	ModTime   time.Time     `json:"mod_time"`
	Mode      uint32        `json:"mode,omitempty"`
	UpdatedAt time.Time     `json:"updated_at"`
	Deleted   bool          `json:"deleted,omitempty"`
	Entries   []index.Entry `json:"entries,omitempty"`
	BlockSize int           `json:"block_size,omitempty"`
}

type Message struct {
	Header  Header
	Payload []byte
}

// Encode writes msg to w as: headerLen:u32le | header JSON | payload.
func Encode(w io.Writer, msg Message) error {
	h := msg.Header
	h.PayloadLen = len(msg.Payload)
	jb, err := json.Marshal(h)
	if err != nil {
		return fmt.Errorf("marshal header: %w", err)
	}
	if total := 4 + len(jb) + len(msg.Payload); total > MaxMessageSize {
		return fmt.Errorf("message too large: %d", total)
	}
	buf := binary.LittleEndian.AppendUint32(make([]byte, 0, 4+len(jb)), uint32(len(jb)))
	if _, err := w.Write(append(buf, jb...)); err != nil {
		return fmt.Errorf("write header: %w", err)
	}
	if len(msg.Payload) > 0 {
		if _, err := w.Write(msg.Payload); err != nil {
			return fmt.Errorf("write payload: %w", err)
		}
	}
	return nil
}

func Decode(r io.Reader) (Message, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return Message{}, err
	}
	hLen := binary.LittleEndian.Uint32(lenBuf[:])
	if hLen == 0 || int(hLen) > MaxMessageSize-4 {
		return Message{}, fmt.Errorf("invalid header length %d", hLen)
	}
	hb := make([]byte, hLen)
	if _, err := io.ReadFull(r, hb); err != nil {
		return Message{}, fmt.Errorf("read header: %w", err)
	}
	var msg Message
	if err := json.Unmarshal(hb, &msg.Header); err != nil {
		return Message{}, fmt.Errorf("unmarshal header: %w", err)
	}
	n := msg.Header.PayloadLen
	if n < 0 {
		return Message{}, fmt.Errorf("negative payload length")
	}
	if total := 4 + int(hLen) + n; total > MaxMessageSize {
		return Message{}, fmt.Errorf("message too large: %d", total)
	}
	if n > 0 {
		msg.Payload = make([]byte, n)
		if _, err := io.ReadFull(r, msg.Payload); err != nil {
			return Message{}, fmt.Errorf("read payload: %w", err)
		}
	}
	return msg, nil
}

func ident(t Type, nodeID string, port int, entries []index.Entry) Message {
	return Message{Header: Header{Type: t, NodeID: nodeID, Version: Version, Port: port, Entries: entries}}
}

func file(t Type, path string, e index.Entry, payload []byte) Message {
	return Message{
		Header: Header{
			Type:      t,
			Path:      path,
			Hash:      e.Hash,
			Size:      e.Size,
			ModTime:   e.ModTime,
			Mode:      uint32(e.Mode),
			UpdatedAt: e.UpdatedAt,
		},
		Payload: payload,
	}
}

func NewHello(nodeID string, port int) Message { return ident(TypeHello, nodeID, port, nil) }

func NewHelloOK(nodeID string, port int) Message { return ident(TypeHelloOK, nodeID, port, nil) }

func NewAlreadyConnected(nodeID string, port int) Message {
	return ident(TypeAlreadyConnected, nodeID, port, nil)
}

func NewNotify(nodeID string, port int, hints []index.Entry) Message {
	return ident(TypeNotify, nodeID, port, hints)
}

func NewNotifyOK(nodeID string, port int) Message { return ident(TypeNotifyOK, nodeID, port, nil) }

func NewManifest(entries []index.Entry) Message {
	return Message{Header: Header{Type: TypeManifest, Entries: entries}}
}

func NewManifestReq() Message { return Message{Header: Header{Type: TypeManifestReq}} }

func NewFileReq(path, hash string) Message {
	return Message{Header: Header{Type: TypeFileReq, Path: path, Hash: hash}}
}

func NewFileData(path string, e index.Entry, data []byte) Message {
	return file(TypeFileData, path, e, data)
}

func NewDeltaReq(path, wantHash string, blockSize int, sig []byte) Message {
	return Message{Header: Header{Type: TypeDeltaReq, Path: path, Hash: wantHash, BlockSize: blockSize}, Payload: sig}
}

func NewDelta(path string, e index.Entry, delta []byte) Message {
	return file(TypeDelta, path, e, delta)
}

func NewError(err string) Message { return Message{Header: Header{Type: TypeError, Error: err}} }

func NewPing() Message { return Message{Header: Header{Type: TypePing}} }

func NewPong() Message { return Message{Header: Header{Type: TypePong}} }
