package proto_test

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"deedles.dev/tailsync/internal/index"
	"deedles.dev/tailsync/internal/proto"
)

var update = flag.Bool("update", false, "rewrite golden files")

func TestWireGolden(t *testing.T) {
	at := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	e := index.Entry{Path: "a/b.txt", Size: 5, Hash: "abc", ModTime: at, Mode: 0o640, UpdatedAt: at.Add(time.Second)}
	tomb := index.Entry{Path: "gone", Deleted: true, DeletedAt: at, UpdatedAt: at}
	msgs := []struct {
		name string
		msg  proto.Message
	}{
		{"hello", proto.NewHello("node-a", 5960)},
		{"hello_ok", proto.NewHelloOK("node-b", 5961)},
		{"already_connected", proto.NewAlreadyConnected("node-b", 5961)},
		{"manifest", proto.NewManifest([]index.Entry{e, tomb})},
		{"manifest_empty", proto.NewManifest(nil)},
		{"manifest_req", proto.NewManifestReq()},
		{"file_req", proto.NewFileReq("a/b.txt", "abc")},
		{"file_data", proto.NewFileData("a/b.txt", e, []byte("hello"))},
		{"delta_req", proto.NewDeltaReq("a/b.txt", "abc", 4096, []byte{1, 2, 3})},
		{"delta", proto.NewDelta("a/b.txt", e, []byte{4, 5})},
		{"error", proto.NewError("server busy")},
		{"notify", proto.NewNotify("node-a", 5960, []index.Entry{e})},
		{"notify_wake", proto.NewNotify("node-a", 5960, nil)},
		{"notify_ok", proto.NewNotifyOK("node-b", 5961)},
		{"ping", proto.NewPing()},
		{"pong", proto.NewPong()},
	}
	var got bytes.Buffer
	for _, m := range msgs {
		var buf bytes.Buffer
		if err := proto.Encode(&buf, m.msg); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&got, "%s %x\n", m.name, buf.Bytes())
	}
	const path = "testdata/wire.golden"
	if *update {
		if err := os.WriteFile(path, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("wire encoding changed:\n%s", got.String())
	}
}
