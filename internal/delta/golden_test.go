package delta_test

import (
	"bytes"
	"crypto/sha256"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"

	"deedles.dev/tailsync/internal/delta"
)

var update = flag.Bool("update", false, "rewrite golden files")

func TestEncodingGolden(t *testing.T) {
	rng := rand.New(rand.NewChaCha8([32]byte{1}))
	random := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.UintN(4)) // small alphabet: many weak-sum collisions
		}
		return b
	}
	mutate := func(b []byte, edits int) []byte {
		out := bytes.Clone(b)
		for range edits {
			switch i := rng.IntN(len(out) + 1); rng.IntN(3) {
			case 0:
				out = append(out[:i:i], append(random(1+rng.IntN(40)), out[i:]...)...)
			case 1:
				out = append(out[:i:i], out[min(len(out), i+1+rng.IntN(40)):]...)
			default:
				if i < len(out) {
					out[i] ^= 0xff
				}
			}
		}
		return out
	}
	var got bytes.Buffer
	for c, bs := range []int{1, 3, 16, 64, 256} {
		for _, n := range []int{0, 1, bs - 1, bs, bs + 1, 5*bs + 3, 2000} {
			basis := random(max(n, 0))
			target := mutate(basis, 1+c)
			sig, err := delta.SignBytes(basis, bs)
			if err != nil {
				t.Fatal(err)
			}
			sigRaw, err := delta.MarshalSignature(sig)
			if err != nil {
				t.Fatal(err)
			}
			d, err := delta.EncodeBytes(target, sig)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := delta.MarshalDelta(d)
			if err != nil {
				t.Fatal(err)
			}
			out, err := delta.Apply(basis, d)
			if err != nil || !bytes.Equal(out, target) {
				t.Fatalf("bs=%d n=%d: apply mismatch: %v", bs, n, err)
			}
			fmt.Fprintf(&got, "bs=%d n=%d sig=%x delta=%x\n", bs, n, sha256.Sum256(sigRaw), sha256.Sum256(raw))
		}
	}
	nobasis, err := delta.EncodeBytes([]byte("whole file"), nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := delta.MarshalDelta(nobasis)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(&got, "nobasis %x\n", raw)

	const path = "testdata/encoding.golden"
	if *update {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("delta encoding changed:\n%s", got.String())
	}
}
