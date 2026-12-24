// Package delta implements rsync-style rolling checksums and block matching
// for efficient partial file transfers.
package delta

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
)

// DefaultBlockSize is used when a caller does not specify a block size.
const DefaultBlockSize = 4096

// MaxDecodeOps caps ops or blocks allocated when decoding untrusted data.
const MaxDecodeOps = 16 << 20

// MaxOutputSize caps the file size a delta may reconstruct.
const MaxOutputSize = 64 << 20

var (
	deltaMagic = []byte("TSD1")
	sigMagic   = []byte("TSS1")
)

// Signature describes the block layout of a basis file (the version the
// receiver already has).
type Signature struct {
	BlockSize int
	Blocks    []BlockChecksum
}

// BlockChecksum holds the weak rolling checksum and the strong checksum of
// one block. MD5 only confirms candidate matches; the reconstructed file is
// verified with SHA-256 before commit.
type BlockChecksum struct {
	Weak   uint32
	Strong [md5.Size]byte
}

// OpKind is the kind of a delta operation.
type OpKind byte

const (
	// OpLiteral copies raw bytes from the delta.
	OpLiteral OpKind = iota
	// OpCopy copies a block from the basis by block index.
	OpCopy
)

// Op is one delta instruction: a literal run or a basis block copy.
type Op struct {
	Kind       OpKind
	Data       []byte
	BlockIndex int
}

// Delta is a sequence of ops that reconstruct a target file from a basis.
type Delta struct {
	BlockSize  int
	Ops        []Op
	OutputSize int64
}

// weakChecksum is an Adler-32-style sum, updatable with roll.
func weakChecksum(b []byte) uint32 {
	var a, bb uint32
	for _, c := range b {
		a += uint32(c)
		bb += a
	}
	return (bb << 16) | (a & 0xffff)
}

// roll slides a weak checksum over a window of n bytes by one byte.
func roll(sum uint32, out, in byte, n int) uint32 {
	a := (sum&0xffff - uint32(out) + uint32(in)) & 0xffff
	b := (sum>>16 - uint32(n)*uint32(out) + a) & 0xffff
	return (b << 16) | a
}

// Sign produces the block signature of basis.
func Sign(basis []byte, blockSize int) *Signature {
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	sig := &Signature{BlockSize: blockSize}
	for block := range slices.Chunk(basis, blockSize) {
		sig.Blocks = append(sig.Blocks, BlockChecksum{Weak: weakChecksum(block), Strong: md5.Sum(block)})
	}
	return sig
}

// Encode computes a delta that turns the basis described by sig into target.
// With no signature, the whole target is one literal.
func Encode(target []byte, sig *Signature) *Delta {
	if sig == nil || sig.BlockSize <= 0 {
		return &Delta{
			BlockSize:  DefaultBlockSize,
			Ops:        []Op{{Kind: OpLiteral, Data: target}},
			OutputSize: int64(len(target)),
		}
	}
	weakMap := make(map[uint32][]int, len(sig.Blocks))
	for i, b := range sig.Blocks {
		weakMap[b.Weak] = append(weakMap[b.Weak], i)
	}
	match := func(weak uint32, block []byte) (int, bool) {
		cands := weakMap[weak]
		if len(cands) == 0 {
			return 0, false
		}
		strong := md5.Sum(block)
		for _, bi := range cands {
			if sig.Blocks[bi].Strong == strong {
				return bi, true
			}
		}
		return 0, false
	}

	bs := sig.BlockSize
	d := &Delta{BlockSize: bs, OutputSize: int64(len(target))}
	var lit []byte
	emit := func(op Op) {
		if len(lit) > 0 {
			d.Ops = append(d.Ops, Op{Kind: OpLiteral, Data: lit})
			lit = nil
		}
		d.Ops = append(d.Ops, op)
	}

	var sum uint32
	rolling := false
	i := 0
	for i < len(target) {
		if i+bs > len(target) {
			// The final basis block is often shorter than bs.
			rest := target[i:]
			if bi, ok := match(weakChecksum(rest), rest); ok {
				emit(Op{Kind: OpCopy, BlockIndex: bi})
			} else {
				lit = append(lit, rest...)
			}
			break
		}
		if !rolling {
			sum = weakChecksum(target[i : i+bs])
			rolling = true
		}
		if bi, ok := match(sum, target[i:i+bs]); ok {
			emit(Op{Kind: OpCopy, BlockIndex: bi})
			i += bs
			rolling = false
			continue
		}
		lit = append(lit, target[i])
		if i+bs < len(target) {
			sum = roll(sum, target[i], target[i+bs], bs)
		} else {
			rolling = false
		}
		i++
	}
	if len(lit) > 0 {
		d.Ops = append(d.Ops, Op{Kind: OpLiteral, Data: lit})
	}
	return d
}

// Apply reconstructs the target by applying d to basis, the full file that
// produced the signature.
func Apply(basis []byte, d *Delta) ([]byte, error) {
	if d == nil {
		return nil, fmt.Errorf("nil delta")
	}
	if d.OutputSize < 0 || d.OutputSize > MaxOutputSize {
		return nil, fmt.Errorf("delta output size %d out of range (max %d)", d.OutputSize, MaxOutputSize)
	}
	bs := d.BlockSize
	if bs <= 0 {
		bs = DefaultBlockSize
	}
	out := make([]byte, 0, int(d.OutputSize))
	for _, op := range d.Ops {
		switch op.Kind {
		case OpLiteral:
			out = append(out, op.Data...)
		case OpCopy:
			start := op.BlockIndex * bs
			if start > len(basis) {
				return nil, fmt.Errorf("copy block %d out of range", op.BlockIndex)
			}
			out = append(out, basis[start:min(start+bs, len(basis))]...)
		default:
			return nil, fmt.Errorf("unknown op kind %d", op.Kind)
		}
		if int64(len(out)) > d.OutputSize {
			return nil, fmt.Errorf("delta output exceeds declared size %d", d.OutputSize)
		}
	}
	if int64(len(out)) != d.OutputSize {
		return nil, fmt.Errorf("delta output size mismatch: got %d want %d", len(out), d.OutputSize)
	}
	return out, nil
}

// MarshalDelta encodes d as:
//
//	"TSD1" blockSize:u32 outputSize:u64 nOps:u32 ops...
//
// where a literal op is kind:u8 len:u32 data and a copy op is kind:u8
// blockIndex:u32. Integers are little-endian.
func MarshalDelta(d *Delta) []byte {
	b := append([]byte(nil), deltaMagic...)
	b = binary.LittleEndian.AppendUint32(b, uint32(d.BlockSize))
	b = binary.LittleEndian.AppendUint64(b, uint64(d.OutputSize))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(d.Ops)))
	for _, op := range d.Ops {
		b = append(b, byte(op.Kind))
		if op.Kind == OpLiteral {
			b = binary.LittleEndian.AppendUint32(b, uint32(len(op.Data)))
			b = append(b, op.Data...)
		} else {
			b = binary.LittleEndian.AppendUint32(b, uint32(op.BlockIndex))
		}
	}
	return b
}

// UnmarshalDelta decodes a delta produced by MarshalDelta.
func UnmarshalDelta(data []byte) (*Delta, error) {
	if len(data) < 4+4+8+4 {
		return nil, fmt.Errorf("delta too short")
	}
	if !bytes.Equal(data[:4], deltaMagic) {
		return nil, fmt.Errorf("bad delta magic")
	}
	r := reader{b: data[4:]}
	blockSize, outputSize, nOps := r.u32(), r.u64(), r.u32()
	// Each op is at least one byte.
	if int(nOps) > MaxDecodeOps || int(nOps) > len(r.b) {
		return nil, fmt.Errorf("delta nOps %d exceeds limit (remaining %d)", nOps, len(r.b))
	}
	if outputSize > MaxOutputSize {
		return nil, fmt.Errorf("delta output size %d exceeds max %d", outputSize, MaxOutputSize)
	}
	d := &Delta{BlockSize: int(blockSize), OutputSize: int64(outputSize), Ops: make([]Op, 0, nOps)}
	for range nOps {
		switch kind := OpKind(r.u8()); kind {
		case OpLiteral:
			n := r.u32()
			if r.err == nil && int(n) > len(r.b) {
				return nil, fmt.Errorf("literal length %d exceeds remaining %d", n, len(r.b))
			}
			d.Ops = append(d.Ops, Op{Kind: OpLiteral, Data: r.next(int(n))})
		case OpCopy:
			d.Ops = append(d.Ops, Op{Kind: OpCopy, BlockIndex: int(r.u32())})
		default:
			if r.err == nil {
				return nil, fmt.Errorf("unknown op kind %d", kind)
			}
		}
		if r.err != nil {
			return nil, r.err
		}
	}
	return d, nil
}

// MarshalSignature encodes sig as:
//
//	"TSS1" blockSize:u32 nBlocks:u32 (index:u32 weak:u32 strong:[16]byte)...
func MarshalSignature(sig *Signature) []byte {
	b := append([]byte(nil), sigMagic...)
	b = binary.LittleEndian.AppendUint32(b, uint32(sig.BlockSize))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(sig.Blocks)))
	for i, blk := range sig.Blocks {
		b = binary.LittleEndian.AppendUint32(b, uint32(i))
		b = binary.LittleEndian.AppendUint32(b, blk.Weak)
		b = append(b, blk.Strong[:]...)
	}
	return b
}

// UnmarshalSignature decodes a signature produced by MarshalSignature.
func UnmarshalSignature(data []byte) (*Signature, error) {
	if len(data) < 4+4+4 {
		return nil, fmt.Errorf("signature too short")
	}
	if !bytes.Equal(data[:4], sigMagic) {
		return nil, fmt.Errorf("bad signature magic")
	}
	r := reader{b: data[4:]}
	blockSize, nBlocks := r.u32(), r.u32()
	const recSize = 4 + 4 + md5.Size
	if int(nBlocks) > MaxDecodeOps || int(nBlocks)*recSize > len(r.b) {
		return nil, fmt.Errorf("signature nBlocks %d exceeds limit (remaining %d)", nBlocks, len(r.b))
	}
	sig := &Signature{BlockSize: int(blockSize), Blocks: make([]BlockChecksum, nBlocks)}
	for i := range sig.Blocks {
		r.u32() // block index; blocks are positional
		sig.Blocks[i].Weak = r.u32()
		copy(sig.Blocks[i].Strong[:], r.next(md5.Size))
	}
	return sig, nil
}

// reader decodes little-endian fields, recording the first short read.
type reader struct {
	b   []byte
	err error
}

func (r *reader) next(n int) []byte {
	if r.err != nil || len(r.b) < n {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

func (r *reader) u8() byte {
	if b := r.next(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *reader) u32() uint32 {
	if b := r.next(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if b := r.next(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}
