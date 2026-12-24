package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"deedles.dev/tailsync/internal/delta"
	"deedles.dev/tailsync/internal/index"
	"deedles.dev/tailsync/internal/peer"
	"deedles.dev/tailsync/internal/proto"
)

var (
	errTransport   = errors.New("transport error")
	errPeerLogical = errors.New("peer logical error")
)

func isTransportErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, errTransport) || errors.Is(err, io.EOF)
}

func peerLogical(msg string) error {
	return fmt.Errorf("%w: %s", errPeerLogical, msg)
}

type applyKind int

const (
	applyNoop applyKind = iota
	applyTombstone
	applyDeleteLive
	applyMetaOnly
	applyContent
)

type remoteEntry struct{ index.Entry }

func parseRemote(e index.Entry) (remoteEntry, error) {
	rel, err := index.CleanRel(e.Path)
	if err != nil {
		return remoteEntry{}, fmt.Errorf("reject path: %w", err)
	}
	e.Path = rel
	if !e.Deleted && e.Hash == "" {
		return remoteEntry{}, peerLogical(fmt.Sprintf("live entry %q missing content hash", e.Path))
	}
	return remoteEntry{e}, nil
}

type applyDecision struct {
	kind     applyKind
	remote   remoteEntry
	local    index.Entry
	hasLocal bool
	useDelta bool
}

func decideApply(local index.Entry, hasLocal bool, remote remoteEntry, diskPresent bool) applyDecision {
	if remote.Deleted {
		if !hasLocal || local.Deleted {
			return applyDecision{kind: applyTombstone, remote: remote, local: local, hasLocal: hasLocal}
		}
		if !index.Wins(local, remote.Entry) {
			return applyDecision{kind: applyNoop}
		}
		return applyDecision{kind: applyDeleteLive, remote: remote, local: local, hasLocal: hasLocal}
	}

	if hasLocal && !local.Deleted && local.Hash == remote.Hash {
		mtimeDiffers := !remote.ModTime.IsZero() && mtimesDiffer(remote.ModTime, local.ModTime)
		metaDiffers := remote.Mode != local.Mode || mtimeDiffers ||
			remote.UpdatedAt.After(local.UpdatedAt)
		needMeta := metaDiffers && index.Wins(local, remote.Entry)
		if !needMeta {
			return applyDecision{kind: applyNoop}
		}
		if !diskPresent {
			return applyDecision{kind: applyContent, remote: remote, local: local, hasLocal: hasLocal, useDelta: false}
		}
		return applyDecision{kind: applyMetaOnly, remote: remote, local: local, hasLocal: hasLocal}
	}

	if hasLocal && !index.Wins(local, remote.Entry) {
		return applyDecision{kind: applyNoop}
	}

	useDelta := hasLocal && !local.Deleted
	return applyDecision{kind: applyContent, remote: remote, local: local, hasLocal: hasLocal, useDelta: useDelta}
}

func (d *Daemon) pullPeers(ctx context.Context) {
	if d.mesh == nil {
		return
	}
	sessions := d.mesh.Sessions()
	if len(sessions) == 0 {
		return
	}
	d.log.Debug("pull peers", "count", len(sessions))

	var wg sync.WaitGroup
	for _, sess := range sessions {
		if err := ctx.Err(); err != nil {
			break
		}
		wg.Go(func() {
			if err := d.pullFromSession(ctx, sess); err != nil {
				d.log.Warn("pull peer", "peer", sess.NodeID(), "addr", sess.Addr(), "err", err)
			}
		})
	}
	wg.Wait()
}

func (d *Daemon) pullFromSession(ctx context.Context, sess *peer.Session) error {
	if sess == nil || sess.Closed() {
		return net.ErrClosed
	}
	entries, err := d.fetchManifest(ctx, sess)
	if err != nil {
		d.invalidateSessionOnTransport(sess, err)
		return err
	}

	changed := false
	var acquired []index.Entry
	var transportErr error
	for _, remote := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		did, err := d.applyRemote(ctx, sess, remote)
		if err != nil {
			if isTransportErr(err) {
				transportErr = err
				d.log.Warn("peer transport error, aborting pull", "peer", sess.NodeID(), "err", err)
				break
			}
			d.log.Warn("apply remote entry", "path", remote.Path, "err", err)
			continue
		}
		if did {
			changed = true
			if e, ok := d.idx.Get(remote.Path); ok {
				acquired = append(acquired, e)
			}
		}
	}
	if changed {
		tx := d.lockSync()
		err := tx.save()
		tx.unlock()
		if err != nil {
			return fmt.Errorf("save index: %w", err)
		}
		if len(acquired) > 0 {
			d.scheduleNotify(ctx, acquired)
		}
	}
	if transportErr != nil {
		d.invalidateSessionOnTransport(sess, transportErr)
		return transportErr
	}
	d.log.Info("pulled peer", "peer", sess.NodeID(), "addr", sess.Addr(), "manifest_entries", len(entries))
	return nil
}

func (d *Daemon) invalidateSessionOnHardIO(sess *peer.Session, err error) {
	if sess == nil || err == nil || peer.IsSoftStreamErr(err) {
		return
	}
	sess.Invalidate()
}

func (d *Daemon) invalidateSessionOnTransport(sess *peer.Session, err error) {
	if !isTransportErr(err) {
		return
	}
	d.invalidateSessionOnHardIO(sess, err)
}

func (d *Daemon) fetchManifest(ctx context.Context, sess *peer.Session) ([]index.Entry, error) {
	msg, err := d.request(ctx, sess, "manifest", proto.NewManifestReq(), proto.TypeManifest)
	return msg.Header.Entries, err
}

func (d *Daemon) request(ctx context.Context, sess *peer.Session, name string, req proto.Message, want proto.Type) (proto.Message, error) {
	conn, err := sess.OpenStream(ctx)
	if err != nil {
		return proto.Message{}, fmt.Errorf("%w: open %s stream: %w", errTransport, name, err)
	}
	defer conn.Close()
	d.setConnDeadline(conn, ctx)
	if err := proto.Encode(conn, req); err != nil {
		return proto.Message{}, fmt.Errorf("%w: encode %s: %w", errTransport, req.Header.Type, err)
	}
	msg, err := proto.Decode(conn)
	if err != nil {
		return proto.Message{}, fmt.Errorf("%w: decode %s response: %w", errTransport, name, err)
	}
	switch msg.Header.Type {
	case want:
		return msg, nil
	case proto.TypeError:
		return proto.Message{}, peerLogical(msg.Header.Error)
	}
	return proto.Message{}, fmt.Errorf("%w: expected %s, got %q", errTransport, want, msg.Header.Type)
}

func (d *Daemon) applyRemote(ctx context.Context, sess *peer.Session, e index.Entry) (bool, error) {
	remote, err := parseRemote(e)
	if err != nil {
		return false, err
	}

	tx := d.lockSync()
	if err := ctx.Err(); err != nil {
		tx.unlock()
		return false, err
	}
	local, hasLocal := d.idx.Get(remote.Path)
	diskPresent := false
	if hasLocal && !local.Deleted && !remote.Deleted && local.Hash == remote.Hash {
		if _, err := d.root.Stat(remote.Path); err == nil {
			diskPresent = true
		} else if !os.IsNotExist(err) {
			tx.unlock()
			return false, fmt.Errorf("stat %s: %w", remote.Path, err)
		}
	}

	dec := decideApply(local, hasLocal, remote, diskPresent)
	if dec.kind != applyContent {
		defer tx.unlock()
	}
	switch dec.kind {
	case applyTombstone:
		ok := d.idx.SetIfWins(remote.Entry)
		if ok {
			tx.recordApply()
		}
		return ok, nil
	case applyDeleteLive:
		return tx.deleteLive(remote.Entry)
	case applyMetaOnly:
		return tx.adoptMeta(local, remote.Entry)
	case applyContent:
		tx.unlock()
		data, got, err := d.pullAndVerify(ctx, sess, remote.Entry, dec.useDelta)
		if err != nil {
			return false, err
		}
		if err := d.checkFileSize(remote.Path, int64(len(data))); err != nil {
			return false, err
		}
		tx = d.lockSync()
		defer tx.unlock()
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return tx.commitContent(remote.Entry, data, got)
	}
	return false, nil
}

func (d *Daemon) pullAndVerify(ctx context.Context, sess *peer.Session, remote index.Entry, useDelta bool) ([]byte, string, error) {
	data, err := d.pullContent(ctx, sess, remote, useDelta)
	for retry := useDelta; ; retry = false {
		if err != nil {
			return nil, "", err
		}
		sum := sha256.Sum256(data)
		got := hex.EncodeToString(sum[:])
		if got == remote.Hash {
			return data, got, nil
		}
		if !retry {
			d.log.Warn("hash mismatch after pull", "path", remote.Path, "got", got, "want", remote.Hash, "use_delta", useDelta)
			return nil, "", peerLogical(fmt.Sprintf("hash mismatch for %s: got %s want %s", remote.Path, got, remote.Hash))
		}
		d.log.Warn("hash mismatch after delta; retrying full pull", "path", remote.Path, "got", got, "want", remote.Hash, "use_delta", true)
		data, err = d.pullFull(ctx, sess, remote)
	}
}

func (tx syncTxn) deleteLive(re index.Entry) (bool, error) {
	d := tx.d
	cur, ok := d.idx.Get(re.Path)
	if ok && !index.Wins(cur, re) {
		return false, nil
	}
	hasLive := ok && !cur.Deleted
	unsynced, err := d.diskUnsynced(re.Path, cur, hasLive)
	if err != nil {
		return false, fmt.Errorf("stat %s: %w", re.Path, err)
	}
	if unsynced {
		d.log.Info("skip peer delete; local disk changed since last scan", "path", re.Path)
		return false, nil
	}
	if err := d.root.Remove(re.Path); err != nil && !os.IsNotExist(err) {
		return false, fmt.Errorf("delete %s: %w", re.Path, err)
	}
	if !d.idx.SetIfWins(re) {
		return false, nil
	}
	tx.recordApply()
	d.log.Info("deleted from peer", "path", re.Path)
	tx.maybeSave()
	return true, nil
}

func (tx syncTxn) adoptMeta(local, re index.Entry) (bool, error) {
	d := tx.d
	unsynced, err := d.diskUnsynced(re.Path, local, true)
	if err != nil {
		return false, fmt.Errorf("stat %s: %w", re.Path, err)
	}
	if unsynced {
		d.log.Info("skip metadata adopt; local disk changed since last scan", "path", re.Path)
		return false, nil
	}
	mode := fileMode(re.Mode)
	prevMode := fileMode(local.Mode)
	prevMT := local.ModTime

	if !re.ModTime.IsZero() {
		if err := d.root.Chtimes(re.Path, re.ModTime, re.ModTime); err != nil {
			return false, fmt.Errorf("chtimes %s: %w", re.Path, err)
		}
	}
	if err := d.root.Chmod(re.Path, mode); err != nil {
		if !re.ModTime.IsZero() && !prevMT.IsZero() {
			if rerr := d.root.Chtimes(re.Path, prevMT, prevMT); rerr != nil {
				d.log.Warn("rollback mtime after chmod failure", "path", re.Path, "err", rerr)
			}
		}
		if rerr := d.root.Chmod(re.Path, prevMode); rerr != nil {
			d.log.Warn("rollback mode after chmod failure", "path", re.Path, "err", rerr)
		}
		return false, fmt.Errorf("chmod %s: %w", re.Path, err)
	}

	// Store filesystem-observed mtime/mode so scan equality matches disk
	// (some FS truncate timestamps; Chtimes success ≠ Stat equality).
	actualMode, actualMT, err := diskMeta(d.root, re.Path, mode, re.ModTime, local.ModTime)
	if err != nil {
		d.log.Warn("stat after metadata adopt", "path", re.Path, "err", err)
	}
	local.UpdatedAt = re.UpdatedAt
	local.ModTime = actualMT
	local.Mode = actualMode
	d.idx.Set(local)
	tx.recordApply()
	return true, nil
}

func (tx syncTxn) commitContent(re index.Entry, data []byte, got string) (bool, error) {
	d := tx.d
	cur, ok := d.idx.Get(re.Path)
	if ok && !index.Wins(cur, re) {
		return false, nil
	}
	hasLive := ok && !cur.Deleted
	unsynced, err := d.diskUnsynced(re.Path, cur, hasLive)
	if err != nil {
		return false, fmt.Errorf("stat %s: %w", re.Path, err)
	}
	if unsynced {
		d.log.Info("skip content commit; local disk changed since last scan", "path", re.Path)
		return false, nil
	}

	mode := fileMode(re.Mode)
	if err := index.WriteFile(d.root, re.Path, data, mode); err != nil {
		return false, err
	}
	if !re.ModTime.IsZero() {
		if err := d.root.Chtimes(re.Path, re.ModTime, re.ModTime); err != nil {
			d.log.Warn("chtimes after pull; committing content with disk mtime", "path", re.Path, "err", err)
		}
	}
	fallbackMT := re.ModTime
	if fallbackMT.IsZero() {
		if cur, ok := d.idx.Get(re.Path); ok && !cur.Deleted {
			fallbackMT = cur.ModTime
		}
	}
	actualMode, actualMT, err := diskMeta(d.root, re.Path, mode, re.ModTime, fallbackMT)
	if err != nil {
		d.log.Warn("stat after pull", "path", re.Path, "err", err)
	}

	entry := re
	entry.Hash = got
	entry.Size = int64(len(data))
	entry.Mode = actualMode
	entry.ModTime = actualMT
	if entry.UpdatedAt.IsZero() {
		entry.UpdatedAt = time.Now()
	}
	d.idx.Set(entry)
	tx.recordApply()
	tx.maybeSave()
	d.log.Info("pulled file", "path", re.Path, "size", len(data), "hash", got[:min(12, len(got))])
	return true, nil
}

func (d *Daemon) pullContent(ctx context.Context, sess *peer.Session, remote index.Entry, useDelta bool) ([]byte, error) {
	if useDelta {
		data, err := d.pullDelta(ctx, sess, remote)
		if err != nil {
			if isTransportErr(err) {
				d.log.Debug("delta pull failed, aborting peer apply (transport)", "path", remote.Path, "err", err)
				return nil, err
			}
			d.log.Debug("delta pull failed, falling back to full", "path", remote.Path, "err", err)
			return d.pullFull(ctx, sess, remote)
		}
		return data, nil
	}
	return d.pullFull(ctx, sess, remote)
}

func (d *Daemon) acquirePullSlot(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return d.pullSem.acquire(ctx)
}

func (d *Daemon) diskUnsynced(rel string, cur index.Entry, hasLive bool) (bool, error) {
	fi, err := d.root.Stat(rel)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if !hasLive {
		return true, nil
	}
	if fi.Size() != cur.Size || !fi.ModTime().Equal(cur.ModTime) {
		return true, nil
	}
	return false, nil
}

func diskMeta(root *os.Root, rel string, modeWant os.FileMode, remoteMT, fallbackMT time.Time) (os.FileMode, time.Time, error) {
	fi, err := root.Stat(rel)
	if err != nil {
		mt := remoteMT
		if mt.IsZero() {
			mt = fallbackMT
		}
		return modeWant, mt, err
	}
	mode := fi.Mode().Perm()
	if mode == 0 {
		mode = modeWant
	}
	mt := fi.ModTime()
	if remoteMT.IsZero() {
		if mt.IsZero() && !fallbackMT.IsZero() {
			mt = fallbackMT
		}
	}
	return mode, mt, nil
}

func mtimesDiffer(a, b time.Time) bool {
	if a.Equal(b) {
		return false
	}
	if !a.IsZero() && !b.IsZero() && a.Unix() == b.Unix() {
		return false
	}
	return true
}

type syncState struct {
	mu               sync.Mutex
	appliesSinceSave int
}

type syncTxn struct{ d *Daemon }

func (d *Daemon) lockSync() syncTxn {
	d.sync.mu.Lock()
	return syncTxn{d}
}

func (tx syncTxn) unlock() {
	tx.d.sync.mu.Unlock()
}

func (tx syncTxn) recordApply() {
	tx.d.sync.appliesSinceSave++
}

func (tx syncTxn) hasUnsavedApplies() bool {
	return tx.d.sync.appliesSinceSave > 0
}

func (tx syncTxn) save() error {
	if err := tx.d.idx.Save(); err != nil {
		return err
	}
	tx.d.sync.appliesSinceSave = 0
	return nil
}

func (tx syncTxn) maybeSave() {
	const every = 8
	if tx.d.sync.appliesSinceSave < every {
		return
	}
	if err := tx.save(); err != nil {
		tx.d.log.Error("mid-sync index save", "err", err)
	}
}

func (d *Daemon) pullFull(ctx context.Context, sess *peer.Session, remote index.Entry) ([]byte, error) {
	if err := d.acquirePullSlot(ctx); err != nil {
		return nil, err
	}
	defer d.pullSem.release()
	msg, err := d.request(ctx, sess, "file", proto.NewFileReq(remote.Path, remote.Hash), proto.TypeFileData)
	return msg.Payload, err
}

func (d *Daemon) pullDelta(ctx context.Context, sess *peer.Session, remote index.Entry) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	basis, err := d.readFileLimited(remote.Path)
	if err != nil {
		return nil, peerLogical(err.Error())
	}
	sigRaw := delta.MarshalSignature(delta.Sign(basis, d.cfg.BlockSize))

	if err := d.acquirePullSlot(ctx); err != nil {
		return nil, err
	}
	defer d.pullSem.release()
	msg, err := d.request(ctx, sess, "delta", proto.NewDeltaReq(remote.Path, remote.Hash, d.cfg.BlockSize, sigRaw), proto.TypeDelta)
	if err != nil {
		return nil, err
	}
	del, err := delta.UnmarshalDelta(msg.Payload)
	if err != nil {
		return nil, peerLogical(fmt.Sprintf("bad delta: %v", err))
	}
	out, err := delta.Apply(basis, del)
	if err != nil {
		return nil, peerLogical(fmt.Sprintf("apply delta: %v", err))
	}
	return out, nil
}
