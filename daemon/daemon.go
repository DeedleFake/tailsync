// Package daemon is the public library API for running the tailsync
// synchronization service. Embedders (CLI, Android app wrappers, other hosts)
// construct a [Daemon] with [New] and call [Daemon.Run].
//
// # Unstable hooks
//
// [Config.AfterReconcile], [Config.AfterSyncPeers], and [Config.AfterNotify]
// exist for in-module tests. They are not a supported production embedder API
// and may change or be removed without notice.
package daemon

import (
	"cmp"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"tailscale.com/client/local"
	"tailscale.com/tsnet"

	"deedles.dev/tailsync/internal/index"
	"deedles.dev/tailsync/internal/peer"
)

// Default configuration values applied by [New] when the corresponding
// Config field is zero. CLI flags and embedder UIs should reference these
// rather than re-hardcoding.
const (
	DefaultPort                  = 5960
	DefaultScanInterval          = 30 * time.Second
	DefaultSyncInterval          = 45 * time.Second
	DefaultWatchDebounce         = time.Second
	DefaultBlockSize             = 4096
	DefaultMaxFileBytes          = 64 << 20
	DefaultDialTimeout           = 30 * time.Second
	DefaultTombstoneTTL          = 30 * 24 * time.Hour
	DefaultDiscoveryConcurrency  = 32
	DefaultPullStreamConcurrency = 8
	DefaultHeartbeatInterval     = 20 * time.Second
	maxParallelNotifies          = 16
)

type Config struct {
	// Dir is the directory to synchronize (required).
	Dir string
	// StateDir holds the index and, when NetMode is NetModeTSNet, tsnet state.
	// Defaults to Dir/.tailsync.
	StateDir string
	// Hostname is the protocol / tsnet node name.
	//   - NetModeTSNet: advertised tsnet hostname (default tailsync-<os-hostname>).
	//   - NetModeHost: always overwritten from LocalAPI Self (MagicDNS → HostName →
	//     StableID); any configured value is ignored for protocol identity.
	//   - NetModePlain: wire-protocol node id when set.
	Hostname string
	// Port is the UDP port for QUIC peer sessions over the tailnet (or localhost in plain mode).
	Port int
	// AuthKey is an optional Tailscale auth key for NetModeTSNet
	// (else interactive login / existing tsnet state). Unused in host mode.
	AuthKey string
	// ScanInterval is the safety-net full rescan period. When filesystem
	// watching is active, local edits are reconciled via debounced FS events;
	// this interval still walks the tree to catch missed events.
	ScanInterval time.Duration
	// SyncInterval is the backup peer pull period for catch-up (offline peers,
	// missed notifies). Local index changes fan out best-effort notifies; peers
	// pull on their own. Correctness does not depend on notify delivery.
	SyncInterval time.Duration
	// WatchDebounce is how long to wait after an FS event before reconciling
	// (0 = DefaultWatchDebounce). Ignored when DisableWatch is set or watch
	// fails to start.
	WatchDebounce time.Duration
	// DisableWatch skips filesystem watching and relies on ScanInterval only.
	// Useful in tests and on platforms where watching is unavailable.
	DisableWatch bool
	BlockSize    int
	// MaxFileBytes rejects local files larger than this for serve/pull (0 = default).
	MaxFileBytes int64
	// DialTimeout is the max wait for an outbound peer QUIC dial+handshake
	// during discovery (0 = DefaultDialTimeout).
	DialTimeout time.Duration
	// DiscoveryConcurrency caps concurrent discovery dials (0 = default 32).
	// The semaphore is in-flight only (released before backoff sleep).
	DiscoveryConcurrency int
	// PullStreamConcurrency caps concurrent content pull streams across all
	// peers (0 = default 8). Separate from discovery concurrency.
	PullStreamConcurrency int
	// HeartbeatInterval is the app-level ping period on each peer session
	// (0 = DefaultHeartbeatInterval). QUIC also has its own keep-alive.
	HeartbeatInterval time.Duration
	// TombstoneTTL drops old deletion tombstones from the index (0 = DefaultTombstoneTTL).
	TombstoneTTL time.Duration
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// NetMode selects networking: host (default), tsnet, or plain. See NetMode constants.
	NetMode NetMode
	// ListenHost is used when NetMode is NetModePlain (default 127.0.0.1).
	ListenHost string
	// Peers is an optional explicit list of peer addresses (host:port) for tests
	// and overrides. When empty, discovery uses mesh trust on Online status
	// peers: untagged Self → same UserID; tagged Self → peer must carry MeshTag
	// (excludes self, sharees, Mullvad, and identity mismatches). When set,
	// status discovery is skipped (test determinism), but host/tsnet handshakes
	// still enforce WhoIs + the same trust policy. Soft dial failures and
	// backoff handle nodes that are Online but not running tailsync.
	Peers []string
	// MeshTag is the ACL tag peers must share when this machine is tagged
	// (for example "tag:tailsync"). Required at listen when Self is tagged
	// and must appear on Self. Must be empty when Self is untagged. Non-empty
	// values are trimmed, lowercased, and checked with Tailscale's tag rules
	// at [New] (tag:<letter…>, letters/digits/dashes only).
	MeshTag string
	// OnReady, if non-nil, is called once after the daemon is listening and before
	// the main loop. Used by library hosts so Start/lifecycle wrappers can wait
	// for listen success or a fast failure. Must not block indefinitely.
	OnReady func()
	// OnAuthURL, if non-nil, is called when interactive Tailscale login is needed
	// during NetModeTSNet bring-up and an auth/login URL is available (for example
	// browser login when AuthKey is empty and no enrolled tsnet state exists).
	// Invoked from a background goroutine while Up is still waiting. Called at
	// most once per distinct URL per listen attempt. Must return quickly.
	// Not used for host or plain modes. Never receives AuthKey material.
	OnAuthURL func(url string)
	// AfterReconcile, if non-nil, is called after each successful reconcile with
	// whether peer-visible local index content changed.
	//
	// Unstable / test-only: not a supported production API; may change or be
	// removed without notice. Must return quickly and must not call back into
	// the daemon.
	AfterReconcile func(changed bool)
	// AfterSyncPeers, if non-nil, is called after each pullPeers batch completes
	// (including empty peer lists).
	//
	// Unstable / test-only: not a supported production API; may change or be
	// removed without notice. Must return quickly and must not call back into
	// the daemon.
	AfterSyncPeers func()
	// AfterNotify, if non-nil, is called when scheduleNotify actually schedules
	// at least one notify goroutine (not when deduped or no candidates; not
	// after each peer dial finishes).
	//
	// Unstable / test-only: not a supported production API; may change or be
	// removed without notice. Must return quickly and must not call back into
	// the daemon.
	AfterNotify func()
}

type Daemon struct {
	cfg     Config
	log     *slog.Logger
	idx     *index.Index
	server  *tsnet.Server
	local   *local.Client
	mesh    *peer.Manager
	quicTLS *tls.Config
	root    *os.Root

	syncMu sync.Mutex

	injectNetChange atomic.Pointer[func()]

	meshGate atomic.Pointer[meshGate]

	streamWG sync.WaitGroup
	notifyWG sync.WaitGroup
	pullWG   sync.WaitGroup

	nodeID string

	appliesSinceSave int

	pullSem  semaphore
	serveSem semaphore

	notifySeen *notifyTracker
	needPull   signal
}

// InjectNetworkChange signals tsnet's netmon that host connectivity changed
// (Android ConnectivityManager updates). No-op when not in tsnet mode, before
// Up succeeds, or after network backend teardown. Safe concurrent with [Daemon.Run]
// and Run shutdown (context cancel).
func (d *Daemon) InjectNetworkChange() {
	if d == nil {
		return
	}
	if f := d.injectNetChange.Load(); f != nil {
		(*f)()
	}
}

func (d *Daemon) setInjectNetChange(f func()) {
	if f == nil {
		d.injectNetChange.Store(nil)
		return
	}
	d.injectNetChange.Store(&f)
}

func New(cfg Config) (*Daemon, error) {
	if cfg.Dir == "" {
		return nil, fmt.Errorf("sync directory is required")
	}
	abs, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("resolve dir: %w", err)
	}
	cfg.Dir = abs

	if cfg.StateDir == "" {
		cfg.StateDir = filepath.Join(cfg.Dir, ".tailsync")
	} else {
		cfg.StateDir, err = filepath.Abs(cfg.StateDir)
		if err != nil {
			return nil, fmt.Errorf("resolve state dir: %w", err)
		}
	}
	if cfg.Hostname == "" && cfg.NetMode != NetModeHost {
		host, _ := os.Hostname()
		if host == "" {
			host = "tailsync"
		}
		if cfg.NetMode == NetModeTSNet {
			cfg.Hostname = "tailsync-" + host
		} else {
			cfg.Hostname = host
		}
	}
	cfg.Port = cmp.Or(cfg.Port, DefaultPort)
	cfg.ScanInterval = positive(cfg.ScanInterval, DefaultScanInterval)
	cfg.SyncInterval = positive(cfg.SyncInterval, DefaultSyncInterval)
	cfg.WatchDebounce = positive(cfg.WatchDebounce, DefaultWatchDebounce)
	cfg.BlockSize = positive(cfg.BlockSize, DefaultBlockSize)
	cfg.MaxFileBytes = positive(cfg.MaxFileBytes, DefaultMaxFileBytes)
	cfg.DialTimeout = positive(cfg.DialTimeout, DefaultDialTimeout)
	cfg.DiscoveryConcurrency = positive(cfg.DiscoveryConcurrency, DefaultDiscoveryConcurrency)
	cfg.PullStreamConcurrency = positive(cfg.PullStreamConcurrency, DefaultPullStreamConcurrency)
	cfg.HeartbeatInterval = positive(cfg.HeartbeatInterval, DefaultHeartbeatInterval)
	cfg.TombstoneTTL = positive(cfg.TombstoneTTL, DefaultTombstoneTTL)
	cfg.ListenHost = cmp.Or(cfg.ListenHost, "127.0.0.1")
	cfg.MeshTag, err = parseMeshTag(cfg.MeshTag)
	if err != nil {
		return nil, err
	}

	quicTLS, err := peer.ServerTLS()
	if err != nil {
		return nil, err
	}

	return &Daemon{
		cfg:        cfg,
		log:        cmp.Or(cfg.Logger, slog.Default()),
		quicTLS:    quicTLS,
		pullSem:    make(chan struct{}, cfg.PullStreamConcurrency),
		serveSem:   make(chan struct{}, cfg.PullStreamConcurrency),
		notifySeen: newNotifyTracker(),
		needPull:   newSignal(),
	}, nil
}

func positive[T int | int64 | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

func fileMode(mode os.FileMode) os.FileMode {
	if mode == 0 {
		return 0o644
	}
	return mode
}
