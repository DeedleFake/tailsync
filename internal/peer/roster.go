package peer

import (
	"maps"
	"slices"
	"sync"
)

// Roster maps nodeID → at most one live Session. Concurrent dials and accepts
// are coordinated with deterministic node-ID race rules.
type Roster struct {
	mu       sync.Mutex
	sessions map[string]*Session
}

// NewRoster returns an empty roster.
func NewRoster() *Roster {
	return &Roster{sessions: make(map[string]*Session)}
}

// Healthy returns the healthy sessions.
func (r *Roster) Healthy() []*Session {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*Session
	for _, s := range r.sessions {
		if s.Healthy() {
			out = append(out, s)
		}
	}
	return out
}

// Get returns the live session for nodeID, or nil.
func (r *Roster) Get(nodeID string) *Session {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.sessions[nodeID]
	if s == nil || s.Closed() {
		return nil
	}
	return s
}

// HasAddr reports whether a healthy session uses dial address addr.
func (r *Roster) HasAddr(addr string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.sessions {
		if s.Healthy() && s.addr == addr {
			return true
		}
	}
	return false
}

// Install attempts to register sess for its NodeID.
//
// Rules:
//   - No existing → accept
//   - Existing unhealthy (or closed) → replace (discard old)
//   - Existing healthy → reject new (AlreadyConnected), unless simultaneous-dial
//     race: keep the connection initiated by the lexicographically smaller node ID
//
// On replace, the caller must Close the returned old session.
func (r *Roster) Install(sess *Session) (ok bool, old *Session) {
	if sess.nodeID == "" {
		return false, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.sessions[sess.nodeID]
	if cur != nil && cur.Healthy() && !preferNewSession(sess, cur) {
		return false, nil
	}
	r.sessions[sess.nodeID] = sess
	return true, cur
}

// PreferredDialer returns the node ID that should initiate the connection
// between local and remote (lexicographically smaller). Shared by inbound
// decide and simultaneous-dial race resolution so the rule cannot drift.
func PreferredDialer(localID, remoteID string) string {
	return min(localID, remoteID)
}

// preferNewSession reports whether newS should replace cur when both claim the
// same peer. Prefer the connection dialed by the smaller node ID (consistent on
// both sides). If dialer roles match, keep existing.
func preferNewSession(newS, cur *Session) bool {
	if newS.localID == "" || newS.nodeID == "" {
		return false
	}
	preferred := PreferredDialer(newS.localID, newS.nodeID)
	return dialerNodeID(newS) == preferred && dialerNodeID(cur) != preferred
}

func dialerNodeID(s *Session) string {
	if s.dialer {
		return s.localID
	}
	return s.nodeID
}

// RemoveIfCurrent removes sess only if it is still the mapped session.
func (r *Roster) RemoveIfCurrent(sess *Session) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessions[sess.nodeID] == sess {
		delete(r.sessions, sess.nodeID)
		return true
	}
	return false
}

// CloseAll closes and clears every session.
func (r *Roster) CloseAll() {
	r.mu.Lock()
	all := slices.Collect(maps.Values(r.sessions))
	clear(r.sessions)
	r.mu.Unlock()
	for _, s := range all {
		s.Close()
	}
}
