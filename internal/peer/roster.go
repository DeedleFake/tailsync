package peer

import (
	"maps"
	"slices"
	"sync"
)

type Roster struct {
	mu       sync.Mutex
	sessions map[string]*Session
}

func NewRoster() *Roster {
	return &Roster{sessions: make(map[string]*Session)}
}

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

func (r *Roster) Get(nodeID string) *Session {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.sessions[nodeID]
	if s == nil || s.Closed() {
		return nil
	}
	return s
}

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

func (r *Roster) Install(sess *Session) bool {
	if sess.nodeID == "" {
		return false
	}
	r.mu.Lock()
	cur := r.sessions[sess.nodeID]
	if cur != nil && cur.Healthy() && !preferNewSession(sess, cur) {
		r.mu.Unlock()
		return false
	}
	r.sessions[sess.nodeID] = sess
	r.mu.Unlock()
	if cur != nil {
		cur.setOnClose(nil)
		cur.Close()
	}
	return true
}

func PreferredDialer(localID, remoteID string) string {
	return min(localID, remoteID)
}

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

func (r *Roster) RemoveIfCurrent(sess *Session) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessions[sess.nodeID] == sess {
		delete(r.sessions, sess.nodeID)
		return true
	}
	return false
}

func (r *Roster) CloseAll() {
	r.mu.Lock()
	all := slices.Collect(maps.Values(r.sessions))
	clear(r.sessions)
	r.mu.Unlock()
	for _, s := range all {
		s.Close()
	}
}
