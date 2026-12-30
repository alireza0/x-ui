package controller

import (
	"net"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

// loginLimiter throttles password guessing against POST /login: after
// maxFailures failed attempts for the same (client IP, username) pair inside
// window, further attempts are rejected until the failures age out — even
// with the correct password. A successful login clears the pair's failures.
//
// The client IP is taken from the TCP peer (RemoteAddr), never from
// X-Forwarded-For: that header is attacker-controlled when the panel is
// exposed directly, so keying on it would let an attacker rotate the header
// to bypass the limit (getRemoteIp trusts it, which is why it is not used
// here). Behind a reverse proxy every client shares the proxy's IP; the
// username half of the key still separates accounts, and the limit is
// per account, so one attacked account does not lock out the others.
type loginLimiter struct {
	mu          sync.Mutex
	failures    map[string][]time.Time
	maxFailures int
	window      time.Duration
	now         func() time.Time
}

func newLoginLimiter(maxFailures int, window time.Duration) *loginLimiter {
	return &loginLimiter{
		failures:    make(map[string][]time.Time),
		maxFailures: maxFailures,
		window:      window,
		now:         time.Now,
	}
}

func loginLimitKey(ip, username string) string {
	return ip + "\x00" + username
}

// remoteAddrIP is the IP of the direct TCP peer, ignoring proxy headers.
func remoteAddrIP(c *gin.Context) string {
	ip, _, err := net.SplitHostPort(c.Request.RemoteAddr)
	if err != nil {
		return c.Request.RemoteAddr
	}
	return ip
}

// allowed reports whether another login attempt may proceed for key.
func (l *loginLimiter) allowed(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.pruneLocked(key, l.now())) < l.maxFailures
}

// recordFailure counts one failed attempt for key.
func (l *loginLimiter) recordFailure(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.failures[key] = append(l.pruneLocked(key, now), now)
	// Bound memory under an attack spraying many usernames: sweep expired
	// entries once the map grows large.
	if len(l.failures) > 4096 {
		for k := range l.failures {
			l.pruneLocked(k, now)
		}
	}
}

// recordSuccess clears the failures for key after a successful login.
func (l *loginLimiter) recordSuccess(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.failures, key)
}

// pruneLocked drops key's failures older than the window and returns the rest.
func (l *loginLimiter) pruneLocked(key string, now time.Time) []time.Time {
	attempts := l.failures[key]
	cutoff := now.Add(-l.window)
	kept := attempts[:0]
	for _, at := range attempts {
		if at.After(cutoff) {
			kept = append(kept, at)
		}
	}
	if len(kept) == 0 {
		delete(l.failures, key)
		return nil
	}
	l.failures[key] = kept
	return kept
}
