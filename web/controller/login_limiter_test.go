package controller

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func testLimiter() (*loginLimiter, *time.Time) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	l := newLoginLimiter(5, 5*time.Minute)
	l.now = func() time.Time { return now }
	return l, &now
}

func TestLoginLimiterBlocksAfterFiveFailures(t *testing.T) {
	l, _ := testLimiter()
	key := loginLimitKey("203.0.113.7", "admin")
	for i := 0; i < 5; i++ {
		if !l.allowed(key) {
			t.Fatalf("attempt %d should be allowed", i+1)
		}
		l.recordFailure(key)
	}
	if l.allowed(key) {
		t.Fatal("6th attempt should be blocked after 5 failures")
	}
}

func TestLoginLimiterSuccessClearsFailures(t *testing.T) {
	l, _ := testLimiter()
	key := loginLimitKey("203.0.113.7", "admin")
	for i := 0; i < 4; i++ {
		l.recordFailure(key)
	}
	l.recordSuccess(key)
	for i := 0; i < 5; i++ {
		if !l.allowed(key) {
			t.Fatalf("attempt %d after success should be allowed", i+1)
		}
		l.recordFailure(key)
	}
	if l.allowed(key) {
		t.Fatal("should block again after 5 new failures")
	}
}

func TestLoginLimiterFailuresExpire(t *testing.T) {
	l, now := testLimiter()
	key := loginLimitKey("203.0.113.7", "admin")
	for i := 0; i < 5; i++ {
		l.recordFailure(key)
	}
	if l.allowed(key) {
		t.Fatal("should be blocked inside the window")
	}
	*now = now.Add(5*time.Minute + time.Second)
	if !l.allowed(key) {
		t.Fatal("should be allowed again after the window expires")
	}
	if len(l.failures) != 0 {
		t.Fatalf("expired entries should be cleaned up, %d left", len(l.failures))
	}
}

func TestLoginLimiterOtherIPAndUserUnaffected(t *testing.T) {
	l, _ := testLimiter()
	attacker := loginLimitKey("203.0.113.7", "admin")
	for i := 0; i < 5; i++ {
		l.recordFailure(attacker)
	}
	if l.allowed(attacker) {
		t.Fatal("attacker key should be blocked")
	}
	if !l.allowed(loginLimitKey("198.51.100.9", "admin")) {
		t.Fatal("same username from another IP should be allowed")
	}
	if !l.allowed(loginLimitKey("203.0.113.7", "other")) {
		t.Fatal("another username from the same IP should be allowed")
	}
}

// The limiter keys on the TCP peer, so rotating X-Forwarded-For must not
// change the key (getRemoteIp trusts that header; remoteAddrIP must not).
func TestRemoteAddrIPIgnoresForwardedFor(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, xff := range []string{"", "1.2.3.4", "5.6.7.8, 9.10.11.12"} {
		req := httptest.NewRequest(http.MethodPost, "/login", nil)
		req.RemoteAddr = "203.0.113.7:54321"
		if xff != "" {
			req.Header.Set("X-Forwarded-For", xff)
		}
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = req
		if got := remoteAddrIP(c); got != "203.0.113.7" {
			t.Fatalf("X-Forwarded-For %q: got %q, want TCP peer 203.0.113.7", xff, got)
		}
	}
}
