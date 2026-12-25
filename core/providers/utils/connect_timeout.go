package utils

import (
	"sync/atomic"
	"time"
)

var connectTimeout atomic.Int64

// SetConnectTimeout bounds how long a provider client may take to resolve and
// connect to a provider, apart from how long it may wait for the answer. Zero
// keeps the request timeout for both, which is the default.
func SetConnectTimeout(d time.Duration) {
	if d < 0 {
		d = 0
	}
	connectTimeout.Store(int64(d))
}

func connectLimit(request time.Duration) time.Duration {
	c := time.Duration(connectTimeout.Load())
	if c > 0 && (request <= 0 || c < request) {
		return c
	}
	return request
}
