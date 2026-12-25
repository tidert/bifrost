package utils

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

func dialTimeoutFor(t *testing.T, read time.Duration) time.Duration {
	t.Helper()
	var got time.Duration
	client := configureDialer(&fasthttp.Client{ReadTimeout: read}, false,
		func(context.Context, string, string) ([]net.IP, error) { return []net.IP{net.ParseIP("93.184.216.34")}, nil },
		func(d *net.Dialer, _, _ string) (net.Conn, error) { got = d.Timeout; return nil, errors.New("not dialing in a test") })
	_, _ = client.Dial("provider.example:443")
	return got
}

func TestSetConnectTimeout_BoundsTheConnectionApartFromTheAnswer(t *testing.T) {
	t.Cleanup(func() { SetConnectTimeout(0) })
	if got := dialTimeoutFor(t, 300*time.Second); got != 300*time.Second {
		t.Fatalf("without a connect timeout the dial keeps the request timeout, got %s", got)
	}
	SetConnectTimeout(5 * time.Second)
	if got := dialTimeoutFor(t, 300*time.Second); got != 5*time.Second {
		t.Fatalf("dial timeout %s, want 5s", got)
	}
	if got := dialTimeoutFor(t, 2*time.Second); got != 2*time.Second {
		t.Fatalf("a shorter request timeout still wins, got %s", got)
	}
	if got := dialTimeoutFor(t, 0); got != 5*time.Second {
		t.Fatalf("with no request timeout the connect timeout applies, got %s", got)
	}
}

func TestSetConnectTimeout_AProviderThatNeverAcceptsFailsAtTheConnectTimeout(t *testing.T) {
	t.Cleanup(func() { SetConnectTimeout(0) })
	SetConnectTimeout(300 * time.Millisecond)
	client := configureDialer(&fasthttp.Client{ReadTimeout: time.Minute}, true,
		func(context.Context, string, string) ([]net.IP, error) { return []net.IP{net.ParseIP("10.255.255.1")}, nil },
		(*net.Dialer).Dial)
	start := time.Now()
	_, err := client.Dial("10.255.255.1:81")
	if err == nil {
		t.Skip("this network answers 10.255.255.1")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("dial gave up after %s, want about 300ms", took)
	}
}
