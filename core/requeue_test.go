package bifrost

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestUpdateProvider_CallsInFlightDuringAResizeAllReachTheProvider(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer server.Close()

	const p = schemas.ModelProvider("resize-openai")
	account := NewMockAccount()
	account.AddProviderWithBaseURL(p, 2, 8, server.URL)
	account.configs[p].NetworkConfig.MaxRetries = 0
	account.SetCustomProviderConfig(p, &schemas.CustomProviderConfig{BaseProviderType: schemas.OpenAI})
	account.SetKeysForProvider(p, []schemas.Key{{ID: "k", Value: *schemas.NewSecretVar("sk"), Models: schemas.WhiteList{"*"}, Weight: 100}})
	client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, Logger: NewDefaultLogger(schemas.LogLevelError)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()

	stop := make(chan struct{})
	var calls, failed atomic.Int64
	var firstErr atomic.Value
	var wg sync.WaitGroup
	for range 256 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(30*time.Second))
				_, bErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
					Provider: p, Model: "m",
					Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: Ptr("hi")}}},
				})
				calls.Add(1)
				if bErr != nil {
					failed.Add(1)
					if bErr.Error != nil {
						firstErr.CompareAndSwap(nil, bErr.Error.Message)
					}
				}
			}
		}()
	}
	for i := range 200 {
		account.UpdateProviderConfig(p, 2+(i%2)*2, 8)
		if err := client.UpdateProvider(p); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if failed.Load() > 0 {
		msg, _ := firstErr.Load().(string)
		t.Fatalf("%d of %d calls failed while the provider was resized 200 times, first: %s", failed.Load(), calls.Load(), strings.TrimSpace(msg))
	}
	t.Logf("%d calls, none failed, across 200 resizes", calls.Load())
}

func newTestQueue(size int) *ProviderQueue {
	return &ProviderQueue{queue: make(chan *ChannelMessage, size), done: make(chan struct{})}
}

func chatMessage(p schemas.ModelProvider) *ChannelMessage {
	return &ChannelMessage{
		BifrostRequest: schemas.BifrostRequest{ChatRequest: &schemas.BifrostChatRequest{Provider: p, Model: "m"}},
		Context:        schemas.NewBifrostContext(context.Background(), schemas.NoDeadline),
		Err:            make(chan schemas.BifrostError, 1),
	}
}

func TestEnqueue_ACallWaitingOnAQueueThatClosesGoesToItsSuccessor(t *testing.T) {
	const p = schemas.ModelProvider("p")
	b := &Bifrost{}
	oldPq, newPq := newTestQueue(1), newTestQueue(4)
	oldPq.queue <- chatMessage(p)
	b.requestQueues.Store(p, oldPq)

	msg := chatMessage(p)
	outcome := make(chan enqueueOutcome, 1)
	go func() { outcome <- b.enqueueOrFollow(context.Background(), p, oldPq, msg) }()
	time.Sleep(20 * time.Millisecond)
	b.requestQueues.Store(p, newPq)
	oldPq.signalClosing()

	select {
	case got := <-outcome:
		if got != enqueued {
			t.Fatalf("outcome %d, want the call queued on the new queue", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call never left the closed queue")
	}
	if len(newPq.queue) != 1 || <-newPq.queue != msg {
		t.Fatal("the call is not on the new queue")
	}
}

func TestDrainClosedQueue_CallsLeftInAClosedQueueGoToItsSuccessor(t *testing.T) {
	const p = schemas.ModelProvider("p")
	b := &Bifrost{}
	oldPq, newPq := newTestQueue(4), newTestQueue(4)
	a, c := chatMessage(p), chatMessage(p)
	oldPq.queue <- a
	oldPq.queue <- c
	b.requestQueues.Store(p, newPq)
	oldPq.signalClosing()

	b.drainClosedQueue(oldPq)

	if len(newPq.queue) != 2 || <-newPq.queue != a || <-newPq.queue != c {
		t.Fatal("the calls left in the closed queue did not reach the new one, in order")
	}
}
