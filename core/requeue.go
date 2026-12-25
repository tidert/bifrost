package bifrost

import (
	"context"

	"github.com/maximhq/bifrost/core/schemas"
)

type enqueueOutcome int

const (
	enqueued enqueueOutcome = iota
	queueClosed
	callerGone
	queueFull
)

func (bifrost *Bifrost) enqueue(ctx context.Context, pq *ProviderQueue, msg *ChannelMessage) enqueueOutcome {
	if pq.isClosing() {
		return queueClosed
	}
	select {
	case pq.queue <- msg:
		return enqueued
	case <-pq.done:
		return queueClosed
	case <-ctx.Done():
		return callerGone
	default:
	}
	if bifrost.dropExcessRequests.Load() {
		return queueFull
	}
	if pq.isClosing() {
		return queueClosed
	}
	select {
	case pq.queue <- msg:
		return enqueued
	case <-pq.done:
		return queueClosed
	case <-ctx.Done():
		return callerGone
	}
}

func (bifrost *Bifrost) nextQueue(provider schemas.ModelProvider, pq *ProviderQueue) *ProviderQueue {
	if val, ok := bifrost.requestQueues.Load(provider); ok {
		if next := val.(*ProviderQueue); next != pq && !next.isClosing() {
			return next
		}
	}
	return nil
}

func (bifrost *Bifrost) moveToQueue(msg *ChannelMessage, to *ProviderQueue) bool {
	var gone <-chan struct{}
	if msg.Context != nil {
		gone = msg.Context.Done()
	}
	select {
	case to.queue <- msg:
		return true
	case <-gone:
		bifrost.endQueueWaitSpan(msg)
		return false
	case <-to.done:
		bifrost.endQueueWaitSpan(msg)
		prov, mod, _ := msg.BifrostRequest.GetRequestFields()
		bifrost.sendWorkerError(msg, schemas.BifrostError{
			Error: &schemas.ErrorField{Message: "provider is shutting down"},
			ExtraFields: schemas.BifrostErrorExtraFields{
				RequestType:            msg.RequestType,
				Provider:               prov,
				OriginalModelRequested: mod,
			},
		})
		return false
	}
}

func (bifrost *Bifrost) enqueueOrFollow(ctx context.Context, provider schemas.ModelProvider, pq *ProviderQueue, msg *ChannelMessage) enqueueOutcome {
	for {
		outcome := bifrost.enqueue(ctx, pq, msg)
		if outcome != queueClosed {
			return outcome
		}
		next := bifrost.nextQueue(provider, pq)
		if next == nil {
			return queueClosed
		}
		pq = next
	}
}

func (bifrost *Bifrost) drainClosedQueue(pq *ProviderQueue) {
	for {
		select {
		case r := <-pq.queue:
			provKey, mod, _ := r.GetRequestFields()
			if next := bifrost.nextQueue(provKey, pq); next != nil {
				bifrost.moveToQueue(r, next)
				continue
			}
			bifrost.endQueueWaitSpan(r)
			bifrost.sendWorkerError(r, schemas.BifrostError{
				Error: &schemas.ErrorField{Message: "provider is shutting down"},
				ExtraFields: schemas.BifrostErrorExtraFields{
					RequestType:            r.RequestType,
					Provider:               provKey,
					OriginalModelRequested: mod,
				},
			})
		default:
			return
		}
	}
}
