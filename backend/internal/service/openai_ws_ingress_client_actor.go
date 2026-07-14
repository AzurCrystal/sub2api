package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/tidwall/gjson"
)

const openAIWSIngressClientQueueSize = 1

var (
	openAIWSIngressClientPingInterval   = 30 * time.Second
	openAIWSIngressClientPingTimeout    = 10 * time.Second
	openAIWSIngressUpstreamPingInterval = 30 * time.Second
	openAIWSIngressUpstreamPingTimeout  = 10 * time.Second
	openAIWSIngressUpstreamDrainLimit   = 30 * time.Second
)

type openAIWSIngressClientFrame struct {
	messageType coderws.MessageType
	payload     []byte
}

type openAIWSIngressClientEvent struct {
	err          error
	disconnected bool
}

type openAIWSIngressUpstreamReadResult struct {
	payload []byte
	err     error
}

// openAIWSIngressUpstreamActor is the only reader for an ingress session's
// upstream socket. A cancelled coder/websocket Read closes the connection, so
// the reader must outlive individual downstream waits and drain the same Read
// after the downstream disconnects.
type openAIWSIngressUpstreamActor struct {
	ctx    context.Context
	cancel context.CancelFunc
	lease  *openAIWSConnLease

	results chan openAIWSIngressUpstreamReadResult
	start   sync.Once
	wg      sync.WaitGroup
}

func newOpenAIWSIngressUpstreamActor(parent context.Context, lease *openAIWSConnLease) *openAIWSIngressUpstreamActor {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	return &openAIWSIngressUpstreamActor{
		ctx:     ctx,
		cancel:  cancel,
		lease:   lease,
		results: make(chan openAIWSIngressUpstreamReadResult, 1),
	}
}

func (a *openAIWSIngressUpstreamActor) Start() {
	if a == nil {
		return
	}
	a.start.Do(func() {
		a.wg.Add(1)
		go a.readLoop()
		if openAIWSIngressUpstreamPingInterval > 0 && openAIWSIngressUpstreamPingTimeout > 0 {
			a.wg.Add(1)
			go a.pingLoop()
		}
	})
}

func (a *openAIWSIngressUpstreamActor) Stop() {
	if a == nil {
		return
	}
	a.cancel()
	a.wg.Wait()
}

func (a *openAIWSIngressUpstreamActor) Results() <-chan openAIWSIngressUpstreamReadResult {
	if a == nil {
		return nil
	}
	return a.results
}

func (a *openAIWSIngressUpstreamActor) Next(ctx context.Context, timeout time.Duration) ([]byte, error) {
	if a == nil {
		return nil, errors.New("websocket ingress upstream actor is nil")
	}
	var timer *time.Timer
	var timeoutCh <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		timeoutCh = timer.C
		defer timer.Stop()
	}
	select {
	case result := <-a.results:
		return result.payload, result.err
	case <-timeoutCh:
		return nil, context.DeadlineExceeded
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-a.ctx.Done():
		return nil, a.ctx.Err()
	}
}

func (a *openAIWSIngressUpstreamActor) readLoop() {
	defer a.wg.Done()
	if a.lease == nil {
		a.publishResult(openAIWSIngressUpstreamReadResult{err: errors.New("upstream websocket lease is nil")})
		return
	}
	for {
		payload, err := a.lease.ReadMessageContext(a.ctx)
		if !a.publishResult(openAIWSIngressUpstreamReadResult{payload: payload, err: err}) {
			return
		}
		if err != nil {
			return
		}
	}
}

func (a *openAIWSIngressUpstreamActor) pingLoop() {
	defer a.wg.Done()
	ticker := time.NewTicker(openAIWSIngressUpstreamPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := a.lease.PingWithTimeout(openAIWSIngressUpstreamPingTimeout); err != nil {
				// Eviction closes the socket and wakes the permanent reader. The
				// reader publishes the ordered terminal error after any data that
				// was already received.
				a.lease.MarkBroken()
				return
			}
		case <-a.ctx.Done():
			return
		}
	}
}

func (a *openAIWSIngressUpstreamActor) publishResult(result openAIWSIngressUpstreamReadResult) bool {
	select {
	case a.results <- result:
		return true
	case <-a.ctx.Done():
		return false
	}
}

// openAIWSIngressClientActor is the only reader for a downstream ingress
// socket. Keeping a reader alive lets coder/websocket process Ping/Pong/Close
// control frames while an upstream turn is active. Data frames are bounded to
// one pending turn and a second in-flight response.create is rejected.
type openAIWSIngressClientActor struct {
	ctx    context.Context
	cancel context.CancelFunc
	conn   *coderws.Conn

	frames chan openAIWSIngressClientFrame
	events chan openAIWSIngressClientEvent

	active  atomic.Bool
	pending atomic.Bool
	signal  sync.Once
	start   sync.Once
	wg      sync.WaitGroup
}

func newOpenAIWSIngressClientActor(parent context.Context, conn *coderws.Conn) *openAIWSIngressClientActor {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	return &openAIWSIngressClientActor{
		ctx:    ctx,
		cancel: cancel,
		conn:   conn,
		frames: make(chan openAIWSIngressClientFrame, openAIWSIngressClientQueueSize),
		events: make(chan openAIWSIngressClientEvent, 1),
	}
}

func (a *openAIWSIngressClientActor) Start(initialTurnActive bool) {
	if a == nil {
		return
	}
	a.start.Do(func() {
		a.active.Store(initialTurnActive)
		a.wg.Add(1)
		go a.readLoop()
		if openAIWSIngressClientPingInterval > 0 && openAIWSIngressClientPingTimeout > 0 {
			a.wg.Add(1)
			go a.pingLoop()
		}
	})
}

func (a *openAIWSIngressClientActor) Stop() {
	if a == nil {
		return
	}
	a.cancel()
	a.wg.Wait()
}

func (a *openAIWSIngressClientActor) BeginTurn() error {
	if a == nil {
		return errors.New("websocket ingress client actor is nil")
	}
	if !a.active.CompareAndSwap(false, true) {
		return NewOpenAIWSClientCloseError(
			coderws.StatusPolicyViolation,
			"only one response may be in flight per websocket connection",
			nil,
		)
	}
	a.pending.Store(false)
	return nil
}

func (a *openAIWSIngressClientActor) EndTurn() {
	if a != nil {
		a.active.Store(false)
	}
}

func (a *openAIWSIngressClientActor) Events() <-chan openAIWSIngressClientEvent {
	if a == nil {
		return nil
	}
	return a.events
}

// readOpenAIWSIngressUpstream waits for one message from the permanent upstream
// reader while also observing downstream Close/protocol violations. It never
// cancels an in-flight upstream Read; doing so would close coder/websocket and
// make a post-disconnect usage drain impossible.
func readOpenAIWSIngressUpstream(
	ctx context.Context,
	upstreamActor *openAIWSIngressUpstreamActor,
	clientActor *openAIWSIngressClientActor,
	timeout time.Duration,
) ([]byte, *openAIWSIngressClientEvent, error) {
	if upstreamActor == nil {
		return nil, nil, errors.New("websocket ingress upstream actor is nil")
	}
	var timer *time.Timer
	var timeoutCh <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		timeoutCh = timer.C
		defer timer.Stop()
	}
	select {
	case result := <-upstreamActor.Results():
		return result.payload, nil, result.err
	case event := <-clientActor.Events():
		return nil, &event, nil
	case <-timeoutCh:
		return nil, nil, context.DeadlineExceeded
	case <-ctx.Done():
		// An upgraded HTTP request context commonly ends with the downstream
		// transport. Treat it as a disconnect signal so the permanent upstream
		// reader can finish the bounded terminal/usage drain.
		event := openAIWSIngressClientEvent{err: ctx.Err(), disconnected: true}
		return nil, &event, nil
	}
}

func (a *openAIWSIngressClientActor) Next(ctx context.Context) (openAIWSIngressClientFrame, error) {
	if a == nil {
		return openAIWSIngressClientFrame{}, errors.New("websocket ingress client actor is nil")
	}
	select {
	case event := <-a.events:
		return openAIWSIngressClientFrame{}, event.err
	default:
	}
	select {
	case event := <-a.events:
		return openAIWSIngressClientFrame{}, event.err
	case frame := <-a.frames:
		if err := a.BeginTurn(); err != nil {
			return openAIWSIngressClientFrame{}, err
		}
		return frame, nil
	case <-ctx.Done():
		return openAIWSIngressClientFrame{}, ctx.Err()
	case <-a.ctx.Done():
		return openAIWSIngressClientFrame{}, a.ctx.Err()
	}
}

func (a *openAIWSIngressClientActor) readLoop() {
	defer a.wg.Done()
	// A peer close is the natural owner of actor shutdown. Cancelling here is
	// safe because Read has already returned, and it stops the ping goroutine
	// without racing the caller's typed close frame.
	defer a.cancel()
	if a.conn == nil {
		a.publish(errors.New("websocket ingress client connection is nil"), false)
		return
	}
	for {
		messageType, payload, err := a.conn.Read(a.ctx)
		if err != nil {
			if a.ctx.Err() != nil {
				return
			}
			a.publish(err, isOpenAIWSClientDisconnectError(err))
			return
		}
		if messageType != coderws.MessageText && messageType != coderws.MessageBinary {
			a.publish(NewOpenAIWSClientCloseError(
				coderws.StatusPolicyViolation,
				fmt.Sprintf("unsupported websocket client message type: %s", messageType.String()),
				nil,
			), false)
			return
		}
		if a.active.Load() {
			code := "websocket_message_while_response_in_flight"
			message := "client messages are not supported while a response is in flight"
			if gjson.GetBytes(payload, "type").String() == "response.create" {
				code = "websocket_concurrent_response_not_supported"
				message = "only one response may be in flight per websocket connection"
			}
			a.publish(newOpenAIWSIngressProtocolError(code, message), false)
			return
		}
		if !a.pending.CompareAndSwap(false, true) {
			a.publish(newOpenAIWSIngressProtocolError(
				"websocket_concurrent_response_not_supported",
				"only one response may be pending per websocket connection",
			), false)
			return
		}
		frame := openAIWSIngressClientFrame{
			messageType: messageType,
			payload:     append([]byte(nil), payload...),
		}
		select {
		case a.frames <- frame:
		case <-a.ctx.Done():
			return
		}
	}
}

func (a *openAIWSIngressClientActor) pingLoop() {
	defer a.wg.Done()
	ticker := time.NewTicker(openAIWSIngressClientPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(a.ctx, openAIWSIngressClientPingTimeout)
			err := a.conn.Ping(pingCtx)
			cancel()
			if err != nil {
				if a.ctx.Err() == nil {
					a.publish(err, true)
				}
				return
			}
		case <-a.ctx.Done():
			return
		}
	}
}

func (a *openAIWSIngressClientActor) publish(err error, disconnected bool) {
	if a == nil || err == nil {
		return
	}
	a.signal.Do(func() {
		a.events <- openAIWSIngressClientEvent{err: err, disconnected: disconnected}
	})
}

func newOpenAIWSIngressProtocolError(code, message string) error {
	return &openAIWSIngressProtocolError{code: code, message: message}
}

type openAIWSIngressProtocolError struct {
	code    string
	message string
}

func (e *openAIWSIngressProtocolError) Error() string {
	if e == nil {
		return ""
	}
	return e.message
}
