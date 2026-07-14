package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestOpenAIWSIngressUpstreamActorKeepsSingleReadAcrossWaitTimeoutAndTurns(t *testing.T) {
	fake := newOpenAIWSIngressActorUpstreamConn()
	conn := newOpenAIWSConn("actor-single-reader", 1, fake, nil)
	lease := &openAIWSConnLease{conn: conn}
	actor := newOpenAIWSIngressUpstreamActor(context.Background(), lease)
	actor.Start()
	defer actor.Stop()

	require.Eventually(t, func() bool { return fake.activeReads.Load() == 1 }, time.Second, 5*time.Millisecond)
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err := actor.Next(waitCtx, 0)
	cancelWait()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, int32(1), fake.activeReads.Load(), "a per-turn wait timeout must not cancel coder/websocket.Read")

	fake.events <- []byte(`{"type":"response.completed","response":{"id":"turn-1"}}`)
	first, err := actor.Next(context.Background(), time.Second)
	require.NoError(t, err)
	require.Equal(t, "turn-1", gjson.GetBytes(first, "response.id").String())

	require.Eventually(t, func() bool { return fake.readCalls.Load() >= 2 && fake.activeReads.Load() == 1 }, time.Second, 5*time.Millisecond)
	fake.events <- []byte(`{"type":"response.completed","response":{"id":"turn-2"}}`)
	second, err := actor.Next(context.Background(), time.Second)
	require.NoError(t, err)
	require.Equal(t, "turn-2", gjson.GetBytes(second, "response.id").String())
	require.Equal(t, int32(1), fake.maxActiveReads.Load(), "one permanent actor must remain the sole upstream reader")
}

func TestOpenAIWSIngressClientActorProcessesPingWhileActiveAndIdle(t *testing.T) {
	serverConn, clientConn, cleanup := openAIWSIngressActorTestPair(t)
	defer cleanup()

	previousPingInterval := openAIWSIngressClientPingInterval
	openAIWSIngressClientPingInterval = 0
	defer func() { openAIWSIngressClientPingInterval = previousPingInterval }()

	actor := newOpenAIWSIngressClientActor(context.Background(), serverConn)
	actor.Start(true)
	defer actor.Stop()
	// coder/websocket requires an active reader on both peers for Ping/Pong
	// control frames to be processed. CloseNow in cleanup releases this reader.
	clientReadDone := make(chan error, 1)
	go func() {
		_, _, err := clientConn.Read(context.Background())
		clientReadDone <- err
	}()

	ping := func() {
		pingCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.NoError(t, clientConn.Ping(pingCtx))
	}

	ping()
	actor.EndTurn()
	ping()
}

func TestOpenAIWSIngressClientActorRejectsSecondInflightResponse(t *testing.T) {
	serverConn, clientConn, cleanup := openAIWSIngressActorTestPair(t)
	defer cleanup()

	previousPingInterval := openAIWSIngressClientPingInterval
	openAIWSIngressClientPingInterval = 0
	defer func() { openAIWSIngressClientPingInterval = previousPingInterval }()

	actor := newOpenAIWSIngressClientActor(context.Background(), serverConn)
	actor.Start(false)
	defer actor.Stop()

	write := func(payload string) {
		writeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.NoError(t, clientConn.Write(writeCtx, coderws.MessageText, []byte(payload)))
	}

	write(`{"type":"response.create","model":"gpt-5.1"}`)
	nextCtx, cancelNext := context.WithTimeout(context.Background(), time.Second)
	frame, err := actor.Next(nextCtx)
	cancelNext()
	require.NoError(t, err)
	require.Contains(t, string(frame.payload), "response.create")

	write(`{"type":"response.create","model":"gpt-5.1"}`)
	select {
	case event := <-actor.Events():
		var protocolErr *openAIWSIngressProtocolError
		require.ErrorAs(t, event.err, &protocolErr)
		require.Equal(t, "websocket_concurrent_response_not_supported", protocolErr.code)
		require.False(t, event.disconnected)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for concurrent response rejection")
	}
}

func openAIWSIngressActorTestPair(t *testing.T) (*coderws.Conn, *coderws.Conn, func()) {
	t.Helper()
	serverConnCh := make(chan *coderws.Conn, 1)
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
		<-done
		_ = conn.CloseNow()
	}))

	dialCtx, cancelDial := context.WithTimeout(context.Background(), time.Second)
	clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	cancelDial()
	require.NoError(t, err)

	var serverConn *coderws.Conn
	select {
	case serverConn = <-serverConnCh:
	case <-time.After(time.Second):
		_ = clientConn.CloseNow()
		close(done)
		server.Close()
		t.Fatal("timed out waiting for websocket server connection")
	}

	cleanup := func() {
		_ = clientConn.CloseNow()
		close(done)
		server.Close()
	}
	return serverConn, clientConn, cleanup
}

type openAIWSIngressActorUpstreamConn struct {
	events         chan []byte
	closed         chan struct{}
	readCalls      atomic.Int32
	activeReads    atomic.Int32
	maxActiveReads atomic.Int32
}

func newOpenAIWSIngressActorUpstreamConn() *openAIWSIngressActorUpstreamConn {
	return &openAIWSIngressActorUpstreamConn{
		events: make(chan []byte, 2),
		closed: make(chan struct{}),
	}
}

func (c *openAIWSIngressActorUpstreamConn) WriteJSON(context.Context, any) error { return nil }

func (c *openAIWSIngressActorUpstreamConn) ReadMessage(ctx context.Context) ([]byte, error) {
	c.readCalls.Add(1)
	active := c.activeReads.Add(1)
	for {
		maximum := c.maxActiveReads.Load()
		if active <= maximum || c.maxActiveReads.CompareAndSwap(maximum, active) {
			break
		}
	}
	defer c.activeReads.Add(-1)
	select {
	case payload := <-c.events:
		return append([]byte(nil), payload...), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.closed:
		return nil, errors.New("closed")
	}
}

func (c *openAIWSIngressActorUpstreamConn) Ping(context.Context) error { return nil }

func (c *openAIWSIngressActorUpstreamConn) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return nil
}
