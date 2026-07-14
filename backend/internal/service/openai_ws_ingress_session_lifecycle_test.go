package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestOpenAIGatewayServiceIngressSoftTTLClosesOnlyAfterTerminal(t *testing.T) {
	cfg := newOpenAIWSIngressLifecycleConfig()
	cfg.Gateway.OpenAIWS.IngressSessionSoftMaxAgeSeconds = 1
	cfg.Gateway.OpenAIWS.IngressInterTurnIdleTimeoutSeconds = 5
	upstream := &openAIWSCaptureConn{events: [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp_soft_ttl","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
	}}
	harness := newOpenAIWSIngressLifecycleHarness(t, cfg, 9201, upstream, nil, nil)
	defer harness.close()

	harness.write(`{"type":"response.create","model":"gpt-5.1","stream":false}`)
	terminal := harness.read(2 * time.Second)
	require.Equal(t, "response.completed", gjson.GetBytes(terminal, "type").String())

	limitEvent := harness.read(2 * time.Second)
	require.Equal(t, "error", gjson.GetBytes(limitEvent, "type").String())
	require.Equal(t, int64(400), gjson.GetBytes(limitEvent, "status").Int())
	require.Equal(t, "websocket_connection_limit_reached", gjson.GetBytes(limitEvent, "error.code").String())
	require.Equal(t, openAIWSConnectionLimitMessage, gjson.GetBytes(limitEvent, "error.message").String())

	select {
	case proxyErr := <-harness.serverErr:
		var closeErr *OpenAIWSClientCloseError
		require.ErrorAs(t, proxyErr, &closeErr)
		require.Equal(t, coderws.StatusTryAgainLater, closeErr.StatusCode())
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for soft TTL close")
	}
}

func TestOpenAIGatewayServiceIngressGenerateFalsePreservesStateWithoutUsageResult(t *testing.T) {
	cfg := newOpenAIWSIngressLifecycleConfig()
	upstream := &openAIWSCaptureConn{events: [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp_warmup","model":"gpt-5.1"}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp_after_warmup","model":"gpt-5.1","usage":{"input_tokens":2,"output_tokens":1}}}`),
	}}

	var mu sync.Mutex
	beforeTurns := make([]int, 0, 2)
	results := make(chan *OpenAIForwardResult, 2)
	hooks := &OpenAIWSIngressHooks{
		BeforeTurn: func(turn int) error {
			mu.Lock()
			beforeTurns = append(beforeTurns, turn)
			mu.Unlock()
			return nil
		},
		AfterTurn: func(_ int, result *OpenAIForwardResult, turnErr error) {
			require.NoError(t, turnErr)
			results <- result
		},
	}
	harness := newOpenAIWSIngressLifecycleHarness(t, cfg, 9202, upstream, nil, hooks)
	defer harness.close()

	harness.write(`{"type":"response.create","model":"gpt-5.1","stream":false,"generate":false}`)
	warmupEvent := harness.read(2 * time.Second)
	require.Equal(t, "resp_warmup", gjson.GetBytes(warmupEvent, "response.id").String())
	harness.write(`{"type":"response.create","model":"gpt-5.1","stream":false,"previous_response_id":"resp_warmup"}`)
	normalEvent := harness.read(2 * time.Second)
	require.Equal(t, "resp_after_warmup", gjson.GetBytes(normalEvent, "response.id").String())

	warmupResult := <-results
	normalResult := <-results
	require.True(t, warmupResult.Warmup)
	require.Zero(t, warmupResult.Usage.InputTokens)
	require.Zero(t, warmupResult.Usage.OutputTokens)
	require.False(t, normalResult.Warmup)
	require.Equal(t, 2, normalResult.Usage.InputTokens)
	mu.Lock()
	require.Equal(t, []int{1, 2}, beforeTurns, "the normal turn must reacquire its own concurrency slots")
	mu.Unlock()
	require.Len(t, upstream.writes, 2)
	require.False(t, gjson.Get(requestToJSONString(upstream.writes[0]), "generate").Bool())
	require.Equal(t, "resp_warmup", gjson.Get(requestToJSONString(upstream.writes[1]), "previous_response_id").String())

	require.NoError(t, harness.client.Close(coderws.StatusNormalClosure, "done"))
	select {
	case proxyErr := <-harness.serverErr:
		require.NoError(t, proxyErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ingress close")
	}
}

func TestOpenAIGatewayServiceIngressDoesNotApplyDataIdleTimeoutToActiveTurn(t *testing.T) {
	cfg := newOpenAIWSIngressLifecycleConfig()
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 1
	upstream := &openAIWSCaptureConn{
		readDelays: []time.Duration{1200 * time.Millisecond},
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_after_idle","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
		},
	}
	harness := newOpenAIWSIngressLifecycleHarness(t, cfg, 9204, upstream, nil, nil)
	defer harness.close()

	harness.write(`{"type":"response.create","model":"gpt-5.1","stream":false}`)
	terminal := harness.read(3 * time.Second)
	require.Equal(t, "resp_after_idle", gjson.GetBytes(terminal, "response.id").String())

	require.NoError(t, harness.client.Close(coderws.StatusNormalClosure, "done"))
	select {
	case proxyErr := <-harness.serverErr:
		require.NoError(t, proxyErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ingress close")
	}
}

func TestOpenAIGatewayServiceIngressPreviousResponseNotFoundNeverReplays(t *testing.T) {
	for _, store := range []bool{false, true} {
		t.Run(fmt.Sprintf("store_%t", store), func(t *testing.T) {
			cfg := newOpenAIWSIngressLifecycleConfig()
			upstream := &openAIWSCaptureConn{events: [][]byte{
				[]byte(`{"type":"error","error":{"type":"invalid_request_error","code":"previous_response_not_found","message":"Previous response not found"}}`),
			}}
			dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{upstream}}
			pool := newOpenAIWSConnPool(cfg)
			pool.setClientDialerForTest(dialer)
			harness := newOpenAIWSIngressLifecycleHarness(t, cfg, 9205, nil, pool, nil)
			defer harness.close()

			harness.write(fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":%t,"previous_response_id":"resp_missing"}`, store))
			errorEvent := harness.read(2 * time.Second)
			require.Equal(t, "previous_response_not_found", gjson.GetBytes(errorEvent, "error.code").String())

			select {
			case proxyErr := <-harness.serverErr:
				var closeErr *OpenAIWSClientCloseError
				require.ErrorAs(t, proxyErr, &closeErr)
				require.Equal(t, coderws.StatusPolicyViolation, closeErr.StatusCode())
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for fixed-lineage close")
			}
			require.Equal(t, 1, dialer.DialCount())
			require.Len(t, upstream.writes, 1, "the rejected turn must never be replayed")
		})
	}
}

func TestOpenAIGatewayServiceIngressReusedPrewarmPingFailureFreshDialsBeforeWrite(t *testing.T) {
	cfg := newOpenAIWSIngressLifecycleConfig()
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
	accountID := int64(9203)
	failedPrewarm := newOpenAIWSPrewarmPingFailConn()
	pooledConn := newOpenAIWSConn("failed-prewarm", accountID, failedPrewarm, nil)
	pooledConn.markPrewarmed()
	prewarmHeaders := http.Header{
		"Authorization": []string{"Bearer sk-test"},
		"OpenAI-Beta":   []string{openAIWSBetaV2Value},
	}
	pooledConn.betaFeatures = normalizeOpenAIWSBetaFeatures(prewarmHeaders)
	pooledConn.ingressHandshakeIdentity = openAIWSIngressHandshakeIdentity(accountID, "wss://api.openai.com/v1/responses", "", prewarmHeaders)

	fresh := &openAIWSCaptureConn{events: [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp_fresh_after_ping","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
	}}
	dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{fresh}}
	pool := newOpenAIWSConnPool(cfg)
	pool.setClientDialerForTest(dialer)
	addOpenAIWSIngressTestConn(pool, accountID, pooledConn)
	harness := newOpenAIWSIngressLifecycleHarness(t, cfg, accountID, nil, pool, nil)
	defer harness.close()

	harness.write(`{"type":"response.create","model":"gpt-5.1","stream":false}`)
	terminal := harness.read(2 * time.Second)
	require.Equal(t, "resp_fresh_after_ping", gjson.GetBytes(terminal, "response.id").String())
	require.Equal(t, 1, dialer.DialCount())
	require.Zero(t, failedPrewarm.writeCount(), "a failed prewarm health check must happen before the semantic frame")
	require.Len(t, fresh.writes, 1)

	require.NoError(t, harness.client.Close(coderws.StatusNormalClosure, "done"))
	select {
	case proxyErr := <-harness.serverErr:
		require.NoError(t, proxyErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ingress close")
	}
}

type openAIWSIngressLifecycleHarness struct {
	t         *testing.T
	client    *coderws.Conn
	serverErr chan error
	server    *httptest.Server
	pool      *openAIWSConnPool
	closeOnce sync.Once
}

func newOpenAIWSIngressLifecycleHarness(
	t *testing.T,
	cfg *config.Config,
	accountID int64,
	upstream openAIWSClientConn,
	pool *openAIWSConnPool,
	hooks *OpenAIWSIngressHooks,
) *openAIWSIngressLifecycleHarness {
	t.Helper()
	if pool == nil {
		pool = newOpenAIWSConnPool(cfg)
		pool.setClientDialerForTest(&openAIWSQueueDialer{conns: []openAIWSClientConn{upstream}})
	}
	svc := &OpenAIGatewayService{
		cfg:              cfg,
		httpUpstream:     &httpUpstreamRecorder{},
		cache:            &stubGatewayCache{},
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
		toolCorrector:    NewCodexToolCorrector(),
		openaiWSPool:     pool,
	}
	account := &Account{
		ID:          accountID,
		Name:        "openai-ingress-lifecycle-test",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{"api_key": "sk-test"},
		Extra:       map[string]any{"responses_websockets_v2_enabled": true},
	}

	harness := &openAIWSIngressLifecycleHarness{t: t, serverErr: make(chan error, 1), pool: pool}
	harness.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			harness.serverErr <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()
		readCtx, cancelRead := context.WithTimeout(r.Context(), 2*time.Second)
		_, firstMessage, readErr := conn.Read(readCtx)
		cancelRead()
		if readErr != nil {
			harness.serverErr <- readErr
			return
		}
		recorder := httptest.NewRecorder()
		ginCtx, _ := newGinTestContext(recorder, r)
		harness.serverErr <- svc.ProxyResponsesWebSocketFromClient(r.Context(), ginCtx, conn, account, "sk-test", firstMessage, hooks)
	}))

	dialCtx, cancelDial := context.WithTimeout(context.Background(), 2*time.Second)
	client, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(harness.server.URL, "http"), nil)
	cancelDial()
	require.NoError(t, err)
	harness.client = client
	return harness
}

func (h *openAIWSIngressLifecycleHarness) write(payload string) {
	h.t.Helper()
	writeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(h.t, h.client.Write(writeCtx, coderws.MessageText, []byte(payload)))
}

func (h *openAIWSIngressLifecycleHarness) read(timeout time.Duration) []byte {
	h.t.Helper()
	readCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	messageType, payload, err := h.client.Read(readCtx)
	require.NoError(h.t, err)
	require.Equal(h.t, coderws.MessageText, messageType)
	return payload
}

func (h *openAIWSIngressLifecycleHarness) close() {
	h.closeOnce.Do(func() {
		_ = h.client.CloseNow()
		h.server.Close()
		h.pool.Close()
	})
}

func newOpenAIWSIngressLifecycleConfig() *config.Config {
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.OAuthEnabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 1
	cfg.Gateway.OpenAIWS.MinIdlePerAccount = 0
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 1
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 2
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 2
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 2
	cfg.Gateway.OpenAIWS.IngressPrewarmMaxIdleSeconds = 90
	return cfg
}

func newGinTestContext(recorder *httptest.ResponseRecorder, r *http.Request) (*gin.Context, *gin.Engine) {
	gin.SetMode(gin.TestMode)
	ctx, engine := gin.CreateTestContext(recorder)
	ctx.Request = r.Clone(r.Context())
	return ctx, engine
}

type openAIWSPrewarmPingFailConn struct {
	mu     sync.Mutex
	writes int
	closed chan struct{}
	once   sync.Once
}

func newOpenAIWSPrewarmPingFailConn() *openAIWSPrewarmPingFailConn {
	return &openAIWSPrewarmPingFailConn{closed: make(chan struct{})}
}

func (c *openAIWSPrewarmPingFailConn) WriteJSON(context.Context, any) error {
	c.mu.Lock()
	c.writes++
	c.mu.Unlock()
	return nil
}

func (c *openAIWSPrewarmPingFailConn) ReadMessage(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.closed:
		return nil, errors.New("closed")
	}
}

func (c *openAIWSPrewarmPingFailConn) Ping(context.Context) error {
	return errors.New("stale prewarm")
}

func (c *openAIWSPrewarmPingFailConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *openAIWSPrewarmPingFailConn) writeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}
