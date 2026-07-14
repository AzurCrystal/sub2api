package service

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestOpenAIWSConnPoolAcquireIngressSessionReusesOnlyFreshUnboundPrewarm(t *testing.T) {
	account := &Account{ID: 9101, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}

	t.Run("fresh_unbound", func(t *testing.T) {
		pool := newOpenAIWSIngressTestPool(2)
		defer pool.Close()
		conn := newOpenAIWSConn("fresh-prewarm", account.ID, &openAIWSFakeConn{}, nil)
		conn.markPrewarmed()
		addOpenAIWSIngressTestConn(pool, account.ID, conn)

		lease, err := pool.AcquireIngressSession(context.Background(), openAIWSIngressTestAcquireRequest(account), 90*time.Second)
		require.NoError(t, err)
		require.True(t, lease.Reused())
		require.Equal(t, conn.id, lease.ConnID())
		lease.Destroy()
	})

	for _, test := range []struct {
		name  string
		setup func(*openAIWSConn)
	}{
		{name: "semantic_bound", setup: func(conn *openAIWSConn) { conn.semanticBound.Store(true) }},
		{name: "stale", setup: func(conn *openAIWSConn) { conn.lastUsedNano.Store(time.Now().Add(-2 * time.Minute).UnixNano()) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			pool := newOpenAIWSIngressTestPool(2)
			defer pool.Close()
			dialer := &openAIWSCountingDialer{}
			pool.setClientDialerForTest(dialer)
			conn := newOpenAIWSConn(test.name+"-prewarm", account.ID, &openAIWSFakeConn{}, nil)
			conn.markPrewarmed()
			test.setup(conn)
			addOpenAIWSIngressTestConn(pool, account.ID, conn)

			lease, err := pool.AcquireIngressSession(context.Background(), openAIWSIngressTestAcquireRequest(account), 90*time.Second)
			require.NoError(t, err)
			require.False(t, lease.Reused())
			require.NotEqual(t, conn.id, lease.ConnID())
			require.Equal(t, 1, dialer.DialCount())
			lease.Destroy()
		})
	}
}

func TestOpenAIWSConnPoolIngressSessionDestroyPreventsCrossSessionReuse(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(1)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9102, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	req := openAIWSIngressTestAcquireRequest(account)

	first, err := pool.AcquireIngressSession(context.Background(), req, 90*time.Second)
	require.NoError(t, err)
	firstID := first.ConnID()
	first.Destroy()

	second, err := pool.AcquireIngressSession(context.Background(), req, 90*time.Second)
	require.NoError(t, err)
	require.NotEqual(t, firstID, second.ConnID())
	require.Equal(t, 2, dialer.DialCount())
	second.Destroy()
}

func TestOpenAIWSConnPoolIngressIdleSessionsUseHardCapNotTurnConcurrency(t *testing.T) {
	cfg := &config.Config{}
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 1
	cfg.Gateway.OpenAIWS.DynamicMaxConnsByAccountConcurrencyEnabled = true
	cfg.Gateway.OpenAIWS.APIKeyMaxConnsFactor = 1
	pool := newOpenAIWSConnPool(cfg)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9111, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Concurrency: 1}
	req := openAIWSIngressTestAcquireRequest(account)

	first, err := pool.AcquireIngressSession(context.Background(), req, 90*time.Second)
	require.NoError(t, err)
	second, err := pool.AcquireIngressSession(context.Background(), req, 90*time.Second)
	require.NoError(t, err)
	require.NotEqual(t, first.ConnID(), second.ConnID())
	require.Equal(t, 2, dialer.DialCount())
	first.Destroy()
	second.Destroy()
}

func TestOpenAIWSConnPoolAcquireIngressSessionRejectsPrewarmFromDifferentHandshakeIdentity(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(1)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9104, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	prewarm := newOpenAIWSConn("session-a-prewarm", account.ID, &openAIWSFakeConn{}, nil)
	prewarm.markPrewarmed()
	prewarm.betaFeatures = normalizeOpenAIWSBetaFeatures(http.Header{"OpenAI-Beta": []string{openAIWSBetaV2Value}})
	prewarm.ingressHandshakeIdentity = openAIWSIngressHandshakeIdentity(account.ID, "wss://example.com/v1/responses", "", http.Header{
		"Authorization": []string{"Bearer upstream-token"},
		"OpenAI-Beta":   []string{openAIWSBetaV2Value},
		"Session_id":    []string{"session-a"},
	})
	addOpenAIWSIngressTestConn(pool, account.ID, prewarm)
	req := openAIWSIngressTestAcquireRequest(account)
	req.Headers = http.Header{
		"Authorization": []string{"Bearer upstream-token"},
		"OpenAI-Beta":   []string{openAIWSBetaV2Value},
		"Session_id":    []string{"session-b"},
	}

	lease, err := pool.AcquireIngressSession(context.Background(), req, 90*time.Second)
	require.NoError(t, err)
	require.False(t, lease.Reused())
	require.NotEqual(t, prewarm.id, lease.ConnID())
	require.Equal(t, 1, dialer.DialCount())
	lease.Destroy()
}

func TestOpenAIWSConnPoolAcquireIngressSessionReclaimsFreshOrdinaryPrewarmAtCapacity(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(1)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9110, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	ordinary := newOpenAIWSConn("ordinary-prewarm", account.ID, &openAIWSFakeConn{}, nil)
	ordinary.markPrewarmed()
	ap := pool.getOrCreateAccountPool(account.ID)
	ap.mu.Lock()
	ap.conns[ordinary.id] = ordinary
	ap.lastCleanupAt = time.Now()
	ap.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, err := pool.AcquireIngressSession(ctx, openAIWSIngressTestAcquireRequest(account), 90*time.Second)
	require.NoError(t, err)
	require.False(t, lease.Reused())
	require.NotEqual(t, ordinary.id, lease.ConnID())
	require.Equal(t, 1, dialer.DialCount())
	select {
	case <-ordinary.closedCh:
	default:
		t.Fatal("ordinary prewarm was not reclaimed")
	}
	lease.Destroy()
}

func TestOpenAIWSConnPoolOrdinaryAcquireNeverAdoptsIngressPrewarm(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(1)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9105, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	req := openAIWSIngressTestAcquireRequest(account)
	prewarm := newOpenAIWSConn("ingress-only-prewarm", account.ID, &openAIWSFakeConn{}, nil)
	prewarm.markPrewarmed()
	addOpenAIWSIngressTestConn(pool, account.ID, prewarm)

	lease, err := pool.Acquire(context.Background(), req)
	require.NoError(t, err)
	require.False(t, lease.Reused())
	require.NotEqual(t, prewarm.id, lease.ConnID())
	require.False(t, lease.conn.ingressOnly)
	require.Equal(t, 1, dialer.DialCount())
	select {
	case <-prewarm.closedCh:
	default:
		t.Fatal("unused ingress prewarm was not reclaimed at ordinary capacity")
	}
	lease.Destroy()
}

func TestOpenAIWSConnPoolOrdinaryPreferredAcquireRejectsIngressConnection(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(2)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9108, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	prewarm := newOpenAIWSConn("ingress-only-preferred", account.ID, &openAIWSFakeConn{}, nil)
	prewarm.markPrewarmed()
	addOpenAIWSIngressTestConn(pool, account.ID, prewarm)
	req := openAIWSIngressTestAcquireRequest(account)
	req.PreferredConnID = prewarm.id
	req.ForcePreferredConn = true

	lease, err := pool.Acquire(context.Background(), req)
	require.Nil(t, lease)
	require.ErrorIs(t, err, errOpenAIWSPreferredConnUnavailable)
	require.Equal(t, 0, dialer.DialCount())
}

func TestOpenAIWSConnPoolOrdinaryForceNewReclaimsIdleIngressPrewarm(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(1)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9109, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	prewarm := newOpenAIWSConn("ingress-only-idle", account.ID, &openAIWSFakeConn{}, nil)
	prewarm.markPrewarmed()
	addOpenAIWSIngressTestConn(pool, account.ID, prewarm)
	req := openAIWSIngressTestAcquireRequest(account)
	req.ForceNewConn = true

	lease, err := pool.Acquire(context.Background(), req)
	require.NoError(t, err)
	require.False(t, lease.Reused())
	require.NotEqual(t, prewarm.id, lease.ConnID())
	require.Equal(t, 1, dialer.DialCount())
	select {
	case <-prewarm.closedCh:
	default:
		t.Fatal("unused ingress prewarm was not reclaimed for force-new ordinary dial")
	}
	lease.Destroy()
}

func TestOpenAIWSConnPoolFreshIngressDialIsLeasedAndClassedBeforeUse(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(1)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9106, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	req := openAIWSIngressTestAcquireRequest(account)

	lease, err := pool.AcquireIngressSession(context.Background(), req, 90*time.Second)
	require.NoError(t, err)
	require.False(t, lease.Reused())
	require.True(t, lease.conn.ingressOnly)
	require.True(t, lease.conn.isLeased(), "fresh ingress connection must be held when visible in the pool")

	waitCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err = pool.Acquire(waitCtx, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, dialer.DialCount(), "ordinary acquire must neither reuse nor redial over a full ingress-only pool")
	lease.Destroy()
}

func TestOpenAIWSIngressHandshakeIdentityEncodesHeaderAndValueCounts(t *testing.T) {
	const wsURL = "wss://example.com/v1/responses"
	left := openAIWSIngressHandshakeIdentity(9107, wsURL, "", http.Header{
		"A": []string{"b"},
		"C": []string{},
	})
	right := openAIWSIngressHandshakeIdentity(9107, wsURL, "", http.Header{
		"A": []string{},
		"B": []string{"c"},
	})

	require.NotEqual(t, left, right, "header/value boundaries must not hash to the same identity")
}

func TestOpenAIWSConnPoolAcquireIngressSessionForceNewSkipsPrewarm(t *testing.T) {
	pool := newOpenAIWSIngressTestPool(2)
	defer pool.Close()
	dialer := &openAIWSCountingDialer{}
	pool.setClientDialerForTest(dialer)
	account := &Account{ID: 9103, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	prewarm := newOpenAIWSConn("eligible-prewarm", account.ID, &openAIWSFakeConn{}, nil)
	prewarm.markPrewarmed()
	addOpenAIWSIngressTestConn(pool, account.ID, prewarm)
	req := openAIWSIngressTestAcquireRequest(account)
	req.ForceNewConn = true

	lease, err := pool.AcquireIngressSession(context.Background(), req, 90*time.Second)
	require.NoError(t, err)
	require.False(t, lease.Reused())
	require.NotEqual(t, prewarm.id, lease.ConnID())
	require.Equal(t, 1, dialer.DialCount())
	lease.Destroy()
}

func newOpenAIWSIngressTestPool(maxConns int) *openAIWSConnPool {
	cfg := &config.Config{}
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = maxConns
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = maxConns
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 1
	return newOpenAIWSConnPool(cfg)
}

func openAIWSIngressTestAcquireRequest(account *Account) openAIWSAcquireRequest {
	return openAIWSAcquireRequest{
		Account: account,
		WSURL:   "wss://example.com/v1/responses",
	}
}

func addOpenAIWSIngressTestConn(pool *openAIWSConnPool, accountID int64, conn *openAIWSConn) {
	conn.ingressOnly = true
	if conn.ingressHandshakeIdentity == ([32]byte{}) {
		conn.ingressHandshakeIdentity = openAIWSIngressHandshakeIdentity(accountID, "wss://example.com/v1/responses", "", nil)
	}
	ap := pool.getOrCreateAccountPool(accountID)
	ap.mu.Lock()
	ap.conns[conn.id] = conn
	ap.lastCleanupAt = time.Now()
	ap.mu.Unlock()
}
