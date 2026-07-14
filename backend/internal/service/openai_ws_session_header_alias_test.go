package service

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestResolveOpenAIWSSessionHeadersAcceptsProxySafeAliases(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("underscore takes precedence", func(t *testing.T) {
		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = httptest.NewRequest("GET", "/v1/responses", nil)
		ctx.Request.Header.Set("session_id", "underscore-session")
		ctx.Request.Header.Set("session-id", "hyphen-session")
		ctx.Request.Header.Set("conversation_id", "underscore-conversation")
		ctx.Request.Header.Set("thread-id", "thread-conversation")

		got := resolveOpenAIWSSessionHeaders(ctx, "prompt-fallback")
		require.Equal(t, "underscore-session", got.SessionID)
		require.Equal(t, "underscore-conversation", got.ConversationID)
	})

	t.Run("hyphen and thread aliases survive underscore filtering", func(t *testing.T) {
		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = httptest.NewRequest("GET", "/v1/responses", nil)
		ctx.Request.Header.Set("session-id", "hyphen-session")
		ctx.Request.Header.Set("thread_id", "thread-conversation")

		got := resolveOpenAIWSSessionHeaders(ctx, "prompt-fallback")
		require.Equal(t, "hyphen-session", got.SessionID)
		require.Equal(t, "thread-conversation", got.ConversationID)
		require.Equal(t, "header_session_id", got.SessionSource)
		require.Equal(t, "header_thread_id", got.ConversationSource)
	})
}
