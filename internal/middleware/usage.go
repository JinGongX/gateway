package middleware

import (
	"time"

	"gateway/internal/usage"

	"github.com/gin-gonic/gin"
)

// ModelContextKey 由 RoutingMiddleware 写入请求里的 model 名（见 routing.go 的补丁）。
const ModelContextKey = "gateway.model"

// UsageMiddleware 记录每次真正转发到后端的调用，并按 token 计价。
//
// 位置：Quota 之后、proxyHandler 之前。
//   - 被 Auth/RateLimit/Routing/Quota 拦下的请求根本走不到这里，不会记账；
//   - 计费口径直接复用 shouldRefundQuota：5xx 不计费，和配额"退款"保持同一口径。
//
// 价格表里没有的模型：照样记 token，cost=0，并 warn——宁可少收也不阻断请求。
func UsageMiddleware(sink usage.Sink, pricer usage.Pricer) gin.HandlerFunc {
	return func(c *gin.Context) {
		tenant, ok := tenantFromContext(c)
		if !ok || sink == nil {
			c.Next()
			return
		}

		start := time.Now()
		cw := usage.NewCaptureWriter(c.Writer)
		c.Writer = cw
		defer func() { c.Writer = cw.ResponseWriter }()

		c.Next()

		tokens := cw.Finish()
		status := c.Writer.Status()
		model := c.GetString(ModelContextKey)
		billable := !shouldRefundQuota(status)

		// 成功响应却没拿到 usage：多半是客户端中途断开、上游不返回 usage，
		// 或 OpenAI 流式请求显式关了 include_usage。记一条 Debug 方便排查少计费。
		if billable && !cw.Found() && status < 400 {
			loggerFromContext(c).Debug("响应中没有用量信息，本次 token 记为 0",
				"model", model, "tenant", tenant.ID, "status", status)
		}

		var cost int64
		if billable && pricer != nil {
			if pr, found := pricer.Price(model); found {
				cost = pr.Cost(tokens)
			} else {
				loggerFromContext(c).Warn("模型没有配置价格，本次按 0 计价", "model", model, "tenant", tenant.ID)
			}
		}

		sink.Record(usage.Record{
			RequestID:    requestIDOf(c),
			TenantID:     tenant.ID,
			Model:        model,
			Status:       status,
			Billable:     billable,
			InputTokens:  tokens.Input,
			OutputTokens: tokens.Output,
			CostMicro:    cost,
			LatencyMs:    int(time.Since(start).Milliseconds()),
			CreatedAt:    start,
		})
	}
}

// requestIDOf 取 RequestIDMiddleware 已写到响应头里的 ID（它已做过校验），
// 不依赖内部 context key 的具体名字。
func requestIDOf(c *gin.Context) string {
	if id := c.Writer.Header().Get("X-Request-ID"); id != "" {
		return id
	}
	return c.GetHeader("X-Request-ID")
}
