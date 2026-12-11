package main

// 用假 Sink 验证：成功按 token 计价、5xx 不计费、未知模型根本不记账。
// 前提：engineDeps 已按 PATCHES.md 增加 usageSink / pricer 字段。

import (
	"net/http"
	"sync"
	"testing"

	"gateway/internal/auth"
	"gateway/internal/metrics"
	"gateway/internal/proxy"
	"gateway/internal/router"
	"gateway/internal/usage"
)

type fakeSink struct {
	mu   sync.Mutex
	recs []usage.Record
}

func (f *fakeSink) Record(r usage.Record) { f.mu.Lock(); f.recs = append(f.recs, r); f.mu.Unlock() }

func newUsageEnv(t *testing.T, pool *proxy.Pool) (*testEnv, *fakeSink) {
	t.Helper()
	env := newTestEnv(t, pool)
	sink := &fakeSink{}
	rt := router.NewRouter()
	rt.Register("qwen2.5", "http://upstream.invalid")
	env.engine = buildEngine(engineDeps{
		tenantStore:  &fakeTenantStore{tenant: &auth.Tenant{ID: "tenant-a", RPS: 10, Burst: 10, DailyCap: 100}},
		rateLimiter:  env.limiter,
		quotaTracker: env.quota,
		modelRouter:  rt,
		proxyPool:    pool,
		metrics:      metrics.New(),
		prober:       env.prober,
		maxBodyBytes: 10 << 20,
		usageSink:    sink,
		pricer:       usage.StaticPricer{"qwen2.5": {InputMicro: 2_000_000, OutputMicro: 6_000_000}},
	})
	return env, sink
}

func TestUsageRecordedAndPriced(t *testing.T) {
	pool := proxy.NewPool(proxy.WithTransport(&stubTransport{
		body: `{"response":"ok","done":true,"prompt_eval_count":1000,"eval_count":500}`,
	}))
	env, sink := newUsageEnv(t, pool)

	if rec := doRequest(env.engine, `{"model":"qwen2.5","prompt":"hi"}`, true); rec.Code != http.StatusOK {
		t.Fatalf("期望 200，得到 %d", rec.Code)
	}
	if len(sink.recs) != 1 {
		t.Fatalf("期望 1 条用量，得到 %d", len(sink.recs))
	}
	r := sink.recs[0]
	if !r.Billable || r.Model != "qwen2.5" || r.InputTokens != 1000 || r.OutputTokens != 500 || r.CostMicro != 5000 {
		t.Errorf("用量记录不对: %+v", r)
	}
	if r.RequestID == "" {
		t.Error("request_id 不应为空（usage_logs 的主键）")
	}
}

func TestUsage5xxNotBilled(t *testing.T) {
	env, sink := newUsageEnv(t, upstreamDown())
	doRequest(env.engine, `{"model":"qwen2.5","prompt":"hi"}`, true)
	if len(sink.recs) != 1 || sink.recs[0].Billable || sink.recs[0].CostMicro != 0 {
		t.Errorf("502 应记录但不计费: %+v", sink.recs)
	}
}

func TestUsageUnknownModelNotRecorded(t *testing.T) {
	env, sink := newUsageEnv(t, upstreamOK())
	doRequest(env.engine, `{"model":"not-exist","prompt":"hi"}`, true)
	if len(sink.recs) != 0 {
		t.Errorf("被路由拦下的请求不应记账，实际 %d 条", len(sink.recs))
	}
}
