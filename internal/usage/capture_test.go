package usage

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func newCW(contentType string) *CaptureWriter {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	if contentType != "" {
		c.Writer.Header().Set("Content-Type", contentType)
	}
	return NewCaptureWriter(c.Writer)
}

func write(w *CaptureWriter, parts ...string) TokenCounts {
	for _, p := range parts {
		_, _ = w.Write([]byte(p))
	}
	return w.Finish()
}

// ---------- Ollama 原生 ----------

func TestOllamaNonStream(t *testing.T) {
	w := newCW("application/json")
	got := write(w, `{"model":"qwen2.5","response":"hi","done":true,"prompt_eval_count":12,"eval_count":34}`)
	if got != (TokenCounts{12, 34}) || !w.Found() {
		t.Fatalf("got %+v found=%v", got, w.Found())
	}
}

func TestOllamaStreamSplitAcrossWrites(t *testing.T) {
	w := newCW("application/x-ndjson")
	got := write(w,
		`{"response":"a","done":false}`+"\n",
		`{"response":"b","done":false}`+"\n"+`{"done":true,"prompt_e`,
		`val_count":5,"eval_count":7}`+"\n",
	)
	if got != (TokenCounts{5, 7}) {
		t.Fatalf("got %+v", got)
	}
}

// ---------- OpenAI / vLLM ----------

func TestOpenAINonStreamPrettyPrinted(t *testing.T) {
	w := newCW("application/json")
	// 多行美化 JSON：按行解析会失败，必须整体解析
	got := write(w, "{\n  \"id\": \"cmpl-1\",\n  \"choices\": [],\n",
		"  \"usage\": {\n    \"prompt_tokens\": 20,\n    \"completion_tokens\": 80,\n    \"total_tokens\": 100\n  }\n}\n")
	if got != (TokenCounts{20, 80}) {
		t.Fatalf("got %+v", got)
	}
}

func TestOpenAISSEWithIncludeUsage(t *testing.T) {
	w := newCW("text/event-stream; charset=utf-8")
	got := write(w,
		"data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}],\"usage\":null}\n\n",
		"data: {\"choices\":[{\"delta\":{\"content\":\"llo\"}}],\"usage\":null}\n\n",
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"compl",
		"etion_tokens\":3,\"total_tokens\":12}}\n\n",
		"data: [DONE]\n\n",
	)
	if got != (TokenCounts{9, 3}) || !w.Found() {
		t.Fatalf("got %+v found=%v", got, w.Found())
	}
}

func TestVLLMContinuousUsageTakesLast(t *testing.T) {
	w := newCW("text/event-stream")
	got := write(w,
		"data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":1}}\n\n",
		"data: {\"choices\":[{\"delta\":{\"content\":\"b\"}}],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":2}}\n\n",
		"data: [DONE]\n\n",
	)
	if got != (TokenCounts{9, 2}) {
		t.Fatalf("got %+v", got)
	}
}

func TestSSEWithoutUsageIsNotFound(t *testing.T) {
	w := newCW("text/event-stream")
	got := write(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n", "data: [DONE]\n\n")
	if got != (TokenCounts{}) || w.Found() {
		t.Fatalf("没有 usage 时应返回 0 且 Found()=false，got %+v found=%v", got, w.Found())
	}
}

func TestErrorBody(t *testing.T) {
	w := newCW("application/json")
	if got := write(w, `{"error":"boom"}`); got != (TokenCounts{}) || w.Found() {
		t.Fatalf("got %+v", got)
	}
}

// ---------- 计价 ----------

func TestPriceCost(t *testing.T) {
	p := Price{InputMicro: 2_000_000, OutputMicro: 6_000_000}
	if got := p.Cost(TokenCounts{1000, 500}); got != 5000 {
		t.Fatalf("got %d", got)
	}
}

// ---------- 请求改写 ----------

func TestEnsureStreamUsage(t *testing.T) {
	cases := []struct {
		name, in string
		changed  bool
	}{
		{"stream 无 options", `{"model":"m","stream":true,"messages":[]}`, true},
		{"保留其它 options", `{"model":"m","stream":true,"stream_options":{"foo":1}}`, true},
		{"非流式不动", `{"model":"m","stream":false}`, false},
		{"没写 stream 不动", `{"model":"m"}`, false},
		{"调用方显式 false 尊重", `{"stream":true,"stream_options":{"include_usage":false}}`, false},
		{"已经是 true 不动", `{"stream":true,"stream_options":{"include_usage":true}}`, false},
		{"非 JSON 不动", `not json`, false},
	}
	for _, c := range cases {
		out, changed := EnsureStreamUsage([]byte(c.in))
		if changed != c.changed {
			t.Errorf("%s: changed=%v，期望 %v", c.name, changed, c.changed)
			continue
		}
		if !changed {
			if string(out) != c.in {
				t.Errorf("%s: 不改写时必须原样返回", c.name)
			}
			continue
		}
		var v struct {
			Model         string         `json:"model"`
			StreamOptions map[string]any `json:"stream_options"`
		}
		if err := json.Unmarshal(out, &v); err != nil || v.StreamOptions["include_usage"] != true {
			t.Errorf("%s: 改写结果不对: %s", c.name, out)
		}
		if c.name == "保留其它 options" && v.StreamOptions["foo"] != float64(1) {
			t.Errorf("stream_options 里原有字段丢了: %s", out)
		}
	}
}
