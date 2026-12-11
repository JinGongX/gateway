package usage

import (
	"encoding/json"
	"strings"
)

// IsOpenAIPath 判断是否是 OpenAI 兼容的生成接口（vLLM、Ollama 的 /v1 兼容层都用这套路径）。
func IsOpenAIPath(path string) bool {
	return strings.HasSuffix(path, "/chat/completions") || strings.HasSuffix(path, "/completions")
}

// EnsureStreamUsage 给 OpenAI 格式的流式请求补上 stream_options.include_usage=true。
//
// 原因：OpenAI/vLLM 的流式响应默认不带 usage，不补这个参数就只能拿到 0 token。
// 规则：
//   - 不是 JSON、或 stream 不为 true：原样返回；
//   - 调用方已经显式给了 include_usage（不管 true/false）：尊重调用方，原样返回；
//     （显式 false 会导致这次调用 token=0，用 Found()==false 能在日志里识别出来）
//   - 其余情况：补上，保留 stream_options 里的其它字段。
//
// 用 map[string]json.RawMessage 做最小改动，其它字段原样保留，不会因为反序列化丢精度。
// 副作用：客户端会多收到一个 choices 为空、只含 usage 的最后分片，这是 OpenAI 规范行为，
// 主流 SDK 都能正确处理。
func EnsureStreamUsage(body []byte) ([]byte, bool) {
	var m map[string]json.RawMessage
	if json.Unmarshal(body, &m) != nil {
		return body, false
	}
	var stream bool
	if raw, ok := m["stream"]; !ok || json.Unmarshal(raw, &stream) != nil || !stream {
		return body, false
	}

	opts := map[string]json.RawMessage{}
	if raw, ok := m["stream_options"]; ok && string(raw) != "null" {
		if json.Unmarshal(raw, &opts) != nil {
			return body, false // 格式不对就别动，让上游去报错
		}
	}
	if _, ok := opts["include_usage"]; ok {
		return body, false
	}
	opts["include_usage"] = json.RawMessage("true")

	rawOpts, err := json.Marshal(opts)
	if err != nil {
		return body, false
	}
	m["stream_options"] = rawOpts
	out, err := json.Marshal(m)
	if err != nil {
		return body, false
	}
	return out, true
}
