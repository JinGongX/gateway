// Package usage 负责从响应里提取 token 用量、异步落库以及计价。
package usage

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// maxBuf 单行 / 单个非流式响应体最多缓存 1MB；超出就放弃解析，防止被撑爆内存。
const maxBuf = 1 << 20

// TokenCounts 一次调用的 token 数。
type TokenCounts struct {
	Input  int
	Output int
}

type captureMode int

const (
	modeUnknown captureMode = iota
	modeLines               // 按行解析：Ollama NDJSON 流、OpenAI/vLLM SSE 流
	modeWhole               // 整体解析：非流式 JSON（可能是多行美化格式）
)

// CaptureWriter 透传所有写入（嵌入的 gin.ResponseWriter 保留 Flush，流式照样逐块到达），
// 同时从响应里提取 token 用量。支持三种格式：
//
//   - Ollama 原生：     最后一行 {"done":true,"prompt_eval_count":N,"eval_count":M}
//   - OpenAI 非流式：   {"usage":{"prompt_tokens":N,"completion_tokens":M}}
//   - OpenAI/vLLM SSE： data: {...,"usage":{...}}，以 data: [DONE] 结束；
//     流式只有请求带了 stream_options.include_usage=true 才会返回 usage，
//     见 EnsureStreamUsage。
//
// 多次出现 usage 时以最后一次为准（vLLM 开 continuous_usage_stats 时每块都带累计值）。
type CaptureWriter struct {
	gin.ResponseWriter
	mode     captureMode
	buf      []byte
	overflow bool
	counts   TokenCounts
	found    bool
}

func NewCaptureWriter(w gin.ResponseWriter) *CaptureWriter {
	return &CaptureWriter{ResponseWriter: w}
}

func (w *CaptureWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	if w.mode == modeUnknown {
		w.mode = detectMode(w.Header().Get("Content-Type"))
	}
	if w.mode == modeWhole {
		w.appendBuf(b[:n])
	} else {
		w.scanLines(b[:n])
	}
	return n, err
}

func (w *CaptureWriter) WriteString(s string) (int, error) {
	return w.Write([]byte(s))
}

// detectMode 在首次写入时按响应 Content-Type 决定解析方式（此时响应头已确定）。
// application/json（非 ndjson）是一次性的完整 JSON，可能跨多行，必须整体解析；
// 其余（text/event-stream、application/x-ndjson、未设置）按行解析。
func detectMode(ct string) captureMode {
	ct = strings.ToLower(ct)
	if strings.Contains(ct, "json") && !strings.Contains(ct, "ndjson") {
		return modeWhole
	}
	return modeLines
}

func (w *CaptureWriter) scanLines(b []byte) {
	for len(b) > 0 {
		i := bytes.IndexByte(b, '\n')
		if i < 0 {
			w.appendBuf(b)
			return
		}
		w.appendBuf(b[:i])
		w.flushBuf()
		b = b[i+1:]
	}
}

func (w *CaptureWriter) appendBuf(b []byte) {
	if w.overflow {
		return
	}
	if len(w.buf)+len(b) > maxBuf {
		w.overflow = true
		w.buf = w.buf[:0]
		return
	}
	w.buf = append(w.buf, b...)
}

func (w *CaptureWriter) flushBuf() {
	if !w.overflow && len(w.buf) > 0 {
		if c, ok := parseUsage(w.buf); ok {
			w.counts, w.found = c, true
		}
	}
	w.buf = w.buf[:0]
	w.overflow = false
}

// Finish 处理剩余缓冲（非流式整体响应、或最后一行没有换行），返回 token 数。
func (w *CaptureWriter) Finish() TokenCounts {
	w.flushBuf()
	return w.counts
}

// Found 报告是否从响应里拿到过用量（false 说明 token 为 0 是"没拿到"，而非"真的是 0"）。
func (w *CaptureWriter) Found() bool { return w.found }

type usagePayload struct {
	// Ollama 原生
	Done            bool `json:"done"`
	PromptEvalCount int  `json:"prompt_eval_count"`
	EvalCount       int  `json:"eval_count"`
	// OpenAI / vLLM；流式中间块里是 "usage": null，指针为 nil 即跳过
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

// parseUsage 解析一行 / 一个完整 JSON。先用字节匹配快速过滤，
// 绝大多数流式分片不含这两个关键字，不会进入 JSON 解析。
func parseUsage(line []byte) (TokenCounts, bool) {
	line = bytes.TrimSpace(line)
	if bytes.HasPrefix(line, []byte("data:")) { // SSE
		line = bytes.TrimSpace(line[len("data:"):])
	}
	if len(line) == 0 || line[0] != '{' {
		return TokenCounts{}, false // 空行、[DONE]、event:/id: 等 SSE 字段
	}
	if !bytes.Contains(line, []byte(`"usage"`)) && !bytes.Contains(line, []byte(`"done"`)) {
		return TokenCounts{}, false
	}
	var p usagePayload
	if json.Unmarshal(line, &p) != nil {
		return TokenCounts{}, false
	}
	if p.Usage != nil {
		return TokenCounts{Input: p.Usage.PromptTokens, Output: p.Usage.CompletionTokens}, true
	}
	if p.Done {
		return TokenCounts{Input: p.PromptEvalCount, Output: p.EvalCount}, true
	}
	return TokenCounts{}, false
}

// Unwrap 让 http.ResponseController 能穿透这一层，找到底层连接去设置写超时
// （SetWriteDeadline）和 Flush。没有它，代理里的流式写超时保护会失效。
func (w *CaptureWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
