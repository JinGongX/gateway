package usage

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Record 一条用量明细。
type Record struct {
	RequestID    string
	TenantID     string
	Model        string
	Status       int
	Billable     bool
	InputTokens  int
	OutputTokens int
	CostMicro    int64
	LatencyMs    int
	CreatedAt    time.Time
}

// Sink 是中间件依赖的接口（测试里用假实现，无需 PostgreSQL）。
type Sink interface {
	Record(Record)
}

// Recorder 异步批量写 PostgreSQL：
//   - Record 永不阻塞请求路径，队列满就丢弃并回调 onDropped（接指标/告警）；
//   - 后台 goroutine 每 batchSize 条或每 flushEvery 写一批；
//   - Close 会把队列里剩下的写完再返回（优雅关闭时调用）。
type Recorder struct {
	pool       *pgxpool.Pool
	ch         chan Record
	done       chan struct{}
	batchSize  int
	flushEvery time.Duration
	onDropped  func()
	onFailed   func(n int)
}

type RecorderOption func(*Recorder)

func WithBatch(size int, every time.Duration) RecorderOption {
	return func(r *Recorder) {
		if size > 0 {
			r.batchSize = size
		}
		if every > 0 {
			r.flushEvery = every
		}
	}
}

// WithHooks 设置丢弃/写入失败回调，用于打指标。
func WithHooks(onDropped func(), onFailed func(n int)) RecorderOption {
	return func(r *Recorder) {
		if onDropped != nil {
			r.onDropped = onDropped
		}
		if onFailed != nil {
			r.onFailed = onFailed
		}
	}
}

func NewRecorder(pool *pgxpool.Pool, bufSize int, opts ...RecorderOption) *Recorder {
	if bufSize <= 0 {
		bufSize = 10000
	}
	r := &Recorder{
		pool:       pool,
		ch:         make(chan Record, bufSize),
		done:       make(chan struct{}),
		batchSize:  500,
		flushEvery: time.Second,
		onDropped:  func() {},
		onFailed:   func(int) {},
	}
	for _, o := range opts {
		o(r)
	}
	go r.loop()
	return r
}

func (r *Recorder) Record(rec Record) {
	select {
	case r.ch <- rec:
	default:
		r.onDropped()
	}
}

func (r *Recorder) loop() {
	defer close(r.done)
	ticker := time.NewTicker(r.flushEvery)
	defer ticker.Stop()
	batch := make([]Record, 0, r.batchSize)

	for {
		select {
		case rec, ok := <-r.ch:
			if !ok {
				r.flush(batch)
				return
			}
			batch = append(batch, rec)
			if len(batch) >= r.batchSize {
				r.flush(batch)
				batch = batch[:0]
			}
		case <-ticker.C:
			if len(batch) > 0 {
				r.flush(batch)
				batch = batch[:0]
			}
		}
	}
}

const insertSQL = `INSERT INTO sui_usage_logs
	(request_id, tenant_id, model, status, billable, input_tokens, output_tokens, cost_micro, latency_ms, created_at)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
	ON CONFLICT (request_id) DO NOTHING`

func (r *Recorder) flush(batch []Record) {
	if len(batch) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	b := &pgx.Batch{}
	for _, x := range batch {
		b.Queue(insertSQL, x.RequestID, x.TenantID, x.Model, x.Status, x.Billable,
			x.InputTokens, x.OutputTokens, x.CostMicro, x.LatencyMs, x.CreatedAt)
	}
	if err := r.pool.SendBatch(ctx, b).Close(); err != nil {
		r.onFailed(len(batch))
		slog.Error("用量批量写入失败，这批记录未落库", "count", len(batch), "err", err)
	}
}

// Close 停止接收并把剩余记录写完。必须在 HTTP server 完全关闭之后调用，
// 否则还在处理的请求调用 Record 会向已关闭的 channel 发送而 panic。
func (r *Recorder) Close() {
	close(r.ch)
	<-r.done
}
