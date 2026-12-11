package usage

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Price 每 1M token 的单价（微元）。
type Price struct {
	InputMicro  int64
	OutputMicro int64
}

// Cost 计算本次调用金额（微元），向下取整。
func (p Price) Cost(t TokenCounts) int64 {
	return (int64(t.Input)*p.InputMicro + int64(t.Output)*p.OutputMicro) / 1_000_000
}

// Pricer 返回模型当前生效价格。
type Pricer interface {
	Price(model string) (Price, bool)
}

// PGPricer 从 sui_model_prices 读当前生效价格，整表缓存在内存，后台定时刷新。
// 刷新失败时继续用旧价格（不会让请求失败），只打日志。
type PGPricer struct {
	pool     *pgxpool.Pool
	mu       sync.RWMutex
	prices   map[string]Price
	stop     chan struct{}
	stopOnce sync.Once
}

func NewPGPricer(ctx context.Context, pool *pgxpool.Pool, refresh time.Duration) (*PGPricer, error) {
	p := &PGPricer{pool: pool, prices: map[string]Price{}, stop: make(chan struct{})}
	if err := p.reload(ctx); err != nil {
		return nil, err // 启动阶段失败直接暴露，和项目"启动即校验"的风格一致
	}
	if refresh <= 0 {
		refresh = time.Minute
	}
	go func() {
		t := time.NewTicker(refresh)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				if err := p.reload(c); err != nil {
					slog.Warn("刷新模型价格失败，继续使用旧价格", "err", err)
				}
				cancel()
			case <-p.stop:
				return
			}
		}
	}()
	return p, nil
}

const priceSQL = `SELECT DISTINCT ON (model) model, input_price_micro, output_price_micro
	FROM sui_model_prices
	WHERE effective_from <= now()
	ORDER BY model, effective_from DESC`

func (p *PGPricer) reload(ctx context.Context) error {
	rows, err := p.pool.Query(ctx, priceSQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	next := map[string]Price{}
	for rows.Next() {
		var m string
		var pr Price
		if err := rows.Scan(&m, &pr.InputMicro, &pr.OutputMicro); err != nil {
			return err
		}
		next[m] = pr
	}
	if err := rows.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	p.prices = next
	p.mu.Unlock()
	return nil
}

func (p *PGPricer) Price(model string) (Price, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	pr, ok := p.prices[model]
	return pr, ok
}

func (p *PGPricer) Close() { p.stopOnce.Do(func() { close(p.stop) }) }

// StaticPricer 固定价格表，测试或无数据库场景用。
type StaticPricer map[string]Price

func (s StaticPricer) Price(model string) (Price, bool) {
	pr, ok := s[model]
	return pr, ok
}
