// billing：把 sui_usage_logs 汇总进 sui_usage_daily，并可打印月度账单。
//
//	go run ./cmd/billing -config config/config.yaml rollup -day 2026-12-08
//	go run ./cmd/billing -config config/config.yaml invoice -month 2026-12
//
// rollup 是幂等的（ON CONFLICT DO UPDATE），重跑同一天结果一样，适合 k8s CronJob。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"gateway/internal/config"
	"gateway/internal/pgstore"
)

const rollupSQL = `
INSERT INTO sui_usage_daily (tenant_id, day, model, requests, input_tokens, output_tokens, cost_micro)
SELECT tenant_id, $3::date, model, count(*), sum(input_tokens), sum(output_tokens), sum(cost_micro)
FROM sui_usage_logs
WHERE billable AND created_at >= $1 AND created_at < $2
GROUP BY tenant_id, model
ON CONFLICT (tenant_id, day, model) DO UPDATE SET
  requests = EXCLUDED.requests, input_tokens = EXCLUDED.input_tokens,
  output_tokens = EXCLUDED.output_tokens, cost_micro = EXCLUDED.cost_micro`

const invoiceSQL = `
SELECT COALESCE(tenant_id,'(合计)'), COALESCE(model,'(小计)'),
       sum(requests), sum(input_tokens), sum(output_tokens), sum(cost_micro)
FROM sui_usage_daily
WHERE day >= $1 AND day < $2
GROUP BY ROLLUP (tenant_id, model)
ORDER BY 1, 2`

func main() {
	cfgPath := flag.String("config", "config/config.yaml", "配置文件路径")
	tz := flag.String("tz", "UTC", "账单日的时区（需与配额 WithQuotaLocation 一致）")
	flag.Parse()
	if flag.NArg() < 1 {
		usage()
	}

	loc, err := time.LoadLocation(*tz)
	if err != nil {
		log.Fatalf("加载时区失败: %v", err)
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("加载配置失败: %v", err)
	}
	pool, err := pgstore.NewPool(cfg.Postgres.DSN())
	if err != nil {
		log.Fatalf("连接 PostgreSQL 失败: %v", err)
	}
	defer pool.Close()
	ctx := context.Background()

	sub := flag.NewFlagSet(flag.Arg(0), flag.ExitOnError)
	switch flag.Arg(0) {
	case "rollup":
		dayStr := sub.String("day", time.Now().In(loc).AddDate(0, 0, -1).Format("2006-01-02"), "汇总哪一天，默认昨天")
		_ = sub.Parse(flag.Args()[1:])
		day, err := time.ParseInLocation("2006-01-02", *dayStr, loc)
		if err != nil {
			log.Fatalf("日期格式错误: %v", err)
		}
		tag, err := pool.Exec(ctx, rollupSQL, day, day.AddDate(0, 0, 1), *dayStr)
		if err != nil {
			log.Fatalf("汇总失败: %v", err)
		}
		fmt.Printf("✓ %s 汇总完成，写入 %d 行\n", *dayStr, tag.RowsAffected())

	case "invoice":
		monthStr := sub.String("month", time.Now().In(loc).Format("2006-01"), "账单月份 YYYY-MM")
		_ = sub.Parse(flag.Args()[1:])
		m, err := time.ParseInLocation("2006-01", *monthStr, loc)
		if err != nil {
			log.Fatalf("月份格式错误: %v", err)
		}
		rows, err := pool.Query(ctx, invoiceSQL, m.Format("2006-01-02"), m.AddDate(0, 1, 0).Format("2006-01-02"))
		if err != nil {
			log.Fatalf("查询账单失败: %v", err)
		}
		defer rows.Close()
		fmt.Printf("%-14s %-12s %10s %14s %14s %12s\n", "租户", "模型", "请求数", "输入token", "输出token", "金额(元)")
		for rows.Next() {
			var tenant, model string
			var req, in, out, cost int64
			if err := rows.Scan(&tenant, &model, &req, &in, &out, &cost); err != nil {
				log.Fatal(err)
			}
			fmt.Printf("%-14s %-12s %10d %14d %14d %12.4f\n", tenant, model, req, in, out, float64(cost)/1e6)
		}
		if err := rows.Err(); err != nil {
			log.Fatal(err)
		}
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "用法: billing [-config path] [-tz zone] rollup [-day YYYY-MM-DD] | invoice [-month YYYY-MM]")
	os.Exit(2)
}
