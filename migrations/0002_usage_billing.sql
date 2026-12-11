-- 用量持久化 + 计费
-- 金额统一用整数"微元"（1 元 = 1_000_000 micro），避免浮点误差累加。

-- 模型价格表：带生效时间，调价不影响历史账单（明细里存的是当时算好的金额）
CREATE TABLE IF NOT EXISTS sui_model_prices (
    model              TEXT        NOT NULL,
    input_price_micro  BIGINT      NOT NULL CHECK (input_price_micro  >= 0), -- 每 1M 输入 token
    output_price_micro BIGINT      NOT NULL CHECK (output_price_micro >= 0), -- 每 1M 输出 token
    effective_from     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (model, effective_from)
);

-- 逐条用量明细
CREATE TABLE IF NOT EXISTS sui_usage_logs (
    request_id    TEXT        PRIMARY KEY,          -- 幂等：重复写入不会重复记账
    tenant_id     TEXT        NOT NULL,
    model         TEXT        NOT NULL,
    status        INT         NOT NULL DEFAULT 0,
    billable      BOOLEAN     NOT NULL,
    input_tokens  INT         NOT NULL DEFAULT 0,
    output_tokens INT         NOT NULL DEFAULT 0,
    cost_micro    BIGINT      NOT NULL DEFAULT 0,
    latency_ms    INT         NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_usage_tenant_time ON sui_usage_logs (tenant_id, created_at);

-- 日汇总：出账只查这张
CREATE TABLE IF NOT EXISTS sui_usage_daily (
    tenant_id     TEXT   NOT NULL,
    day           DATE   NOT NULL,
    model         TEXT   NOT NULL,
    requests      BIGINT NOT NULL,
    input_tokens  BIGINT NOT NULL,
    output_tokens BIGINT NOT NULL,
    cost_micro    BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, day, model)
);

-- 示例价格（按需修改）：qwen2.5 输入 2 元/1M token，输出 6 元/1M token
INSERT INTO sui_model_prices (model, input_price_micro, output_price_micro)
VALUES ('qwen2.5', 2000000, 6000000)
ON CONFLICT DO NOTHING;
