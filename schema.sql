CREATE TABLE IF NOT EXISTS accounts (
  tenant_id TEXT NOT NULL,
  account_id TEXT NOT NULL,
  balance BIGINT NOT NULL DEFAULT 0 CHECK (balance >= 0),
  PRIMARY KEY (tenant_id, account_id)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
  tenant_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS transactions (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  account_id TEXT NOT NULL,
  amount BIGINT NOT NULL CHECK (amount > 0),
  idempotency_key TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_accounts_tenant
  ON accounts (tenant_id, account_id);

CREATE INDEX IF NOT EXISTS idx_transactions_tenant_account
  ON transactions (tenant_id, account_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_transactions_tenant_idempotency
  ON transactions (tenant_id, idempotency_key);

CREATE INDEX IF NOT EXISTS idx_transactions_created_at
  ON transactions (created_at DESC);
