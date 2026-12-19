CREATE TABLE accounts (
 id uuid PRIMARY KEY,
 email text NOT NULL UNIQUE CHECK(email=lower(email)),
 display_name text NOT NULL,
 password_hash text NOT NULL,
 role text NOT NULL DEFAULT 'USER' CHECK(role IN ('USER','ADMIN')),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE account_refresh_tokens (
 token_hash text PRIMARY KEY,
 account_id uuid NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
 expires_at timestamptz NOT NULL
);
CREATE INDEX account_refresh_expiry ON account_refresh_tokens(expires_at);
