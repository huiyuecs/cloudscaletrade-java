CREATE TABLE consumer_drill_audit (
 id BIGSERIAL PRIMARY KEY,
 actor_id UUID NOT NULL REFERENCES app_users(id),
 action VARCHAR(16) NOT NULL CHECK(action IN ('PAUSE','RESUME')),
 reason VARCHAR(500) NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
