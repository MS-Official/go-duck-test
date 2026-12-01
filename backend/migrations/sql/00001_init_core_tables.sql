-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS tenant_roles (
    id BIGSERIAL PRIMARY KEY,
    role_name VARCHAR(255) UNIQUE NOT NULL,
    db_name VARCHAR(255) NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_log (
    id BIGSERIAL PRIMARY KEY,
    entity_name VARCHAR(255) NOT NULL,
    tenant_db VARCHAR(255),
    entity_id VARCHAR(255) NOT NULL,
    action VARCHAR(50) NOT NULL,
    previous_value TEXT,
    new_value TEXT,
    modified_by VARCHAR(255),
    keycloak_id VARCHAR(255),
    modified_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    client_ip VARCHAR(50)
);
CREATE INDEX IF NOT EXISTS idx_audit_log_sync ON audit_log (entity_name, action, modified_at);
CREATE INDEX IF NOT EXISTS idx_audit_log_entity_id ON audit_log (entity_id);

CREATE TABLE IF NOT EXISTS api_usage (
    id BIGSERIAL PRIMARY KEY,
    user_id VARCHAR(255) NOT NULL,
    api_path VARCHAR(255) NOT NULL,
    tenant_db VARCHAR(255),
    usage_count BIGINT NOT NULL DEFAULT 0,
    max_limit BIGINT NOT NULL DEFAULT 1000,
    last_accessed TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS tenant_roles CASCADE;
DROP TABLE IF EXISTS audit_log CASCADE;
DROP TABLE IF EXISTS api_usage CASCADE;
-- +goose StatementEnd
