-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS access_policies (
    id BIGSERIAL PRIMARY KEY,
    endpoint VARCHAR(512) NOT NULL,
    method VARCHAR(16) NOT NULL DEFAULT '*',
    realm_role VARCHAR(255) NOT NULL DEFAULT '*',
    user_id VARCHAR(255),
    effect VARCHAR(8) NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    CONSTRAINT access_policies_effect_check CHECK (effect IN ('ALLOW', 'DENY'))
);

CREATE INDEX IF NOT EXISTS idx_access_policies_active ON access_policies (is_active);

-- One rule per (endpoint, method, role, user) combination. COALESCE keeps NULL
-- and '' from being treated as two different subjects.
CREATE UNIQUE INDEX IF NOT EXISTS uq_access_policies_rule
    ON access_policies (endpoint, method, realm_role, COALESCE(user_id, ''));

-- Seeded examples. All ship INACTIVE on purpose: installing this migration must
-- not change the behaviour of a running system. Review them, then enable with
-- PATCH /management/access-policy/:id/toggle.

-- 1. The common case: restrict an endpoint to a single role with ONE rule.
--    Naming an endpoint in an ALLOW rule turns it into a whitelist, so no
--    companion DENY is needed -- everyone else is refused automatically.
INSERT INTO access_policies (endpoint, method, realm_role, effect, priority, description, is_active)
SELECT '/api/system/metrics', 'GET', 'ROLE_REALM_ADMIN', 'ALLOW', 0,
       'Example: restrict runtime telemetry to ROLE_REALM_ADMIN. One rule is enough; all other roles are denied because the endpoint is now a whitelist.', FALSE
WHERE NOT EXISTS (
    SELECT 1 FROM access_policies
    WHERE endpoint = '/api/system/metrics' AND method = 'GET' AND realm_role = 'ROLE_REALM_ADMIN'
);

-- 2. A pure blacklist: block one role, leave everyone else untouched. With no
--    ALLOW rule naming this endpoint it does not become a whitelist.
INSERT INTO access_policies (endpoint, method, realm_role, effect, priority, description, is_active)
SELECT '/api/admin/*', '*', 'ROLE_CONTRACTOR', 'DENY', 0,
       'Example: deny one role across an entire subtree. Other roles are unaffected.', FALSE
WHERE NOT EXISTS (
    SELECT 1 FROM access_policies
    WHERE endpoint = '/api/admin/*' AND method = '*' AND realm_role = 'ROLE_CONTRACTOR'
);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS access_policies;
-- +goose StatementEnd
