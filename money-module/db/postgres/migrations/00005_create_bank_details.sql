-- +goose Up
CREATE TABLE bank_details (
    account_id UUID PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    encrypted_details BYTEA NOT NULL
);

CREATE TABLE bank_details_audit (
    id BIGSERIAL PRIMARY KEY,
    account_id UUID NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('CREATE', 'READ', 'UPDATE', 'ARCHIVE')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE FUNCTION prevent_bank_details_audit_mutation() RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'bank details audit records are immutable';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER bank_details_audit_immutable
BEFORE UPDATE OR DELETE ON bank_details_audit
FOR EACH ROW EXECUTE FUNCTION prevent_bank_details_audit_mutation();

-- +goose Down
DROP TRIGGER bank_details_audit_immutable ON bank_details_audit;
DROP FUNCTION prevent_bank_details_audit_mutation();
DROP TABLE bank_details_audit;
DROP TABLE bank_details;
