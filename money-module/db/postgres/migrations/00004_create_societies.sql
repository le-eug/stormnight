-- +goose Up
CREATE SEQUENCE society_ledger_id_seq AS INTEGER START WITH 100;

CREATE TABLE societies (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    is_archived BOOLEAN NOT NULL DEFAULT FALSE,
    real_ledger_id INTEGER NOT NULL UNIQUE,
    virtual_ledger_id INTEGER NOT NULL UNIQUE,
    CHECK (real_ledger_id <> virtual_ledger_id)
);

INSERT INTO societies (id, name, real_ledger_id, virtual_ledger_id)
VALUES (
    '00000000-0000-0000-0000-000000000001',
    'Default Society',
    67,
    69
);

ALTER TABLE accounts ADD COLUMN society_id UUID;
UPDATE accounts
SET society_id = '00000000-0000-0000-0000-000000000001';
ALTER TABLE accounts ALTER COLUMN society_id SET NOT NULL;
ALTER TABLE accounts
    ADD CONSTRAINT accounts_society_id_fkey
    FOREIGN KEY (society_id) REFERENCES societies(id);
CREATE INDEX accounts_society_id_idx ON accounts(society_id);

-- +goose Down
DROP INDEX accounts_society_id_idx;
ALTER TABLE accounts DROP CONSTRAINT accounts_society_id_fkey;
ALTER TABLE accounts DROP COLUMN society_id;
DROP TABLE societies;
DROP SEQUENCE society_ledger_id_seq;
