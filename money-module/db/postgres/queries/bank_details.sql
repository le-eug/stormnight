-- name: CreateBankDetails :exec
WITH inserted AS (
    INSERT INTO bank_details (account_id, encrypted_details)
    VALUES ($1, $2)
    RETURNING account_id
)
INSERT INTO bank_details_audit (account_id, action)
SELECT account_id, 'CREATE'
FROM inserted;

-- name: ReadBankDetails :one
WITH details AS MATERIALIZED (
    SELECT account_id, encrypted_details
    FROM bank_details
    WHERE account_id = $1
),
audit AS (
    INSERT INTO bank_details_audit (account_id, action)
    SELECT account_id, 'READ'
    FROM details
    RETURNING account_id
)
SELECT account_id, encrypted_details
FROM details;

-- name: UpdateBankDetails :one
WITH updated AS (
    UPDATE bank_details
    SET encrypted_details = $2
    WHERE account_id = $1
    RETURNING account_id
),
audit AS (
    INSERT INTO bank_details_audit (account_id, action)
    SELECT account_id, 'UPDATE'
    FROM updated
    RETURNING account_id
)
SELECT account_id
FROM updated;

-- name: ArchiveBankDetails :one
WITH deleted AS (
    DELETE FROM bank_details
    WHERE account_id = $1
    RETURNING account_id
),
audit AS (
    INSERT INTO bank_details_audit (account_id, action)
    SELECT account_id, 'ARCHIVE'
    FROM deleted
    RETURNING account_id
)
SELECT account_id
FROM deleted;
