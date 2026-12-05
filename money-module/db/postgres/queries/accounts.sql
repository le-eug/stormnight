-- name: CreateAccount :exec
INSERT INTO accounts (id, account_type, account_name, owner_type, owner_id, society_id)
VALUES (
    $1, $2, $3, $4, $5, $6
);

-- name: ReadAccount :one
SELECT id, account_type, account_name, owner_type, owner_id, archived_at, society_id
FROM accounts
WHERE id = $1;

-- name: ArchiveAccount :exec
UPDATE accounts SET archived_at = NOW() WHERE id = $1;

-- name: ListSocietyAccounts :many
SELECT id, account_type, account_name, owner_type, owner_id, archived_at, society_id
FROM accounts
WHERE society_id = $1;