-- name: CreateSociety :one
INSERT INTO societies (id, name, real_ledger_id, virtual_ledger_id)
VALUES (
    $1,
    $2,
    nextval('society_ledger_id_seq'),
    nextval('society_ledger_id_seq')
)
RETURNING id, name, is_archived, real_ledger_id, virtual_ledger_id;

-- name: ReadSociety :one
SELECT id, name, is_archived
FROM societies
WHERE id = $1;

-- name: ArchiveSociety :exec
UPDATE societies SET is_archived = TRUE WHERE id = $1;
