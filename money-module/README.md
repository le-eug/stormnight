# *Warchest Money Module*
## What is Money Module:
This is an implementation of a logged ledger around Tigerbeetle as the OLTP and Postgres as the OLGP.


# For Developers:
## Use of directories:
### Cmd:
Money module drivers and handlers here 
### Internal:
Private code, for money-module this will just be our config
Folder has special treatment from Go compilers
Money-Module business logic should also exist here
Simple MVC like structure with grpc/service/repository layers here
### Pkg:
Public code, basically library code/generic helps should be placed here
### Cmd:
Only main.go will live here for now
## Endpoints:

All endpoints are exposed over gRPC under the `money_module.MoneyModule` service (defined in `protos/mm.proto`). All `UUID` fields expect 16 raw bytes (`bytes value`).

### Society Management

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `CreateSociety` | `CreateSocietyRequest` (`name`) | `Society` | Creates a society and provisions its TigerBeetle system accounts and dedicated real/virtual ledger IDs. |
| `ReadSociety` | `ReadSocietyRequest` (`id`) | `Society` | Returns society metadata and archive state. |
| `ArchiveSociety` | `ArchiveSocietyRequest` (`id`) | `Society` | Soft-archives a society; wallets in it can no longer transact. |

### Account & Budget Management (Metadata)

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `CreateAccount` | `CreateAccountRequest` (`owner_type`, `owner_id`, `budget_name`, `society_id`) | `WalletDetailsResponse` | Creates a real account in Postgres and the society's real TigerBeetle ledger. |
| `ReadAccount` | `GetWalletDetailsRequest` (`id`) | `WalletDetailsResponse` | Returns metadata (`owner_type`, `owner_id`, `wallet_type`, `wallet_name`, `is_archived`, `society_id`) for a real account. |
| `UpdateAccount` | `UpdateAccountRequest` (`id`, `owner_type`, `owner_id`, `wallet_name`) | `WalletDetailsResponse` | Updates a real account's metadata *(currently unimplemented in service layer)*. |
| `ArchiveAccount` | `ArchiveWalletRequest` (`id`) | `WalletDetailsResponse` | Soft-archives a real account (`archived_at = NOW()`). |
| `CreateBudget` | `CreateBudgetRequest` (`owner_type`, `owner_id`, `budget_name`, `society_id`) | `WalletDetailsResponse` | Creates a budget in Postgres and the society's virtual TigerBeetle ledger. |
| `ReadBudget` | `GetWalletDetailsRequest` (`id`) | `WalletDetailsResponse` | Returns metadata, including `society_id`, for a virtual budget. |
| `UpdateBudget` | `UpdateBudgetRequest` (`id`, `owner_type`, `owner_id`, `wallet_name`) | `WalletDetailsResponse` | Updates a virtual budget's metadata *(currently unimplemented in service layer)*. |
| `ArchiveBudget` | `ArchiveWalletRequest` (`id`) | `WalletDetailsResponse` | Soft-archives a virtual budget (`archived_at = NOW()`). |

### Money & Transfer Routes

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `PayAccountFromBudget` | `PaymentRequest` (`payer_id` = budget, `payee_id` = account, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds within one society through its isolated virtual/real liquidity pools. |
| `PayBudgetFromAccount` | `PaymentRequest` (`payer_id` = account, `payee_id` = budget, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds within one society through its isolated real/virtual liquidity pools. |
| `PayRootFromAccount` | `RootPaymentRequest` (`non_root_id`, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds from a real account to that society's root account. |
| `PayAccountFromRoot` | `RootPaymentRequest` (`non_root_id`, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds from that society's root account into a real account. |
| `SendBetweenBudgets` | `SendRequest` (`payer_id`, `payee_id`, `amount`) | `SendResponse` (`transaction_id`, `status`) | Moves funds between budgets in the same society. |
| `GetAccountTransfers` | `TransfersRequest` (`id`) | `TransfersResponse` (`repeated Transfer`) | Lists debits and credits from TigerBeetle for a real account. |
| `GetBudgetTransfers` | `TransfersRequest` (`id`) | `TransfersResponse` (`repeated Transfer`) | Lists debits and credits from TigerBeetle for a virtual budget. |
| `GetSocietyTransfers` | `SocietyTransfersRequest` (`society_id`) | `TransfersResponse` | Lists and de-duplicates TigerBeetle transfers belonging to the requested society. |

TigerBeetle remains the source of truth for balances and transfers; transfer writes are not duplicated in Postgres. Postgres stores each wallet's `society_id` and the ledger IDs allocated to each society. Cross-society transfers are rejected.

### Banking Information

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `CreateBankDetails` | `CreateBankDetailsRequest` | `BankDetailsResponse` | Creates encrypted bank details for an active real account. |
| `ReadBankDetails` | `ReadBankDetailsRequest` | `BankDetailsResponse` | Reads bank details and records the access in the audit log. |
| `UpdateBankDetails` | `UpdateBankDetailsRequest` | `BankDetailsResponse` | Corrects existing bank details and records the update. |
| `ArchiveBankDetails` | `ArchiveBankDetailsRequest` | `google.protobuf.Empty` | Permanently deletes stored banking ciphertext and records the archive. |

The banking RPCs attach details only to active real accounts. BSB, account number, and account holder name are stored together as AES-256-GCM ciphertext in Postgres; responses include the BSB and holder name but only the last four account-number digits. Create, read, update, and archive append audit records containing the account ID and action, never banking values. Archiving hard-deletes the encrypted details while retaining the audit record.

The service requires `MM_BANK_ENCRYPTION_KEY` at startup. Set it to standard-base64-encoded 32-byte key material and keep the same secret across container restarts; losing or rotating the key without re-encrypting existing records makes them unreadable. The development Compose stack defaults to the public SHA-256 hash of `I love stormnight` for competition testing only; this predictable key is not secure and must be overridden in any production deployment. Deploy the application and its database only in Australian regions.

### gRPC Status Codes (Transfer & Query Routes)
* **`InvalidArgument`**: Malformed/non-16-byte UUID, zero amount, identical payer & payee, or wrong account type (e.g. passing a budget where a real account is expected).
* **`NotFound`**: Account, budget, payer, or payee does not exist in Postgres.
* **`FailedPrecondition`**: Account/budget or society is archived, or funds are insufficient.
* **`PermissionDenied`**: A transfer attempts to cross society boundaries.
* **`Internal`**: Unexpected Postgres or TigerBeetle transport/execution error.

# To Build:
Run command in the warchest folder:

```docker build -f money-module/Dockerfile -t money-module .```