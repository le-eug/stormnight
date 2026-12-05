package grpc

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	constants "money-module/internal/config"
	"money-module/internal/service"
	pb "warchest/protos/mm_pb"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

type MoneyModuleHandler struct {
	pb.UnimplementedMoneyModuleServer
	Svc *service.MoneyModuleService
}

func NewMoneyModuleHandler() *MoneyModuleHandler {
	return &MoneyModuleHandler{}
}

func societyResponse(societyID [16]byte, name string, archived bool) *pb.Society {
	return &pb.Society{
		Id:         &pb.UUID{Value: societyID[:]},
		Name:       name,
		IsArchived: archived,
	}
}

// contextError reports a timed-out or cancelled call (for example a TigerBeetle
// call that hit its deadline) with the matching gRPC code. The outcome of such
// a call is unknown, so it must not be reported as a retry-safe code.
func contextError(err error) (error, bool) {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error()), true
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error()), true
	default:
		return nil, false
	}
}

func societyError(err error) error {
	if ctxErr, ok := contextError(err); ok {
		return ctxErr
	}
	switch {
	case errors.Is(err, service.ErrNameTooLong):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, service.ErrSocietyNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, service.ErrSocietyArchived):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func bankDetailsError(err error) error {
	if ctxErr, ok := contextError(err); ok {
		return ctxErr
	}
	switch {
	case errors.Is(err, service.ErrBankDetailsExist):
		return status.Error(codes.AlreadyExists, "bank details already exist for account")
	case errors.Is(err, service.ErrInvalidBankDetails),
		errors.Is(err, service.ErrBankDetailsAccountIsBudget):
		return status.Error(codes.InvalidArgument, "invalid bank details or account")
	case errors.Is(err, service.ErrBankAccountNotFound),
		errors.Is(err, service.ErrBankDetailsNotFound),
		errors.Is(err, service.ErrSocietyNotFound):
		return status.Error(codes.NotFound, "account or bank details not found")
	case errors.Is(err, service.ErrBankAccountArchived),
		errors.Is(err, service.ErrBankSocietyArchived),
		errors.Is(err, service.ErrSocietyArchived):
		return status.Error(codes.FailedPrecondition, "account or society is archived")
	default:
		return status.Error(codes.Internal, "bank details operation failed")
	}
}

func (h *MoneyModuleHandler) CreateSociety(
	ctx context.Context,
	req *pb.CreateSocietyRequest,
) (*pb.Society, error) {
	society, err := h.Svc.CreateSociety(ctx, req.GetName())
	if err != nil {
		if strings.TrimSpace(req.GetName()) == "" {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return nil, societyError(err)
	}
	return societyResponse(society.ID.Bytes, society.Name, society.IsArchived), nil
}

func (h *MoneyModuleHandler) ReadSociety(
	ctx context.Context,
	req *pb.ReadSocietyRequest,
) (*pb.Society, error) {
	id, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	society, err := h.Svc.ReadSociety(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, status.Error(codes.NotFound, "society not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	return societyResponse(society.ID.Bytes, society.Name, society.IsArchived), nil
}

func (h *MoneyModuleHandler) ArchiveSociety(
	ctx context.Context,
	req *pb.ArchiveSocietyRequest,
) (*pb.Society, error) {
	id, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	society, err := h.Svc.ArchiveSociety(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, status.Error(codes.NotFound, "society not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	return societyResponse(society.ID.Bytes, society.Name, society.IsArchived), nil
}

func walletLookupError(err error) error {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return status.Error(codes.NotFound, "wallet not found")
	case errors.Is(err, service.ErrWalletWrongType):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func (h *MoneyModuleHandler) CreateAccount(
	ctx context.Context,
	req *pb.CreateAccountRequest,
) (*pb.WalletDetailsResponse, error) {
	ownerID, err := parseUUID(req.GetOwnerId(), "owner_id")
	if err != nil {
		return nil, err
	}
	societyID, err := parseUUID(req.GetSocietyId(), "society_id")
	if err != nil {
		return nil, err
	}
	walletID := tb.ID().Bytes()
	err = h.Svc.CreateWalletForSociety(
		ctx, walletID, ownerID, req.BudgetName, req.OwnerType.String(), constants.ACCOUNT, societyID,
	)
	if err != nil {
		return nil, societyError(err)
	}

	out := &pb.WalletDetailsResponse{
		Id:         &pb.UUID{Value: walletID[:]},
		OwnerType:  req.OwnerType,
		OwnerId:    &pb.UUID{Value: ownerID[:]},
		WalletType: pb.WalletType_ACCOUNT,
		WalletName: req.BudgetName,
		SocietyId:  req.SocietyId,
	}
	return out, nil
}

func (h *MoneyModuleHandler) ReadAccount(
	ctx context.Context,
	req *pb.GetWalletDetailsRequest,
) (*pb.WalletDetailsResponse, error) {
	uuid, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}

	ownerType, ownerId, walletType, walletName, isArchived, societyID, err :=
		h.Svc.ReadWallet(ctx, uuid, constants.ACCOUNT)
	if err != nil {
		return nil, walletLookupError(err)
	}

	out := &pb.WalletDetailsResponse{
		OwnerType:  ownerType,
		WalletType: walletType,
		WalletName: walletName,
		Id:         req.Id,
		IsArchived: isArchived,
		OwnerId:    ownerId,
		SocietyId:  &pb.UUID{Value: societyID[:]},
	}
	return out, nil
}

func (h *MoneyModuleHandler) UpdateAccount(
	ctx context.Context,
	req *pb.UpdateAccountRequest,
) (*pb.WalletDetailsResponse, error) {

	if req.GetId().String() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id cannot be empty")
	}
	uuid := [16]byte(req.GetId().Value)
	owner_uuid := [16]byte(req.GetOwnerId().Value)

	err := h.Svc.UpdateAccount(
		ctx,
		uuid,
		req.OwnerType.String(),
		owner_uuid,
		req.WalletName,
		constants.ACCOUNT,
	)
	if err != nil {
		//TODO: Determine what the error code should be
		return nil, status.Error(codes.Internal, "User already exists")
	}
	ownerType, ownerId, walletType, walletName, isArchived, societyID, err :=
		h.Svc.ReadWallet(ctx, uuid, constants.ACCOUNT)

	if err != nil {
		//TODO: Determine what the error code should be
		return nil, status.Error(codes.Internal, "User already exists")
	}

	out := &pb.WalletDetailsResponse{
		OwnerType:  ownerType,
		WalletType: walletType,
		WalletName: walletName,
		Id:         req.Id,
		IsArchived: isArchived,
		OwnerId:    ownerId,
		SocietyId:  &pb.UUID{Value: societyID[:]},
	}
	return out, nil
}

func (h *MoneyModuleHandler) ArchiveAccount(
	ctx context.Context,
	req *pb.ArchiveWalletRequest,
) (*pb.WalletDetailsResponse, error) {
	uuid, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	if _, _, _, _, _, _, err := h.Svc.ReadWallet(ctx, uuid, constants.ACCOUNT); err != nil {
		return nil, walletLookupError(err)
	}
	if err := h.Svc.ArchiveAccount(ctx, uuid); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	ownerType, ownerId, walletType, walletName, isArchived, societyID, err :=
		h.Svc.ReadWallet(ctx, uuid, constants.ACCOUNT)
	if err != nil {
		return nil, walletLookupError(err)
	}

	out := &pb.WalletDetailsResponse{
		OwnerType:  ownerType,
		WalletType: walletType,
		WalletName: walletName,
		Id:         req.Id,
		IsArchived: isArchived,
		OwnerId:    ownerId,
		SocietyId:  &pb.UUID{Value: societyID[:]},
	}
	return out, nil
}

func (h *MoneyModuleHandler) CreateBudget(
	ctx context.Context,
	req *pb.CreateBudgetRequest,
) (*pb.WalletDetailsResponse, error) {
	ownerID, err := parseUUID(req.GetOwnerId(), "owner_id")
	if err != nil {
		return nil, err
	}
	societyID, err := parseUUID(req.GetSocietyId(), "society_id")
	if err != nil {
		return nil, err
	}
	walletID := tb.ID().Bytes()
	err = h.Svc.CreateWalletForSociety(
		ctx, walletID, ownerID, req.BudgetName, req.OwnerType.String(), constants.BUDGET, societyID,
	)
	if err != nil {
		return nil, societyError(err)
	}

	out := &pb.WalletDetailsResponse{
		Id:         &pb.UUID{Value: walletID[:]},
		OwnerType:  req.OwnerType,
		OwnerId:    &pb.UUID{Value: ownerID[:]},
		WalletType: pb.WalletType_BUDGET,
		WalletName: req.BudgetName,
		SocietyId:  req.SocietyId,
	}
	return out, nil
}

func (h *MoneyModuleHandler) ReadBudget(
	ctx context.Context,
	req *pb.GetWalletDetailsRequest,
) (*pb.WalletDetailsResponse, error) {
	uuid, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}

	ownerType, ownerId, walletType, walletName, isArchived, societyID, err :=
		h.Svc.ReadWallet(ctx, uuid, constants.BUDGET)
	if err != nil {
		return nil, walletLookupError(err)
	}

	out := &pb.WalletDetailsResponse{
		OwnerType:  ownerType,
		WalletType: walletType,
		WalletName: walletName,
		Id:         req.Id,
		IsArchived: isArchived,
		OwnerId:    ownerId,
		SocietyId:  &pb.UUID{Value: societyID[:]},
	}
	return out, nil
}

func (h *MoneyModuleHandler) UpdateBudget(
	ctx context.Context,
	req *pb.UpdateBudgetRequest,
) (*pb.WalletDetailsResponse, error) {
	if req.GetId().String() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id cannot be empty")
	}
	uuid := [16]byte(req.GetId().Value)
	owner_uuid := [16]byte(req.GetOwnerId().Value)

	err := h.Svc.UpdateAccount(
		ctx, uuid, req.OwnerType.String(), owner_uuid, req.WalletName, constants.BUDGET,
	)
	if err != nil {
		//TODO: Determine what the error code should be
		return nil, status.Error(codes.Internal, "User already exists")
	}
	ownerType, ownerId, walletType, walletName, isArchived, societyID, err :=
		h.Svc.ReadWallet(ctx, uuid, constants.BUDGET)

	if err != nil {
		//TODO: Determine what the error code should be
		return nil, status.Error(codes.Internal, "User already exists")
	}

	out := &pb.WalletDetailsResponse{
		OwnerType:  ownerType,
		WalletType: walletType,
		WalletName: walletName,
		Id:         req.Id,
		IsArchived: isArchived,
		OwnerId:    ownerId,
		SocietyId:  &pb.UUID{Value: societyID[:]},
	}
	return out, nil
}

func (h *MoneyModuleHandler) ArchiveBudget(
	ctx context.Context,
	req *pb.ArchiveWalletRequest,
) (*pb.WalletDetailsResponse, error) {
	uuid, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	if _, _, _, _, _, _, err := h.Svc.ReadWallet(ctx, uuid, constants.BUDGET); err != nil {
		return nil, walletLookupError(err)
	}
	if err := h.Svc.ArchiveAccount(ctx, uuid); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	ownerType, ownerId, walletType, walletName, isArchived, societyID, err :=
		h.Svc.ReadWallet(ctx, uuid, constants.BUDGET)
	if err != nil {
		return nil, walletLookupError(err)
	}

	out := &pb.WalletDetailsResponse{
		OwnerType:  ownerType,
		WalletType: walletType,
		WalletName: walletName,
		Id:         req.Id,
		IsArchived: isArchived,
		OwnerId:    ownerId,
		SocietyId:  &pb.UUID{Value: societyID[:]},
	}
	return out, nil
}

func parseUUID(u *pb.UUID, field string) ([16]byte, error) {
	if u == nil || len(u.GetValue()) != 16 {
		return [16]byte{}, status.Errorf(
			codes.InvalidArgument, "%s must be a 16-byte UUID", field,
		)
	}
	return [16]byte(u.GetValue()), nil
}

func toProtoStatus(txStatus constants.TransactionStatus) pb.Status {
	switch txStatus {
	case constants.TransactionSuccess:
		return pb.Status_PASSED
	default:
		return pb.Status_FAILED
	}
}

func toGRPCError(txStatus constants.TransactionStatus, err error) error {
	if ctxErr, ok := contextError(err); ok {
		return ctxErr
	}
	switch txStatus {
	case constants.TransactionInvalidAmount,
		constants.TransactionSameAccount,
		constants.TransactionInvalidAccountType:
		return status.Error(codes.InvalidArgument, err.Error())
	case constants.TransactionAccountNotFound,
		constants.TransactionPayerNotFound,
		constants.TransactionPayeeNotFound:
		return status.Error(codes.NotFound, err.Error())
	case constants.TransactionAccountArchived,
		constants.TransactionPayerArchived,
		constants.TransactionPayeeArchived,
		constants.TransactionInsufficientFunds,
		constants.TransactionSocietyArchived:
		return status.Error(codes.FailedPrecondition, err.Error())
	case constants.TransactionSocietyMismatch:
		return status.Error(codes.PermissionDenied, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// Money routes
func (h *MoneyModuleHandler) PayAccountFromBudget(
	ctx context.Context,
	req *pb.PaymentRequest,
) (*pb.PaymentResponse, error) {
	budgetUUID, err := parseUUID(req.GetPayerId(), "payer_id")
	if err != nil {
		return nil, err
	}
	accountUUID, err := parseUUID(req.GetPayeeId(), "payee_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.BudgetToAccount(
		ctx, accountUUID, budgetUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) PayBudgetFromAccount(
	ctx context.Context,
	req *pb.PaymentRequest,
) (*pb.PaymentResponse, error) {
	accountUUID, err := parseUUID(req.GetPayerId(), "payer_id")
	if err != nil {
		return nil, err
	}
	budgetUUID, err := parseUUID(req.GetPayeeId(), "payee_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.AccountToBudget(
		ctx, accountUUID, budgetUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) PayRootFromAccount(
	ctx context.Context,
	req *pb.RootPaymentRequest,
) (*pb.PaymentResponse, error) {
	accountUUID, err := parseUUID(req.GetNonRootId(), "non_root_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.AccountToRootAccount(
		ctx, accountUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) PayAccountFromRoot(
	ctx context.Context,
	req *pb.RootPaymentRequest,
) (*pb.PaymentResponse, error) {
	accountUUID, err := parseUUID(req.GetNonRootId(), "non_root_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.RootAccountToAccount(
		ctx, accountUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) SendBetweenBudgets(
	ctx context.Context,
	req *pb.SendRequest,
) (*pb.SendResponse, error) {
	payerUUID, err := parseUUID(req.GetPayerId(), "payer_id")
	if err != nil {
		return nil, err
	}
	payeeUUID, err := parseUUID(req.GetPayeeId(), "payee_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.BudgetToBudget(
		ctx, payerUUID, payeeUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.SendResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.SendResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func toProtoTransfers(transfers []tb.Transfer) []*pb.Transfer {
	out := make([]*pb.Transfer, 0, len(transfers))
	for _, transfer := range transfers {
		id := transfer.UserData128.Bytes()
		if id == ([16]byte{}) {
			id = transfer.ID.Bytes()
		}
		debit := transfer.DebitAccountID.Bytes()
		credit := transfer.CreditAccountID.Bytes()
		out = append(out, &pb.Transfer{
			TransferId: &pb.UUID{Value: id[:]},
			Sender:     &pb.UUID{Value: debit[:]},
			Receiver:   &pb.UUID{Value: credit[:]},
		})
	}
	return out
}

func (h *MoneyModuleHandler) GetAccountTransfers(
	ctx context.Context,
	req *pb.TransfersRequest,
) (*pb.TransfersResponse, error) {
	accountUUID, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}

	transfers, txStatus, err := h.Svc.GetAllAccountTransfers(ctx, accountUUID)
	if err != nil {
		return nil, toGRPCError(txStatus, err)
	}

	return &pb.TransfersResponse{Transfers: toProtoTransfers(transfers)}, nil
}

func (h *MoneyModuleHandler) GetBudgetTransfers(
	ctx context.Context,
	req *pb.TransfersRequest,
) (*pb.TransfersResponse, error) {
	budgetUUID, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}

	transfers, txStatus, err := h.Svc.GetAllBudgetTransfers(ctx, budgetUUID)
	if err != nil {
		return nil, toGRPCError(txStatus, err)
	}

	return &pb.TransfersResponse{Transfers: toProtoTransfers(transfers)}, nil
}

func (h *MoneyModuleHandler) GetSocietyTransfers(
	ctx context.Context,
	req *pb.SocietyTransfersRequest,
) (*pb.TransfersResponse, error) {
	societyID, err := parseUUID(req.GetSocietyId(), "society_id")
	if err != nil {
		return nil, err
	}
	transfers, txStatus, err := h.Svc.GetAllSocietyTransfers(ctx, societyID)
	if err != nil {
		return nil, toGRPCError(txStatus, err)
	}
	return &pb.TransfersResponse{Transfers: toProtoTransfers(transfers)}, nil
}

func (h *MoneyModuleHandler) CreateBankDetails(
	ctx context.Context,
	req *pb.CreateBankDetailsRequest,
) (*pb.BankDetailsResponse, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	response, err := h.Svc.CreateBankDetails(
		ctx,
		accountID,
		req.GetBsb(),
		req.GetAccountNumber(),
		req.GetAccountHolderName(),
	)
	if err != nil {
		return nil, bankDetailsError(err)
	}
	return response, nil
}

func (h *MoneyModuleHandler) ReadBankDetails(
	ctx context.Context,
	req *pb.ReadBankDetailsRequest,
) (*pb.BankDetailsResponse, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	response, err := h.Svc.ReadBankDetails(ctx, accountID)
	if err != nil {
		return nil, bankDetailsError(err)
	}
	return response, nil
}

func (h *MoneyModuleHandler) UpdateBankDetails(
	ctx context.Context,
	req *pb.UpdateBankDetailsRequest,
) (*pb.BankDetailsResponse, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	response, err := h.Svc.UpdateBankDetails(
		ctx,
		accountID,
		req.GetBsb(),
		req.GetAccountNumber(),
		req.GetAccountHolderName(),
	)
	if err != nil {
		return nil, bankDetailsError(err)
	}
	return response, nil
}

func (h *MoneyModuleHandler) ArchiveBankDetails(
	ctx context.Context,
	req *pb.ArchiveBankDetailsRequest,
) (*emptypb.Empty, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	if err := h.Svc.ArchiveBankDetails(ctx, accountID); err != nil {
		return nil, bankDetailsError(err)
	}
	return &emptypb.Empty{}, nil
}
