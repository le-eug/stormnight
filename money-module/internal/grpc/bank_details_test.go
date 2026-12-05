package grpc

import (
	"errors"
	"testing"

	"money-module/internal/service"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBankDetailsErrorStatusesAndRedaction(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{name: "invalid input", err: service.ErrInvalidBankDetails, code: codes.InvalidArgument},
		{name: "budget account", err: service.ErrBankDetailsAccountIsBudget, code: codes.InvalidArgument},
		{name: "missing account", err: service.ErrBankAccountNotFound, code: codes.NotFound},
		{name: "missing details", err: service.ErrBankDetailsNotFound, code: codes.NotFound},
		{name: "archived account", err: service.ErrBankAccountArchived, code: codes.FailedPrecondition},
		{name: "archived society", err: service.ErrBankSocietyArchived, code: codes.FailedPrecondition},
		{name: "internal error", err: errors.New("db error with sensitive input"), code: codes.Internal},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := bankDetailsError(test.err)
			if status.Code(got) != test.code {
				t.Fatalf("expected %s, got %s", test.code, status.Code(got))
			}
			if got.Error() == "" {
				t.Fatal("expected a descriptive gRPC error")
			}
			if test.code == codes.Internal &&
				status.Convert(got).Message() == "db error with sensitive input" {
				t.Fatal("internal error leaked the original error")
			}
		})
	}
}
