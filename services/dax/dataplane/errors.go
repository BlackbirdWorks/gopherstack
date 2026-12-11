package dataplane

import (
	"errors"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	ddb "github.com/blackbirdworks/gopherstack/services/dynamodb"
)

const (
	errCodeClassClient  = 4
	errCodeClassAuth    = 23
	errCodeAuthGroup    = 31
	errCodeAuthDenied   = 33
	errCodeClassDDB     = 37
	errCodeDDBService   = 38
	errCodeDDBTyped     = 39
	errCodeTxnCanceled  = "TransactionCanceledException"
	errCodeValidation   = "ValidationException"
	errCodeAccessDenied = "AccessDeniedException"
	daxCodeValidation   = 46

	daxCodeThroughput     = 40
	daxCodeNotFound       = 41
	daxCodeConditional    = 43
	daxCodeInUse          = 45
	daxCodeInternal       = 47
	daxCodeItemCollection = 48
	daxCodeLimitExceeded  = 49
	daxCodeThrottling     = 50
	daxCodeTxnConflict    = 57
	daxCodeTxnCanceled    = 58
	daxCodeTxnInProgress  = 59
	daxCodeIdempotent     = 60

	cancelReasonFields = 3
)

// daxErrorTypeCodes is the final element of the DAX error-code sequence per
// DynamoDB error name (aws-dax-go client/error.go convertDaxError).
var daxErrorTypeCodes = map[string]int{ //nolint:gochecknoglobals // immutable lookup table
	"ProvisionedThroughputExceededException":   daxCodeThroughput,
	"ResourceNotFoundException":                daxCodeNotFound,
	"ConditionalCheckFailedException":          daxCodeConditional,
	"ResourceInUseException":                   daxCodeInUse,
	errCodeValidation:                          daxCodeValidation,
	"InternalServerError":                      daxCodeInternal,
	"ItemCollectionSizeLimitExceededException": daxCodeItemCollection,
	"LimitExceededException":                   daxCodeLimitExceeded,
	"ThrottlingException":                      daxCodeThrottling,
	"TransactionConflictException":             daxCodeTxnConflict,
	errCodeTxnCanceled:                         daxCodeTxnCanceled,
	"TransactionInProgressException":           daxCodeTxnInProgress,
	"IdempotentParameterMismatchException":     daxCodeIdempotent,
}

// cancelReason is one TransactionCanceledException cancellation reason.
type cancelReason struct {
	code    string
	message string
}

// writeError writes a DAX error response: the error-code sequence the client
// maps to a typed error, the message, and [requestId, errorCode, statusCode].
func (s *Server) writeError(w *Writer, statusCode int, code, message string) error {
	return s.writeErrorWithReasons(w, statusCode, code, message, nil)
}

func (s *Server) writeErrorWithReasons(
	w *Writer, statusCode int, code, message string, reasons []cancelReason,
) error {
	codes := []int{errCodeClassClient, errCodeClassDDB, errCodeDDBService, errCodeDDBTyped}
	if t, ok := daxErrorTypeCodes[code]; ok {
		codes = append(codes, t)
	}

	return s.writeCodedError(w, codes, statusCode, code, message, reasons)
}

func (s *Server) writeCodedError(
	w *Writer, codes []int, statusCode int, code, message string, reasons []cancelReason,
) error {
	if err := w.WriteArrayHeader(len(codes)); err != nil {
		return err
	}

	for _, c := range codes {
		if err := w.WriteInt(c); err != nil {
			return err
		}
	}

	if err := w.WriteString(message); err != nil {
		return err
	}

	infoLen := 3
	if len(reasons) > 0 {
		infoLen = 4
	}

	if err := w.WriteArrayHeader(infoLen); err != nil {
		return err
	}

	if err := w.WriteNull(); err != nil { // requestId
		return err
	}

	if err := w.WriteString(code); err != nil {
		return err
	}

	if err := w.WriteInt(statusCode); err != nil {
		return err
	}

	if len(reasons) == 0 {
		return nil
	}

	return writeCancelReasons(w, reasons)
}

func writeCancelReasons(w *Writer, reasons []cancelReason) error {
	if err := w.WriteArrayHeader(len(reasons) * cancelReasonFields); err != nil {
		return err
	}

	for _, r := range reasons {
		if err := w.WriteString(r.code); err != nil {
			return err
		}

		if r.message == "" {
			if err := w.WriteNull(); err != nil {
				return err
			}
		} else if err := w.WriteString(r.message); err != nil {
			return err
		}

		if err := w.WriteNull(); err != nil { // item
			return err
		}
	}

	return nil
}

// backendErrorInfo extracts the DynamoDB error name, message and cancellation
// reasons from a backend error, whether it is the emulator's own *ddb.Error
// or an SDK typed error.
func backendErrorInfo(err error) (string, []cancelReason) {
	if de, ok := errors.AsType[*ddb.Error](err); ok {
		name := de.Type
		if i := strings.LastIndex(name, "#"); i >= 0 {
			name = name[i+1:]
		}

		reasons := make([]cancelReason, len(de.CancellationReasons))
		for i, r := range de.CancellationReasons {
			reasons[i] = cancelReason{code: r.Code, message: r.Message}
		}

		return name, reasons
	}

	if tc, ok := errors.AsType[*types.TransactionCanceledException](err); ok {
		reasons := make([]cancelReason, len(tc.CancellationReasons))
		for i, r := range tc.CancellationReasons {
			reasons[i] = cancelReason{code: derefStr(r.Code), message: derefStr(r.Message)}
		}

		return errCodeTxnCanceled, reasons
	}

	return sdkErrorName(err), nil
}

func derefStr(p *string) string {
	if p == nil {
		return ""
	}

	return *p
}

func sdkErrorName(err error) string {
	switch {
	case errorsIs[*types.ConditionalCheckFailedException](err):
		return "ConditionalCheckFailedException"
	case errorsIs[*types.ResourceNotFoundException](err):
		return "ResourceNotFoundException"
	case errorsIs[*types.TransactionConflictException](err):
		return "TransactionConflictException"
	case errorsIs[*types.ProvisionedThroughputExceededException](err):
		return "ProvisionedThroughputExceededException"
	case errorsIs[*types.ItemCollectionSizeLimitExceededException](err):
		return "ItemCollectionSizeLimitExceededException"
	case errorsIs[*types.IdempotentParameterMismatchException](err):
		return "IdempotentParameterMismatchException"
	}

	return errCodeValidation
}

func errorsIs[T error](err error) bool {
	_, ok := errors.AsType[T](err)

	return ok
}

// writeBackendError maps a DynamoDB backend error onto a DAX error response.
// Unmapped error types surface as ValidationException.
func (s *Server) writeBackendError(w *Writer, err error) error {
	if ade, ok := errors.AsType[*accessDeniedError](err); ok {
		return s.writeAccessDenied(w, ade.Error())
	}

	name, reasons := backendErrorInfo(err)
	if _, ok := daxErrorTypeCodes[name]; !ok {
		name = errCodeValidation
	}

	msg := err.Error()
	if de, ok := errors.AsType[*ddb.Error](err); ok {
		msg = de.Message
	}

	if name != errCodeTxnCanceled {
		reasons = nil
	}

	return s.writeErrorWithReasons(w, statusBadRequest, name, msg, reasons)
}

// writeAccessDenied writes the authentication-class error sequence
// [4, 23, 31, 33]; aws-dax-go treats codes[1..3] = 23,31,{32,33,34} as an
// auth error (error.go authError) and re-authorizes the connection.
func (s *Server) writeAccessDenied(w *Writer, message string) error {
	codes := []int{errCodeClassClient, errCodeClassAuth, errCodeAuthGroup, errCodeAuthDenied}

	return s.writeCodedError(w, codes, statusBadRequest, errCodeAccessDenied, message, nil)
}
