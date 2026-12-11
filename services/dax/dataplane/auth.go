package dataplane

import (
	"context"
	"errors"
	"net"

	awsddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Credentials are the identity fields a DAX client sends in authorizeConnection.
type Credentials struct {
	AccessKeyID  string
	SessionToken string
	// SourceIP is the connection's remote IP, the aws:SourceIp condition value.
	SourceIP string
}

// Authorizer decides whether the caller may perform a dax:<Operation> action.
// A nil Authorizer on the server means no authorization (IAM enforcement off).
type Authorizer interface {
	Authorize(ctx context.Context, c Credentials, action string) bool
}

type authorizerBox struct{ a Authorizer }

// connAuth is the identity the connection last authorized with; the zero identity until it authorizes.
type connAuth struct {
	creds Credentials
}

type callAuthKey struct{}

type callAuth struct {
	authz Authorizer
	creds Credentials
}

const (
	actionGetItem            = "dax:GetItem"
	actionPutItem            = "dax:PutItem"
	actionDeleteItem         = "dax:DeleteItem"
	actionUpdateItem         = "dax:UpdateItem"
	actionQuery              = "dax:Query"
	actionScan               = "dax:Scan"
	actionBatchGetItem       = "dax:BatchGetItem"
	actionBatchWriteItem     = "dax:BatchWriteItem"
	actionConditionCheckItem = "dax:ConditionCheckItem"
)

var errCloseAfterReply = errors.New("dax: close connection after reply")

type accessDeniedError struct{ action string }

func (e *accessDeniedError) Error() string {
	return "AccessDeniedException: the caller is not authorized to perform: " + e.action
}

// SetAuthorizer installs the per-request authorizer; nil disables authorization.
func (s *Server) SetAuthorizer(a Authorizer) {
	if a == nil {
		s.authz.Store(nil)

		return
	}

	s.authz.Store(&authorizerBox{a: a})
}

func (s *Server) authorizer() Authorizer {
	if b := s.authz.Load(); b != nil {
		return b.a
	}

	return nil
}

func allDataActions() []string {
	return []string{
		actionGetItem, actionPutItem, actionDeleteItem, actionUpdateItem, actionQuery, actionScan,
		actionBatchGetItem, actionBatchWriteItem, actionConditionCheckItem,
	}
}

func methodActions(method int) []string {
	switch method {
	case methodGetItem:
		return []string{actionGetItem}
	case methodPutItem:
		return []string{actionPutItem}
	case methodDeleteItem:
		return []string{actionDeleteItem}
	case methodUpdateItem:
		return []string{actionUpdateItem}
	case methodQuery:
		return []string{actionQuery}
	case methodScan:
		return []string{actionScan}
	case methodBatchGetItem:
		return []string{actionBatchGetItem}
	case methodBatchWriteItem:
		return []string{actionBatchWriteItem}
	default:
		return allDataActions()
	}
}

// admit gates every call but Endpoints: the caller must hold at least one dax data action. A connection
// that never sent authorizeConnection is the zero identity, which the authorizer decides like an HTTP
// request without credentials. The precise per-operation action is enforced after the body is read (gateBackend).
// It reports true when a denial was written and the connection must close, because the unread
// request body cannot be skipped without knowing the method's shape.
func (s *Server) admit(r *Reader, w *Writer, method int) (bool, error) {
	a := s.authorizer()
	if a == nil || method == methodEndpoints {
		return false, nil
	}

	var creds Credentials
	if r.auth != nil {
		creds = r.auth.creds
	}

	for _, act := range append(methodActions(method), allDataActions()...) {
		if a.Authorize(s.baseCtx, creds, act) {
			return false, nil
		}
	}

	if err := s.writeAccessDenied(w, (&accessDeniedError{action: "dax"}).Error()); err != nil {
		return true, err
	}

	return true, errCloseAfterReply
}

// authorizeAction checks one action against the caller identity carried on ctx. When an authorizer is
// installed (required) a context without an identity is denied, so a handler that forgets requestContext fails closed.
func authorizeAction(ctx context.Context, required bool, action string) error {
	ca, ok := ctx.Value(callAuthKey{}).(*callAuth)
	if !ok || ca == nil {
		if required {
			return &accessDeniedError{action: action}
		}

		return nil
	}

	if ca.authz.Authorize(ctx, ca.creds, action) {
		return nil
	}

	return &accessDeniedError{action: action}
}

// gateBackend authorizes each data operation against the caller identity on its context.
// DescribeTable passes: key-schema lookups are not a dax data action.
type gateBackend struct {
	inner    Backend
	required func() bool
}

var _ Backend = gateBackend{}

func (g gateBackend) GetItem(ctx context.Context, in *awsddb.GetItemInput) (*awsddb.GetItemOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionGetItem); err != nil {
		return nil, err
	}

	return g.inner.GetItem(ctx, in)
}

func (g gateBackend) PutItem(ctx context.Context, in *awsddb.PutItemInput) (*awsddb.PutItemOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionPutItem); err != nil {
		return nil, err
	}

	return g.inner.PutItem(ctx, in)
}

func (g gateBackend) DeleteItem(ctx context.Context, in *awsddb.DeleteItemInput) (*awsddb.DeleteItemOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionDeleteItem); err != nil {
		return nil, err
	}

	return g.inner.DeleteItem(ctx, in)
}

func (g gateBackend) UpdateItem(ctx context.Context, in *awsddb.UpdateItemInput) (*awsddb.UpdateItemOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionUpdateItem); err != nil {
		return nil, err
	}

	return g.inner.UpdateItem(ctx, in)
}

func (g gateBackend) Query(ctx context.Context, in *awsddb.QueryInput) (*awsddb.QueryOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionQuery); err != nil {
		return nil, err
	}

	return g.inner.Query(ctx, in)
}

func (g gateBackend) Scan(ctx context.Context, in *awsddb.ScanInput) (*awsddb.ScanOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionScan); err != nil {
		return nil, err
	}

	return g.inner.Scan(ctx, in)
}

func (g gateBackend) BatchGetItem(
	ctx context.Context, in *awsddb.BatchGetItemInput,
) (*awsddb.BatchGetItemOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionBatchGetItem); err != nil {
		return nil, err
	}

	return g.inner.BatchGetItem(ctx, in)
}

func (g gateBackend) BatchWriteItem(
	ctx context.Context, in *awsddb.BatchWriteItemInput,
) (*awsddb.BatchWriteItemOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionBatchWriteItem); err != nil {
		return nil, err
	}

	return g.inner.BatchWriteItem(ctx, in)
}

func (g gateBackend) TransactGetItems(
	ctx context.Context, in *awsddb.TransactGetItemsInput,
) (*awsddb.TransactGetItemsOutput, error) {
	if err := authorizeAction(ctx, g.required(), actionGetItem); err != nil {
		return nil, err
	}

	return g.inner.TransactGetItems(ctx, in)
}

func (g gateBackend) TransactWriteItems(
	ctx context.Context, in *awsddb.TransactWriteItemsInput,
) (*awsddb.TransactWriteItemsOutput, error) {
	for _, it := range in.TransactItems {
		if err := authorizeAction(ctx, g.required(), transactWriteAction(it)); err != nil {
			return nil, err
		}
	}

	return g.inner.TransactWriteItems(ctx, in)
}

func (g gateBackend) DescribeTable(
	ctx context.Context, in *awsddb.DescribeTableInput,
) (*awsddb.DescribeTableOutput, error) {
	return g.inner.DescribeTable(ctx, in)
}

func transactWriteAction(it types.TransactWriteItem) string {
	switch {
	case it.Put != nil:
		return actionPutItem
	case it.Update != nil:
		return actionUpdateItem
	case it.Delete != nil:
		return actionDeleteItem
	default:
		return actionConditionCheckItem
	}
}

func remoteIP(conn net.Conn) string {
	addr := conn.RemoteAddr()
	if addr == nil {
		return ""
	}

	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return addr.String()
	}

	return host
}
