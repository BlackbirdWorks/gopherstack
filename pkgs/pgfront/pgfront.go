// Package pgfront holds the PostgreSQL wire front-end steps shared by the emulators that put a
// TLS and token-authentication proxy in front of a Postgres container.
package pgfront

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

const (
	severityFatal    = "FATAL"
	codeAuthFailed   = "28000"
	cancelDialTimout = 10 * time.Second
)

var errUnsupportedStartup = errors.New("unsupported startup message")

// Conn is a client connection with its protocol backend; TLS is true once the client upgraded.
type Conn struct {
	net.Conn
	Backend *pgproto3.Backend
	TLS     bool
}

// Fatal sends a FATAL ErrorResponse.
func (c *Conn) Fatal(code, msg string) {
	c.Backend.Send(&pgproto3.ErrorResponse{
		Severity: severityFatal, SeverityUnlocalized: severityFatal, Code: code, Message: msg,
	})
	_ = c.Backend.Flush()
}

// Accept reads startup messages until the StartupMessage: it answers SSLRequest (TLS upgrade, or a refusal when
// tlsCfg is nil), refuses GSS encryption and hands a CancelRequest to onCancel.
func Accept(
	conn net.Conn, tlsCfg *tls.Config, onCancel func(*pgproto3.CancelRequest),
) (*Conn, *pgproto3.StartupMessage, error) {
	c := &Conn{Conn: conn, Backend: pgproto3.NewBackend(conn, conn)}

	for {
		msg, err := c.Backend.ReceiveStartupMessage()
		if err != nil {
			return nil, nil, fmt.Errorf("startup: %w", err)
		}

		switch m := msg.(type) {
		case *pgproto3.SSLRequest:
			if c, err = negotiateSSL(c, tlsCfg); err != nil {
				return nil, nil, err
			}
		case *pgproto3.GSSEncRequest:
			if _, err = conn.Write([]byte{'N'}); err != nil {
				return nil, nil, fmt.Errorf("gss refuse: %w", err)
			}
		case *pgproto3.StartupMessage:
			return c, m, nil
		case *pgproto3.CancelRequest:
			onCancel(m)

			return nil, nil, io.EOF
		default:
			return nil, nil, errUnsupportedStartup
		}
	}
}

func negotiateSSL(c *Conn, tlsCfg *tls.Config) (*Conn, error) {
	if tlsCfg == nil {
		if _, err := c.Conn.Write([]byte{'N'}); err != nil {
			return nil, fmt.Errorf("ssl refuse: %w", err)
		}

		return c, nil
	}

	if _, err := c.Conn.Write([]byte{'S'}); err != nil {
		return nil, fmt.Errorf("ssl accept: %w", err)
	}

	tc := tls.Server(c.Conn, tlsCfg)
	if err := tc.HandshakeContext(context.Background()); err != nil {
		return nil, fmt.Errorf("tls handshake: %w", err)
	}

	return &Conn{Conn: tc, Backend: pgproto3.NewBackend(tc, tc), TLS: true}, nil
}

// ForwardCancel relays a CancelRequest to the upstream at addr.
func ForwardCancel(addr string, m *pgproto3.CancelRequest) {
	conn, err := (&net.Dialer{Timeout: cancelDialTimout}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		return
	}

	defer func() { _ = conn.Close() }()

	if buf, eerr := m.Encode(nil); eerr == nil {
		_, _ = conn.Write(buf)
	}
}

// RequestPassword asks for a cleartext password and returns it; false means the exchange ended.
func (c *Conn) RequestPassword() (string, bool) {
	c.Backend.Send(&pgproto3.AuthenticationCleartextPassword{})

	if err := c.Backend.Flush(); err != nil {
		return "", false
	}

	if err := c.Backend.SetAuthType(pgproto3.AuthTypeCleartextPassword); err != nil {
		return "", false
	}

	msg, err := c.Backend.Receive()
	if err != nil {
		return "", false
	}

	pw, ok := msg.(*pgproto3.PasswordMessage)
	if !ok {
		c.Fatal(codeAuthFailed, "expected password response")

		return "", false
	}

	return pw.Password, true
}

// CompleteStartup tells the client it is authenticated and relays the upstream's session parameters.
func (c *Conn) CompleteStartup(hj *pgconn.HijackedConn) bool {
	c.Backend.Send(&pgproto3.AuthenticationOk{})

	for k, v := range hj.ParameterStatuses {
		c.Backend.Send(&pgproto3.ParameterStatus{Name: k, Value: v})
	}

	c.Backend.Send(&pgproto3.BackendKeyData{ProcessID: hj.PID, SecretKey: hj.SecretKey})
	c.Backend.Send(&pgproto3.ReadyForQuery{TxStatus: hj.TxStatus})

	return c.Backend.Flush() == nil
}
