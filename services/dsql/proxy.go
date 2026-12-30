package dsql

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/pgfront"
)

const (
	proxyHandshakeTimeout = 15 * time.Second
	proxyUpstreamTimeout  = 10 * time.Second
	proxyMaxFrame         = 64 << 20
	proxyFrameHeader      = 5
	proxyFrameLenSize     = 4
	pgPasswordFailedCode  = "28P01"
	pgAuthFailedCode      = "28000"
	pgConnFailureCode     = "08006"
	pgNoDatabaseCode      = "3D000"
	pgFatal               = "FATAL"
	pumpDirections        = 2
	frameQuery            = 'Q'
	frameParse            = 'P'
	postgresScheme        = "postgres"
	connMaxDuration       = time.Hour
)

var (
	errInvalidFrame  = errors.New("invalid frame length")
	errFrameTooLarge = errors.New("frame too large")
)

func (i *dockerInstance) acceptLoop() {
	for {
		conn, err := i.ln.Accept()
		if err != nil {
			return
		}

		if !i.conns.add(conn) {
			continue
		}

		i.wg.Go(func() {
			defer i.conns.remove(conn)

			i.serve(conn)
		})
	}
}

func (i *dockerInstance) serve(raw net.Conn) {
	defer func() { _ = raw.Close() }()
	defer logger.Recover(context.Background(), "dsql.proxy", nil)

	_ = raw.SetDeadline(time.Now().Add(proxyHandshakeTimeout))

	c, start, err := pgfront.Accept(raw, i.tlsCfg, i.forwardCancel)
	if err != nil {
		return
	}

	defer func() { _ = c.Close() }()

	up, ok := i.authenticate(c, start)
	if !ok {
		return
	}

	defer func() { _ = up.Close() }()

	_ = c.SetDeadline(time.Time{})

	pump(c.Conn, up, connLifetime{max: connMaxDuration, now: i.l.cfg.Now})
}

func (i *dockerInstance) forwardCancel(m *pgproto3.CancelRequest) {
	h, p := i.srv.Endpoint()
	pgfront.ForwardCancel(net.JoinHostPort(h, strconv.Itoa(p)), m)
}

type upstreamLogin struct {
	user     string
	password string
}

// authenticate completes the client handshake and returns the authenticated upstream connection.
func (i *dockerInstance) authenticate(c *pgfront.Conn, start *pgproto3.StartupMessage) (net.Conn, bool) {
	user := start.Parameters["user"]

	if !c.TLS {
		c.Fatal(pgAuthFailedCode, "SSL/TLS connection is required")

		return nil, false
	}

	db := start.Parameters["database"]
	if db == "" {
		db = user
	}

	if db != dataPlaneDB {
		c.Fatal(pgNoDatabaseCode, fmt.Sprintf("database %q does not exist", db))

		return nil, false
	}

	pw, ok := c.RequestPassword()
	if !ok {
		return nil, false
	}

	login, ok := i.verify(c, user, pw)
	if !ok {
		return nil, false
	}

	up, hj, ok := i.dialUpstream(c, login, start)
	if !ok {
		return nil, false
	}

	if !c.CompleteStartup(hj) {
		_ = up.Close()

		return nil, false
	}

	return up, true
}

// loginFailureMessage uses the texts of the Aurora DSQL troubleshooting page (authentication errors).
func loginFailureMessage(err error, user string) string {
	if errors.Is(err, errTokenRole) {
		action := tokenActionUser
		if user != adminRole {
			action = tokenActionAdmin
		}

		return fmt.Sprintf("Wrong user to action mapping. user: %s, action: %s", user, action)
	}

	return fmt.Sprintf("IAM authentication failed for user %q", user)
}

func (i *dockerInstance) verify(c *pgfront.Conn, user, password string) (upstreamLogin, bool) {
	deny := func(err error) (upstreamLogin, bool) {
		logger.Load(context.Background()).Info("dsql: IAM authentication refused", "cluster", i.ref.ID,
			"user", user, "error", err)
		c.Fatal(pgPasswordFailedCode, loginFailureMessage(err, user))

		return upstreamLogin{}, false
	}

	cfg := i.l.cfg.Auth()
	if cfg == nil {
		return deny(errTokenUnknownID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), proxyUpstreamTimeout)
	defer cancel()

	var secret string

	granted := func(role, arn string) bool {
		s, ok := i.roleLogin(ctx, role, arn)
		secret = s

		return ok
	}

	ip, _, _ := net.SplitHostPort(c.RemoteAddr().String())
	target := authTarget{
		endpoint: i.ref.Endpoint, region: i.ref.Region, arn: i.ref.ARN, port: i.port, policy: i.l.cfg.Policy(i.ref.ID),
	}

	sess, err := authenticateToken(*cfg, target, user, password, ip, i.l.cfg.Now(), granted)
	if err != nil {
		return deny(err)
	}

	if sess.role == adminRole {
		return upstreamLogin{user: adminRole, password: i.adminPW}, true
	}

	return upstreamLogin{user: sess.role, password: secret}, true
}

func (i *dockerInstance) dialUpstream(
	c *pgfront.Conn, login upstreamLogin, start *pgproto3.StartupMessage,
) (net.Conn, *pgconn.HijackedConn, bool) {
	h, p := i.srv.Endpoint()
	u := url.URL{
		Scheme: postgresScheme, User: url.UserPassword(login.user, login.password),
		Host: net.JoinHostPort(h, strconv.Itoa(p)), Path: "/" + dataPlaneDB, RawQuery: "sslmode=disable",
	}

	cfg, err := pgconn.ParseConfig(u.String())
	if err != nil {
		c.Fatal(pgConnFailureCode, "invalid connection parameters")

		return nil, nil, false
	}

	cfg.ConnectTimeout = proxyUpstreamTimeout

	for k, v := range start.Parameters {
		if k != "user" && k != "database" && k != "replication" && k != "options" {
			cfg.RuntimeParams[k] = v
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), proxyUpstreamTimeout)
	defer cancel()

	pc, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		c.Fatal(pgConnFailureCode, "could not connect to the database")

		return nil, nil, false
	}

	var hj *pgconn.HijackedConn

	if err = pc.SyncConn(ctx); err == nil {
		hj, err = pc.Hijack()
	}

	if err != nil {
		_ = pc.Close(ctx)

		c.Fatal(pgConnFailureCode, "upstream connection unavailable")

		return nil, nil, false
	}

	return hj.Conn, hj, true
}

// connLifetime caps a client connection's age on an injectable clock.
type connLifetime struct {
	now func() time.Time
	max time.Duration
}

// watch closes both ends once the clock passes start+max.
func (l connLifetime) watch(stop <-chan struct{}, closeBoth func()) {
	if l.max <= 0 {
		return
	}

	deadline := l.now().Add(l.max)
	timer := time.NewTimer(l.max)

	defer timer.Stop()

	for {
		select {
		case <-stop:
			return
		case <-timer.C:
			rest := deadline.Sub(l.now())
			if rest <= 0 {
				closeBoth()

				return
			}

			timer.Reset(rest)
		}
	}
}

func pump(client, upstream net.Conn, life connLifetime) {
	done := make(chan struct{}, pumpDirections)
	stop := make(chan struct{})

	defer close(stop)

	go life.watch(stop, func() {
		_ = client.Close()
		_ = upstream.Close()
	})

	go func() {
		_, _ = io.Copy(client, upstream)

		done <- struct{}{}
	}()

	go func() {
		_ = relayFrontend(upstream, client)

		done <- struct{}{}
	}()

	<-done

	_ = client.Close()
	_ = upstream.Close()

	<-done
}

// relayFrontend forwards client messages, rewriting Query and Parse statements through rewriteSQL.
func relayFrontend(dst io.Writer, src io.Reader) error {
	hdr := make([]byte, proxyFrameHeader)

	for {
		if _, err := io.ReadFull(src, hdr); err != nil {
			return fmt.Errorf("read frame: %w", err)
		}

		n := int(binary.BigEndian.Uint32(hdr[1:])) - proxyFrameLenSize
		if n < 0 {
			return errInvalidFrame
		}

		if hdr[0] == frameQuery || hdr[0] == frameParse {
			if err := relayStatement(dst, src, hdr[0], n); err != nil {
				return err
			}

			continue
		}

		if _, err := dst.Write(hdr); err != nil {
			return fmt.Errorf("write header: %w", err)
		}

		if _, err := io.CopyN(dst, src, int64(n)); err != nil {
			return fmt.Errorf("copy body: %w", err)
		}
	}
}

func relayStatement(dst io.Writer, src io.Reader, typ byte, n int) error {
	if n > proxyMaxFrame {
		return errFrameTooLarge
	}

	body := make([]byte, n)
	if _, err := io.ReadFull(src, body); err != nil {
		return fmt.Errorf("read body: %w", err)
	}

	body = rewriteFrame(typ, body)

	out := make([]byte, proxyFrameHeader, proxyFrameHeader+len(body))
	out[0] = typ
	total := uint32(len(body) + proxyFrameLenSize) //nolint:gosec // body bounded by proxyMaxFrame
	binary.BigEndian.PutUint32(out[1:], total)

	if _, err := dst.Write(append(out, body...)); err != nil {
		return fmt.Errorf("write frame: %w", err)
	}

	return nil
}

// rewriteFrame applies rewriteSQL to the statement text of a Query ('Q') or Parse ('P') message body.
func rewriteFrame(typ byte, body []byte) []byte {
	nameEnd := 0

	if typ == frameParse {
		i := bytes.IndexByte(body, 0)
		if i < 0 {
			return body
		}

		nameEnd = i + 1
	}

	end := bytes.IndexByte(body[nameEnd:], 0)
	if end < 0 {
		return body
	}

	orig := string(body[nameEnd : nameEnd+end])

	rewritten := rewriteSQL(orig)
	if rewritten == orig {
		return body
	}

	out := append([]byte(nil), body[:nameEnd]...)
	out = append(out, rewritten...)

	return append(out, body[nameEnd+end:]...)
}
