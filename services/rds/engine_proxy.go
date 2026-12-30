package rds

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/pkgs/pgfront"
)

const (
	proxyHandshakeTimeout = 15 * time.Second
	proxyUpstreamTimeout  = 10 * time.Second
	proxyMaxGuarded       = 64 << 20
	proxyFrameHeader      = 5
	proxyFrameLenSize     = 4
	pgAuthFailedCode      = "28000"
	pgPasswordFailedCode  = "28P01"
	pgConnFailureCode     = "08006"
	pgFatal               = "FATAL"
	pumpDirections        = 2
	hostLocalhost         = "localhost"
)

// guardedSQL matches statements that would let a token session shed the DB user it was authenticated as.
var guardedSQL = regexp.MustCompile(`(?i)session[\s_]+authorization|\breset\s+all\b|\bdiscard\s+all\b`)

const guardReplacement = `DO $$ BEGIN RAISE EXCEPTION 'permission denied to set parameter "session_authorization"' ` +
	`USING ERRCODE = '42501'; END $$`

var (
	errInvalidFrame  = errors.New("invalid frame length")
	errFrameTooLarge = errors.New("frame too large")
)

// pgProxy fronts a Postgres container: TLS termination plus IAM token authentication.
type pgProxy struct {
	ln     net.Listener
	be     *InMemoryBackend
	lb     *liveDB
	tlsCfg *tls.Config
	conns  connSet
	wg     sync.WaitGroup
	port   int
	once   sync.Once
}

func (p *pgProxy) close() {
	p.once.Do(func() {
		_ = p.ln.Close()

		p.conns.closeAll()

		p.be.engine.releasePort(p.port)
	})
}

func (e *dbEngine) serverTLS() *tls.Config {
	e.tlsOnce.Do(func() {
		ca, err := loadOrCreateEngineCA(e.cfg.CADir)
		if err != nil {
			logger.Load(context.Background()).Warn("rds: local CA unavailable, proxy serves without TLS", "error", err)

			return
		}

		cert, err := ca.serverCert(e.cfg.Host)
		if err != nil {
			logger.Load(context.Background()).Warn("rds: proxy certificate unavailable", "error", err)

			return
		}

		e.ca = ca
		e.tlsCfg = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	})

	return e.tlsCfg
}

// EngineCAPEM returns the PEM of the local CA that signs docker-mode database endpoints, or nil without an engine.
func (b *InMemoryBackend) EngineCAPEM() []byte {
	b.mu.RLock("EngineCAPEM")
	e := b.engine
	b.mu.RUnlock()

	if e == nil || e.serverTLS() == nil {
		return nil
	}

	return append([]byte(nil), e.ca.pem...)
}

func (b *InMemoryBackend) startProxy(lb *liveDB) error {
	e := b.engine

	ln, port, err := e.listen()
	if err != nil {
		return fmt.Errorf("proxy listen: %w", err)
	}

	p := &pgProxy{be: b, lb: lb, ln: ln, port: port, tlsCfg: e.serverTLS()}
	p.wg.Add(1)
	lb.proxy.Store(p)

	select {
	case <-lb.gone:
		p.close()
		p.wg.Done()

		return nil
	default:
	}

	go func() {
		defer p.wg.Done()

		p.acceptLoop()
	}()

	return nil
}

func (p *pgProxy) acceptLoop() {
	for {
		conn, err := p.ln.Accept()
		if err != nil {
			return
		}

		if !p.conns.add(conn) {
			continue
		}

		p.wg.Go(func() {
			defer p.conns.remove(conn)
			defer logger.Recover(context.Background(), "rds.pgproxy", func(any) { _ = conn.Close() })

			p.serve(conn)
		})
	}
}

type proxyTarget struct {
	login EngineLogin
	auth  iamAuthTarget
}

// target snapshots the unit's current IAM and login state; it is read per connection.
func (b *InMemoryBackend) proxyTarget(lb *liveDB, proxyPort int) (proxyTarget, bool) {
	b.mu.RLock("rdsProxyTarget")
	defer b.mu.RUnlock()

	if !b.attachedLocked(lb) {
		return proxyTarget{}, false
	}

	t := proxyTarget{
		login: b.engine.login(lb),
		auth: iamAuthTarget{
			endpoint: net.JoinHostPort(b.engine.cfg.Host, strconv.Itoa(proxyPort)),
			region:   b.region, account: b.accountID, partition: "aws",
		},
	}

	b.fillIAMTarget(lb, &t.auth)

	return t, true
}

func (b *InMemoryBackend) fillIAMTarget(lb *liveDB, a *iamAuthTarget) {
	if strings.HasPrefix(lb.key, unitInstancePrefix) {
		if inst, found := b.instanceUnscopedLocked(normalizeID(lb.resourceID)); found {
			a.enabled, a.resourceID = inst.IAMDatabaseAuthenticationEnabled, inst.DbiResourceID
			a.account = cmp.Or(inst.OwnerAccountID, a.account)
		}

		return
	}

	if c, found := b.clusterUnscopedLocked(normalizeID(lb.resourceID)); found {
		a.enabled, a.resourceID = c.IAMDatabaseAuthenticationEnabled, c.DBClusterResourceID
		a.account = cmp.Or(c.OwnerAccountID, a.account)
	}
}

func sameEndpoint(tokenHost, advertised string) bool {
	if tokenHost == advertised {
		return true
	}

	th, tp, err1 := net.SplitHostPort(tokenHost)
	ah, ap, err2 := net.SplitHostPort(advertised)

	if err1 != nil || err2 != nil || tp != ap {
		return false
	}

	loop := func(h string) bool {
		ip := net.ParseIP(h)

		return h == hostLocalhost || (ip != nil && ip.IsLoopback())
	}

	return loop(th) && loop(ah)
}

func (p *pgProxy) forwardCancel(m *pgproto3.CancelRequest) {
	t, ok := p.be.proxyTarget(p.lb, p.port)
	if !ok {
		return
	}

	pgfront.ForwardCancel(t.login.Addr, m)
}

func (p *pgProxy) serve(raw net.Conn) {
	defer func() { _ = raw.Close() }()

	if !p.be.admitClient(p.lb, raw.RemoteAddr()) {
		return
	}

	release, ok := p.be.beginConn(p.lb)
	if !ok {
		return
	}

	defer release()

	_ = raw.SetDeadline(time.Now().Add(proxyHandshakeTimeout))

	c, start, err := pgfront.Accept(raw, p.tlsCfg, p.forwardCancel)
	if err != nil {
		return
	}

	defer func() { _ = c.Close() }()

	up, guard, ok := p.authenticate(c, start)
	if !ok {
		return
	}

	defer func() { _ = up.Close() }()

	_ = c.SetDeadline(time.Time{})

	pump(c.Conn, up, guard)
}

// authenticate completes the client handshake and returns the authenticated upstream connection.
func (p *pgProxy) authenticate(c *pgfront.Conn, start *pgproto3.StartupMessage) (net.Conn, bool, bool) {
	user := start.Parameters["user"]

	pw, ok := c.RequestPassword()
	if !ok {
		return nil, false, false
	}

	t, ok := p.be.proxyTarget(p.lb, p.port)
	if !ok {
		c.Fatal(pgConnFailureCode, "database is shutting down")

		return nil, false, false
	}

	login, tokenUser := t.login, ""

	if t.auth.enabled && looksLikeAuthToken(pw) {
		tokenUser, ok = p.verifyToken(c, t, user, pw)
		if !ok {
			return nil, false, false
		}
	} else {
		login.User, login.Password = user, pw
	}

	up, hj, ok := p.dialUpstream(c, login, start, tokenUser)
	if !ok {
		return nil, false, false
	}

	if !c.CompleteStartup(hj) {
		_ = up.Close()

		return nil, false, false
	}

	return up, tokenUser != "", true
}

func (p *pgProxy) verifyToken(c *pgfront.Conn, t proxyTarget, user, password string) (string, bool) {
	deny := func() (string, bool) {
		c.Fatal(pgAuthFailedCode, fmt.Sprintf("PAM authentication failed for user %q", user))

		return "", false
	}

	if !c.TLS {
		return deny()
	}

	cfg := p.be.iamAuthConfig()
	if cfg == nil {
		return deny()
	}

	ip, _, _ := net.SplitHostPort(c.RemoteAddr().String())

	dbUser, err := authenticateToken(*cfg, t.auth, password, ip, time.Now())
	if err != nil || dbUser != user {
		logger.Load(context.Background()).Info("rds: IAM database authentication refused", "user", user, "error", err)

		return deny()
	}

	return dbUser, true
}

func (p *pgProxy) dialUpstream(
	c *pgfront.Conn, login EngineLogin, start *pgproto3.StartupMessage, sessionUser string,
) (net.Conn, *pgconn.HijackedConn, bool) {
	db := start.Parameters["database"]
	if db == "" {
		db = start.Parameters["user"]
	}

	u := url.URL{
		Scheme: postgresScheme, User: url.UserPassword(login.User, login.Password), Host: login.Addr, Path: "/" + db,
		RawQuery: "sslmode=disable",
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
		p.relayConnectError(c, err, sessionUser)

		return nil, nil, false
	}

	if sessionUser != "" && sessionUser != login.User {
		_, err = pc.Exec(ctx, "SET SESSION AUTHORIZATION "+quotePGIdent(sessionUser)).ReadAll()
		if err != nil {
			_ = pc.Close(ctx)

			c.Fatal(pgAuthFailedCode, fmt.Sprintf("PAM authentication failed for user %q", sessionUser))

			return nil, nil, false
		}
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

func (p *pgProxy) relayConnectError(c *pgfront.Conn, err error, sessionUser string) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && sessionUser == "" {
		c.Fatal(pgErr.Code, pgErr.Message)

		return
	}

	c.Fatal(pgConnFailureCode, "could not connect to the database")
}

func quotePGIdent(s string) string {
	return `"` + string(bytes.ReplaceAll([]byte(s), []byte(`"`), []byte(`""`))) + `"`
}

func pump(client, upstream net.Conn, guard bool) {
	done := make(chan struct{}, pumpDirections)

	go func() {
		_, _ = io.Copy(client, upstream)

		done <- struct{}{}
	}()

	go func() {
		_ = relayFrontend(upstream, client, guard)

		done <- struct{}{}
	}()

	<-done

	_ = client.Close()
	_ = upstream.Close()

	<-done
}

// relayFrontend forwards client messages, neutralising session-authorization changes when guard is set.
func relayFrontend(dst io.Writer, src io.Reader, guard bool) error {
	hdr := make([]byte, proxyFrameHeader)

	for {
		if _, err := io.ReadFull(src, hdr); err != nil {
			return fmt.Errorf("read frame: %w", err)
		}

		n := int(binary.BigEndian.Uint32(hdr[1:])) - proxyFrameLenSize
		if n < 0 {
			return errInvalidFrame
		}

		if guard && (hdr[0] == 'Q' || hdr[0] == 'P') {
			if err := relayGuarded(dst, src, hdr[0], n); err != nil {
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

func relayGuarded(dst io.Writer, src io.Reader, typ byte, n int) error {
	if n > proxyMaxGuarded {
		return errFrameTooLarge
	}

	body := make([]byte, n)
	if _, err := io.ReadFull(src, body); err != nil {
		return fmt.Errorf("read body: %w", err)
	}

	body = guardBody(typ, body)

	out := make([]byte, proxyFrameHeader, proxyFrameHeader+len(body))
	out[0] = typ
	total := uint32(len(body) + proxyFrameLenSize) //nolint:gosec // body bounded by proxyMaxGuarded
	binary.BigEndian.PutUint32(out[1:], total)

	if _, err := dst.Write(append(out, body...)); err != nil {
		return fmt.Errorf("write frame: %w", err)
	}

	return nil
}

// guardBody swaps a forbidden Query or Parse statement for one that raises a permission error upstream.
func guardBody(typ byte, body []byte) []byte {
	nameEnd := 0

	if typ == 'P' {
		i := bytes.IndexByte(body, 0)
		if i < 0 {
			return body
		}

		nameEnd = i + 1
	}

	end := bytes.IndexByte(body[nameEnd:], 0)
	if end < 0 || !guardedSQL.Match(body[nameEnd:nameEnd+end]) {
		return body
	}

	out := append([]byte(nil), body[:nameEnd]...)
	out = append(out, guardReplacement...)

	return append(out, body[nameEnd+end:]...)
}
