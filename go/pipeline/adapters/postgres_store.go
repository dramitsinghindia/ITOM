// Package adapters provides production-grade implementations of the pipeline
// ports backed by PostgreSQL, Redis, Kafka, HTTP services, etc.

package adapters

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"itom/go/pipeline"
)

// PostgresGroupStore implements pipeline.GroupStore using the PostgreSQL v3
// wire protocol over TCP/TLS with SCRAM-SHA-256 and zero external driver deps.
type PostgresGroupStore struct {
	addr        string
	host        string
	user        string
	password    string
	database    string
	sslMode     string
	sslRootCert string

	mu   sync.Mutex
	conn net.Conn
	r    *bufio.Reader
}

const embeddedSchemaSQL = `
CREATE TABLE IF NOT EXISTS correlation_groups (
    group_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    opened_at TIMESTAMPTZ NOT NULL,
    last_activity_at TIMESTAMPTZ NOT NULL,
    alert_count INTEGER NOT NULL DEFAULT 0,
    raw_event_count BIGINT NOT NULL DEFAULT 0,
    root_cause JSONB,
    rca_candidates JSONB NOT NULL DEFAULT '[]'::jsonb,
    alerts JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS idx_groups_tenant_status ON correlation_groups(tenant_id, status);
CREATE TABLE IF NOT EXISTS unbound_alerts (
    alert_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    node TEXT NOT NULL,
    check_name TEXT NOT NULL,
    severity TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS rca_feedback (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    predicted_ci TEXT NOT NULL,
    actual_ci TEXT NOT NULL,
    accurate BOOLEAN NOT NULL,
    actor TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`

func NewPostgresGroupStore(dsn string) (*PostgresGroupStore, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	user := "itom"
	pass := ""
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	db := strings.TrimPrefix(u.Path, "/")
	if db == "" {
		db = "itom"
	}
	addr := u.Host
	if !strings.Contains(addr, ":") {
		addr += ":5432"
	}
	host := u.Hostname()
	q := u.Query()
	sslMode := strings.ToLower(strings.TrimSpace(q.Get("sslmode")))
	if sslMode == "" {
		sslMode = "prefer"
	}
	sslRootCert := strings.TrimSpace(q.Get("sslrootcert"))
	pg := &PostgresGroupStore{
		addr:        addr,
		host:        host,
		user:        user,
		password:    pass,
		database:    db,
		sslMode:     sslMode,
		sslRootCert: sslRootCert,
	}
	if err := pg.Migrate(context.Background()); err != nil {
		return nil, err
	}
	return pg, nil
}

func (p *PostgresGroupStore) connectLocked() error {
	if p.conn != nil {
		return nil
	}
	conn, err := net.DialTimeout("tcp", p.addr, 5*time.Second)
	if err != nil {
		return err
	}
	if p.sslMode != "disable" {
		tlsConn, err := pgNegotiateTLS(conn, p.host, p.sslMode, p.sslRootCert)
		if err != nil {
			_ = conn.Close()
			return err
		}
		conn = tlsConn
	}
	r := bufio.NewReader(conn)
	if err := pgStartup(conn, r, p.user, p.password, p.database); err != nil {
		_ = conn.Close()
		return err
	}
	p.conn = conn
	p.r = r
	return nil
}

// SetTenant binds app.tenant_id on the connection for Postgres Row-Level Security.
func (p *PostgresGroupStore) SetTenant(ctx context.Context, tenantID string) error {
	_, err := p.query(ctx, fmt.Sprintf("SELECT set_config('app.tenant_id', %s, false);", pgHexText(tenantID)))
	return err
}

func (p *PostgresGroupStore) resetLocked() {
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
		p.r = nil
	}
}

func (p *PostgresGroupStore) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resetLocked()
	return nil
}

func (p *PostgresGroupStore) Ping(ctx context.Context) error {
	_, err := p.query(ctx, "SELECT 1")
	return err
}

func (p *PostgresGroupStore) Migrate(ctx context.Context) error {
	_, err := p.query(ctx, embeddedSchemaSQL)
	return err
}

func (p *PostgresGroupStore) query(ctx context.Context, sql string) ([][]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := p.connectLocked(); err != nil {
			lastErr = err
			p.resetLocked()
			continue
		}
		if deadline, ok := ctx.Deadline(); ok {
			_ = p.conn.SetDeadline(deadline)
		} else {
			_ = p.conn.SetDeadline(time.Now().Add(10 * time.Second))
		}
		rows, err := pgSimpleQuery(p.conn, p.r, sql)
		if err == nil {
			return rows, nil
		}
		lastErr = err
		p.resetLocked()
	}
	return nil, lastErr
}

func pgHexText(s string) string {
	return "convert_from(decode('" + hex.EncodeToString([]byte(s)) + "','hex'),'UTF8')"
}

func pgHexJSONB(v interface{}) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return pgHexText(string(b)) + "::jsonb", nil
}

func (p *PostgresGroupStore) StoreGroup(ctx context.Context, g *pipeline.Group) error {
	status := g.Status
	if status == "" {
		status = "open"
	}
	rcExpr := "NULL"
	if g.RootCause != nil {
		expr, err := pgHexJSONB(g.RootCause)
		if err != nil {
			return err
		}
		rcExpr = expr
	}
	cands := g.Candidates
	if cands == nil {
		cands = []pipeline.RCACandidate{}
	}
	candsExpr, err := pgHexJSONB(cands)
	if err != nil {
		return err
	}
	alertsExpr, err := pgHexJSONB(g.Alerts)
	if err != nil {
		return err
	}
	var sb strings.Builder
	fmt.Fprintf(&sb,
		`INSERT INTO correlation_groups (group_id, tenant_id, status, opened_at, last_activity_at, alert_count, raw_event_count, root_cause, rca_candidates, alerts)
		 VALUES (%s, %s, %s, %s::timestamptz, %s::timestamptz, %d, %d, %s, %s, %s)
		 ON CONFLICT (group_id) DO UPDATE SET
		   status=EXCLUDED.status, opened_at=EXCLUDED.opened_at, last_activity_at=EXCLUDED.last_activity_at,
		   alert_count=EXCLUDED.alert_count, raw_event_count=EXCLUDED.raw_event_count,
		   root_cause=EXCLUDED.root_cause, rca_candidates=EXCLUDED.rca_candidates, alerts=EXCLUDED.alerts;`,
		pgHexText(g.GroupID), pgHexText(g.TenantID), pgHexText(status),
		pgHexText(g.OpenedAt.UTC().Format(time.RFC3339Nano)),
		pgHexText(g.LastActivity.UTC().Format(time.RFC3339Nano)),
		len(g.Alerts), g.RawEvents, rcExpr, candsExpr, alertsExpr,
	)
	for _, mid := range g.MergedGroupIDs {
		fmt.Fprintf(&sb, `DELETE FROM correlation_groups WHERE group_id = %s;`, pgHexText(mid))
	}
	_, err = p.query(ctx, sb.String())
	return err
}

func (p *PostgresGroupStore) GetGroup(ctx context.Context, groupID string) (*pipeline.StoredGroup, bool, error) {
	sql := fmt.Sprintf(
		`SELECT group_id, tenant_id, status, to_char(opened_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
		        to_char(last_activity_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
		        alert_count, raw_event_count, COALESCE(root_cause::text,''), rca_candidates::text, alerts::text
		 FROM correlation_groups WHERE group_id = %s LIMIT 1;`,
		pgHexText(groupID),
	)
	rows, err := p.query(ctx, sql)
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	sg, err := scanStoredGroup(rows[0])
	if err != nil {
		return nil, false, err
	}
	return sg, true, nil
}

func (p *PostgresGroupStore) ListGroups(ctx context.Context, tenantID string) ([]*pipeline.StoredGroup, error) {
	sql := fmt.Sprintf(
		`SELECT group_id, tenant_id, status, to_char(opened_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
		        to_char(last_activity_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
		        alert_count, raw_event_count, COALESCE(root_cause::text,''), rca_candidates::text, alerts::text
		 FROM correlation_groups WHERE tenant_id = %s ORDER BY last_activity_at DESC;`,
		pgHexText(tenantID),
	)
	rows, err := p.query(ctx, sql)
	if err != nil {
		return nil, err
	}
	out := []*pipeline.StoredGroup{}
	for _, row := range rows {
		sg, err := scanStoredGroup(row)
		if err != nil {
			return nil, err
		}
		out = append(out, sg)
	}
	return out, nil
}

func (p *PostgresGroupStore) GroupsCount(ctx context.Context) int {
	rows, err := p.query(ctx, `SELECT COUNT(*) FROM correlation_groups;`)
	if err != nil || len(rows) == 0 {
		return 0
	}
	var n int
	_, _ = fmt.Sscanf(rows[0][0], "%d", &n)
	return n
}

func (p *PostgresGroupStore) RecordUnbound(ctx context.Context, a *pipeline.Alert) error {
	payloadExpr, err := pgHexJSONB(a)
	if err != nil {
		return err
	}
	sql := fmt.Sprintf(
		`INSERT INTO unbound_alerts (alert_id, tenant_id, fingerprint, node, check_name, severity, payload)
		 VALUES (%s, %s, %s, %s, %s, %s, %s)
		 ON CONFLICT (alert_id) DO UPDATE SET payload = EXCLUDED.payload;`,
		pgHexText(a.AlertID), pgHexText(a.TenantID), pgHexText(a.Fingerprint),
		pgHexText(a.Node), pgHexText(a.CheckName), pgHexText(string(a.Severity)), payloadExpr,
	)
	_, err = p.query(ctx, sql)
	return err
}

func (p *PostgresGroupStore) ListUnbound(ctx context.Context, tenantID string) ([]*pipeline.Alert, error) {
	sql := fmt.Sprintf(`SELECT payload::text FROM unbound_alerts WHERE tenant_id = %s ORDER BY created_at DESC;`, pgHexText(tenantID))
	rows, err := p.query(ctx, sql)
	if err != nil {
		return nil, err
	}
	out := []*pipeline.Alert{}
	for _, row := range rows {
		var a pipeline.Alert
		if err := json.Unmarshal([]byte(row[0]), &a); err == nil {
			out = append(out, &a)
		}
	}
	return out, nil
}

func (p *PostgresGroupStore) DeleteUnbound(ctx context.Context, tenantID, alertID string) (*pipeline.Alert, bool, error) {
	sql := fmt.Sprintf(`DELETE FROM unbound_alerts WHERE tenant_id = %s AND alert_id = %s RETURNING payload::text;`,
		pgHexText(tenantID), pgHexText(alertID))
	rows, err := p.query(ctx, sql)
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	var a pipeline.Alert
	if err := json.Unmarshal([]byte(rows[0][0]), &a); err != nil {
		return nil, false, err
	}
	return &a, true, nil
}

func (p *PostgresGroupStore) RecordRCAFeedback(ctx context.Context, fb *pipeline.RCAFeedback) error {
	sql := fmt.Sprintf(
		`INSERT INTO rca_feedback (tenant_id, group_id, predicted_ci, actual_ci, accurate, actor)
		 VALUES (%s, %s, %s, %s, %t, %s);`,
		pgHexText(fb.TenantID), pgHexText(fb.GroupID), pgHexText(fb.PredictedCI),
		pgHexText(fb.ActualCI), fb.Accurate, pgHexText(fb.Actor),
	)
	_, err := p.query(ctx, sql)
	return err
}

func (p *PostgresGroupStore) ListRCAFeedback(ctx context.Context, tenantID string) ([]*pipeline.RCAFeedback, error) {
	sql := fmt.Sprintf(
		`SELECT group_id, tenant_id, predicted_ci, actual_ci, accurate, actor,
		        to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
		 FROM rca_feedback WHERE tenant_id = %s ORDER BY id ASC;`,
		pgHexText(tenantID),
	)
	rows, err := p.query(ctx, sql)
	if err != nil {
		return nil, err
	}
	out := []*pipeline.RCAFeedback{}
	for _, r := range rows {
		at, _ := time.Parse(time.RFC3339Nano, r[6])
		out = append(out, &pipeline.RCAFeedback{
			GroupID:     r[0],
			TenantID:    r[1],
			PredictedCI: r[2],
			ActualCI:    r[3],
			Accurate:    r[4] == "t" || r[4] == "true",
			Actor:       r[5],
			At:          at,
		})
	}
	return out, nil
}

func scanStoredGroup(row []string) (*pipeline.StoredGroup, error) {
	if len(row) < 10 {
		return nil, errors.New("unexpected column count")
	}
	openedAt, _ := time.Parse(time.RFC3339Nano, row[3])
	lastAct, _ := time.Parse(time.RFC3339Nano, row[4])
	var alertCount int
	var rawEvents int64
	_, _ = fmt.Sscanf(row[5], "%d", &alertCount)
	_, _ = fmt.Sscanf(row[6], "%d", &rawEvents)

	sg := &pipeline.StoredGroup{
		GroupID:      row[0],
		TenantID:     row[1],
		Status:       row[2],
		OpenedAt:     openedAt,
		LastActivity: lastAct,
		AlertCount:   alertCount,
		RawEvents:    rawEvents,
		Candidates:   []pipeline.RCACandidate{},
		Alerts:       map[string]*pipeline.Alert{},
	}
	if row[7] != "" {
		var rc pipeline.RCACandidate
		if err := json.Unmarshal([]byte(row[7]), &rc); err == nil {
			sg.RootCause = &rc
		}
	}
	_ = json.Unmarshal([]byte(row[8]), &sg.Candidates)
	_ = json.Unmarshal([]byte(row[9]), &sg.Alerts)
	return sg, nil
}

// ---- Minimal PostgreSQL v3 Wire Protocol Implementation ----

func pgNegotiateTLS(conn net.Conn, host, sslMode, rootCertPath string) (net.Conn, error) {
	// SSLRequest packet: int32 len=8, int32 code=80877103
	var sslReq [8]byte
	binary.BigEndian.PutUint32(sslReq[:4], 8)
	binary.BigEndian.PutUint32(sslReq[4:8], 80877103)
	if _, err := conn.Write(sslReq[:]); err != nil {
		return nil, err
	}
	var resp [1]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		return nil, err
	}
	if resp[0] == 'N' {
		if sslMode == "require" || sslMode == "verify-ca" || sslMode == "verify-full" {
			return nil, fmt.Errorf("postgres server rejected SSL (sslmode=%s)", sslMode)
		}
		return conn, nil
	}
	if resp[0] != 'S' {
		return nil, fmt.Errorf("unexpected SSL negotiation byte: %q", resp[0])
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: host,
	}
	if sslMode == "require" {
		cfg.InsecureSkipVerify = true
	} else {
		cfg.InsecureSkipVerify = false
		if rootCertPath != "" {
			pem, err := os.ReadFile(rootCertPath)
			if err != nil {
				return nil, fmt.Errorf("read sslrootcert: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, errors.New("invalid sslrootcert PEM")
			}
			cfg.RootCAs = pool
		}
		if sslMode == "verify-ca" {
			// Verify CA chain without strict hostname mismatch failure.
			cfg.InsecureSkipVerify = true
			cfg.VerifyConnection = func(cs tls.ConnectionState) error {
				opts := x509.VerifyOptions{
					Roots:         cfg.RootCAs,
					Intermediates: x509.NewCertPool(),
				}
				for _, cert := range cs.PeerCertificates[1:] {
					opts.Intermediates.AddCert(cert)
				}
				_, err := cs.PeerCertificates[0].Verify(opts)
				return err
			}
		}
	}
	tlsConn := tls.Client(conn, cfg)
	if err := tlsConn.Handshake(); err != nil {
		return nil, fmt.Errorf("postgres TLS handshake: %w", err)
	}
	return tlsConn, nil
}

func pgStartup(w io.Writer, r *bufio.Reader, user, password, database string) error {
	var body []byte
	ver := make([]byte, 4)
	binary.BigEndian.PutUint32(ver, 196608) // 3.0
	body = append(body, ver...)
	body = append(body, []byte("user\x00"+user+"\x00")...)
	body = append(body, []byte("database\x00"+database+"\x00\x00")...)

	pkt := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	copy(pkt[4:], body)
	if _, err := w.Write(pkt); err != nil {
		return err
	}

	var scram *scramClient
	for {
		msgType, payload, err := pgReadMsg(r)
		if err != nil {
			return err
		}
		switch msgType {
		case 'R':
			authCode := binary.BigEndian.Uint32(payload[:4])
			switch authCode {
			case 0: // AuthOK
			case 3: // CleartextPassword
				if err := pgWritePassword(w, password); err != nil {
					return err
				}
			case 5: // MD5Password
				salt := payload[4:8]
				if err := pgWritePassword(w, pgMD5(user, password, salt)); err != nil {
					return err
				}
			case 10: // AuthenticationSASL (SCRAM-SHA-256)
				mechs := string(payload[4:])
				if !strings.Contains(mechs, "SCRAM-SHA-256") {
					return fmt.Errorf("unsupported SASL mechanisms: %q", mechs)
				}
				scram = newScramClient(user, password)
				initMsg := scram.clientFirst()
				if err := pgWriteSASLInitial(w, "SCRAM-SHA-256", initMsg); err != nil {
					return err
				}
			case 11: // AuthenticationSASLContinue
				if scram == nil {
					return errors.New("unexpected SASL continue")
				}
				finalMsg, err := scram.handleServerFirst(string(payload[4:]))
				if err != nil {
					return err
				}
				if err := pgWritePassword(w, finalMsg); err != nil {
					return err
				}
			case 12: // AuthenticationSASLFinal
				if scram != nil {
					if err := scram.verifyServerFinal(string(payload[4:])); err != nil {
						return err
					}
				}
			default:
				return fmt.Errorf("unsupported postgres auth method %d", authCode)
			}
		case 'E':
			return errors.New(pgParseError(payload))
		case 'Z':
			return nil
		}
	}
}

func pgWriteSASLInitial(w io.Writer, mech, initial string) error {
	mechBytes := append([]byte(mech), 0)
	initBytes := []byte(initial)
	total := 4 + len(mechBytes) + 4 + len(initBytes)
	pkt := make([]byte, 1+total)
	pkt[0] = 'p'
	binary.BigEndian.PutUint32(pkt[1:5], uint32(total))
	pos := 5
	copy(pkt[pos:], mechBytes)
	pos += len(mechBytes)
	binary.BigEndian.PutUint32(pkt[pos:pos+4], uint32(len(initBytes)))
	pos += 4
	copy(pkt[pos:], initBytes)
	_, err := w.Write(pkt)
	return err
}

type scramClient struct {
	user           string
	password       string
	clientNonce    string
	clientFirstBar string
	serverSig      []byte
}

func newScramClient(user, password string) *scramClient {
	var raw [18]byte
	_, _ = rand.Read(raw[:])
	nonce := base64.StdEncoding.EncodeToString(raw[:])
	return &scramClient{
		user:        user,
		password:    password,
		clientNonce: nonce,
	}
}

func (s *scramClient) clientFirst() string {
	escUser := strings.ReplaceAll(strings.ReplaceAll(s.user, "=", "=3D"), ",", "=2C")
	s.clientFirstBar = "n=" + escUser + ",r=" + s.clientNonce
	return "n,," + s.clientFirstBar
}

func (s *scramClient) handleServerFirst(serverFirst string) (string, error) {
	parts := strings.Split(serverFirst, ",")
	kv := map[string]string{}
	for _, p := range parts {
		if idx := strings.IndexByte(p, '='); idx > 0 {
			kv[p[:idx]] = p[idx+1:]
		}
	}
	nonce := kv["r"]
	saltB64 := kv["s"]
	iterStr := kv["i"]
	if !strings.HasPrefix(nonce, s.clientNonce) {
		return "", errors.New("scram server nonce mismatch")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return "", fmt.Errorf("scram salt decode: %w", err)
	}
	iter, err := strconv.Atoi(iterStr)
	if err != nil || iter < 1 {
		return "", errors.New("scram invalid iteration count")
	}
	salted := pbkdf2SHA256([]byte(s.password), salt, iter, 32)
	clientKey := hmacSHA256(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	serverKey := hmacSHA256(salted, []byte("Server Key"))

	withoutProof := "c=biws,r=" + nonce
	authMsg := s.clientFirstBar + "," + serverFirst + "," + withoutProof
	clientSig := hmacSHA256(storedKey[:], []byte(authMsg))
	clientProof := make([]byte, len(clientKey))
	for i := range clientKey {
		clientProof[i] = clientKey[i] ^ clientSig[i]
	}
	s.serverSig = hmacSHA256(serverKey, []byte(authMsg))
	return withoutProof + ",p=" + base64.StdEncoding.EncodeToString(clientProof), nil
}

func (s *scramClient) verifyServerFinal(serverFinal string) error {
	if !strings.HasPrefix(serverFinal, "v=") {
		return errors.New("scram invalid server final")
	}
	got, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(serverFinal, "v="))
	if err != nil || !hmac.Equal(got, s.serverSig) {
		return errors.New("scram server signature mismatch")
	}
	return nil
}

func hmacSHA256(key, data []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(data)
	return m.Sum(nil)
}

func pbkdf2SHA256(password, salt []byte, iter, keyLen int) []byte {
	numBlocks := (keyLen + 31) / 32
	out := make([]byte, 0, numBlocks*32)
	var block [4]byte
	for b := 1; b <= numBlocks; b++ {
		binary.BigEndian.PutUint32(block[:], uint32(b))
		u := hmacSHA256(password, append(append([]byte{}, salt...), block[:]...))
		t := append([]byte{}, u...)
		for i := 2; i <= iter; i++ {
			u = hmacSHA256(password, u)
			for j := range t {
				t[j] ^= u[j]
			}
		}
		out = append(out, t...)
	}
	return out[:keyLen]
}

func pgMD5(user, password string, salt []byte) string {
	inner := md5.Sum([]byte(password + user))
	outer := md5.Sum(append([]byte(hex.EncodeToString(inner[:])), salt...))
	return "md5" + hex.EncodeToString(outer[:])
}

func pgWritePassword(w io.Writer, pw string) error {
	pkt := make([]byte, 1+4+len(pw)+1)
	pkt[0] = 'p'
	binary.BigEndian.PutUint32(pkt[1:5], uint32(4+len(pw)+1))
	copy(pkt[5:], pw)
	_, err := w.Write(pkt)
	return err
}

func pgSimpleQuery(w io.Writer, r *bufio.Reader, sql string) ([][]string, error) {
	pkt := make([]byte, 1+4+len(sql)+1)
	pkt[0] = 'Q'
	binary.BigEndian.PutUint32(pkt[1:5], uint32(4+len(sql)+1))
	copy(pkt[5:], sql)
	if _, err := w.Write(pkt); err != nil {
		return nil, err
	}

	var rows [][]string
	var queryErr error
	for {
		msgType, payload, err := pgReadMsg(r)
		if err != nil {
			return nil, err
		}
		switch msgType {
		case 'D':
			colCount := int(binary.BigEndian.Uint16(payload[:2]))
			pos := 2
			row := make([]string, colCount)
			for i := 0; i < colCount; i++ {
				colLen := int(int32(binary.BigEndian.Uint32(payload[pos : pos+4])))
				pos += 4
				if colLen >= 0 {
					row[i] = string(payload[pos : pos+colLen])
					pos += colLen
				}
			}
			rows = append(rows, row)
		case 'E':
			queryErr = errors.New(pgParseError(payload))
		case 'Z':
			return rows, queryErr
		}
	}
}

func pgReadMsg(r *bufio.Reader) (byte, []byte, error) {
	hdr := make([]byte, 5)
	if _, err := io.ReadFull(r, hdr); err != nil {
		return 0, nil, err
	}
	msgLen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	if msgLen < 0 {
		return 0, nil, errors.New("corrupt postgres packet")
	}
	payload := make([]byte, msgLen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return hdr[0], payload, nil
}

func pgParseError(payload []byte) string {
	var parts []string
	for i := 0; i < len(payload); {
		code := payload[i]
		i++
		if code == 0 {
			break
		}
		end := i
		for end < len(payload) && payload[end] != 0 {
			end++
		}
		if code == 'M' || code == 'S' {
			parts = append(parts, string(payload[i:end]))
		}
		i = end + 1
	}
	if len(parts) == 0 {
		return "postgres error"
	}
	return strings.Join(parts, ": ")
}

var _ pipeline.GroupStore = (*PostgresGroupStore)(nil)
