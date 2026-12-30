package dsql

import (
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRewriteSQL(t *testing.T) {
	t.Parallel()

	const raise = "DO $$ BEGIN RAISE EXCEPTION "

	tests := []struct {
		name string
		sql  string
		want string
		// feature, when set, expects an unsupported-feature rejection naming it.
		feature string
		// msg and code, when set, expect a rejection with exactly that message and SQLSTATE.
		msg  string
		code string
	}{
		{
			name: "async index", sql: "CREATE INDEX ASYNC idx ON t(a)",
			want: "SELECT sys.gs_create_index_async('CREATE INDEX idx ON t(a)') AS job_id",
		},
		{
			name: "async unique lowercase trailing semicolon", sql: "create unique index async i on t (a);\n",
			want: "SELECT sys.gs_create_index_async('CREATE UNIQUE INDEX i on t (a)') AS job_id",
		},
		{
			name: "async leading comments",
			sql:  "-- note\n/* hi */ CREATE INDEX ASYNC IF NOT EXISTS i ON s.t USING btree (a)",
			want: "SELECT sys.gs_create_index_async('CREATE INDEX IF NOT EXISTS i ON s.t USING btree (a)')" +
				" AS job_id",
		},
		{
			name: "async quote escaped", sql: `CREATE INDEX ASYNC "a'b" ON t(x)`,
			want: `SELECT sys.gs_create_index_async('CREATE INDEX "a''b" ON t(x)') AS job_id`,
		},
		{
			name: "async semicolon in literal", sql: `CREATE INDEX ASYNC i ON t(a) WHERE b = ';x'`,
			want: `SELECT sys.gs_create_index_async('CREATE INDEX i ON t(a) WHERE b = '';x''') AS job_id`,
		},
		{
			name: "async multiple statements", sql: "CREATE INDEX ASYNC i ON t(a); DROP TABLE t",
			feature: "multiple statements with CREATE INDEX ASYNC",
		},
		{name: "plain index rejected", sql: "CREATE INDEX i ON t(a)", code: "0A000", msg: plainIndexMessage},
		{
			name: "plain unique index rejected",
			sql:  "create unique index concurrently i on t(a);",
			code: "0A000",
			msg:  plainIndexMessage,
		},
		{
			name: "async word in table name passes",
			sql:  "CREATE TABLE async_t (a int)",
			want: "CREATE TABLE async_t (a int)",
		},
		{name: "select passes", sql: "SELECT 1", want: "SELECT 1"},
		{name: "empty passes", sql: "", want: ""},
		{
			name: "iam grant", sql: "AWS IAM GRANT example TO 'arn:aws:iam::012345678912:role/example';",
			want: "SELECT sys.gs_iam_grant('example', 'arn:aws:iam::012345678912:role/example')",
		},
		{
			name: "iam grant mixed case role folds", sql: "aws iam grant Example to 'arn:x'",
			want: "SELECT sys.gs_iam_grant('example', 'arn:x')",
		},
		{
			name: "iam grant quoted role", sql: `AWS IAM GRANT "Ex""ample" TO 'arn:x'`,
			want: `SELECT sys.gs_iam_grant('Ex"ample', 'arn:x')`,
		},
		{
			name: "iam revoke",
			sql:  "AWS IAM REVOKE example FROM 'arn:x'",
			want: "SELECT sys.gs_iam_revoke('example', 'arn:x')",
		},
		{name: "truncate", sql: "TRUNCATE t", feature: "TRUNCATE"},
		{name: "vacuum", sql: "  vacuum analyze t", feature: "VACUUM"},
		{
			name: "trigger", sql: "CREATE TRIGGER x BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
			feature: "CREATE TRIGGER",
		},
		{
			name: "constraint trigger", sql: "create constraint trigger x after insert on t execute function f()",
			feature: "CREATE TRIGGER",
		},
		{name: "temp table", sql: "CREATE TEMP TABLE x (a int)", feature: "temporary objects"},
		{name: "temporary table", sql: "create global temporary table x (a int)", feature: "temporary objects"},
		{name: "tablespace", sql: "CREATE TABLESPACE ts LOCATION '/x'", feature: "CREATE TABLESPACE"},
		{name: "database", sql: "CREATE DATABASE other", feature: "CREATE DATABASE"},
		{name: "drop trigger", sql: "DROP TRIGGER gs_dml_ins ON t", feature: "DROP or DISABLE TRIGGER"},
		{
			name: "disable trigger", sql: "alter table t disable trigger all",
			feature: "DROP or DISABLE TRIGGER",
		},
		{
			name: "set isolation serializable", sql: "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
			feature: "isolation levels other than repeatable read",
		},
		{
			name:    "session isolation read committed",
			sql:     "set session characteristics as transaction isolation level read committed",
			feature: "isolation levels other than repeatable read",
		},
		{
			name: "begin isolation serializable", sql: "BEGIN ISOLATION LEVEL SERIALIZABLE",
			feature: "isolation levels other than repeatable read",
		},
		{
			name:    "start transaction read only isolation",
			sql:     "START TRANSACTION READ ONLY ISOLATION LEVEL READ UNCOMMITTED",
			feature: "isolation levels other than repeatable read",
		},
		{
			name: "set guc isolation", sql: "SET default_transaction_isolation = 'serializable'",
			feature: "isolation levels other than repeatable read",
		},
		{
			name: "repeatable read passes", sql: "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
			want: "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
		},
		{name: "plain begin passes", sql: "BEGIN", want: "BEGIN"},
		{
			name:    "plpgsql function",
			sql:     "CREATE OR REPLACE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END $$ LANGUAGE plpgsql",
			feature: "PL/pgSQL",
		},
		{name: "do block truncate", sql: "DO $$ BEGIN TRUNCATE t; END $$", feature: "TRUNCATE"},
		{
			name:    "do block trigger after statement",
			sql:     "DO $x$ BEGIN PERFORM 1; CREATE TRIGGER t BEFORE INSERT ON a EXECUTE FUNCTION f(); END $x$",
			feature: "CREATE TRIGGER",
		},
		{name: "do block execute literal", sql: "DO $$ BEGIN EXECUTE 'CREATE TEMP TABLE x (a int)'; END $$",
			feature: "temporary objects"},
		{name: "do block quoted body", sql: "DO 'BEGIN VACUUM; END'", feature: "VACUUM"},
		{name: "do block language clause", sql: "DO LANGUAGE plpgsql $$ BEGIN TRUNCATE t; END $$", feature: "TRUNCATE"},
		{name: "later do block", sql: "SELECT 1; DO $$ BEGIN TRUNCATE t; END $$", feature: "TRUNCATE"},
		{name: "harmless do block passes", sql: "DO $$ BEGIN PERFORM 1; END $$", want: "DO $$ BEGIN PERFORM 1; END $$"},
		{name: "later truncate", sql: "SELECT 1; TRUNCATE t", feature: "TRUNCATE"},
		{name: "later trigger after comment", sql: "SELECT 1; -- x\n CREATE TRIGGER x", feature: "CREATE TRIGGER"},
		{
			name: "later plain index",
			sql:  "BEGIN; CREATE INDEX i ON t(a); COMMIT",
			code: "0A000",
			msg:  plainIndexMessage,
		},
		{name: "later async index", sql: "SELECT 1; CREATE INDEX ASYNC i ON t(a)",
			feature: "multiple statements with CREATE INDEX ASYNC"},
		{name: "later temp table", sql: "SELECT 1; create temp table x (a int);", feature: "temporary objects"},
		{name: "later statement in literal passes", sql: "SELECT 'a; TRUNCATE t'; SELECT 2",
			want: "SELECT 'a; TRUNCATE t'; SELECT 2"},
		{name: "later statement in dollar quote passes", sql: "SELECT $$; TRUNCATE t$$; SELECT 2",
			want: "SELECT $$; TRUNCATE t$$; SELECT 2"},
		{name: "later statement in comment passes", sql: "SELECT 1 /* ; TRUNCATE t */; SELECT 2",
			want: "SELECT 1 /* ; TRUNCATE t */; SELECT 2"},
		{name: "later statement in quoted ident passes", sql: `SELECT "a;b"; SELECT 2`,
			want: `SELECT "a;b"; SELECT 2`},
		{
			name: "sql function passes", sql: "CREATE FUNCTION f() RETURNS int AS $$ SELECT 1 $$ LANGUAGE sql",
			want: "CREATE FUNCTION f() RETURNS int AS $$ SELECT 1 $$ LANGUAGE sql",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := rewriteSQL(tt.sql)

			if tt.msg != "" {
				assert.True(t, strings.HasPrefix(got, raise), got)
				assert.Contains(t, got, quoteLiteral(tt.msg))
				assert.Contains(t, got, "ERRCODE = '"+tt.code+"'")

				return
			}

			if tt.feature == "" {
				assert.Equal(t, tt.want, got)

				return
			}

			assert.True(t, strings.HasPrefix(got, raise), got)
			assert.Contains(t, got, tt.feature+" is not supported in Aurora DSQL")
			assert.Contains(t, got, "ERRCODE = '0A000'")
		})
	}
}

func TestRewriteFrame(t *testing.T) {
	t.Parallel()

	const (
		ddl = "CREATE INDEX ASYNC i ON t(a)"
		sel = "SELECT sys.gs_create_index_async('CREATE INDEX i ON t(a)') AS job_id"
	)

	tests := []struct {
		name string
		body string
		want string
		typ  byte
	}{
		{name: "query rewritten", typ: 'Q', body: ddl + "\x00", want: sel + "\x00"},
		{name: "query untouched", typ: 'Q', body: "SELECT 1\x00", want: "SELECT 1\x00"},
		{
			name: "parse keeps name and param types", typ: 'P', body: "s1\x00" + ddl + "\x00\x00\x01\x00\x00\x00\x19",
			want: "s1\x00" + sel + "\x00\x00\x01\x00\x00\x00\x19",
		},
		{
			name: "parse unnamed untouched",
			typ:  'P',
			body: "\x00SELECT $1\x00\x00\x00",
			want: "\x00SELECT $1\x00\x00\x00",
		},
		{name: "unterminated query untouched", typ: 'Q', body: ddl, want: ddl},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, string(rewriteFrame(tt.typ, []byte(tt.body))))
		})
	}
}

func TestConnLifetime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		max    time.Duration
		closed bool
	}{
		{name: "closes after max", max: time.Hour, closed: true},
		{name: "disabled", max: 0, closed: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				client, cpeer := net.Pipe()
				up, upeer := net.Pipe()

				defer func() { _ = cpeer.Close(); _ = upeer.Close() }()

				start := time.Now()
				done := make(chan struct{})

				go func() {
					pump(client, up, connLifetime{max: tt.max, now: time.Now})
					close(done)
				}()

				synctest.Wait()

				if !tt.closed {
					select {
					case <-done:
						t.Fatal("pump ended without a lifetime cap")
					default:
					}

					_ = cpeer.Close()
				}

				<-done

				if tt.closed {
					assert.Equal(t, tt.max, time.Since(start))
				}
			})
		})
	}
}
