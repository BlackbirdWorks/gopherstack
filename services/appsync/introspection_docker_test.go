package appsync_test

import (
	"context"
	"database/sql"
	"net"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/mysqlengine"
	"github.com/blackbirdworks/gopherstack/pkgs/pgengine"
	"github.com/blackbirdworks/gopherstack/services/appsync"
)

const liveEnginePassword = "pw-1234567890abcdef"

type sqlExecutor struct {
	q interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}
}

func (e sqlExecutor) ExecuteRDSStatement(ctx context.Context, st appsync.RDSStatement) (map[string]any, error) {
	rows, err := e.q.QueryContext(ctx, st.SQL)
	if err != nil {
		return nil, err //nolint:wrapcheck // test double
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err //nolint:wrapcheck // test double
	}

	recs := []any{}

	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))

		for i := range vals {
			ptrs[i] = &vals[i]
		}

		if err = rows.Scan(ptrs...); err != nil {
			return nil, err //nolint:wrapcheck // test double
		}

		row := make([]any, len(cols))

		for i, v := range vals {
			if v.Valid {
				row[i] = map[string]any{"stringValue": v.String}
			} else {
				row[i] = map[string]any{"isNull": true}
			}
		}

		recs = append(recs, row)
	}

	return map[string]any{"records": recs}, rows.Err() //nolint:wrapcheck // test double
}

func requireLiveImage(t *testing.T, image string) container.Runtime {
	t.Helper()

	if testing.Short() {
		t.Skip("docker engine tests are skipped under -short")
	}

	if err := exec.CommandContext(t.Context(), "docker", "image", "inspect", image).Run(); err != nil {
		t.Skipf("image %s is not present locally", image)
	}

	rt, err := container.NewRuntime(container.Config{})
	if err != nil {
		t.Skipf("container runtime unavailable: %v", err)
	}

	t.Cleanup(func() { _ = rt.Close() })

	return rt
}

func livePostgres(t *testing.T) *sql.DB {
	t.Helper()

	rt := requireLiveImage(t, "postgres:16")

	e, err := pgengine.New(pgengine.Config{Runtime: rt, Prefix: "appsyncintro", StartTimeout: 3 * time.Minute})
	require.NoError(t, err)

	srv, err := e.Launch(t.Context(), pgengine.Spec{ID: "pg", Image: "postgres:16", Password: liveEnginePassword})
	require.NoError(t, err)
	t.Cleanup(func() { srv.Close(context.WithoutCancel(t.Context()), true) })

	h, p := srv.Endpoint()
	db, err := sql.Open("pgx", "postgres://"+pgengine.Superuser+":"+liveEnginePassword+"@"+
		net.JoinHostPort(h, strconv.Itoa(p))+"/postgres?sslmode=disable")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	return db
}

func liveMySQL(t *testing.T) *sql.DB {
	t.Helper()

	rt := requireLiveImage(t, "mysql:8.4")

	e, err := mysqlengine.New(mysqlengine.Config{Runtime: rt, Prefix: "appsyncintro", StartTimeout: 3 * time.Minute})
	require.NoError(t, err)

	srv, err := e.Launch(t.Context(), mysqlengine.Spec{ID: "my", Image: "mysql:8.4", RootPassword: liveEnginePassword})
	require.NoError(t, err)
	t.Cleanup(func() { srv.Close(context.WithoutCancel(t.Context()), true) })

	h, p := srv.Endpoint()
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net = mysqlengine.RootUser, liveEnginePassword, "tcp"
	cfg.Addr, cfg.DBName = net.JoinHostPort(h, strconv.Itoa(p)), "mysql"

	conn, err := mysql.NewConnector(cfg)
	require.NoError(t, err)

	db := sql.OpenDB(conn)
	t.Cleanup(func() { _ = db.Close() })

	return db
}

func TestIntrospectionLiveEngines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		open      func(*testing.T) *sql.DB
		wantNote  string
		wantPlace string
		wantID    string
		name      string
		ddl       []string
	}{
		{
			name: "postgres", open: livePostgres,
			ddl: []string{
				`CREATE TABLE orders (id integer NOT NULL, note varchar(40), placed timestamp, PRIMARY KEY (id))`,
				`CREATE INDEX orders_note_placed ON orders (note, placed)`,
				`CREATE TABLE users (id uuid NOT NULL PRIMARY KEY, balance numeric)`,
			},
			wantNote: "String", wantPlace: "AWSDateTime", wantID: "ID",
		},
		{
			name: "mysql", open: liveMySQL,
			ddl: []string{
				`CREATE DATABASE appdb`,
				`USE appdb`,
				`CREATE TABLE orders (id int NOT NULL, note varchar(40), placed datetime, PRIMARY KEY (id),
					KEY orders_note_placed (note, placed))`,
				`CREATE TABLE users (id bigint NOT NULL PRIMARY KEY, balance decimal(10,2))`,
			},
			wantNote: "String", wantPlace: "AWSDateTime", wantID: "Float",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := tt.open(t)
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)

			t.Cleanup(func() { _ = conn.Close() })

			for _, stmt := range tt.ddl {
				_, err = conn.ExecContext(t.Context(), stmt)
				require.NoError(t, err, stmt)
			}

			b := newTestBackend()
			b.SetRDSData(sqlExecutor{q: conn})

			got, err := b.GetDataSourceIntrospection(startIntrospection(t, b).IntrospectionID)
			require.NoError(t, err)
			require.Equal(t, "SUCCESS", got.IntrospectionStatus, got.IntrospectionStatusDetail)

			models := got.IntrospectionResult.Models
			require.Len(t, models, 2)

			orders, users := models[0], models[1]
			assert.Equal(t, "orders", orders.Name)
			assert.Equal(t, []string{"id"}, orders.PrimaryKey.Fields)
			require.Len(t, orders.Indexes, 1)
			assert.Equal(t, "orders_note_placed", orders.Indexes[0].Name)
			assert.Equal(t, []string{"note", "placed"}, orders.Indexes[0].Fields)
			require.Len(t, orders.Fields, 3)
			assert.Equal(t, "NonNull", orders.Fields[0].Type.Kind)
			assert.Equal(t, tt.wantNote, orders.Fields[1].Type.Name)
			assert.EqualValues(t, 40, orders.Fields[1].Length)
			assert.Equal(t, tt.wantPlace, orders.Fields[2].Type.Name)

			assert.Equal(t, "users", users.Name)
			assert.Equal(t, []string{"id"}, users.PrimaryKey.Fields)

			idType := users.Fields[0].Type
			if idType.Kind == "NonNull" {
				idType = idType.Type
			}

			assert.Equal(t, tt.wantID, idType.Name)
		})
	}
}
