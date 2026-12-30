package pgfront_test

import (
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/pgfront"
)

func TestAccept(t *testing.T) {
	t.Parallel()

	startup := &pgproto3.StartupMessage{
		ProtocolVersion: pgproto3.ProtocolVersionNumber, Parameters: map[string]string{"user": "u"},
	}

	tests := []struct {
		name       string
		wantUser   string
		wantReply  string
		msgs       []pgproto3.FrontendMessage
		wantCancel bool
		wantEOF    bool
	}{
		{
			name:     "plain startup",
			msgs:     []pgproto3.FrontendMessage{startup},
			wantUser: "u",
		},
		{
			name: "ssl refused without certificate",
			msgs: []pgproto3.FrontendMessage{
				&pgproto3.SSLRequest{},
				startup,
			},
			wantReply: "N", wantUser: "u",
		},
		{
			name: "gss refused",
			msgs: []pgproto3.FrontendMessage{
				&pgproto3.GSSEncRequest{},
				startup,
			},
			wantReply: "N", wantUser: "u",
		},
		{
			name: "cancel forwarded",
			msgs: []pgproto3.FrontendMessage{
				&pgproto3.CancelRequest{ProcessID: 7, SecretKey: []byte{1, 2, 3, 4}},
			},
			wantCancel: true, wantEOF: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, server := net.Pipe()
			t.Cleanup(func() { _ = client.Close(); _ = server.Close() })

			go func() {
				fe := pgproto3.NewFrontend(client, client)
				for _, m := range tt.msgs {
					fe.Send(m)

					if err := fe.Flush(); err != nil {
						return
					}

					if tt.wantReply != "" {
						if _, ok := m.(*pgproto3.StartupMessage); !ok {
							buf := make([]byte, 1)
							_, _ = io.ReadFull(client, buf)
						}
					}
				}
			}()

			var cancelled bool

			c, start, err := pgfront.Accept(server, nil, func(*pgproto3.CancelRequest) { cancelled = true })
			assert.Equal(t, tt.wantCancel, cancelled)

			if tt.wantEOF {
				require.ErrorIs(t, err, io.EOF)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantUser, start.Parameters["user"])
			assert.False(t, c.TLS)
		})
	}
}
