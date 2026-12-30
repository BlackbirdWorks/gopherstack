package app

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestHostCredentialsBase(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, host, port, want string
	}{
		{name: "wildcard default", host: "", port: "8123", want: "http://127.0.0.1:8123"},
		{name: "ipv4 wildcard", host: "0.0.0.0", port: ":8123", want: "http://127.0.0.1:8123"},
		{name: "ipv6 wildcard", host: "::", port: "8123", want: "http://127.0.0.1:8123"},
		{name: "ipv6 loopback", host: "::1", port: "8123", want: "http://[::1]:8123"},
		{name: "ipv4 loopback", host: "127.0.0.1", port: "8123", want: "http://127.0.0.1:8123"},
		{name: "specific address", host: "10.0.0.5", port: "8123", want: "http://10.0.0.5:8123"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, hostCredentialsBase(tt.host, tt.port))
		})
	}
}
