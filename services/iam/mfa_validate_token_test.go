package iam_test

import (
	"encoding/base32"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/totp"
	"github.com/blackbirdworks/gopherstack/services/iam"
)

func TestValidateMFAToken(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		wantErr  error
		name     string
		serial   string
		shift    time.Duration
		enable   bool
		badCode  bool
		useOwnID bool
	}{
		{name: "valid", enable: true, useOwnID: true},
		{name: "adjacent", enable: true, useOwnID: true, shift: 30 * time.Second},
		{name: "wrong code", enable: true, useOwnID: true, badCode: true, wantErr: iam.ErrInvalidAuthenticationCode},
		{name: "unassigned device", useOwnID: true, wantErr: iam.ErrMFADeviceNotFound},
		{name: "unknown device", serial: "arn:aws:iam::000000000000:mfa/none", wantErr: iam.ErrMFADeviceNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := iam.NewInMemoryBackend()
			_, err := b.CreateUser("u", "/", "")
			require.NoError(t, err)

			dev, err := b.CreateVirtualMFADeviceFull("d", "/")
			require.NoError(t, err)

			if tt.enable {
				require.NoError(t, b.EnableMFADevice("u", dev.SerialNumber, "111111", "222222"))
			}

			serial := tt.serial
			if tt.useOwnID {
				serial = dev.SerialNumber
			}

			text, err := base64.StdEncoding.DecodeString(dev.Base32StringSeed)
			require.NoError(t, err)
			_, err = base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(string(text))
			require.NoError(t, err, "seed blob must hold base32 text")

			code, err := totp.Generate(string(text), at.Add(tt.shift))
			require.NoError(t, err)

			if tt.badCode {
				code, err = totp.Generate(string(text), at.Add(time.Hour))
				require.NoError(t, err)
			}

			err = b.ValidateMFAToken(serial, code, at)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			assert.NoError(t, err)
		})
	}
}

func TestValidateMFATokenLegacySeed(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	raw := []byte("0123456789abcdefghij")
	legacy := base64.StdEncoding.EncodeToString(raw)

	tests := []struct {
		name   string
		seed   string
		secret string
	}{
		{name: "legacy raw bytes", seed: legacy, secret: base32.StdEncoding.EncodeToString(raw)},
		{
			name:   "current base32 blob",
			seed:   base64.StdEncoding.EncodeToString([]byte(base32.StdEncoding.EncodeToString(raw))),
			secret: base32.StdEncoding.EncodeToString(raw),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := iam.NewInMemoryBackend()
			_, err := src.CreateUser("u", "/", "")
			require.NoError(t, err)

			dev, err := src.CreateVirtualMFADeviceFull("d", "/")
			require.NoError(t, err)
			require.NoError(t, src.EnableMFADevice("u", dev.SerialNumber, "111111", "222222"))

			snap := strings.ReplaceAll(string(src.Snapshot(t.Context())), dev.Base32StringSeed, tt.seed)
			require.Contains(t, snap, tt.seed)

			dst := iam.NewInMemoryBackend()
			require.NoError(t, dst.Restore(t.Context(), []byte(snap)))

			code, err := totp.Generate(tt.secret, at)
			require.NoError(t, err)
			require.NoError(t, dst.ValidateMFAToken(dev.SerialNumber, code, at))
		})
	}
}
