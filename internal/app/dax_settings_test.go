package app

import (
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	daxbackend "github.com/blackbirdworks/gopherstack/services/dax"
)

func TestDAXSettingsFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		want daxbackend.Settings
	}{
		{name: "defaults", want: daxbackend.Settings{ListenAddr: ":8111"}},
		{
			name: "advertise",
			args: []string{
				"--dax-listen-addr=:9111", "--dax-advertise-host=10.0.0.5", "--dax-advertise-port=18111",
			},
			want: daxbackend.Settings{ListenAddr: ":9111", AdvertiseHost: "10.0.0.5", AdvertisePort: 18111},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var root rootCLI

			parser, err := kong.New(&root, kong.Name("gopherstack"), kong.Writers(nil, nil))
			require.NoError(t, err)
			_, err = parser.Parse(tt.args)
			require.NoError(t, err)

			assert.Equal(t, tt.want, root.Serve.GetDAXSettings())
		})
	}
}

func TestDAXSettingsEnv(t *testing.T) {
	t.Setenv("DAX_ADVERTISE_HOST", "gopherstack.test")
	t.Setenv("DAX_ADVERTISE_PORT", "28111")

	var root rootCLI

	parser, err := kong.New(&root, kong.Name("gopherstack"), kong.Writers(nil, nil))
	require.NoError(t, err)
	_, err = parser.Parse(nil)
	require.NoError(t, err)

	got := root.Serve.GetDAXSettings()
	assert.Equal(t, "gopherstack.test", got.AdvertiseHost)
	assert.Equal(t, 28111, got.AdvertisePort)
}
