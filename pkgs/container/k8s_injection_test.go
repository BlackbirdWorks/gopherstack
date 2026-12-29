package container_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
)

func TestKubernetesRuntime_Injection(t *testing.T) {
	t.Parallel()

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caFile, []byte("PEMDATA"), 0o600))

	tests := []struct {
		check   func(*testing.T, corev1.Pod)
		inject  *container.Injection
		domain  string
		name    string
		spec    container.Spec
		wantErr bool
	}{
		{
			name:   "dns merged once",
			inject: &container.Injection{DNS: []string{"10.0.0.2", "10.0.0.3"}},
			spec:   container.Spec{Image: "i", DNS: []string{"10.0.0.2"}},
			check: func(t *testing.T, p corev1.Pod) {
				t.Helper()
				assert.Equal(t, []string{"10.0.0.2", "10.0.0.3"}, p.Spec.DNSConfig.Nameservers)
				assert.Equal(t, corev1.DNSNone, p.Spec.DNSPolicy, "cluster DNS must not be consulted first")
				assert.Empty(t, p.Spec.InitContainers)
			},
		},
		{
			name:   "ca delivered by init container",
			inject: &container.Injection{CAFile: caFile},
			spec:   container.Spec{Image: "i", Env: []string{"AWS_CA_BUNDLE=/custom.pem"}},
			check: func(t *testing.T, p corev1.Pod) {
				t.Helper()
				require.Len(t, p.Spec.InitContainers, 1)
				assert.Equal(t, "PEMDATA", p.Spec.InitContainers[0].Env[0].Value)
				assert.Contains(t, p.Spec.InitContainers[0].Command[2], "$CA_PEM_0")

				main := p.Spec.Containers[0]
				env := map[string]string{}

				for _, e := range main.Env {
					env[e.Name] = e.Value
				}

				assert.Equal(t, "/custom.pem", env["AWS_CA_BUNDLE"])
				assert.Equal(t, container.InjectedCAPath, env["NODE_EXTRA_CA_CERTS"])
				assert.Equal(t, container.InjectedCAPath, env["REQUESTS_CA_BUNDLE"])
				require.Len(t, main.VolumeMounts, 1)
				assert.Equal(t, container.InjectedCAPath, main.VolumeMounts[0].MountPath)
				assert.Equal(t, "ca.pem", main.VolumeMounts[0].SubPath, "only the CA file is mounted")
				assert.True(t, main.VolumeMounts[0].ReadOnly)
			},
		},
		{
			name:   "dns capped at the api limit with injected first",
			inject: &container.Injection{DNS: []string{"10.0.0.2"}},
			spec:   container.Spec{Image: "i", DNS: []string{"1.1.1.1", "8.8.8.8", "9.9.9.9"}},
			check: func(t *testing.T, p corev1.Pod) {
				t.Helper()
				assert.Equal(t, []string{"10.0.0.2", "1.1.1.1", "8.8.8.8"}, p.Spec.DNSConfig.Nameservers)
			},
		},
		{
			name:   "search domains follow the cluster domain",
			inject: &container.Injection{DNS: []string{"10.0.0.2"}},
			spec:   container.Spec{Image: "i"},
			domain: "cluster.internal",
			check: func(t *testing.T, p corev1.Pod) {
				t.Helper()
				assert.Equal(t, []string{
					testNS + ".svc.cluster.internal", "svc.cluster.internal", "cluster.internal",
				}, p.Spec.DNSConfig.Searches)
			},
		},
		{
			name:   "large ca bundle is split",
			inject: &container.Injection{CAFile: bigCA(t, 200<<10)},
			spec:   container.Spec{Image: "i"},
			check: func(t *testing.T, p corev1.Pod) {
				t.Helper()
				require.Len(t, p.Spec.InitContainers, 1)

				var joined []byte

				for _, e := range p.Spec.InitContainers[0].Env {
					assert.LessOrEqual(t, len(e.Value), 64<<10, "no environment value near the exec string limit")

					joined = append(joined, e.Value...)
				}

				assert.Len(t, joined, 200<<10)
			},
		},
		{
			name:    "ca bundle beyond the pod limit",
			inject:  &container.Injection{CAFile: bigCA(t, 9*64<<10)},
			spec:    container.Spec{Image: "i"},
			wantErr: true,
		},
		{
			name:    "missing ca file",
			inject:  &container.Injection{CAFile: filepath.Join(t.TempDir(), "absent.pem")},
			spec:    container.Spec{Image: "i"},
			wantErr: true,
		},
		{
			name: "no injection",
			spec: container.Spec{Image: "i"},
			check: func(t *testing.T, p corev1.Pod) {
				t.Helper()
				assert.Nil(t, p.Spec.DNSConfig)
				assert.Empty(t, p.Spec.InitContainers)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cs := fake.NewClientset()
			rt, err := container.NewRuntime(container.Config{
				Runtime: container.RuntimeKubernetes, Injection: tt.inject,
				Kubernetes: &container.KubernetesConfig{Client: cs, Namespace: testNS, ClusterDomain: tt.domain},
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = rt.Close() })

			(&podDriver{cs: cs, onAdded: running}).run(t)

			_, err = rt.CreateAndStart(t.Context(), tt.spec)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			tt.check(t, onlyPod(t, cs))
		})
	}
}

func bigCA(t *testing.T, size int) string {
	t.Helper()

	f := filepath.Join(t.TempDir(), "big.pem")
	require.NoError(t, os.WriteFile(f, bytes.Repeat([]byte("A"), size), 0o600))

	return f
}
