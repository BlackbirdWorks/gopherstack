package lambda

import (
	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

// Provider implements service.Provider for the Lambda service.
type Provider struct{}

// Name returns the logical name of the provider.
func (p *Provider) Name() string { return "Lambda" }

// Init initializes the Lambda service backend and handler.
//
//nolint:ireturn,nolintlint // architecturally required to return interface
func (p *Provider) Init(ctx *service.AppContext) (service.Registerable, error) {
	accountID, region := service.AccountRegion(ctx)

	settings := DefaultSettings()

	if sp, ok := ctx.Config.(SettingsProvider); ok {
		settings = sp.GetLambdaSettings()
	}

	if _, skipped := resolveHotReloadRoots(configuredHotReloadRoots()); len(skipped) > 0 {
		ctx.Logger.Warn("Lambda: hot-reload roots not found; skipped", "roots", skipped, "env", hotReloadRootsEnv)
	}

	var runtime container.Runtime

	rt, err := container.NewRuntime(container.Config{
		Logger:      ctx.Logger,
		PoolSize:    settings.PoolSize,
		IdleTimeout: settings.IdleTimeout,
		Runtime:     container.RuntimeName(settings.ContainerRuntime),
	})
	if err != nil {
		ctx.Logger.Warn("Lambda: container runtime unavailable; Invoke will not work", "error", err)
	} else {
		runtime = rt
	}

	ociRuntime, err := resolveIsolation(ctx.JanitorCtx, settings.Isolation, runtime)
	if err != nil {
		if runtime != nil {
			_ = runtime.Close()
		}

		return nil, err
	}

	backend := NewInMemoryBackendWithContext(
		ctx.JanitorCtx,
		runtime,
		ctx.PortAlloc,
		settings,
		accountID,
		region,
	)

	backend.ociRuntime = ociRuntime
	backend.microVMMock = settings.Isolation == IsolationFirecracker

	handler := NewHandler(backend)
	handler.DefaultRegion = region
	handler.AccountID = accountID
	handler.EnableRegions()

	return handler, nil
}

// SettingsProvider is implemented by config objects that supply Lambda settings.
type SettingsProvider interface {
	GetLambdaSettings() Settings
}
