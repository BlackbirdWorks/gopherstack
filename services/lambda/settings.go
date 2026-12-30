package lambda

import (
	"os"
	"runtime"
	"strconv"
	"time"
)

// Settings holds configurable settings for the Lambda service.
type Settings struct {
	DockerHost                   string        `json:"docker_host"                    name:"docker-host"                        env:"LAMBDA_DOCKER_HOST"                        default:"172.17.0.1" help:"Host that Lambda containers use to reach the Runtime API."`                                                                                     //nolint:lll // config struct tags are intentionally verbose
	ContainerRuntime             string        `json:"container_runtime"              name:"container-runtime"                  env:"CONTAINER_RUNTIME"                         default:"docker"     help:"Container runtime: docker, podman, auto, or kubernetes."`                                                                                       //nolint:lll // config struct tags are intentionally verbose
	Isolation                    string        `json:"isolation"                      name:"isolation"                          env:"LAMBDA_ISOLATION"                          default:"container"  help:"Lambda isolation: container, gvisor, kata (firecracker is mocked: functions run in the container executor and a log line notes the micro-VM)."` //nolint:lll // config struct tags are intentionally verbose
	CodeDelivery                 string        `json:"code_delivery"                  name:"code-delivery"                      env:"LAMBDA_CODE_DELIVERY"                      default:"auto"       help:"How function code reaches Docker containers: auto (copy when gopherstack runs in a container), mount, or copy."`                                //nolint:lll // config struct tags are intentionally verbose
	DockerFlags                  string        `json:"docker_flags"                   name:"docker-flags"                       env:"LAMBDA_DOCKER_FLAGS"                       default:""           help:"Extra docker options for function containers: -e, -v, --add-host, --dns, --network, -m, --cpus, --platform."`                                   //nolint:lll // config struct tags are intentionally verbose
	CodeSizeZipped               int64         `json:"code_size_zipped"               name:"code-size-zipped"                   env:"LAMBDA_CODE_SIZE_ZIPPED"                   default:"0"          help:"Maximum zipped package size in bytes (0 = AWS default 50 MB)."`                                                                                 //nolint:lll // config struct tags are intentionally verbose
	MinimumUnreservedConcurrency int           `json:"minimum_unreserved_concurrency" name:"account-min-unreserved-concurrency" env:"LAMBDA_ACCOUNT_MIN_UNRESERVED_CONCURRENCY" default:"0"          help:"Minimum unreserved concurrency (0 = AWS default 100)."`                                                                                         //nolint:lll // config struct tags are intentionally verbose
	CreateFunctionRequestSize    int64         `json:"create_function_request_size"   name:"create-function-request-size"       env:"LAMBDA_CREATE_FUNCTION_REQUEST_SIZE"       default:"0"          help:"Maximum CreateFunction request size in bytes (0 = AWS default 70167211)."`                                                                      //nolint:lll // config struct tags are intentionally verbose
	CodeSizeUnzipped             int64         `json:"code_size_unzipped"             name:"code-size-unzipped"                 env:"LAMBDA_CODE_SIZE_UNZIPPED"                 default:"0"          help:"Maximum unzipped package size in bytes (0 = AWS default 250 MB)."`                                                                              //nolint:lll // config struct tags are intentionally verbose
	TotalCodeSize                int64         `json:"total_code_size"                name:"account-total-code-size"            env:"LAMBDA_ACCOUNT_TOTAL_CODE_SIZE"            default:"0"          help:"Account code storage limit in bytes (0 = AWS default 75 GB)."`                                                                                  //nolint:lll // config struct tags are intentionally verbose
	IdleTimeout                  time.Duration `json:"idle_timeout"                   name:"idle-timeout"                       env:"LAMBDA_IDLE_TIMEOUT"                       default:"10m"        help:"Idle container timeout."`                                                                                                                       //nolint:lll // config struct tags are intentionally verbose
	ConcurrentExecutions         int           `json:"concurrent_executions"          name:"account-concurrent-executions"      env:"LAMBDA_ACCOUNT_CONCURRENT_EXECUTIONS"      default:"0"          help:"Account concurrent execution limit (0 = AWS default 1000)."`                                                                                    //nolint:lll // config struct tags are intentionally verbose
	MaxRuntimes                  int           `json:"max_runtimes"                   name:"max-runtimes"                       env:"LAMBDA_MAX_RUNTIMES"                       default:"50"         help:"Maximum number of simultaneous per-function Lambda runtimes."`                                                                                  //nolint:lll // config struct tags are intentionally verbose
	PoolSize                     int           `json:"pool_size"                      name:"pool-size"                          env:"LAMBDA_POOL_SIZE"                          default:"3"          help:"Max warm containers per Lambda function."`                                                                                                      //nolint:lll // config struct tags are intentionally verbose
	MaxEnvironmentBytes          int           `json:"max_environment_bytes"          name:"max-environment-bytes"              env:"LAMBDA_MAX_ENVIRONMENT_BYTES"              default:"0"          help:"Maximum environment variable size in bytes (0 = AWS default 4096)."`                                                                            //nolint:lll // config struct tags are intentionally verbose
	HotReloadIntervalMS          int32         `json:"hot_reload_interval_ms"         name:"hot-reload-interval-ms"             env:"LAMBDA_HOT_RELOAD_INTERVAL_MS"             default:"250"        help:"Minimum milliseconds between hot-reload change scans."`                                                                                         //nolint:lll // config struct tags are intentionally verbose
	StrictRuntimeValidation      bool          `json:"strict_runtime_validation"      name:"strict-runtime-validation"          env:"LAMBDA_STRICT_RUNTIME_VALIDATION"          default:"false"      help:"Reject deprecated Lambda runtimes (LocalStack LAMBDA_RUNTIME_VALIDATION=1)."`                                                                   //nolint:lll // config struct tags are intentionally verbose
	KeepContainers               bool          `json:"keep_containers"                name:"keep-containers"                    env:"LAMBDA_KEEP_CONTAINERS"                    default:"false"      help:"If true, keep Lambda containers alive for debugging."`                                                                                          //nolint:lll // config struct tags are intentionally verbose
	DisableHotReload             bool          `json:"disable_hot_reload"             name:"disable-hot-reload"                 env:"LAMBDA_DISABLE_HOT_RELOAD"                 default:"false"      help:"Disable Lambda hot reloading from local directories."`                                                                                          //nolint:lll // config struct tags are intentionally verbose
}

const (
	defaultPoolSize         = 3
	defaultIdleTimeout      = 10 * time.Minute
	defaultContainerRuntime = "docker"
	defaultMaxRuntimes      = 50
	defaultHotReloadBucket  = "hot-reload"
	defaultHotReloadScanMS  = 250
)

// DefaultSettings returns Settings with sensible defaults for use without Kong.
func DefaultSettings() Settings {
	dockerHost := "172.17.0.1"
	if runtime.GOOS == "darwin" || runtime.GOOS == "windows" {
		dockerHost = "host.docker.internal"
	}

	if h := os.Getenv("LAMBDA_DOCKER_HOST"); h != "" {
		dockerHost = h
	}

	poolSize := defaultPoolSize
	if s := os.Getenv("LAMBDA_POOL_SIZE"); s != "" {
		if val, err := strconv.Atoi(s); err == nil {
			poolSize = val
		}
	}

	idleTimeout := defaultIdleTimeout
	if t := os.Getenv("LAMBDA_IDLE_TIMEOUT"); t != "" {
		if val, err := time.ParseDuration(t); err == nil {
			idleTimeout = val
		}
	}

	containerRuntime := defaultContainerRuntime
	if r := os.Getenv("CONTAINER_RUNTIME"); r != "" {
		containerRuntime = r
	}

	maxRuntimes := defaultMaxRuntimes
	if m := os.Getenv("LAMBDA_MAX_RUNTIMES"); m != "" {
		if val, err := strconv.Atoi(m); err == nil && val > 0 {
			maxRuntimes = val
		}
	}

	keepContainers := false
	if k := os.Getenv("LAMBDA_KEEP_CONTAINERS"); k != "" {
		if val, err := strconv.ParseBool(k); err == nil {
			keepContainers = val
		}
	}

	st := Settings{
		DockerHost:       dockerHost,
		ContainerRuntime: containerRuntime,
		PoolSize:         poolSize,
		IdleTimeout:      idleTimeout,
		MaxRuntimes:      maxRuntimes,
		KeepContainers:   keepContainers,
		Isolation:        isolationFromEnv(),
		DockerFlags:      os.Getenv("LAMBDA_DOCKER_FLAGS"),
		CodeDelivery:     os.Getenv("LAMBDA_CODE_DELIVERY"),
	}

	return st.withHotReloadEnv().withLimitEnv()
}

func (s Settings) withHotReloadEnv() Settings {
	s.HotReloadIntervalMS = defaultHotReloadScanMS
	if v := os.Getenv("LAMBDA_HOT_RELOAD_INTERVAL_MS"); v != "" {
		if val, err := strconv.ParseInt(v, 10, 32); err == nil && val >= 0 {
			s.HotReloadIntervalMS = int32(val)
		}
	}

	if v := os.Getenv("LAMBDA_DISABLE_HOT_RELOAD"); v != "" {
		if val, err := strconv.ParseBool(v); err == nil {
			s.DisableHotReload = val
		}
	}

	return s
}
