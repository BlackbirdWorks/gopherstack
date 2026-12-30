# Testcontainers

Start Gopherstack as a throwaway container from your Go, Python, or Node tests. Each module pulls `ghcr.io/blackbirdworks/gopherstack:latest`, waits for `GET /_gopherstack/health` on port `8000`, and provides client helpers for AWS, Azure (`devstoreaccount1`), and GCP.

| Language | Package |
|----------|---------|
| Go | `github.com/blackbirdworks/gopherstack/testcontainers/go` |
| Python | `testcontainers-gopherstack` |
| Node | `@blackbirdworks/testcontainers-gopherstack` |

## Go

```go
import (
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/testcontainers/testcontainers-go"

	gopherstack "github.com/blackbirdworks/gopherstack/testcontainers/go"
)

gs, err := gopherstack.Run(ctx, "", // "" = ghcr.io/blackbirdworks/gopherstack:latest
	gopherstack.WithServices("s3", "sqs"),
)
if err != nil {
	t.Fatal(err)
}
testcontainers.CleanupContainer(t, gs.Container)

cfg, err := gs.AWSConfig(ctx)               // static creds + BaseEndpoint
if err != nil {
	t.Fatal(err)
}
s3c := s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true })

endpoint, _ := gs.Endpoint(ctx)            // http://host:mappedPort
cs, _ := gs.AzureConnectionString(ctx)     // devstoreaccount1 blob/queue/table/file
hp, _ := gs.GCPEndpoint(ctx, "storage")    // host:port
```

## Python

Install the `aws` extra so `boto3` is available:

```bash
pip install "testcontainers-gopherstack[aws]"
```

```python
from testcontainers_gopherstack import GopherstackContainer

with GopherstackContainer().with_services("s3", "sqs") as gs:
    s3 = gs.get_aws_client("s3")          # boto3, static creds
    gs.get_endpoint()                      # http://host:port
    gs.get_azure_connection_string()
    gs.get_gcp_endpoint("storage")         # host:port
```

## Node

Install `@aws-sdk/client-s3` alongside `@blackbirdworks/testcontainers-gopherstack` (and peer dependency `testcontainers`):

```js
import { S3Client } from "@aws-sdk/client-s3";
import { GopherstackContainer } from "@blackbirdworks/testcontainers-gopherstack";

const gs = await new GopherstackContainer().withServices("s3", "sqs").start();
const s3 = new S3Client(gs.getAwsClientConfig());
gs.getEndpoint();                // http://host:port
gs.getAzureConnectionString();
gs.getGcpEndpoint("storage");    // host:port
await gs.stop();
```

## Common options

- **Filter services**: `WithServices(...)` / `with_services(...)` / `withServices(...)`
- **Persistence**: `WithPersistence(hostDir)` / `with_persistence(dir)` / `withPersistence(dir)`
- **Environment vars**: `WithEnv(k, v)` / `with_env(k, v)` / `withEnv(k, v)`
- **Docker socket**: `WithDockerSocket()` / `with_docker_socket()` / `withDockerSocket()`

> [!WARNING]
> The Docker socket option (`WithDockerSocket`, `with_docker_socket`, `withDockerSocket`) lets the Lambda, RDS and ECS docker engines start sibling containers, but gives Gopherstack control of the host Docker daemon. Use it only on trusted dev and CI machines.

Java and .NET modules are not provided yet; use a generic container with `ghcr.io/blackbirdworks/gopherstack:latest`, port `8000`, and wait path `/_gopherstack/health`.

Full details, ports, and non-root UID notes: [module README](../testcontainers/README.md).
