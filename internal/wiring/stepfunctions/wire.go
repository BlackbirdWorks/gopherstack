package stepfunctions

import (
	"net/http"
	"time"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

// WireIntegrations wires Step Functions' Lambda Task and direct service integrations.
func WireIntegrations(byName map[string]service.Registerable) {
	// Wire Step Functions → Lambda Task integration.
	wireLambda(byName["StepFunctions"], byName["Lambda"])

	// Wire Step Functions → SQS/SNS/DynamoDB/ECS/Glue/EventBridge/S3 service integrations.
	wireServiceIntegrations(
		byName["StepFunctions"],
		byName["SQS"],
		byName["SNS"],
		byName["DynamoDB"],
		byName["ECS"],
		byName["Glue"],
		byName["EventBridge"],
		byName["S3"],
	)
}

// so that Task states with Lambda resources can invoke functions.
func wireLambda(sfnReg, lambdaReg service.Registerable) {
	sfnH, ok := sfnReg.(*sfnbackend.Handler)
	if !ok {
		return
	}

	sfnBk, bkOk := sfnH.Backend.(*sfnbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler); lambdaOk {
		if lambdaBk, bk2Ok := lambdaH.Backend.(*lambdabackend.InMemoryBackend); bk2Ok {
			sfnBk.SetLambdaInvoker(lambdaBk)
		}
	}
}

// wireServiceIntegrations connects the Step Functions backend to SQS, SNS, DynamoDB,
// ECS, Glue, EventBridge, and S3 backends so that Task states with service integration resources
// (and Distributed Map's S3 ItemReader) can invoke those services.
func wireServiceIntegrations(
	sfnReg, sqsReg, snsReg, ddbReg, ecsReg, glueReg, ebReg, s3Reg service.Registerable,
) {
	sfnH, ok := sfnReg.(*sfnbackend.Handler)
	if !ok {
		return
	}

	sfnBk, bkOk := sfnH.Backend.(*sfnbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if sqsH, sqsOk := sqsReg.(*sqsbackend.Handler); sqsOk {
		sfnBk.SetSQSIntegration(sfnbackend.NewSQSIntegration(sqsH.Backend))
	}

	if snsH, snsOk := snsReg.(*snsbackend.Handler); snsOk {
		sfnBk.SetSNSIntegration(sfnbackend.NewSNSIntegration(snsH.Backend))
	}

	if ddbH, ddbOk := ddbReg.(*ddbbackend.DynamoDBHandler); ddbOk {
		sfnBk.SetDynamoDBIntegration(sfnbackend.NewDynamoDBIntegration(ddbH.Backend))
	}

	if ecsH, ecsOk := ecsReg.(*ecsbackend.Handler); ecsOk {
		if ecsBk, ecsBkOk := ecsH.Backend.(*ecsbackend.InMemoryBackend); ecsBkOk {
			sfnBk.SetECSIntegration(&sfnECSAdapter{handler: ecsH, home: ecsBk})
			sfnBk.SetECSSyncWaiter(sfnbackend.NewECSSyncWaiter(regionalECSBackend(ecsH, ecsBk)))
		}
	}

	if glueH, glueOk := glueReg.(*gluebackend.Handler); glueOk {
		if glueBk, glueBkOk := glueH.Backend.(*gluebackend.InMemoryBackend); glueBkOk {
			sfnBk.SetGlueIntegration(&sfnGlueAdapter{handler: glueH, home: glueBk})
			sfnBk.SetGlueSyncWaiter(sfnbackend.NewGlueSyncWaiter(regionalGlueBackend(glueH, glueBk)))
		}
	}

	if ebH, ebOk := ebReg.(*ebbackend.Handler); ebOk {
		if ebBk, ebBkOk := ebH.Backend.(*ebbackend.InMemoryBackend); ebBkOk {
			sfnBk.SetEventBridgeIntegration(ebBk)
		}
	}

	if s3H, s3Ok := s3Reg.(*s3backend.S3Handler); s3Ok {
		sfnBk.SetS3Reader(sfnbackend.NewS3Integration(s3H.Backend))
		sfnBk.SetS3ResultWriter(sfnbackend.NewS3ResultWriterIntegration(s3H.Backend))
	}
}

// WireSDKIntegration lets Step Functions Task states call every
// registered service in-process; with IAM enforcement on, calls run as the execution role.
func WireSDKIntegration(e http.Handler, services []service.Registerable, region string, enforceIAM bool) {
	byName := common.ServiceByName(services)

	sfnH, ok := byName["StepFunctions"].(*sfnbackend.Handler)
	if !ok {
		return
	}

	bk, ok := sfnH.Backend.(*sfnbackend.InMemoryBackend)
	if !ok {
		return
	}

	var roles sfnbackend.RoleAssumer

	if stsH, stsOk := byName["STS"].(*stsbackend.Handler); stsOk && enforceIAM {
		if stsBk, bkOk := stsH.Backend.(*stsbackend.InMemoryBackend); bkOk {
			roles = NewRoleAssumer(stsBk, "states.amazonaws.com", "states-execution")
		}
	}

	bk.SetSDKIntegration(sfnbackend.NewSDKIntegrationWithHTTP(e, region, roles, sfnConnectionsFor(byName)))
}

// NewRoleAssumer returns an assumer that issues execution-role credentials to a service principal via STS.
func NewRoleAssumer(sts *stsbackend.InMemoryBackend, principal, session string) sfnbackend.RoleAssumer {
	return &serviceRoleAssumer{sts: sts, principal: principal, session: session}
}

// serviceRoleAssumer issues execution-role credentials to a service principal via STS.
type serviceRoleAssumer struct {
	sts       *stsbackend.InMemoryBackend
	principal string
	session   string
}

func (r *serviceRoleAssumer) AssumeExecutionRole(roleArn string) (sfnbackend.RoleCredentials, error) {
	out, err := r.sts.AssumeRoleForService(r.principal, roleArn, r.session)
	if err != nil {
		return sfnbackend.RoleCredentials{}, err
	}

	c := out.AssumeRoleResult.Credentials

	exp, parseErr := time.Parse(time.RFC3339, c.Expiration)
	if parseErr != nil {
		return sfnbackend.RoleCredentials{}, parseErr
	}

	return sfnbackend.RoleCredentials{
		AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey, SessionToken: c.SessionToken, Expires: exp,
	}, nil
}
