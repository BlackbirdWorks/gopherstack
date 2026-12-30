package app

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	wiringstepfunctions "github.com/blackbirdworks/gopherstack/internal/wiring/stepfunctions"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	schedulerbackend "github.com/blackbirdworks/gopherstack/services/scheduler"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
	"github.com/blackbirdworks/gopherstack/services/stepfunctions/asl"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

type schedUniversalAdapter struct {
	sdk asl.SDKIntegration
}

func (a *schedUniversalAdapter) InvokeUniversalTarget(
	ctx context.Context, region, roleARN, svc, action string, input []byte,
) error {
	var params any
	if err := json.Unmarshal(input, &params, jsonx.V1()); err != nil {
		return fmt.Errorf("universal target input is not valid JSON: %w", err)
	}

	_, err := a.sdk.SFNCallSDK(ctx, asl.SDKCall{
		Service: svc, Action: action, Params: params, Region: region, RoleArn: roleARN,
	})

	return err
}

// wireSchedulerUniversalTargets lets aws-sdk universal schedule targets call every registered service
// in-process; with IAM enforcement on, calls run as the schedule's role.
func wireSchedulerUniversalTargets(e http.Handler, services []service.Registerable, region string, enforceIAM bool) {
	byName := common.ServiceByName(services)

	schedH, ok := byName["Scheduler"].(*schedulerbackend.Handler)
	if !ok {
		return
	}

	var roles sfnbackend.RoleAssumer

	if stsH, stsOk := byName["STS"].(*stsbackend.Handler); stsOk && enforceIAM {
		if stsBk, bkOk := stsH.Backend.(*stsbackend.InMemoryBackend); bkOk {
			roles = wiringstepfunctions.NewRoleAssumer(stsBk, "scheduler.amazonaws.com", "scheduler-execution")
		}
	}

	schedH.GetRunner().SetUniversalTargetInvoker(
		&schedUniversalAdapter{sdk: sfnbackend.NewSDKIntegrationWithRoles(e, region, roles)},
	)
}
