package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	cfnbackend "github.com/blackbirdworks/gopherstack/services/cloudformation"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	lightsailbackend "github.com/blackbirdworks/gopherstack/services/lightsail"
	organizationsbackend "github.com/blackbirdworks/gopherstack/services/organizations"
	rambackend "github.com/blackbirdworks/gopherstack/services/ram"
)

// cfnLightsailStackAdapter adapts the CloudFormation backend's real
// CreateStack to the lightsailbackend.CloudFormationBackend interface so
// Lightsail's CreateCloudFormationStack (services/lightsail/exportcfn.go)
// hands off to a real services/cloudformation stack instead of always
// taking its honest no-backend-wired fallback (a CloudFormationStackRecord
// with no backing stack ARN). No template body is synthesized -- Lightsail
// gives us instance names, not a CloudFormation template, so fabricating
// resources (AMIs, subnets, etc.) the export didn't actually provide would
// be worse than not wiring this at all. Instead each source instance name
// becomes a stack parameter, and the resulting stack is real: a genuine
// Stack record in the cloudformation backend with a real StackID/ARN.
type cfnLightsailStackAdapter struct {
	handler *cfnbackend.Handler
}

func (a *cfnLightsailStackAdapter) CreateStackFromLightsail(
	region, stackName string, instanceNames []string,
) (string, error) {
	params := make([]cfnbackend.Parameter, 0, len(instanceNames))

	for i, name := range instanceNames {
		params = append(params, cfnbackend.Parameter{
			ParameterKey:   fmt.Sprintf("LightsailSourceInstance%d", i+1),
			ParameterValue: name,
		})
	}

	ctx := awsmeta.Set(context.Background(), &awsmeta.Metadata{Region: region, Account: awsmeta.DefaultAccount})
	stack, err := a.handler.BackendFor(region).CreateStack(ctx, stackName, "", params, cfnbackend.StackOptions{})
	if err != nil {
		return "", err
	}

	return stack.StackID, nil
}

// wireLightsailCloudFormation connects the Lightsail backend to the
// CloudFormation backend so CreateCloudFormationStack's cross-service
// handoff (services/lightsail/store.go's CloudFormationBackend interface)
// actually fires -- see cfnLightsailStackAdapter. Called from
// registerCloudFormationAndDashboard, not one of the wire*Integrations
// helpers under wireCrossServiceDependencies, because CloudFormation is
// registered after those helpers run.
func wireLightsailCloudFormation(lightsailReg, cfnReg service.Registerable) {
	lightsailH, ok := lightsailReg.(*lightsailbackend.Handler)
	if !ok {
		return
	}

	cfnH, cfnOk := cfnReg.(*cfnbackend.Handler)
	if !cfnOk || lightsailH.Backend == nil || cfnH.Backend == nil {
		return
	}

	lightsailH.Backend.SetCloudFormationBackend(&cfnLightsailStackAdapter{handler: cfnH})
}

// wireCloudFormationOrganizations wires the Organizations backend as
// CloudFormation's OrganizationsDirectory, so SERVICE_MANAGED StackSet
// operations can resolve DeploymentTargets.OrganizationalUnitIds against the
// real OU tree (services/cloudformation/organizations_directory.go).
func wireCloudFormationOrganizations(cfnReg, orgReg service.Registerable) {
	cfnH, ok := cfnReg.(*cfnbackend.Handler)
	if !ok || cfnH.Backend == nil {
		return
	}

	cfnBk, ok := cfnH.Backend.(*cfnbackend.InMemoryBackend)
	if !ok {
		return
	}

	orgH, ok := orgReg.(*organizationsbackend.Handler)
	if !ok || orgH.Backend == nil {
		return
	}

	orgBk, ok := orgH.Backend.(*organizationsbackend.InMemoryBackend)
	if !ok {
		return
	}

	cfnBk.SetOrganizationsDirectory(orgBk)
}

// wireRAMOrganizations makes an Organizations account-leave disassociate that account from shares
// without RetainSharingOnAccountLeaveOrganization.
func wireRAMOrganizations(ramReg, orgReg service.Registerable) {
	ramH, ok := ramReg.(*rambackend.Handler)
	if !ok || ramH.Backend == nil {
		return
	}

	ramBk, ok := ramH.Backend.(*rambackend.InMemoryBackend)
	if !ok {
		return
	}

	orgH, ok := orgReg.(*organizationsbackend.Handler)
	if !ok || orgH.Backend == nil {
		return
	}

	orgBk, ok := orgH.Backend.(*organizationsbackend.InMemoryBackend)
	if !ok {
		return
	}

	orgBk.OnAccountLeave(ramBk.HandleAccountLeftOrganization)
}

type orgAccessRoleProvisioner struct{ iam *iambackend.InMemoryBackend }

const administratorAccessPolicyARN = "arn:aws:iam::aws:policy/AdministratorAccess"

func (p orgAccessRoleProvisioner) ProvisionAccessRole(accountID, roleName, trustPolicy string) error {
	bk := p.iam.ForAccount(accountID)

	if _, err := bk.CreateRole(roleName, "/", trustPolicy, ""); err != nil &&
		!errors.Is(err, iambackend.ErrRoleAlreadyExists) {
		return err
	}

	return bk.AttachRolePolicy(roleName, administratorAccessPolicyARN)
}

// wireOrganizationsIAM makes CreateAccount provision the access role in the new account's IAM.
func wireOrganizationsIAM(orgReg, iamReg service.Registerable) {
	orgH, ok := orgReg.(*organizationsbackend.Handler)
	if !ok || orgH.Backend == nil {
		return
	}

	orgBk, ok := orgH.Backend.(*organizationsbackend.InMemoryBackend)
	if !ok {
		return
	}

	iamH, ok := iamReg.(*iambackend.Handler)
	if !ok {
		return
	}

	iamBk, ok := iamH.Backend.(*iambackend.InMemoryBackend)
	if !ok {
		return
	}

	orgBk.SetAccountProvisioner(orgAccessRoleProvisioner{iam: iamBk})
	iamBk.SetOrganizationDirectory(iamOrganizationDirectory{org: orgBk})
}

// iamOrganizationDirectory answers IAM's organization-level resource checks from the Organizations backend.
type iamOrganizationDirectory struct {
	org *organizationsbackend.InMemoryBackend
}

func (d iamOrganizationDirectory) IAMOrganization() (iambackend.OrganizationInfo, bool) {
	o, err := d.org.DescribeOrganization()
	if err != nil {
		return iambackend.OrganizationInfo{}, false
	}

	info := iambackend.OrganizationInfo{
		ID:                  o.ID,
		ManagementAccountID: o.MasterAccountID,
		FeatureSet:          o.FeatureSet,
	}

	if access, aErr := d.org.ListAWSServiceAccessForOrganization(); aErr == nil {
		for _, sp := range access {
			if sp.ServicePrincipal == "iam.amazonaws.com" {
				info.IAMTrustedAccess = true
			}
		}
	}

	if admins, dErr := d.org.ListDelegatedAdministrators("iam.amazonaws.com"); dErr == nil {
		for _, a := range admins {
			info.DelegatedAdminAccountIDs = append(info.DelegatedAdminAccountIDs, a.AccountID)
		}
	}

	return info, true
}

// extractServiceName finds the service name for a given Echo context by checking
// which service's route matcher matches the request.
func extractServiceName(c *echo.Context, services []service.Registerable) string {
	for _, svc := range services {
		if svc.RouteMatcher()(c) {
			return svc.Name()
		}
	}

	return ""
}
