package cloudformation_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/services/cloudformation"
	cognitoidentitybackend "github.com/blackbirdworks/gopherstack/services/cognitoidentity"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
)

// newNetworkAndKMSServiceBackends creates a ServiceBackends with all phase-6 backends populated.
func newNetworkAndKMSServiceBackends(t *testing.T) *cloudformation.ServiceBackends {
	t.Helper()

	b := newExtraServiceBackends(t)
	b.CognitoIdentity = cognitoidentitybackend.NewHandler(
		cognitoidentitybackend.NewInMemoryBackend("000000000000", "us-east-1"),
		"us-east-1",
	)

	return b
}

// TestResourceCreator_NetworkAndKMSTypes_NilBackends ensures every phase-6 resource type returns a stub
// physical ID (no panic, no error) when the backing service is nil.
func TestResourceCreator_NetworkAndKMSTypes_NilBackends(t *testing.T) {
	t.Parallel()

	tests := []struct {
		props        map[string]any
		name         string
		logicalID    string
		resourceType string
	}{
		{
			name: "apigw_model", logicalID: "Model", resourceType: "AWS::ApiGateway::Model",
			props: map[string]any{
				"RestApiId":   "api-1",
				"Name":        "MyModel",
				"ContentType": "application/json",
			},
		},
		{
			name: "apigw_request_validator", logicalID: "Validator", resourceType: "AWS::ApiGateway::RequestValidator",
			props: map[string]any{"RestApiId": "api-1", "Name": "MyValidator"},
		},
		{
			name: "apigw_authorizer", logicalID: "Auth", resourceType: "AWS::ApiGateway::Authorizer",
			props: map[string]any{"RestApiId": "api-1", "Name": "MyAuth", "Type": "TOKEN"},
		},
		{
			name: "apigw_api_key", logicalID: "Key", resourceType: "AWS::ApiGateway::ApiKey",
			props: map[string]any{"Name": "MyKey"},
		},
		{
			name: "apigw_usage_plan", logicalID: "Plan", resourceType: "AWS::ApiGateway::UsagePlan",
			props: map[string]any{"UsagePlanName": "MyPlan"},
		},
		{
			name: "apigw_usage_plan_key", logicalID: "PlanKey", resourceType: "AWS::ApiGateway::UsagePlanKey",
			props: map[string]any{"UsagePlanId": "plan-1", "KeyId": "key-1", "KeyType": "API_KEY"},
		},
		{
			name: "apigw_domain_name", logicalID: "Domain", resourceType: "AWS::ApiGateway::DomainName",
			props: map[string]any{"DomainName": "api.example.com"},
		},
		{
			name: "apigw_base_path_mapping", logicalID: "BPM", resourceType: "AWS::ApiGateway::BasePathMapping",
			props: map[string]any{"DomainName": "api.example.com", "RestApiId": "api-1"},
		},
		{
			name: "apigw_account", logicalID: "Account", resourceType: "AWS::ApiGateway::Account",
			props: map[string]any{"CloudWatchRoleArn": "arn:aws:iam:::role/APIGatewayCloudWatch"},
		},
		{
			name: "apigw_gateway_response", logicalID: "GR", resourceType: "AWS::ApiGateway::GatewayResponse",
			props: map[string]any{"RestApiId": "api-1", "ResponseType": "DEFAULT_4XX"},
		},
		{
			name: "apigwv2_domain_name", logicalID: "V2Domain", resourceType: "AWS::ApiGatewayV2::DomainName",
			props: map[string]any{"DomainName": "ws.example.com"},
		},
		{
			name: "apigwv2_api_mapping", logicalID: "Mapping", resourceType: "AWS::ApiGatewayV2::ApiMapping",
			props: map[string]any{
				"DomainName": "ws.example.com",
				"ApiId":      "api-2",
				"Stage":      "$default",
			},
		},
		{
			name: "events_api_destination", logicalID: "Dest", resourceType: "AWS::Events::ApiDestination",
			props: map[string]any{
				"Name":               "MyDest",
				"ConnectionArn":      "arn:aws:events:::connection/c",
				"HttpMethod":         "POST",
				"InvocationEndpoint": "https://example.com/api",
			},
		},
		{
			name: "events_event_bus_policy", logicalID: "Policy", resourceType: "AWS::Events::EventBusPolicy",
			props: map[string]any{"StatementId": "allow-put-events", "EventBusName": "default"},
		},
		{
			name: "kms_replica_key", logicalID: "Replica", resourceType: "AWS::KMS::ReplicaKey",
			props: map[string]any{"PrimaryKeyArn": "arn:aws:kms:us-east-1:000000000000:key/key-1"},
		},
		{
			name: "cognito_identity_pool", logicalID: "Pool", resourceType: "AWS::Cognito::IdentityPool",
			props: map[string]any{
				"IdentityPoolName":               "MyPool",
				"AllowUnauthenticatedIdentities": false,
			},
		},
		{
			name:         "cognito_identity_pool_role_attachment",
			logicalID:    "Roles",
			resourceType: "AWS::Cognito::IdentityPoolRoleAttachment",
			props:        map[string]any{"IdentityPoolId": "pool-1"},
		},
		{
			name: "cognito_user_pool_domain", logicalID: "Domain", resourceType: "AWS::Cognito::UserPoolDomain",
			props: map[string]any{"Domain": "myapp", "UserPoolId": "pool-1"},
		},
		{
			name: "cognito_user_pool_group", logicalID: "Group", resourceType: "AWS::Cognito::UserPoolGroup",
			props: map[string]any{"UserPoolId": "pool-1", "GroupName": "admins"},
		},
		{
			name: "ec2_vpc_peering_connection", logicalID: "Peering", resourceType: "AWS::EC2::VPCPeeringConnection",
			props: map[string]any{"VpcId": "vpc-1", "PeerVpcId": "vpc-2"},
		},
		{
			name: "ec2_network_acl", logicalID: "ACL", resourceType: "AWS::EC2::NetworkAcl",
			props: map[string]any{"VpcId": "vpc-1"},
		},
		{
			name: "ec2_network_acl_entry", logicalID: "Entry", resourceType: "AWS::EC2::NetworkAclEntry",
			props: map[string]any{
				"NetworkAclId": "acl-1",
				"RuleNumber":   float64(100),
				"Protocol":     "-1",
				"RuleAction":   "allow",
			},
		},
		{
			name: "ec2_key_pair", logicalID: "KP", resourceType: "AWS::EC2::KeyPair",
			props: map[string]any{"KeyName": "my-key"},
		},
		{
			name: "ec2_security_group_ingress", logicalID: "SGI", resourceType: "AWS::EC2::SecurityGroupIngress",
			props: map[string]any{
				"GroupId":    "sg-1",
				"IpProtocol": "tcp",
				"FromPort":   float64(80),
				"ToPort":     float64(80),
			},
		},
		{
			name: "ec2_security_group_egress", logicalID: "SGE", resourceType: "AWS::EC2::SecurityGroupEgress",
			props: map[string]any{"GroupId": "sg-1", "IpProtocol": "-1"},
		},
		{
			name: "ec2_flow_log", logicalID: "FL", resourceType: "AWS::EC2::FlowLog",
			props: map[string]any{"ResourceId": "vpc-1", "TrafficType": "ALL"},
		},
		{
			name: "elbv2_listener_rule", logicalID: "Rule", resourceType: "AWS::ElasticLoadBalancingV2::ListenerRule",
			props: map[string]any{
				"ListenerArn": "arn:aws:elasticloadbalancing:::listener/l-1",
				"Priority":    "10",
				"Actions": []any{
					map[string]any{
						"Type":           "forward",
						"TargetGroupArn": "arn:aws:elasticloadbalancing:::targetgroup/tg",
					},
				},
			},
		},
		{
			name: "lambda_event_invoke_config", logicalID: "EIC", resourceType: "AWS::Lambda::EventInvokeConfig",
			props: map[string]any{"FunctionName": "my-fn"},
		},
		{
			name: "lambda_url", logicalID: "Url", resourceType: "AWS::Lambda::Url",
			props: map[string]any{"TargetFunctionArn": "my-fn", "AuthType": "NONE"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rc := cloudformation.NewResourceCreator(&cloudformation.ServiceBackends{
				AccountID: "000000000000",
				Region:    "us-east-1",
			})

			physID, err := rc.Create(t.Context(), tt.logicalID, tt.resourceType, tt.props, nil, nil)
			require.NoError(t, err)
			assert.NotEmpty(t, physID)

			require.NoError(t, rc.Delete(t.Context(), tt.resourceType, physID, tt.props, nil))
		})
	}
}

// TestResourceCreator_NetworkAndKMSTypes_RealBackends validates create and delete round-trips with
// real in-memory backends for a representative subset of phase-6 resource types.
func TestResourceCreator_NetworkAndKMSTypes_RealBackends(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setupFn      func(*cloudformation.ServiceBackends)
		props        map[string]any
		name         string
		logicalID    string
		resourceType string
	}{
		{
			name:         "ec2_key_pair",
			logicalID:    "MyKeyPair",
			resourceType: "AWS::EC2::KeyPair",
			props:        map[string]any{"KeyName": "unit-cfn-keypair"},
		},
		{
			name:         "cognito_identity_pool",
			logicalID:    "MyIdentityPool",
			resourceType: "AWS::Cognito::IdentityPool",
			props: map[string]any{
				"IdentityPoolName":               "unit-cfn-pool",
				"AllowUnauthenticatedIdentities": false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backends := newNetworkAndKMSServiceBackends(t)
			rc := cloudformation.NewResourceCreator(backends)

			physID, err := rc.Create(t.Context(), tt.logicalID, tt.resourceType, tt.props, nil, nil)
			require.NoError(t, err)
			assert.NotEmpty(t, physID)

			err = rc.Delete(t.Context(), tt.resourceType, physID, nil, nil)
			require.NoError(t, err)
		})
	}
}

// EC2NetworkAcl validates NetworkAcl round-trip with a real VPC.
func TestResourceCreator_EC2NetworkAcl(t *testing.T) {
	t.Parallel()

	backends := newNetworkAndKMSServiceBackends(t)
	ec2b, ok := backends.EC2.Backend.(*ec2backend.InMemoryBackend)
	require.True(t, ok)

	vpc, err := ec2b.CreateVpc("10.0.0.0/16", "default")
	require.NoError(t, err)

	rc := cloudformation.NewResourceCreator(backends)
	ctx := t.Context()

	aclPhys, err := rc.Create(ctx, "MyACL", "AWS::EC2::NetworkAcl",
		map[string]any{"VpcId": vpc.ID}, nil, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, aclPhys)

	// Create an entry in the ACL.
	entryPhys, err := rc.Create(ctx, "MyEntry", "AWS::EC2::NetworkAclEntry", map[string]any{
		"NetworkAclId": aclPhys,
		"RuleNumber":   float64(100),
		"Protocol":     "-1",
		"RuleAction":   "allow",
		"Egress":       false,
		"CidrBlock":    "0.0.0.0/0",
	}, nil, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, entryPhys)

	require.NoError(t, rc.Delete(ctx, "AWS::EC2::NetworkAclEntry", entryPhys, nil, nil))
	require.NoError(t, rc.Delete(ctx, "AWS::EC2::NetworkAcl", aclPhys, nil, nil))
}

// KMSReplicaKey validates ReplicaKey round-trip with a real KMS key.
func TestResourceCreator_KMSReplicaKey(t *testing.T) {
	t.Parallel()

	backends := newNetworkAndKMSServiceBackends(t)
	kmsb, ok := backends.KMS.Backend.(*kmsbackend.InMemoryBackend)
	require.True(t, ok)

	// Create a primary key.
	keyOut, err := kmsb.CreateKey(
		t.Context(),
		&kmsbackend.CreateKeyInput{Description: "primary", MultiRegion: true},
	)
	require.NoError(t, err)

	rc := cloudformation.NewResourceCreator(backends)
	ctx := t.Context()

	replicaPhys, err := rc.Create(ctx, "MyReplica", "AWS::KMS::ReplicaKey", map[string]any{
		"PrimaryKeyArn": keyOut.KeyMetadata.Arn,
		"Description":   "replica",
		"ReplicaRegion": "eu-west-1",
	}, nil, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, replicaPhys)

	require.NoError(t, rc.Delete(ctx, "AWS::KMS::ReplicaKey", replicaPhys, nil, nil))
}

func TestResourceCreator_EC2OwnedByRequestingAccount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		account     string
		wantForeign bool
	}{
		{name: "explicit account owns the vpc", account: "111111111111", wantForeign: true},
		{name: "default account leaves it unowned", account: awsmeta.DefaultAccount},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backends := newNetworkAndKMSServiceBackends(t)
			ec2b, ok := backends.EC2.Backend.(*ec2backend.InMemoryBackend)
			require.True(t, ok)

			ctx := awsmeta.Set(t.Context(), &awsmeta.Metadata{Account: tt.account})
			rc := cloudformation.NewResourceCreator(backends)

			vpcID, err := rc.Create(ctx, "Vpc", "AWS::EC2::VPC", map[string]any{"CidrBlock": "10.4.0.0/16"}, nil, nil)
			require.NoError(t, err)

			ids := []string{vpcID}

			rts, rtErr := ec2b.DescribeRouteTables(nil)
			require.NoError(t, rtErr)

			for _, rt := range rts {
				if rt.VPCID == vpcID {
					ids = append(ids, rt.ID)
				}
			}

			for _, sg := range ec2b.DescribeSecurityGroups(nil) {
				if sg.VPCID == vpcID {
					ids = append(ids, sg.ID)
				}
			}

			for _, acl := range ec2b.DescribeNetworkAcls([]string{vpcID}) {
				ids = append(ids, acl.ID)
			}

			require.Greater(t, len(ids), 3, "vpc must have a default route table, security group and network acl")

			foreign := ec2b.ForeignResources("222222222222", ids)
			for _, id := range ids {
				assert.Equal(t, tt.wantForeign, foreign[id], id)
			}
		})
	}
}

func TestResourceCreator_EC2NamedAndFieldOwnedResources(t *testing.T) {
	t.Parallel()

	tests := []struct {
		props map[string]any
		name  string
		typ   string
		kind  string
	}{
		{name: "key pair", typ: "AWS::EC2::KeyPair", props: map[string]any{"KeyName": "stack-key"}, kind: "keyname/"},
		{name: "placement group", typ: "AWS::EC2::PlacementGroup", props: map[string]any{"Strategy": "cluster"},
			kind: "pgname/"},
		{name: "volume", typ: "AWS::EC2::Volume", props: map[string]any{"AvailabilityZone": "us-east-1a", "Size": 1},
			kind: "vol-"},
		{name: "instance", typ: "AWS::EC2::Instance", props: map[string]any{"ImageId": "ami-12345678"}, kind: "i-"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backends := newNetworkAndKMSServiceBackends(t)
			ec2b, ok := backends.EC2.Backend.(*ec2backend.InMemoryBackend)
			require.True(t, ok)

			ctx := awsmeta.Set(t.Context(), &awsmeta.Metadata{Account: "111111111111"})
			id, err := cloudformation.NewResourceCreator(backends).Create(ctx, "R", tt.typ, tt.props, nil, nil)
			require.NoError(t, err)

			switch tt.kind {
			case "i-":
				require.Error(t, ec2b.CheckAccountScope("222222222222", []string{id}, nil))
				require.NoError(t, ec2b.CheckAccountScope("111111111111", []string{id}, nil))
			case "vol-":
				require.Error(t, ec2b.CheckAccountScope("222222222222", nil, []string{id}))
				require.NoError(t, ec2b.CheckAccountScope("111111111111", nil, []string{id}))
			default:
				ref := tt.kind + id
				assert.True(t, ec2b.ForeignResources("222222222222", []string{ref})[ref])
				assert.False(t, ec2b.ForeignResources("111111111111", []string{ref})[ref])
			}
		})
	}
}

func TestResourceCreator_EC2DeleteReleasesOwnership(t *testing.T) {
	t.Parallel()

	tests := []struct {
		props map[string]any
		name  string
		typ   string
		alias string
	}{
		{name: "key pair", typ: "AWS::EC2::KeyPair", props: map[string]any{"KeyName": "stack-key"}, alias: "keyname/"},
		{name: "placement group", typ: "AWS::EC2::PlacementGroup", props: map[string]any{"Strategy": "cluster"},
			alias: "pgname/"},
		{name: "launch template", typ: "AWS::EC2::LaunchTemplate", alias: "ltname/lt-stack",
			props: map[string]any{
				"LaunchTemplateName": "lt-stack",
				"LaunchTemplateData": map[string]any{"ImageId": "ami-12345678", "InstanceType": "t3.micro"},
			}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backends := newNetworkAndKMSServiceBackends(t)
			ec2b, ok := backends.EC2.Backend.(*ec2backend.InMemoryBackend)
			require.True(t, ok)

			rc := cloudformation.NewResourceCreator(backends)
			ctx := awsmeta.Set(t.Context(), &awsmeta.Metadata{Account: "111111111111"})

			id, err := rc.Create(ctx, "R", tt.typ, tt.props, nil, nil)
			require.NoError(t, err)

			ref := tt.alias + id
			if tt.typ == "AWS::EC2::LaunchTemplate" {
				ref = tt.alias
			}

			require.True(t, ec2b.ForeignResources("222222222222", []string{ref})[ref])
			require.NoError(t, rc.Delete(ctx, tt.typ, id, tt.props, nil))
			assert.False(t, ec2b.ForeignResources("222222222222", []string{ref})[ref])
		})
	}
}
