package rgtapi

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	svctags "github.com/blackbirdworks/gopherstack/pkgs/tags"
	accessanalyzerbackend "github.com/blackbirdworks/gopherstack/services/accessanalyzer"
	appconfigbackend "github.com/blackbirdworks/gopherstack/services/appconfig"
	applicationautoscalingbackend "github.com/blackbirdworks/gopherstack/services/applicationautoscaling"
	appmeshbackend "github.com/blackbirdworks/gopherstack/services/appmesh"
	apprunnerbackend "github.com/blackbirdworks/gopherstack/services/apprunner"
	appstreambackend "github.com/blackbirdworks/gopherstack/services/appstream"
	athenabackend "github.com/blackbirdworks/gopherstack/services/athena"
	awsconfigbackend "github.com/blackbirdworks/gopherstack/services/awsconfig"
	backupbackend "github.com/blackbirdworks/gopherstack/services/backup"
	batchbackend "github.com/blackbirdworks/gopherstack/services/batch"
	cebackend "github.com/blackbirdworks/gopherstack/services/ce"
	cleanroomsbackend "github.com/blackbirdworks/gopherstack/services/cleanrooms"
	cloudfrontbackend "github.com/blackbirdworks/gopherstack/services/cloudfront"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	codeartifactbackend "github.com/blackbirdworks/gopherstack/services/codeartifact"
	codecommitbackend "github.com/blackbirdworks/gopherstack/services/codecommit"
	codeconnectionsbackend "github.com/blackbirdworks/gopherstack/services/codeconnections"
	codedeploybackend "github.com/blackbirdworks/gopherstack/services/codedeploy"
	codepipelinebackend "github.com/blackbirdworks/gopherstack/services/codepipeline"
	cognitoidpbackend "github.com/blackbirdworks/gopherstack/services/cognitoidp"
	comprehendbackend "github.com/blackbirdworks/gopherstack/services/comprehend"
	datasyncbackend "github.com/blackbirdworks/gopherstack/services/datasync"
	daxbackend "github.com/blackbirdworks/gopherstack/services/dax"
	detectivebackend "github.com/blackbirdworks/gopherstack/services/detective"
	dlmbackend "github.com/blackbirdworks/gopherstack/services/dlm"
	docdbbackend "github.com/blackbirdworks/gopherstack/services/docdb"
	ecrbackend "github.com/blackbirdworks/gopherstack/services/ecr"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	efsbackend "github.com/blackbirdworks/gopherstack/services/efs"
	eksbackend "github.com/blackbirdworks/gopherstack/services/eks"
	elasticachebackend "github.com/blackbirdworks/gopherstack/services/elasticache"
	emrbackend "github.com/blackbirdworks/gopherstack/services/emr"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	fisbackend "github.com/blackbirdworks/gopherstack/services/fis"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	guarddutybackend "github.com/blackbirdworks/gopherstack/services/guardduty"
	inspector2backend "github.com/blackbirdworks/gopherstack/services/inspector2"
	kinesisbackend "github.com/blackbirdworks/gopherstack/services/kinesis"
	kinesisanalyticsv2backend "github.com/blackbirdworks/gopherstack/services/kinesisanalyticsv2"
	macie2backend "github.com/blackbirdworks/gopherstack/services/macie2"
	managedblockchainbackend "github.com/blackbirdworks/gopherstack/services/managedblockchain"
	mediaconvertbackend "github.com/blackbirdworks/gopherstack/services/mediaconvert"
	mediapackagebackend "github.com/blackbirdworks/gopherstack/services/mediapackage"
	mediastorebackend "github.com/blackbirdworks/gopherstack/services/mediastore"
	mediatailorbackend "github.com/blackbirdworks/gopherstack/services/mediatailor"
	memorydbbackend "github.com/blackbirdworks/gopherstack/services/memorydb"
	mqbackend "github.com/blackbirdworks/gopherstack/services/mq"
	mwaabackend "github.com/blackbirdworks/gopherstack/services/mwaa"
	neptunebackend "github.com/blackbirdworks/gopherstack/services/neptune"
	opensearchbackend "github.com/blackbirdworks/gopherstack/services/opensearch"
	personalizebackend "github.com/blackbirdworks/gopherstack/services/personalize"
	pinpointbackend "github.com/blackbirdworks/gopherstack/services/pinpoint"
	pipesbackend "github.com/blackbirdworks/gopherstack/services/pipes"
	rambackend "github.com/blackbirdworks/gopherstack/services/ram"
	rdsbackend "github.com/blackbirdworks/gopherstack/services/rds"
	redshiftbackend "github.com/blackbirdworks/gopherstack/services/redshift"
	rekognitionbackend "github.com/blackbirdworks/gopherstack/services/rekognition"
	resourcegroupstaggingapibackend "github.com/blackbirdworks/gopherstack/services/resourcegroupstaggingapi"
	route53resolverbackend "github.com/blackbirdworks/gopherstack/services/route53resolver"
	s3tablesbackend "github.com/blackbirdworks/gopherstack/services/s3tables"
	sagemakerbackend "github.com/blackbirdworks/gopherstack/services/sagemaker"
	schedulerbackend "github.com/blackbirdworks/gopherstack/services/scheduler"
	securityhubbackend "github.com/blackbirdworks/gopherstack/services/securityhub"
	servicediscoverybackend "github.com/blackbirdworks/gopherstack/services/servicediscovery"
	sesv2backend "github.com/blackbirdworks/gopherstack/services/sesv2"
	shieldbackend "github.com/blackbirdworks/gopherstack/services/shield"
	sfnbackend "github.com/blackbirdworks/gopherstack/services/stepfunctions"
	swfbackend "github.com/blackbirdworks/gopherstack/services/swf"
	timestreamwritebackend "github.com/blackbirdworks/gopherstack/services/timestreamwrite"
	transcribebackend "github.com/blackbirdworks/gopherstack/services/transcribe"
	transferbackend "github.com/blackbirdworks/gopherstack/services/transfer"
	translatebackend "github.com/blackbirdworks/gopherstack/services/translate"
	verifiedpermissionsbackend "github.com/blackbirdworks/gopherstack/services/verifiedpermissions"
	vpclatticebackend "github.com/blackbirdworks/gopherstack/services/vpclattice"
	wafbackend "github.com/blackbirdworks/gopherstack/services/waf"
	wafv2backend "github.com/blackbirdworks/gopherstack/services/wafv2"
	workmailbackend "github.com/blackbirdworks/gopherstack/services/workmail"
	xraybackend "github.com/blackbirdworks/gopherstack/services/xray"
)

// TestWireResourceGroupsTagging_CrossServiceResources proves the fix for
// gopherstack-3xne: resources tagged through a service's own native TagResource API
// must be visible to the Resource Groups Tagging API's GetResources once cli.go wires
// that service in via wireResourceGroupsTagging. Before this fix only 6 of ~90 taggable
// services were wired, so a resource tagged via (for example) ECS's TagResource was
// invisible to a cross-service tag query with no error -- a test that only checks "no
// error" would pass against that broken state, so this asserts the actual ARN comes
// back from GetResources, filtered by the exact resource-type string the wiring
// derived for it.
func TestWireResourceGroupsTagging_CrossServiceResources(t *testing.T) {
	t.Parallel()

	const accountID = "123456789012"
	const region = "us-east-1"
	const wantTagKey = "team"
	const wantTagValue = "wiring-test"

	tests := []struct {
		wire             func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string
		name             string
		wantResourceType string
	}{
		{
			name: "ecs_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				ecsBk := ecsbackend.NewInMemoryBackend(accountID, region, nil)
				resourceARN := "arn:aws:ecs:" + region + ":" + accountID + ":cluster/wiring-test-cluster"
				require.NoError(t, ecsBk.TagResource(
					resourceARN, []ecsbackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingECS(bk, ecsbackend.NewHandler(ecsBk))

				return resourceARN
			},
			wantResourceType: "ecs:cluster",
		},
		{
			name: "athena_workgroup",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				athenaBk := athenabackend.NewInMemoryBackend(region, accountID)
				require.NoError(t, athenaBk.CreateWorkGroup(
					"wiring-test-wg", "", "", athenabackend.WorkGroupConfiguration{}, nil,
				))
				resourceARN := "arn:aws:athena:" + region + ":" + accountID + ":workgroup/wiring-test-wg"
				require.NoError(t, athenaBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingAthena(bk, athenabackend.NewHandler(athenaBk))

				return resourceARN
			},
			wantResourceType: "athena:workgroup",
		},
		{
			name: "glue_database",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				glueBk := gluebackend.NewInMemoryBackend(accountID, region)
				db, err := glueBk.CreateDatabase(gluebackend.DatabaseInput{Name: "wiring-test-db"}, nil)
				require.NoError(t, err)
				require.NoError(t, glueBk.TagResource(db.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingGlue(bk, gluebackend.NewHandler(glueBk))

				return db.ARN
			},
			wantResourceType: "glue:database",
		},
		{
			name: "ecr_repository",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				ecrBk := ecrbackend.NewInMemoryBackend(accountID, region, "")
				repo, err := ecrBk.CreateRepository(context.Background(), "wiring-test-repo", "", false, "", "")
				require.NoError(t, err)
				require.NoError(t, ecrBk.TagResource(
					context.Background(), repo.RepositoryARN, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingECR(bk, ecrbackend.NewHandler(ecrBk, nil))

				return repo.RepositoryARN
			},
			wantResourceType: "ecr:repository",
		},
		{
			name: "kinesis_stream",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				kinesisBk := kinesisbackend.NewInMemoryBackendWithConfig(accountID, region)
				require.NoError(t, kinesisBk.CreateStream(context.Background(), &kinesisbackend.CreateStreamInput{
					StreamName: "wiring-test-stream",
					ShardCount: 1,
				}))
				desc, err := kinesisBk.DescribeStream(context.Background(), &kinesisbackend.DescribeStreamInput{
					StreamName: "wiring-test-stream",
				})
				require.NoError(t, err)
				require.NoError(t, kinesisBk.TagResource(context.Background(), &kinesisbackend.TagResourceInput{
					ResourceARN: desc.StreamARN,
					Tags:        map[string]string{wantTagKey: wantTagValue},
				}))

				wireTaggingKinesis(bk, kinesisbackend.NewHandler(kinesisBk))

				return desc.StreamARN
			},
			wantResourceType: "kinesis:stream",
		},
		{
			name: "stepfunctions_state_machine",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				sfnBk := sfnbackend.NewInMemoryBackendWithConfig(accountID, region)
				sm, err := sfnBk.CreateStateMachine(
					context.Background(),
					"wiring-test-sm",
					`{"StartAt":"S","States":{"S":{"Type":"Pass","End":true}}}`,
					"arn:aws:iam::"+accountID+":role/wiring-test-role",
					"STANDARD",
				)
				require.NoError(t, err)

				sfnH := sfnbackend.NewHandler(sfnBk)
				require.NoError(t,
					sfnH.TagResourceByARN(sm.StateMachineArn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingStepFunctions(bk, sfnH)

				return sm.StateMachineArn
			},
			wantResourceType: "states:stateMachine",
		},
		{
			name: "cloudfront_distribution",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				cfBk := cloudfrontbackend.NewInMemoryBackend(t.Context(), accountID, region)
				dist, err := cfBk.CreateDistribution("wiring-test-ref", "wiring-test-dist", true, nil)
				require.NoError(t, err)
				require.NoError(t, cfBk.TagResource(dist.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingCloudFront(bk, cloudfrontbackend.NewHandler(cfBk))

				return dist.ARN
			},
			wantResourceType: "cloudfront:distribution",
		},
		{
			name: "eks_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				eksBk := eksbackend.NewInMemoryBackend(context.Background(), accountID, region)
				cluster, err := eksBk.CreateCluster("wiring-test-cluster", "", "", nil, nil, nil)
				require.NoError(t, err)
				require.NoError(t, eksBk.TagResource(cluster.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingEKS(bk, eksbackend.NewHandler(eksBk))

				return cluster.ARN
			},
			wantResourceType: "eks:cluster",
		},
		{
			name: "batch_compute_environment",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				batchBk := batchbackend.NewInMemoryBackend(accountID, region)
				ce, err := batchBk.CreateComputeEnvironment(
					context.Background(), "wiring-test-ce", "UNMANAGED", "ENABLED", nil, "", nil, nil, nil, nil,
				)
				require.NoError(t, err)
				require.NoError(t, batchBk.TagResource(
					context.Background(), ce.ComputeEnvironmentArn, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingBatch(bk, batchbackend.NewHandler(batchBk))

				return ce.ComputeEnvironmentArn
			},
			wantResourceType: "batch:compute-environment",
		},
		{
			name: "wafv2_web_acl",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				wafBk := wafv2backend.NewInMemoryBackend(accountID, region)
				webACL, err := wafBk.CreateWebACL(
					context.Background(), "wiring-test-acl", "REGIONAL", "",
					jsontext.Value(`{"Allow":{}}`), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
				)
				require.NoError(t, err)
				require.NoError(t, wafBk.TagResource(
					context.Background(), webACL.ARN, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingWAFv2(bk, wafv2backend.NewHandler(wafBk))

				return webACL.ARN
			},
			wantResourceType: "wafv2:regional/webacl",
		},
		{
			name: "backup_vault",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				backupBk := backupbackend.NewInMemoryBackend(accountID, region)
				vault, err := backupBk.CreateBackupVault("wiring-test-vault", "", "", nil)
				require.NoError(t, err)
				require.NoError(t, backupBk.TagResource(
					vault.BackupVaultArn, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingBackup(bk, backupbackend.NewHandler(backupBk))

				return vault.BackupVaultArn
			},
			wantResourceType: "backup:backup-vault",
		},
		{
			name: "efs_file_system",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				efsBk := efsbackend.NewInMemoryBackend(accountID, region)
				fs, err := efsBk.CreateFileSystem(
					context.Background(), efsbackend.CreateFileSystemRequest{CreationToken: "wiring-test-token"},
				)
				require.NoError(t, err)
				require.NoError(t, efsBk.TagResource(
					context.Background(), fs.FileSystemArn, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingEFS(bk, efsbackend.NewHandler(efsBk))

				return fs.FileSystemArn
			},
			wantResourceType: "elasticfilesystem:file-system",
		},
		{
			name: "docdb_db_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				docdbBk := docdbbackend.NewInMemoryBackend(accountID, region)
				cluster, err := docdbBk.CreateDBCluster(
					context.Background(), "wiring-test-cluster", "docdb", "", "admin", "", "", "", "",
					0, false, false, 1, "", "", nil, nil, nil,
				)
				require.NoError(t, err)
				require.NoError(t, docdbBk.AddTagsToResource(
					context.Background(), cluster.DBClusterArn,
					[]docdbbackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingDocDB(bk, docdbbackend.NewHandler(docdbBk))

				return cluster.DBClusterArn
			},
			// DocDB builds every ARN under the "rds" ARN service (see
			// services/docdb/store.go:232-266's arn.Build("rds", ...) call sites) --
			// not "docdb", which does not appear anywhere in its ARNs.
			wantResourceType: "rds:cluster",
		},
		{
			name: "neptune_db_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				neptuneBk := neptunebackend.NewInMemoryBackend(accountID, region)
				cluster, err := neptuneBk.CreateDBCluster(
					context.Background(), "wiring-test-cluster", "", 0, neptunebackend.DBClusterCreateOptions{},
				)
				require.NoError(t, err)
				require.NoError(t, neptuneBk.AddTagsToResource(
					context.Background(), cluster.DBClusterArn,
					[]neptunebackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingNeptune(bk, neptunebackend.NewHandler(neptuneBk))

				return cluster.DBClusterArn
			},
			// Unlike its parameter groups/subnet groups/snapshots (which use "rds",
			// see services/neptune/cluster_parameter_groups.go:47,
			// subnet_groups.go:41, cluster_snapshots.go:44), Neptune DB clusters use
			// the "neptune" ARN service (db_clusters.go:70).
			wantResourceType: "neptune:cluster",
		},
		{
			name: "rds_db_instance",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				rdsBk := rdsbackend.NewInMemoryBackend(accountID, region)
				_, err := rdsBk.CreateDBInstance(
					"wiring-test-db", "postgres", "db.t3.micro", "", "admin", "", 20, rdsbackend.DBInstanceOptions{},
				)
				require.NoError(t, err)

				// DBInstance carries no ARN field of its own; RDS builds it ad hoc
				// wherever needed (see automated_backups.go/proxies.go) as
				// "arn:aws:rds:{region}:{account}:db:{id}".
				resourceARN := "arn:aws:rds:" + region + ":" + accountID + ":db:wiring-test-db"
				rdsBk.AddTagsToResource(resourceARN, []rdsbackend.Tag{{Key: wantTagKey, Value: wantTagValue}})

				wireTaggingRDS(bk, rdsbackend.NewHandler(rdsBk))

				return resourceARN
			},
			wantResourceType: "rds:db",
		},
		{
			name: "elasticache_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				ecBk := elasticachebackend.NewInMemoryBackend(elasticachebackend.EngineStub, accountID, region, nil)
				cluster, err := ecBk.CreateCluster(
					context.Background(), "wiring-test-cache", "redis", "cache.t3.micro", 0,
				)
				require.NoError(t, err)
				require.NoError(t, ecBk.AddTagsToResource(
					context.Background(), cluster.ARN, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingElastiCache(bk, elasticachebackend.NewHandler(ecBk))

				return cluster.ARN
			},
			wantResourceType: "elasticache:cluster",
		},
		{
			name: "redshift_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				redshiftBk := redshiftbackend.NewInMemoryBackend(accountID, region)
				_, err := redshiftBk.CreateCluster(
					"wiring-test-cluster",
					"dc2.large",
					"dev",
					"admin",
					nil,
					"",
					redshiftbackend.CreateClusterOptions{},
				)
				require.NoError(t, err)
				require.NoError(t, redshiftBk.CreateTags(
					"wiring-test-cluster", map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingRedshift(bk, redshiftbackend.NewHandler(redshiftBk))

				// Redshift's Cluster carries no ARN field of its own (see
				// wireTaggingRedshift's doc comment); the ARN is reconstructed here
				// the same way the wiring does, for the test to assert against.
				return "arn:aws:redshift:" + region + ":" + accountID + ":cluster:wiring-test-cluster"
			},
			wantResourceType: "redshift:cluster",
		},
		{
			name: "sagemaker_model",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				smBk := sagemakerbackend.NewInMemoryBackend(accountID, region)
				model, err := smBk.CreateModel(
					context.Background(), "wiring-test-model",
					"arn:aws:iam::"+accountID+":role/wiring-test-role", nil, nil, nil,
				)
				require.NoError(t, err)
				require.NoError(t, smBk.AddTags(
					context.Background(), model.ModelARN, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingSageMaker(bk, sagemakerbackend.NewHandler(smBk))

				return model.ModelARN
			},
			wantResourceType: "sagemaker:model",
		},
		{
			name: "firehose_delivery_stream",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				fhBk := firehosebackend.NewInMemoryBackend(accountID, region)
				stream, err := fhBk.CreateDeliveryStream(
					context.Background(), firehosebackend.CreateDeliveryStreamInput{Name: "wiring-test-stream"},
				)
				require.NoError(t, err)
				require.NoError(t, fhBk.TagDeliveryStream(
					context.Background(), "wiring-test-stream", map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingFirehose(bk, firehosebackend.NewHandler(fhBk))

				return stream.ARN
			},
			wantResourceType: "firehose:deliverystream",
		},
		{
			name: "opensearch_domain",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				osBk := opensearchbackend.NewInMemoryBackend(accountID, region)
				domain, err := osBk.CreateDomain(opensearchbackend.CreateDomainInput{Name: "wiring-test-domain"})
				require.NoError(t, err)
				require.NoError(t, osBk.AddTags(domain.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingOpenSearch(bk, opensearchbackend.NewHandler(osBk))

				return domain.ARN
			},
			// OpenSearch domains use the "es" ARN service, not "opensearch" -- see
			// wireTaggingOpenSearch's doc comment.
			wantResourceType: "es:domain",
		},
		{
			name: "cloudwatchlogs_log_group",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				cwlBk := cwlogsbackend.NewInMemoryBackendWithConfig(accountID, region)
				cwlH := cwlogsbackend.NewHandler(cwlBk)
				lg, err := cwlBk.CreateLogGroup(context.Background(), "wiring-test-group", "", "")
				require.NoError(t, err)
				cwlH.TagResource(lg.Arn, map[string]string{wantTagKey: wantTagValue})

				wireTaggingCloudWatchLogs(bk, cwlH)

				return lg.Arn
			},
			wantResourceType: "logs:log-group",
		},
		{
			name: "mq_broker",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mqBk := mqbackend.NewInMemoryBackend(accountID, region)
				broker, err := mqBk.CreateBroker(
					"wiring-test-broker", "SINGLE_INSTANCE", "ACTIVEMQ", "5.17.6", "mq.t3.micro",
					false, false, nil, nil, nil, nil,
				)
				require.NoError(t, err)
				require.NoError(t, mqBk.CreateTags(broker.BrokerArn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingMQ(bk, mqbackend.NewHandler(mqBk))

				return broker.BrokerArn
			},
			wantResourceType: "mq:broker",
		},
		{
			name: "emr_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				emrBk := emrbackend.NewInMemoryBackend(accountID, region)
				cluster, err := emrBk.RunJobFlow(context.Background(), emrbackend.RunJobFlowParams{
					Name: "wiring-test-cluster", ReleaseLabel: "emr-6.0.0",
				})
				require.NoError(t, err)
				require.NoError(t, emrBk.AddTags(
					context.Background(), cluster.ARN, []emrbackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingEMR(bk, emrbackend.NewHandler(emrBk))

				return cluster.ARN
			},
			// EMR ARNs use the "elasticmapreduce" ARN service, not "emr" -- see
			// wireTaggingEMR's doc comment.
			wantResourceType: "elasticmapreduce:cluster",
		},
		{
			name: "dax_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				daxBk := daxbackend.NewInMemoryBackend(accountID, region)
				cluster, err := daxBk.CreateCluster(daxbackend.CreateClusterInput{
					ClusterName:       "wiring-test-cluster",
					NodeType:          "dax.r4.large",
					IamRoleArn:        "arn:aws:iam::" + accountID + ":role/dax-role",
					ReplicationFactor: 1,
				})
				require.NoError(t, err)
				_, err = daxBk.TagResource(cluster.ClusterArn, map[string]string{wantTagKey: wantTagValue})
				require.NoError(t, err)

				wireTaggingDAX(bk, daxbackend.NewHandler(daxBk))

				return cluster.ClusterArn
			},
			// DAX's ARN resource segment is "cache/{name}", not "cluster/{name}" --
			// see wireTaggingDAX's doc comment.
			wantResourceType: "dax:cache",
		},
		{
			name: "detective_graph",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				detBk := detectivebackend.NewInMemoryBackend(accountID, region)
				graph, err := detBk.CreateGraph(nil)
				require.NoError(t, err)
				require.NoError(t, detBk.TagResource(graph.Arn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingDetective(bk, detectivebackend.NewHandler(detBk))

				return graph.Arn
			},
			wantResourceType: "detective:graph",
		},
		{
			name: "guardduty_detector",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				gdBk := guarddutybackend.NewInMemoryBackend(accountID, region)
				detector, err := gdBk.CreateDetector(true, "", nil, nil)
				require.NoError(t, err)

				resourceARN := "arn:aws:guardduty:" + region + ":" + accountID + ":detector/" + detector.DetectorID
				require.NoError(t, gdBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingGuardDuty(bk, guarddutybackend.NewHandler(gdBk))

				return resourceARN
			},
			wantResourceType: "guardduty:detector",
		},
		{
			name: "transfer_server",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				xferBk := transferbackend.NewInMemoryBackend(context.Background(), accountID, region)
				srv, err := xferBk.CreateServer(nil, nil)
				require.NoError(t, err)

				resourceARN := "arn:aws:transfer:" + region + ":" + accountID + ":server/" + srv.ServerID
				require.NoError(t, xferBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingTransfer(bk, transferbackend.NewHandler(xferBk))

				return resourceARN
			},
			wantResourceType: "transfer:server",
		},
		{
			name: "cognitoidp_userpool",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				idpBk := cognitoidpbackend.NewInMemoryBackend(accountID, region, "")
				pool, err := idpBk.CreateUserPool("wiring-test-pool")
				require.NoError(t, err)
				idpBk.TagResource(pool.ARN, map[string]string{wantTagKey: wantTagValue})

				wireTaggingCognitoIDP(bk, cognitoidpbackend.NewHandler(idpBk, region))

				return pool.ARN
			},
			wantResourceType: "cognito-idp:userpool",
		},
		{
			name: "appconfig_application",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				acBk := appconfigbackend.NewInMemoryBackend(accountID, region)
				app, err := acBk.CreateApplication("wiring-test-app", "", nil)
				require.NoError(t, err)

				resourceARN := "arn:aws:appconfig:" + region + ":" + accountID + ":application/" + app.ID
				require.NoError(t, acBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingAppConfig(bk, appconfigbackend.NewHandler(acBk))

				return resourceARN
			},
			wantResourceType: "appconfig:application",
		},
		{
			name: "codecommit_repository",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				ccBk := codecommitbackend.NewInMemoryBackend(accountID, region)
				repo, err := ccBk.CreateRepository("wiring-test-repo", "", "", nil)
				require.NoError(t, err)
				require.NoError(t, ccBk.TagResource(repo.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingCodeCommit(bk, codecommitbackend.NewHandler(ccBk))

				return repo.ARN
			},
			wantResourceType: "codecommit:repository",
		},
		{
			name: "servicediscovery_namespace",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				sdBk := servicediscoverybackend.NewInMemoryBackend(accountID, region)
				opID, err := sdBk.CreateHTTPNamespace("wiring-test-ns", "", nil)
				require.NoError(t, err)

				op, err := sdBk.GetOperation(opID)
				require.NoError(t, err)
				ns, err := sdBk.GetNamespace(op.Targets["NAMESPACE"])
				require.NoError(t, err)
				require.NoError(t, sdBk.TagResource(ns.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingServiceDiscovery(bk, servicediscoverybackend.NewHandler(sdBk))

				return ns.ARN
			},
			wantResourceType: "servicediscovery:namespace",
		},
		{
			name: "memorydb_cluster",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mdbBk := memorydbbackend.NewInMemoryBackend(accountID, region)
				mdbH := memorydbbackend.NewHandler(mdbBk)

				// CreateCluster's request body is a package-private type, unlike
				// every other backend method this file calls directly, so this
				// drives it through the same JSON-over-HTTP path a real client
				// uses instead.
				req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(
					[]byte(`{"ClusterName":"wiring-test-cluster","NodeType":"db.t4g.small"}`),
				))
				req.Header.Set("X-Amz-Target", "AmazonMemoryDB.CreateCluster")
				rec := httptest.NewRecorder()
				c := echo.New().NewContext(req, rec)
				require.NoError(t, mdbH.Handler()(c))
				require.Equalf(t, http.StatusOK, rec.Code, "CreateCluster failed: %s", rec.Body.String())

				resourceARN := "arn:aws:memorydb:" + region + ":" + accountID + ":cluster/wiring-test-cluster"
				tagErr := mdbBk.TagResource(
					context.Background(),
					resourceARN,
					map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, tagErr)

				wireTaggingMemoryDB(bk, mdbH)

				return resourceARN
			},
			wantResourceType: "memorydb:cluster",
		},
		{
			name: "accessanalyzer_analyzer",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				aaBk := accessanalyzerbackend.NewInMemoryBackend(accountID, region)
				resourceARN := "arn:aws:access-analyzer:" + region + ":" + accountID + ":analyzer/wiring-test-analyzer"
				require.NoError(t, aaBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingAccessAnalyzer(bk, accessanalyzerbackend.NewHandler(aaBk))

				return resourceARN
			},
			wantResourceType: "access-analyzer:analyzer",
		},
		{
			name: "dlm_policy",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				dlmBk := dlmbackend.NewInMemoryBackend(accountID, region)
				pol, err := dlmBk.CreateLifecyclePolicy(
					"wiring-test-policy", "arn:aws:iam::"+accountID+":role/wiring-test-role", "", nil, nil,
				)
				require.NoError(t, err)
				require.NoError(t, dlmBk.TagResource(pol.PolicyArn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingDLM(bk, dlmbackend.NewHandler(dlmBk))

				return pol.PolicyArn
			},
			wantResourceType: "dlm:policy",
		},
		{
			name: "ce_cost_category",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				ceBk := cebackend.NewInMemoryBackend(accountID, region)
				cat, err := ceBk.CreateCostCategoryDefinition(
					"wiring-test-cat", "CostCategoryExpression.v1", "", nil, nil, nil, "",
				)
				require.NoError(t, err)
				require.NoError(t, ceBk.TagResource(cat.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingCE(bk, cebackend.NewHandler(ceBk))

				return cat.ARN
			},
			wantResourceType: "ce:costcategory",
		},
		{
			name: "mediapackage_channel",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mpBk := mediapackagebackend.NewInMemoryBackend(accountID, region)
				resourceARN := "arn:aws:mediapackage:" + region + ":" + accountID + ":channels/wiring-test-channel"
				require.NoError(t, mpBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingMediaPackage(bk, mediapackagebackend.NewHandler(mpBk))

				return resourceARN
			},
			wantResourceType: "mediapackage:channels",
		},
		{
			name: "swf_domain",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				swfBk := swfbackend.NewInMemoryBackend()
				require.NoError(t, swfBk.RegisterDomain("wiring-test-domain", "", ""))

				// SWF's ARNs always use the backend's fixed default account/region
				// (see defaultAccountID/defaultRegion in services/swf/models.go),
				// which happen to match this test's accountID/region constants.
				resourceARN := "arn:aws:swf:" + region + ":" + accountID + ":/domain/wiring-test-domain"
				require.NoError(t, swfBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingSWF(bk, swfbackend.NewHandler(swfBk))

				return resourceARN
			},
			wantResourceType: "swf:domain",
		},
		{
			name: "fis_safety_lever",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				fisBk := fisbackend.NewInMemoryBackend(accountID, region)

				// The account's safety lever always exists (created by
				// NewInMemoryBackend), so there is no separate resource to create
				// before tagging it.
				resourceARN := "arn:aws:fis:" + region + ":" + accountID + ":safety-lever/" + accountID
				require.NoError(t, fisBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingFIS(bk, fisbackend.NewHandler(fisBk))

				return resourceARN
			},
			wantResourceType: "fis:safety-lever",
		},
		{
			name: "codeconnections_connection",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				ccBk := codeconnectionsbackend.NewInMemoryBackend(accountID, region)
				conn, err := ccBk.CreateConnection(context.Background(), "wiring-test-conn", "GitHub", "", nil)
				require.NoError(t, err)
				require.NoError(t, ccBk.TagResource(
					context.Background(), conn.ConnectionArn, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingCodeConnections(bk, codeconnectionsbackend.NewHandler(ccBk))

				return conn.ConnectionArn
			},
			wantResourceType: "codeconnections:connection",
		},
		{
			name: "mediastore_container",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				msBk := mediastorebackend.NewInMemoryBackend()
				container, err := msBk.CreateContainer(context.Background(), accountID, "wiring-test-container", nil)
				require.NoError(t, err)
				require.NoError(t, msBk.TagResource(
					context.Background(), container.ARN, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingMediaStore(bk, mediastorebackend.NewHandler(msBk))

				return container.ARN
			},
			wantResourceType: "mediastore:container",
		},
		{
			name: "mwaa_environment",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mwaaBk := mwaabackend.NewInMemoryBackend(region, accountID)
				mwaaH := mwaabackend.NewHandler(mwaaBk)

				// CreateEnvironment's request body is a package-private type, unlike
				// most other backend methods this test calls directly, so this
				// drives it through the same JSON-over-HTTP path a real client uses.
				body, err := json.Marshal(map[string]any{
					"DagS3Path":        "dags",
					"ExecutionRoleArn": "arn:aws:iam::" + accountID + ":role/wiring-test-role",
					"SourceBucketArn":  "arn:aws:s3:::wiring-test-bucket",
					"NetworkConfiguration": map[string]any{
						"SubnetIds":        []string{"subnet-1", "subnet-2"},
						"SecurityGroupIds": []string{"sg-1"},
					},
				}, jsonx.V1())
				require.NoError(t, err)

				req := httptest.NewRequest(http.MethodPut, "/environments/wiring-test-env", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set(
					"Authorization",
					"AWS4-HMAC-SHA256 Credential=test/20240101/"+region+"/airflow/aws4_request",
				)
				rec := httptest.NewRecorder()
				c := echo.New().NewContext(req, rec)
				require.NoError(t, mwaaH.Handler()(c))
				require.Equalf(t, http.StatusOK, rec.Code, "CreateEnvironment failed: %s", rec.Body.String())

				resourceARN := "arn:aws:airflow:" + region + ":" + accountID + ":environment/wiring-test-env"
				require.NoError(t, mwaaBk.TagResource(
					context.Background(), resourceARN, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingMWAA(bk, mwaaH)

				return resourceARN
			},
			wantResourceType: "airflow:environment",
		},
		{
			name: "pipes_pipe",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				pipesBk := pipesbackend.NewInMemoryBackend(accountID, region)
				p, err := pipesBk.CreatePipe(context.Background(), pipesbackend.CreatePipeInput{
					Name:    "wiring-test-pipe",
					Source:  "arn:aws:sqs:" + region + ":" + accountID + ":wiring-test-queue",
					Target:  "arn:aws:sqs:" + region + ":" + accountID + ":wiring-test-target",
					RoleARN: "arn:aws:iam::" + accountID + ":role/wiring-test-role",
				})
				require.NoError(t, err)
				require.NoError(t, pipesBk.TagResource(
					context.Background(), p.ARN, map[string]string{wantTagKey: wantTagValue},
				))

				wireTaggingPipes(bk, pipesbackend.NewHandler(pipesBk))

				return p.ARN
			},
			wantResourceType: "pipes:pipe",
		},
		{
			name: "macie2_allow_list",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mBk := macie2backend.NewInMemoryBackend(accountID, region)
				al, err := mBk.CreateAllowList(
					"wiring-test-list", "", macie2backend.AllowListCriteria{}, nil,
				)
				require.NoError(t, err)
				require.NoError(t, mBk.TagResource(al.Arn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingMacie2(bk, macie2backend.NewHandler(mBk))

				return al.Arn
			},
			wantResourceType: "macie2:allow-list",
		},
		{
			name: "managedblockchain_accessor",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mbBk := managedblockchainbackend.NewInMemoryBackend()
				accessor, err := mbBk.CreateAccessor(region, accountID, "", "", nil)
				require.NoError(t, err)
				require.NoError(t, mbBk.TagResource(accessor.Arn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingManagedBlockchain(bk, managedblockchainbackend.NewHandler(mbBk))

				return accessor.Arn
			},
			wantResourceType: "managedblockchain:accessors",
		},
		{
			name: "mediaconvert_queue",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mcBk := mediaconvertbackend.NewInMemoryBackend(accountID, region)
				q, err := mcBk.CreateQueue("wiring-test-queue", "", "", "", nil)
				require.NoError(t, err)
				mcBk.TagResource(q.Arn, map[string]string{wantTagKey: wantTagValue})

				wireTaggingMediaConvert(bk, mediaconvertbackend.NewHandler(mcBk))

				return q.Arn
			},
			wantResourceType: "mediaconvert:queues",
		},
		{
			name: "datasync_agent",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				dsBk := datasyncbackend.NewInMemoryBackend(accountID, region)
				a, err := dsBk.CreateAgent("wiring-test-agent", "", nil)
				require.NoError(t, err)
				require.NoError(t, dsBk.TagResource(a.AgentArn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingDataSync(bk, datasyncbackend.NewHandler(dsBk))

				return a.AgentArn
			},
			wantResourceType: "datasync:agent",
		},
		{
			name: "codedeploy_application",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				cdBk := codedeploybackend.NewInMemoryBackend(accountID, region)
				app, err := cdBk.CreateApplication("wiring-test-app", "", nil)
				require.NoError(t, err)
				resourceARN := cdBk.ApplicationARN(app.ApplicationName)
				require.NoError(t, cdBk.TagResource(resourceARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingCodeDeploy(bk, codedeploybackend.NewHandler(cdBk))

				return resourceARN
			},
			wantResourceType: "codedeploy:application",
		},
		{
			name: "inspector2_filter",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				iBk := inspector2backend.NewInMemoryBackend(accountID, region)
				f, err := iBk.CreateFilter("wiring-test-filter", "NONE", "", "", nil, nil)
				require.NoError(t, err)
				require.NoError(t, iBk.TagResource(f.Arn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingInspector2(bk, inspector2backend.NewHandler(iBk))

				return f.Arn
			},
			wantResourceType: "inspector2:filter",
		},
		{
			name: "ram_resource_share",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				rBk := rambackend.NewInMemoryBackend(accountID, region)
				rs, err := rBk.CreateResourceShare("wiring-test-share", false, nil, nil, nil)
				require.NoError(t, err)
				require.NoError(t, rBk.TagResource(rs.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingRAM(bk, rambackend.NewHandler(rBk))

				return rs.ARN
			},
			wantResourceType: "ram:resource-share",
		},
		{
			name: "rekognition_collection",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				rBk := rekognitionbackend.NewInMemoryBackend(accountID, region)
				c, err := rBk.CreateCollection("wiring-test-collection", nil)
				require.NoError(t, err)
				require.NoError(t, rBk.TagResource(c.CollectionARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingRekognition(bk, rekognitionbackend.NewHandler(rBk))

				return c.CollectionARN
			},
			wantResourceType: "rekognition:collection",
		},
		{
			name: "translate_terminology",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				tBk := translatebackend.NewInMemoryBackend(accountID, region)
				term, err := tBk.ImportTerminology(
					"wiring-test-term", "",
					&translatebackend.TerminologyData{Format: "CSV", File: []byte("en,fr\nhello,bonjour\n")},
					nil, nil,
				)
				require.NoError(t, err)
				require.NoError(t, tBk.TagResource(term.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingTranslate(bk, translatebackend.NewHandler(tBk))

				return term.ARN
			},
			wantResourceType: "translate:terminology",
		},
		{
			name: "appstream_stack",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				aBk := appstreambackend.NewInMemoryBackend(accountID, region)
				s, err := aBk.CreateStack("wiring-test-stack", appstreambackend.CreateStackOptions{})
				require.NoError(t, err)
				require.NoError(t, aBk.TagResource(s.Arn, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingAppStream(bk, appstreambackend.NewHandler(aBk))

				return s.Arn
			},
			wantResourceType: "appstream:stack",
		},
		{
			name: "mediatailor_channel",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				mBk := mediatailorbackend.NewInMemoryBackend(accountID, region)
				ch, err := mBk.CreateChannel("wiring-test-channel", "", "", nil, nil, nil, nil, nil)
				require.NoError(t, err)
				require.NoError(t, mBk.TagResource(ch.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingMediaTailor(bk, mediatailorbackend.NewHandler(mBk))

				return ch.ARN
			},
			wantResourceType: "mediatailor:channel",
		},
		{
			name: "vpclattice_service_network",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				vBk := vpclatticebackend.NewInMemoryBackend(accountID, region)
				sn, err := vBk.CreateServiceNetwork(context.Background(), "wiring-test-network", "", nil)
				require.NoError(t, err)
				require.NoError(t, vBk.TagResource(sn.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingVPCLattice(bk, vpclatticebackend.NewHandler(vBk))

				return sn.ARN
			},
			wantResourceType: "vpc-lattice:servicenetwork",
		},
		{
			name: "codepipeline_pipeline",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				cpBk := codepipelinebackend.NewInMemoryBackend(accountID, region)
				p, err := cpBk.CreatePipeline(
					context.Background(),
					codepipelinebackend.PipelineDeclaration{Name: "wiring-test-pipeline"},
					nil,
				)
				require.NoError(t, err)
				require.NoError(t, cpBk.TagResource(
					context.Background(), p.Metadata.PipelineArn,
					[]codepipelinebackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingCodePipeline(bk, codepipelinebackend.NewHandler(cpBk))

				return p.Metadata.PipelineArn
			},
			wantResourceType: "codepipeline:pipeline",
		},
		{
			name: "kinesisanalyticsv2_application",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				kaBk := kinesisanalyticsv2backend.NewInMemoryBackend(accountID, region)
				app, err := kaBk.CreateApplication(context.Background(), "wiring-test-app", "", "", "", "", nil)
				require.NoError(t, err)
				require.NoError(t, kaBk.TagResource(
					context.Background(), app.ApplicationARN,
					[]kinesisanalyticsv2backend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingKinesisAnalyticsV2(bk, kinesisanalyticsv2backend.NewHandler(kaBk))

				return app.ApplicationARN
			},
			wantResourceType: "kinesisanalytics:application",
		},
		{
			name: "comprehend_job",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				cBk := comprehendbackend.NewInMemoryBackend(accountID, region)
				job, err := cBk.StartJob("entities-detection-job", "wiring-test-job", map[string]any{
					"InputDataConfig":   map[string]any{"S3Uri": "s3://bucket/input"},
					"OutputDataConfig":  map[string]any{"S3Uri": "s3://bucket/output"},
					"DataAccessRoleArn": "arn:aws:iam::" + accountID + ":role/wiring-test-role",
				}, nil)
				require.NoError(t, err)
				require.NoError(t, cBk.TagResource(
					job.JobArn, []comprehendbackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingComprehend(bk, comprehendbackend.NewHandler(cBk))

				return job.JobArn
			},
			wantResourceType: "comprehend:entities-detection-job",
		},
		{
			name: "shield_protection",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				sBk := shieldbackend.NewInMemoryBackend(accountID, region)
				sBk.AddSubscriptionInternal()
				p, err := sBk.CreateProtection(
					"wiring-test-protection",
					"arn:aws:elasticloadbalancing:"+region+":"+accountID+":loadbalancer/wiring-test-elb",
					map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingShield(bk, shieldbackend.NewHandler(sBk))

				return p.ProtectionArn
			},
			wantResourceType: "shield:protection",
		},
		{
			name: "transcribe_vocabulary",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				tBk := transcribebackend.NewInMemoryBackend()
				_, err := tBk.CreateVocabulary(&transcribebackend.Vocabulary{
					VocabularyName: "wiring-test-vocab",
					LanguageCode:   "en-US",
					Phrases:        []string{"hello"},
				})
				require.NoError(t, err)

				vocabARN := "arn:aws:transcribe:" + region + ":" + accountID + ":vocabulary/wiring-test-vocab"
				require.NoError(t, tBk.TagResource(vocabARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingTranscribe(bk, transcribebackend.NewHandler(tBk))

				return vocabARN
			},
			wantResourceType: "transcribe:vocabulary",
		},
		{
			name: "verifiedpermissions_policy_store",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				vpBk := verifiedpermissionsbackend.NewInMemoryBackend(accountID, region)
				ps, err := vpBk.CreatePolicyStore(
					"wiring test store", map[string]string{wantTagKey: wantTagValue}, "OFF", "DISABLED", "",
				)
				require.NoError(t, err)

				wireTaggingVerifiedPermissions(bk, verifiedpermissionsbackend.NewHandler(vpBk))

				return ps.Arn
			},
			wantResourceType: "verifiedpermissions:policy-store",
		},
		{
			name: "waf_ip_set",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				wBk := wafbackend.NewInMemoryBackend(accountID, region)
				ipSet, err := wBk.CreateIPSet(
					"wiring-test-ipset", wBk.GetChangeToken(), map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				ipSetARN := "arn:aws:waf::" + accountID + ":ipset/" + ipSet.IPSetId

				wireTaggingWAF(bk, wafbackend.NewHandler(wBk))

				return ipSetARN
			},
			wantResourceType: "waf:ipset",
		},
		{
			name: "securityhub_hub",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				shBk := securityhubbackend.NewInMemoryBackend(accountID, region)
				require.NoError(t, shBk.EnableHub(false, "", map[string]string{wantTagKey: wantTagValue}))

				hubARN := "arn:aws:securityhub:" + region + ":" + accountID + ":hub/default"

				wireTaggingSecurityHub(bk, securityhubbackend.NewHandler(shBk))

				return hubARN
			},
			wantResourceType: "securityhub:hub",
		},
		{
			name: "apprunner_connection",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				arBk := apprunnerbackend.NewInMemoryBackend(accountID, region)
				conn, err := arBk.CreateConnection(
					"wiring-test-conn", "GITHUB", map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingAppRunner(bk, apprunnerbackend.NewHandler(arBk))

				return conn.ConnectionArn
			},
			wantResourceType: "apprunner:connection",
		},
		{
			name: "route53resolver_firewall_domain_list",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				r53Bk := route53resolverbackend.NewInMemoryBackend(accountID, region)
				dl, err := r53Bk.CreateFirewallDomainList(context.Background(), "wiring-test-list", "")
				require.NoError(t, err)
				require.NoError(t, r53Bk.TagResource(
					context.Background(), dl.ARN, []svctags.KV{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingRoute53Resolver(bk, route53resolverbackend.NewHandler(r53Bk))

				return dl.ARN
			},
			wantResourceType: "route53resolver:firewall-domain-list",
		},
		{
			name: "timestreamwrite_database",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				twBk := timestreamwritebackend.NewInMemoryBackend()
				db, err := twBk.CreateDatabase(
					"wiring-test-db", "", map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingTimestreamWrite(bk, timestreamwritebackend.NewHandler(twBk))

				return db.ARN
			},
			wantResourceType: "timestream:database",
		},
		{
			name: "s3tables_bucket",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				stBk := s3tablesbackend.NewInMemoryBackend(accountID, region)
				bucket, err := stBk.CreateTableBucket("wiring-test-bucket", s3tablesbackend.CreateTableBucketOptions{})
				require.NoError(t, err)
				require.NoError(t, stBk.TagResource(bucket.ARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingS3Tables(bk, s3tablesbackend.NewHandler(stBk))

				return bucket.ARN
			},
			wantResourceType: "s3tables:bucket",
		},
		{
			name: "workmail_organization",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				wmBk := workmailbackend.NewInMemoryBackend(accountID, region)
				org, err := wmBk.CreateOrganization(t.Context(), "wiring-test-org", nil, false)
				require.NoError(t, err)
				require.NoError(t, wmBk.TagResource(
					org.ARN, []workmailbackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingWorkMail(bk, workmailbackend.NewHandler(wmBk))

				return org.ARN
			},
			wantResourceType: "workmail:organization",
		},
		{
			name: "pinpoint_app",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				pBk := pinpointbackend.NewInMemoryBackend(region, accountID)
				app, err := pBk.CreateApp(
					region,
					accountID,
					"wiring-test-app",
					map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingPinpoint(bk, pinpointbackend.NewHandler(pBk))

				return app.ARN
			},
			wantResourceType: "mobiletargeting:apps",
		},
		{
			name: "applicationautoscaling_scalable_target",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				aasBk := applicationautoscalingbackend.NewInMemoryBackend(accountID, region)
				minCap, maxCap := int32(1), int32(10)
				target, err := aasBk.RegisterScalableTarget(
					"ecs", "service/wiring-cluster/wiring-svc", "ecs:service:DesiredCount",
					&minCap, &maxCap, map[string]string{wantTagKey: wantTagValue}, "", nil,
				)
				require.NoError(t, err)

				wireTaggingApplicationAutoScaling(bk, applicationautoscalingbackend.NewHandler(aasBk))

				return target.ARN
			},
			wantResourceType: "application-autoscaling:scalable-target",
		},
		{
			name: "codeartifact_domain",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				caBk := codeartifactbackend.NewInMemoryBackend(accountID, region)
				dom, err := caBk.CreateDomain(
					context.Background(), "wiring-test-domain", "", map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingCodeArtifact(bk, codeartifactbackend.NewHandler(caBk))

				return dom.ARN
			},
			wantResourceType: "codeartifact:domain",
		},
		{
			name: "cleanrooms_collaboration",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				crBk := cleanroomsbackend.NewInMemoryBackend(accountID, region)
				collab, err := crBk.CreateCollaboration(
					"wiring-test-collab", "", "creator", nil, nil, "", "", false, nil,
					map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingCleanRooms(bk, cleanroomsbackend.NewHandler(crBk))

				return collab.Arn
			},
			wantResourceType: "cleanrooms:collaboration",
		},
		{
			name: "appmesh_mesh",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				amBk := appmeshbackend.NewInMemoryBackend(accountID, region)
				mesh, err := amBk.CreateMesh("wiring-test-mesh", nil, map[string]string{wantTagKey: wantTagValue})
				require.NoError(t, err)

				wireTaggingAppMesh(bk, appmeshbackend.NewHandler(amBk))

				return mesh.Meta.Arn
			},
			wantResourceType: "appmesh:mesh",
		},
		{
			name: "personalize_dataset_group",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				pzBk := personalizebackend.NewInMemoryBackend(accountID, region)
				dg, err := pzBk.CreateDatasetGroup(
					"wiring-test-dg", "", "", "", map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingPersonalize(bk, personalizebackend.NewHandler(pzBk))

				return dg.DatasetGroupArn
			},
			wantResourceType: "personalize:dataset-group",
		},
		{
			name: "sesv2_tenant",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				sesBk := sesv2backend.NewInMemoryBackend()
				tenant, err := sesBk.CreateTenant("wiring-test-tenant", nil)
				require.NoError(t, err)
				require.NoError(t, sesBk.TagResource(tenant.TenantARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingSESv2(bk, sesv2backend.NewHandler(sesBk))

				return tenant.TenantARN
			},
			wantResourceType: "ses:tenant",
		},
		{
			name: "xray_group",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				xBk := xraybackend.NewInMemoryBackend(accountID, region)
				g, err := xBk.CreateGroup("wiring-test-group", "")
				require.NoError(t, err)
				require.NoError(t, xBk.TagResource(g.GroupARN, map[string]string{wantTagKey: wantTagValue}))

				wireTaggingXRay(bk, xraybackend.NewHandler(xBk))

				return g.GroupARN
			},
			wantResourceType: "xray:group",
		},
		{
			name: "awsconfig_recorder",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				acfgBk := awsconfigbackend.NewInMemoryBackend()
				require.NoError(t, acfgBk.PutConfigurationRecorder(
					"wiring-test-recorder", "arn:aws:iam::"+accountID+":role/wiring-test-role", nil,
				))

				recorderARN := "arn:aws:config:" + region + ":" + accountID + ":config-recorder/wiring-test-recorder"
				require.NoError(t, acfgBk.TagResource(
					recorderARN, []awsconfigbackend.Tag{{Key: wantTagKey, Value: wantTagValue}},
				))

				wireTaggingAWSConfig(bk, awsconfigbackend.NewHandler(acfgBk))

				return recorderARN
			},
			wantResourceType: "config:config-recorder",
		},
		{
			name: "scheduler_schedule_group",
			wire: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) string {
				t.Helper()

				schBk := schedulerbackend.NewInMemoryBackend(accountID, region)
				g, err := schBk.CreateScheduleGroup(
					context.Background(), "wiring-test-group", map[string]string{wantTagKey: wantTagValue},
				)
				require.NoError(t, err)

				wireTaggingScheduler(bk, schedulerbackend.NewHandler(schBk))

				return g.ARN
			},
			wantResourceType: "scheduler:schedule-group",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			taggingBk := resourcegroupstaggingapibackend.NewInMemoryBackend(accountID, region)

			wantARN := tt.wire(t, taggingBk)

			// Cross-service query filtered by the exact resource-type string the
			// wiring derived for this ARN -- proves both that the resource is
			// visible at all, and that it was typed correctly (not just dumped in
			// under a wrong or empty type that would happen to pass an unfiltered
			// GetResources call).
			out, err := taggingBk.GetResources(context.Background(), &resourcegroupstaggingapibackend.GetResourcesInput{
				ResourceTypeFilters: []string{tt.wantResourceType},
			})
			require.NoError(t, err)

			var found *resourcegroupstaggingapibackend.ResourceTagMapping

			for i := range out.ResourceTagMappingList {
				if out.ResourceTagMappingList[i].ResourceARN == wantARN {
					found = &out.ResourceTagMappingList[i]

					break
				}
			}

			require.NotNilf(t, found,
				"resource %q tagged via the %s backend's native TagResource must appear in "+
					"cross-service GetResources filtered by resource type %q once wired (gopherstack-3xne); got %+v",
				wantARN, tt.name, tt.wantResourceType, out.ResourceTagMappingList)

			require.Len(t, found.Tags, 1)
			assert.Equal(t, wantTagKey, found.Tags[0].Key)
			assert.Equal(t, wantTagValue, found.Tags[0].Value)
		})
	}
}

// TestWireResourceGroupsTagging_TagResourcesRoundTrip proves the write direction of the
// gopherstack-3xne fix for the batch of services wired in this pass: mutating a tag via
// the Resource Groups Tagging API's own TagResources call must reach the owning
// service's native tag store (not just gopherstack's own copy), and the new tag key/
// value must surface through GetTagKeys/GetTagValues. A test that only checked
// TagResources returned no error would pass even if the ARN tagger silently no-opped
// (common.ARNServiceIs never matching, or the wrong ARN-tagger being registered) -- FailedResourcesMap
// would still be empty because TagResources treats "no tagger claimed this ARN" as
// success for that ARN.
func TestWireResourceGroupsTagging_TagResourcesRoundTrip(t *testing.T) {
	t.Parallel()

	const accountID = "123456789012"
	const region = "us-east-1"
	const wantTagKey = "env"
	const wantTagValue = "roundtrip-test"

	tests := []struct {
		setup func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (
			resourceARN string, nativeTags func() map[string]string,
		)
		name string
	}{
		{
			name: "stepfunctions_state_machine",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				sfnBk := sfnbackend.NewInMemoryBackendWithConfig(accountID, region)
				sm, err := sfnBk.CreateStateMachine(
					context.Background(),
					"roundtrip-sm",
					`{"StartAt":"S","States":{"S":{"Type":"Pass","End":true}}}`,
					"arn:aws:iam::"+accountID+":role/roundtrip-role",
					"STANDARD",
				)
				require.NoError(t, err)

				sfnH := sfnbackend.NewHandler(sfnBk)
				wireTaggingStepFunctions(bk, sfnH)

				return sm.StateMachineArn, func() map[string]string {
					for _, e := range sfnH.TaggedResources() {
						if e.ARN == sm.StateMachineArn {
							return e.Tags
						}
					}

					return nil
				}
			},
		},
		{
			name: "cloudfront_distribution",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				cfBk := cloudfrontbackend.NewInMemoryBackend(t.Context(), accountID, region)
				dist, err := cfBk.CreateDistribution("roundtrip-ref", "roundtrip-dist", true, nil)
				require.NoError(t, err)

				wireTaggingCloudFront(bk, cloudfrontbackend.NewHandler(cfBk))

				return dist.ARN, func() map[string]string {
					got, tagsErr := cfBk.ListTags(dist.ARN)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "eks_cluster",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				eksBk := eksbackend.NewInMemoryBackend(context.Background(), accountID, region)
				cluster, err := eksBk.CreateCluster("roundtrip-cluster", "", "", nil, nil, nil)
				require.NoError(t, err)

				wireTaggingEKS(bk, eksbackend.NewHandler(eksBk))

				return cluster.ARN, func() map[string]string {
					got, tagsErr := eksBk.ListTagsForResource(cluster.ARN)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "batch_compute_environment",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				batchBk := batchbackend.NewInMemoryBackend(accountID, region)
				ce, err := batchBk.CreateComputeEnvironment(
					context.Background(), "roundtrip-ce", "UNMANAGED", "ENABLED", nil, "", nil, nil, nil, nil,
				)
				require.NoError(t, err)

				wireTaggingBatch(bk, batchbackend.NewHandler(batchBk))

				return ce.ComputeEnvironmentArn, func() map[string]string {
					got, tagsErr := batchBk.ListTagsForResource(context.Background(), ce.ComputeEnvironmentArn)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "wafv2_web_acl",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				wafBk := wafv2backend.NewInMemoryBackend(accountID, region)
				webACL, err := wafBk.CreateWebACL(
					context.Background(), "roundtrip-acl", "REGIONAL", "",
					jsontext.Value(`{"Allow":{}}`), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
				)
				require.NoError(t, err)

				wireTaggingWAFv2(bk, wafv2backend.NewHandler(wafBk))

				return webACL.ARN, func() map[string]string {
					got, tagsErr := wafBk.ListTagsForResource(context.Background(), webACL.ARN)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "backup_vault",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				backupBk := backupbackend.NewInMemoryBackend(accountID, region)
				vault, err := backupBk.CreateBackupVault("roundtrip-vault", "", "", nil)
				require.NoError(t, err)

				wireTaggingBackup(bk, backupbackend.NewHandler(backupBk))

				return vault.BackupVaultArn, func() map[string]string {
					got, tagsErr := backupBk.ListTags(vault.BackupVaultArn)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "efs_file_system",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				efsBk := efsbackend.NewInMemoryBackend(accountID, region)
				fs, err := efsBk.CreateFileSystem(
					context.Background(), efsbackend.CreateFileSystemRequest{CreationToken: "roundtrip-token"},
				)
				require.NoError(t, err)

				wireTaggingEFS(bk, efsbackend.NewHandler(efsBk))

				return fs.FileSystemArn, func() map[string]string {
					got, tagsErr := efsBk.ListTagsForResource(context.Background(), fs.FileSystemArn)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "docdb_db_cluster",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				docdbBk := docdbbackend.NewInMemoryBackend(accountID, region)
				cluster, err := docdbBk.CreateDBCluster(
					context.Background(), "roundtrip-cluster", "docdb", "", "admin", "", "", "", "",
					0, false, false, 1, "", "", nil, nil, nil,
				)
				require.NoError(t, err)

				wireTaggingDocDB(bk, docdbbackend.NewHandler(docdbBk))

				return cluster.DBClusterArn, func() map[string]string {
					tagList := docdbBk.ListTagsForResource(context.Background(), cluster.DBClusterArn)
					out := make(map[string]string, len(tagList))
					for _, tg := range tagList {
						out[tg.Key] = tg.Value
					}

					return out
				}
			},
		},
		{
			name: "neptune_db_cluster",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				neptuneBk := neptunebackend.NewInMemoryBackend(accountID, region)
				cluster, err := neptuneBk.CreateDBCluster(
					context.Background(), "roundtrip-cluster", "", 0, neptunebackend.DBClusterCreateOptions{},
				)
				require.NoError(t, err)

				wireTaggingNeptune(bk, neptunebackend.NewHandler(neptuneBk))

				return cluster.DBClusterArn, func() map[string]string {
					tagList, tagsErr := neptuneBk.ListTagsForResource(context.Background(), cluster.DBClusterArn)
					require.NoError(t, tagsErr)

					out := make(map[string]string, len(tagList))
					for _, tg := range tagList {
						out[tg.Key] = tg.Value
					}

					return out
				}
			},
		},
		{
			name: "rds_db_instance",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				rdsBk := rdsbackend.NewInMemoryBackend(accountID, region)
				_, err := rdsBk.CreateDBInstance(
					"roundtrip-db", "postgres", "db.t3.micro", "", "admin", "", 20, rdsbackend.DBInstanceOptions{},
				)
				require.NoError(t, err)

				resourceARN := "arn:aws:rds:" + region + ":" + accountID + ":db:roundtrip-db"

				wireTaggingRDS(bk, rdsbackend.NewHandler(rdsBk))

				return resourceARN, func() map[string]string {
					tagList := rdsBk.ListTagsForResource(resourceARN)
					out := make(map[string]string, len(tagList))
					for _, tg := range tagList {
						out[tg.Key] = tg.Value
					}

					return out
				}
			},
		},
		{
			name: "elasticache_cluster",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				ecBk := elasticachebackend.NewInMemoryBackend(elasticachebackend.EngineStub, accountID, region, nil)
				cluster, err := ecBk.CreateCluster(
					context.Background(), "roundtrip-cache", "redis", "cache.t3.micro", 0,
				)
				require.NoError(t, err)

				wireTaggingElastiCache(bk, elasticachebackend.NewHandler(ecBk))

				return cluster.ARN, func() map[string]string {
					got, tagsErr := ecBk.ListTagsForResource(context.Background(), cluster.ARN)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "redshift_cluster",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				redshiftBk := redshiftbackend.NewInMemoryBackend(accountID, region)
				_, err := redshiftBk.CreateCluster(
					"roundtrip-cluster",
					"dc2.large",
					"dev",
					"admin",
					nil,
					"",
					redshiftbackend.CreateClusterOptions{},
				)
				require.NoError(t, err)

				wireTaggingRedshift(bk, redshiftbackend.NewHandler(redshiftBk))

				resourceARN := "arn:aws:redshift:" + region + ":" + accountID + ":cluster:roundtrip-cluster"

				return resourceARN, func() map[string]string {
					all := redshiftBk.DescribeTags()

					return all["roundtrip-cluster"]
				}
			},
		},
		{
			name: "sagemaker_model",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				smBk := sagemakerbackend.NewInMemoryBackend(accountID, region)
				model, err := smBk.CreateModel(
					context.Background(), "roundtrip-model",
					"arn:aws:iam::"+accountID+":role/roundtrip-role", nil, nil, nil,
				)
				require.NoError(t, err)

				wireTaggingSageMaker(bk, sagemakerbackend.NewHandler(smBk))

				return model.ModelARN, func() map[string]string {
					got, tagsErr := smBk.ListTags(context.Background(), model.ModelARN)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "firehose_delivery_stream",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				fhBk := firehosebackend.NewInMemoryBackend(accountID, region)
				stream, err := fhBk.CreateDeliveryStream(
					context.Background(), firehosebackend.CreateDeliveryStreamInput{Name: "roundtrip-stream"},
				)
				require.NoError(t, err)

				wireTaggingFirehose(bk, firehosebackend.NewHandler(fhBk))

				return stream.ARN, func() map[string]string {
					got, tagsErr := fhBk.ListTagsForDeliveryStream(context.Background(), "roundtrip-stream")
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "opensearch_domain",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				osBk := opensearchbackend.NewInMemoryBackend(accountID, region)
				domain, err := osBk.CreateDomain(opensearchbackend.CreateDomainInput{Name: "roundtrip-domain"})
				require.NoError(t, err)

				wireTaggingOpenSearch(bk, opensearchbackend.NewHandler(osBk))

				return domain.ARN, func() map[string]string {
					got, tagsErr := osBk.ListTags(domain.ARN)
					require.NoError(t, tagsErr)

					return got
				}
			},
		},
		{
			name: "cloudwatchlogs_log_group",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				cwlBk := cwlogsbackend.NewInMemoryBackendWithConfig(accountID, region)
				cwlH := cwlogsbackend.NewHandler(cwlBk)
				lg, err := cwlBk.CreateLogGroup(context.Background(), "roundtrip-group", "", "")
				require.NoError(t, err)

				wireTaggingCloudWatchLogs(bk, cwlH)

				return lg.Arn, func() map[string]string {
					return cwlH.GetTagsForResource(lg.Arn)
				}
			},
		},
		{
			name: "mq_broker",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				mqBk := mqbackend.NewInMemoryBackend(accountID, region)
				broker, err := mqBk.CreateBroker(
					"roundtrip-broker", "SINGLE_INSTANCE", "ACTIVEMQ", "5.17.6", "mq.t3.micro",
					false, false, nil, nil, nil, nil,
				)
				require.NoError(t, err)

				wireTaggingMQ(bk, mqbackend.NewHandler(mqBk))

				return broker.BrokerArn, func() map[string]string {
					tags, tagsErr := mqBk.ListTags(broker.BrokerArn)
					require.NoError(t, tagsErr)

					return tags
				}
			},
		},
		{
			name: "emr_cluster",
			setup: func(t *testing.T, bk resourcegroupstaggingapibackend.StorageBackend) (string, func() map[string]string) {
				t.Helper()

				emrBk := emrbackend.NewInMemoryBackend(accountID, region)
				cluster, err := emrBk.RunJobFlow(context.Background(), emrbackend.RunJobFlowParams{
					Name: "roundtrip-cluster", ReleaseLabel: "emr-6.0.0",
				})
				require.NoError(t, err)

				wireTaggingEMR(bk, emrbackend.NewHandler(emrBk))

				return cluster.ARN, func() map[string]string {
					tagList, tagsErr := emrBk.ListTagsForResource(context.Background(), cluster.ARN)
					require.NoError(t, tagsErr)

					out := make(map[string]string, len(tagList))
					for _, tg := range tagList {
						out[tg.Key] = tg.Value
					}

					return out
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			taggingBk := resourcegroupstaggingapibackend.NewInMemoryBackend(accountID, region)

			resourceARN, nativeTags := tt.setup(t, taggingBk)

			// Mutate through the Resource Groups Tagging API, not the owning
			// service's native TagResource -- this is the direction
			// TestWireResourceGroupsTagging_CrossServiceResources does not cover.
			tagOut, err := taggingBk.TagResources(
				context.Background(),
				&resourcegroupstaggingapibackend.TagResourcesInput{
					ResourceARNList: []string{resourceARN},
					Tags:            map[string]string{wantTagKey: wantTagValue},
				},
			)
			require.NoError(t, err)
			require.Emptyf(t, tagOut.FailedResourcesMap,
				"TagResources for %s must not fail (gopherstack-3xne): %+v", tt.name, tagOut.FailedResourcesMap)

			// The owning service's own native store, not gopherstack's tagging
			// backend, must show the new tag -- proves the registered ARN tagger
			// actually reached the service rather than silently matching nothing.
			got := nativeTags()
			require.NotNilf(t, got, "%s: owning service reported no tags after TagResources", tt.name)
			assert.Equalf(t, wantTagValue, got[wantTagKey],
				"%s: owning service's native tag store must reflect the TagResources call", tt.name)

			keysOut, err := taggingBk.GetTagKeys(
				context.Background(),
				&resourcegroupstaggingapibackend.GetTagKeysInput{},
			)
			require.NoError(t, err)
			assert.Containsf(t, keysOut.TagKeys, wantTagKey, "%s: GetTagKeys must surface the new tag key", tt.name)

			tagKey := wantTagKey
			valuesOut, err := taggingBk.GetTagValues(
				context.Background(), &resourcegroupstaggingapibackend.GetTagValuesInput{Key: &tagKey},
			)
			require.NoError(t, err)
			assert.Containsf(t, valuesOut.TagValues, wantTagValue,
				"%s: GetTagValues must surface the new tag value", tt.name)
		})
	}
}

// TestWireResourceGroupsTagging_RDSFamilyARNCollision proves that wiring DocDB and
// Neptune (bd: gopherstack-7rsk) alongside RDS does not corrupt cross-service tagging,
// even though all three share the "rds" ARN service for some or all of their resource
// kinds (see wireTaggingDocDB and wireTaggingNeptune's doc comments for the file:line
// evidence). resourcegroupstaggingapi's RegisterARNTagger tries taggers in
// registration order and stops at the first handled=true match; RDS's own
// AddTagsToResource does not validate that an ARN belongs to a resource it manages, so
// a naive same-namespace wiring would either let RDS's blind tagger silently swallow a
// genuine DocDB/Neptune ARN (if RDS were registered first) or let DocDB/Neptune's
// tagger silently swallow a genuine RDS ARN (if registered first without an ownership
// check). Only the combination wireResourceGroupsTagging actually uses -- DocDB/
// Neptune registered first AND existence-gated via HasTaggableResource -- routes every
// ARN to the backend that actually owns it.
func TestWireResourceGroupsTagging_RDSFamilyARNCollision(t *testing.T) {
	t.Parallel()

	const accountID = "123456789012"
	const region = "us-east-1"
	const wantTagValue = "collision-test"

	taggingBk := resourcegroupstaggingapibackend.NewInMemoryBackend(accountID, region)

	rdsBk := rdsbackend.NewInMemoryBackend(accountID, region)
	_, err := rdsBk.CreateDBInstance(
		"collision-rds-db", "postgres", "db.t3.micro", "", "admin", "", 20, rdsbackend.DBInstanceOptions{},
	)
	require.NoError(t, err)
	rdsARN := "arn:aws:rds:" + region + ":" + accountID + ":db:collision-rds-db"

	docdbBk := docdbbackend.NewInMemoryBackend(accountID, region)
	docdbCluster, err := docdbBk.CreateDBCluster(
		context.Background(), "collision-docdb-cluster", "docdb", "", "admin", "", "", "", "",
		0, false, false, 1, "", "", nil, nil, nil,
	)
	require.NoError(t, err)

	neptuneBk := neptunebackend.NewInMemoryBackend(accountID, region)
	neptuneSubnetGroup, err := neptuneBk.CreateDBSubnetGroup(
		context.Background(), "collision-neptune-subgrp", "", "vpc-1", []string{"subnet-1"},
	)
	require.NoError(t, err)

	// Registration order matches wireResourceGroupsTagging in cli.go: DocDB and
	// Neptune (both existence-gated on the "rds" ARN service) ahead of RDS (which
	// claims "rds" blindly).
	wireTaggingDocDB(taggingBk, docdbbackend.NewHandler(docdbBk))
	wireTaggingNeptune(taggingBk, neptunebackend.NewHandler(neptuneBk))
	wireTaggingRDS(taggingBk, rdsbackend.NewHandler(rdsBk))

	tagOut, err := taggingBk.TagResources(context.Background(), &resourcegroupstaggingapibackend.TagResourcesInput{
		ResourceARNList: []string{rdsARN, docdbCluster.DBClusterArn, neptuneSubnetGroup.DBSubnetGroupArn},
		Tags:            map[string]string{"owner": wantTagValue},
	})
	require.NoError(t, err)
	require.Empty(t, tagOut.FailedResourcesMap)

	// Each ARN's tag must land in the backend that actually owns it, not whichever
	// "rds"-service tagger happened to be tried first.
	rdsTags := rdsBk.ListTagsForResource(rdsARN)
	require.Len(t, rdsTags, 1)
	assert.Equal(t, wantTagValue, rdsTags[0].Value)

	docdbTags := docdbBk.ListTagsForResource(context.Background(), docdbCluster.DBClusterArn)
	require.Len(t, docdbTags, 1)
	assert.Equal(t, wantTagValue, docdbTags[0].Value)

	neptuneTags, err := neptuneBk.ListTagsForResource(context.Background(), neptuneSubnetGroup.DBSubnetGroupArn)
	require.NoError(t, err)
	require.Len(t, neptuneTags, 1)
	assert.Equal(t, wantTagValue, neptuneTags[0].Value)

	// No cross-contamination: RDS's own store must not have picked up the DocDB or
	// Neptune ARNs, and DocDB/Neptune must not claim ownership of the genuine RDS ARN.
	assert.Empty(t, rdsBk.ListTagsForResource(docdbCluster.DBClusterArn))
	assert.Empty(t, rdsBk.ListTagsForResource(neptuneSubnetGroup.DBSubnetGroupArn))
	assert.False(t, docdbBk.HasTaggableResource(context.Background(), rdsARN))
	assert.False(t, neptuneBk.HasTaggableResource(context.Background(), rdsARN))

	// GetResources must see all three distinct resources, deduplicated by ARN --
	// proving neither provider double-counted or shadowed another.
	out, err := taggingBk.GetResources(context.Background(), &resourcegroupstaggingapibackend.GetResourcesInput{})
	require.NoError(t, err)

	arns := make(map[string]bool, len(out.ResourceTagMappingList))
	for _, m := range out.ResourceTagMappingList {
		arns[m.ResourceARN] = true
	}

	assert.True(t, arns[rdsARN])
	assert.True(t, arns[docdbCluster.DBClusterArn])
	assert.True(t, arns[neptuneSubnetGroup.DBSubnetGroupArn])
}
