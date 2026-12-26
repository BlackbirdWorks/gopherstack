package app

import (
	"context"
	"fmt"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	athenabackend "github.com/blackbirdworks/gopherstack/services/athena"
	backupbackend "github.com/blackbirdworks/gopherstack/services/backup"
	cloudtrailbackend "github.com/blackbirdworks/gopherstack/services/cloudtrail"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	codebuildbackend "github.com/blackbirdworks/gopherstack/services/codebuild"
	codedeploybackend "github.com/blackbirdworks/gopherstack/services/codedeploy"
	codepipelinebackend "github.com/blackbirdworks/gopherstack/services/codepipeline"
	ddbbackend "github.com/blackbirdworks/gopherstack/services/dynamodb"
	ecrbackend "github.com/blackbirdworks/gopherstack/services/ecr"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	firehosebackend "github.com/blackbirdworks/gopherstack/services/firehose"
	gluebackend "github.com/blackbirdworks/gopherstack/services/glue"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	rekognitionbackend "github.com/blackbirdworks/gopherstack/services/rekognition"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	textractbackend "github.com/blackbirdworks/gopherstack/services/textract"
	timestreamquerybackend "github.com/blackbirdworks/gopherstack/services/timestreamquery"
	timestreamwritebackend "github.com/blackbirdworks/gopherstack/services/timestreamwrite"
)

// wireLambdaCWLogs connects the Lambda backend to CloudWatch Logs so that
// function invocations produce log entries in /aws/lambda/{function-name}.
func wireLambdaCWLogs(lambdaReg, cwlogsReg service.Registerable) {
	lambdaH, ok := lambdaReg.(*lambdabackend.Handler)
	if !ok {
		return
	}

	lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, cwBkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); cwBkOk {
			lambdaBk.SetCWLogsBackend(&cwLogsAdapter{backend: cwlogsBk})
		}
	}
}

// wireFirehoseCWLogs connects the Firehose backend to CloudWatch Logs so destinations with
// CloudWatchLoggingOptions.Enabled actually deliver delivery-failure events to the
// configured log group/stream, instead of only logging locally. cwLogsAdapter already
// matches firehose.CWLogsBackend's shape (identical to lambda.CWLogsBackend), so it is
// reused rather than defining a second adapter type.
func wireFirehoseCWLogs(firehoseReg, cwlogsReg service.Registerable) {
	firehoseH, ok := firehoseReg.(*firehosebackend.Handler)
	if !ok {
		return
	}

	firehoseBk, bkOk := firehoseH.Backend.(*firehosebackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, cwBkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); cwBkOk {
			firehoseBk.SetCWLogsBackend(&cwLogsAdapter{backend: cwlogsBk})
		}
	}
}

// wireEcsCWLogs connects the ECS backend to CloudWatch Logs so an
// awslogs-driver container's log group/stream are created and discoverable
// when its task starts (gopherstack-sv5q). cwLogsAdapter already matches
// ecs.CWLogsBackend's shape, so it is reused rather than defining a new one.
func wireEcsCWLogs(ecsReg, cwlogsReg service.Registerable) {
	ecsH, ok := ecsReg.(*ecsbackend.Handler)
	if !ok {
		return
	}

	ecsBk, bkOk := ecsH.Backend.(*ecsbackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if cwlogsH, cwlogsOk := cwlogsReg.(*cwlogsbackend.Handler); cwlogsOk {
		if cwlogsBk, cwBkOk := cwlogsH.Backend.(*cwlogsbackend.InMemoryBackend); cwBkOk {
			ecsBk.SetCWLogsBackend(&cwLogsAdapter{backend: cwlogsBk})
			ecsH.SetCWLogsFactory(func(region string) ecsbackend.CWLogsBackend {
				return &cwLogsAdapter{backend: cwlogsBk, region: region}
			})
		}
	}
}

// wireAthenaGlue connects the Athena backend to Glue so a GLUE-type DataCatalog reads
// real Glue databases/tables instead of Athena's internal simulation (gopherstack-yabd).
func wireAthenaGlue(athenaReg, glueReg service.Registerable) {
	athenaH, ok := athenaReg.(*athenabackend.Handler)
	if !ok {
		return
	}

	athenaBk, bkOk := athenaH.Backend.(*athenabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	glueH, glueOk := glueReg.(*gluebackend.Handler)
	if !glueOk {
		return
	}

	glueBk, glueBkOk := glueH.Backend.(*gluebackend.InMemoryBackend)
	if !glueBkOk {
		return
	}

	athenaBk.SetGlueMetadataSource(&athenaGlueAdapter{backend: glueBk})
	athenaH.SetGlueSourceFactory(func(region string) athenabackend.GlueMetadataSource {
		if bk, regionOK := glueH.BackendFor(region).(*gluebackend.InMemoryBackend); regionOK {
			return &athenaGlueAdapter{backend: bk}
		}

		return nil
	})
}

// wireAthenaS3 connects the Athena backend to S3 so a succeeded query execution's
// result is actually written as an object under ResultConfiguration.OutputLocation,
// instead of only being stored/echoed (gopherstack-zgfq). s3.InMemoryBackend's
// PutObject already matches athena.S3Storer's shape, so no adapter is needed.
func wireAthenaS3(athenaReg, s3Reg service.Registerable) {
	athenaH, ok := athenaReg.(*athenabackend.Handler)
	if !ok {
		return
	}

	athenaBk, bkOk := athenaH.Backend.(*athenabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	athenaBk.SetS3Backend(s3Bk)
}

// wireCloudTrailS3 connects the CloudTrail backend to S3 so CreateTrail/
// UpdateTrail validate the configured bucket exists and a logging trail's
// recorded management events are actually delivered as log files, instead
// of S3BucketName being stored/echoed with no validation and no delivery
// (gopherstack-g9b4). s3.InMemoryBackend already satisfies cloudtrail.S3Backend
// directly, so no adapter is needed.
func wireCloudTrailS3(cloudtrailReg, s3Reg service.Registerable) {
	ctH, ok := cloudtrailReg.(*cloudtrailbackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	ctH.Backend.SetS3Backend(s3Bk)
}

// wireBackupS3 connects the Backup backend to S3 so StartBackupJob validates
// an S3-typed ResourceArn names a bucket that actually exists, instead of
// accepting any non-empty ResourceArn regardless of whether it resolves to a
// real resource (gopherstack-0o0q). s3.InMemoryBackend already satisfies
// backup.S3Backend directly, so no adapter is needed.
func wireBackupS3(backupReg, s3Reg service.Registerable) {
	backupH, ok := backupReg.(*backupbackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	backupH.Backend.SetObjectStore(s3Bk)
}

// wireCodePipelineCodeBuild connects the CodePipeline backend to CodeBuild so
// a Build/CodeBuild action's ProjectName actually starts a build and fails
// the action when the project doesn't exist, instead of every non-Approval
// action being marked Succeeded unconditionally with no cross-service call
// at all (gopherstack-cb9l). codebuild.InMemoryBackend's StartBuild takes a
// codebuild-specific StartBuildConfig, so codepipelineCodeBuildAdapter
// supplies the zero value CodePipeline's Build action has no per-run
// overrides for.
func wireCodePipelineCodeBuild(codepipelineReg, codebuildReg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	cbH, cbOk := codebuildReg.(*codebuildbackend.Handler)
	if !cbOk {
		return
	}

	cpH.Backend.SetCodeBuildBackend(&codepipelineCodeBuildAdapter{handler: cbH})
}

// codepipelineCodeBuildAdapter adapts the CodeBuild backend to the
// codepipeline.CodeBuildStarter interface.
type codepipelineCodeBuildAdapter struct {
	handler *codebuildbackend.Handler
}

func (a *codepipelineCodeBuildAdapter) StartBuild(ctx context.Context, projectName string) error {
	_, err := a.handler.BackendFor(awsmeta.Region(ctx)).StartBuild(projectName, codebuildbackend.StartBuildConfig{})

	return err
}

func (a *codepipelineCodeBuildAdapter) RunBuild(
	ctx context.Context, req codepipelinebackend.BuildRequest,
) (string, error) {
	build, err := a.handler.BackendFor(awsmeta.Region(ctx)).
		StartBuild(req.ProjectName, codebuildbackend.StartBuildConfig{
			SourceLocationOverride: req.SourceLocation,
			BuildspecOverride:      req.BuildspecOverride,
		})
	if err != nil {
		return "", err
	}

	return build.ID, nil
}

func (a *codepipelineCodeBuildAdapter) BuildStatus(ctx context.Context, buildID string) (string, error) {
	builds, _ := a.handler.BackendFor(awsmeta.Region(ctx)).BatchGetBuilds([]string{buildID})
	if len(builds) == 0 {
		return "", fmt.Errorf("%w: build %s not found", codebuildbackend.ErrNotFound, buildID)
	}

	return builds[0].BuildStatus, nil
}

func (a *codepipelineCodeBuildAdapter) BuildExportedVariables(
	ctx context.Context, buildID string,
) (map[string]string, error) {
	builds, _ := a.handler.BackendFor(awsmeta.Region(ctx)).BatchGetBuilds([]string{buildID})
	if len(builds) == 0 {
		return nil, fmt.Errorf("%w: build %s not found", codebuildbackend.ErrNotFound, buildID)
	}

	vars := make(map[string]string, len(builds[0].ExportedEnvironmentVariables))
	for _, v := range builds[0].ExportedEnvironmentVariables {
		vars[v.Name] = v.Value
	}

	return vars, nil
}

// wireCodePipelineS3 gives CodePipeline S3 for Source/S3 and Deploy/S3 actions and the
// artifact store. s3.InMemoryBackend satisfies codepipeline.ArtifactS3 directly.
func wireCodePipelineS3(codepipelineReg, s3Reg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	cpH.Backend.SetArtifactS3(s3Bk)
}

// wireGlueDynamoDB lets Glue crawlers infer table schemas from DynamoDB tables.
func wireGlueDynamoDB(glueReg, ddbReg service.Registerable) {
	glueH, ok := glueReg.(*gluebackend.Handler)
	if !ok {
		return
	}

	glueBk, bkOk := glueH.Backend.(*gluebackend.InMemoryBackend)
	if !bkOk {
		return
	}

	ddbH, ddbOk := ddbReg.(*ddbbackend.DynamoDBHandler)
	if !ddbOk {
		return
	}

	if ddbBk, ok2 := ddbH.Backend.(*ddbbackend.InMemoryDB); ok2 {
		glueBk.SetDynamoDBBackend(ddbBk)
	}
}

// wireGlueS3 lets Glue crawlers infer table schemas and partitions from S3 objects.
func wireGlueS3(glueReg, s3Reg service.Registerable) {
	glueH, ok := glueReg.(*gluebackend.Handler)
	if !ok {
		return
	}

	glueBk, bkOk := glueH.Backend.(*gluebackend.InMemoryBackend)
	if !bkOk {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	glueBk.SetS3Backend(s3Bk)
}

// wireCodePipelineLambda connects the CodePipeline backend to Lambda so an
// Invoke/Lambda action's FunctionName is actually invoked and fails the
// action on an invocation error, instead of every non-Approval action being
// marked Succeeded unconditionally with no cross-service call at all
// (gopherstack-cb9l). lambda.InMemoryBackend's InvokeFunction already
// satisfies codepipeline.LambdaInvoker directly (InvocationType is aliased
// to string), so no adapter is needed.
func wireCodePipelineLambda(codepipelineReg, lambdaReg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	lambdaH, lambdaOk := lambdaReg.(*lambdabackend.Handler)
	if !lambdaOk {
		return
	}

	lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	cpH.Backend.SetLambdaBackend(lambdaBk)
}

// wireCodePipelineCodeDeploy connects the CodePipeline backend to CodeDeploy
// so a Deploy/CodeDeploy action's ApplicationName/DeploymentGroupName
// actually starts a deployment and fails the action when either doesn't
// exist, instead of every non-Approval action being marked Succeeded
// unconditionally with no cross-service call at all (gopherstack-cb9l).
// codedeploy.InMemoryBackend's CreateDeployment takes a codedeploy-specific
// DeploymentOptions and returns a *Deployment, so
// codepipelineCodeDeployAdapter supplies the zero value CodePipeline's
// Deploy action has no per-run overrides for and discards the deployment
// record.
func wireCodePipelineCodeDeploy(codepipelineReg, codeDeployReg service.Registerable) {
	cpH, ok := codepipelineReg.(*codepipelinebackend.Handler)
	if !ok {
		return
	}

	cdH, cdOk := codeDeployReg.(*codedeploybackend.Handler)
	if !cdOk {
		return
	}

	cpH.Backend.SetCodeDeployBackend(&codepipelineCodeDeployAdapter{handler: cdH})
}

// codepipelineCodeDeployAdapter adapts the CodeDeploy backend to the
// codepipeline.CodeDeployStarter interface.
type codepipelineCodeDeployAdapter struct {
	handler *codedeploybackend.Handler
}

func (a *codepipelineCodeDeployAdapter) CreateDeployment(
	ctx context.Context, applicationName, deploymentGroupName string,
) error {
	_, err := a.handler.BackendFor(awsmeta.Region(ctx)).CreateDeployment(
		applicationName, deploymentGroupName, codedeploybackend.DeploymentOptions{})

	return err
}

// wireTextractS3 connects the Textract backend to S3 so a Document/
// DocumentLocation naming an S3Object that doesn't exist surfaces
// InvalidS3ObjectException, instead of every request being processed
// regardless of whether the referenced object exists (gopherstack-eshx).
// s3.InMemoryBackend already satisfies textract.S3Backend directly, so no
// adapter is needed.
func wireTextractS3(textractReg, s3Reg service.Registerable) {
	trH, ok := textractReg.(*textractbackend.Handler)
	if !ok {
		return
	}

	trBk, trBkOk := trH.Backend.(*textractbackend.InMemoryBackend)
	if !trBkOk {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	trBk.SetS3Backend(s3Bk)
}

// wireRekognitionS3 connects the Rekognition backend to S3 so an Image/
// Video/Input naming an S3Object that doesn't exist surfaces
// InvalidS3ObjectException, instead of every request being processed
// regardless of whether the referenced object exists (gopherstack-eshx).
// s3.InMemoryBackend already satisfies rekognition.S3Backend directly, so no
// adapter is needed.
func wireRekognitionS3(rekognitionReg, s3Reg service.Registerable) {
	rH, ok := rekognitionReg.(*rekognitionbackend.Handler)
	if !ok {
		return
	}

	rBk, rBkOk := rH.Backend.(*rekognitionbackend.InMemoryBackend)
	if !rBkOk {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	rBk.SetS3Backend(s3Bk)
}

// athenaGlueAdapter adapts the Glue backend to the athena.GlueMetadataSource interface.
type athenaGlueAdapter struct {
	backend *gluebackend.InMemoryBackend
}

func (a *athenaGlueAdapter) GetDatabase(name string) (*athenabackend.GlueDatabase, error) {
	d, err := a.backend.GetDatabase(name)
	if err != nil {
		return nil, err
	}

	return athenaGlueDatabase(d), nil
}

func (a *athenaGlueAdapter) GetDatabases() []*athenabackend.GlueDatabase {
	dbs := a.backend.GetDatabases()
	out := make([]*athenabackend.GlueDatabase, 0, len(dbs))

	for _, d := range dbs {
		out = append(out, athenaGlueDatabase(d))
	}

	return out
}

func (a *athenaGlueAdapter) GetTable(dbName, tableName string) (*athenabackend.GlueTable, error) {
	t, err := a.backend.GetTable(dbName, tableName)
	if err != nil {
		return nil, err
	}

	return athenaGlueTable(t), nil
}

func (a *athenaGlueAdapter) GetTables(dbName string) ([]*athenabackend.GlueTable, error) {
	tables, err := a.backend.GetTables(dbName)
	if err != nil {
		return nil, err
	}

	out := make([]*athenabackend.GlueTable, 0, len(tables))
	for _, t := range tables {
		out = append(out, athenaGlueTable(t))
	}

	return out, nil
}

func (a *athenaGlueAdapter) CreateDatabase(name, description string) error {
	_, err := a.backend.CreateDatabase(gluebackend.DatabaseInput{Name: name, Description: description}, nil)

	return err
}

func (a *athenaGlueAdapter) DeleteDatabase(name string) error {
	return a.backend.DeleteDatabase(name)
}

func athenaGlueDatabase(d *gluebackend.Database) *athenabackend.GlueDatabase {
	return &athenabackend.GlueDatabase{
		Name:        d.Name,
		Description: d.Description,
		Parameters:  d.Parameters,
	}
}

func athenaGlueTable(t *gluebackend.Table) *athenabackend.GlueTable {
	cols := make([]athenabackend.Column, 0, len(t.StorageDescriptor.Columns))
	for _, c := range t.StorageDescriptor.Columns {
		cols = append(cols, athenabackend.Column{Name: c.Name, Type: c.Type, Comment: c.Comment})
	}

	partKeys := make([]athenabackend.Column, 0, len(t.PartitionKeys))
	for _, c := range t.PartitionKeys {
		partKeys = append(partKeys, athenabackend.Column{Name: c.Name, Type: c.Type, Comment: c.Comment})
	}

	return &athenabackend.GlueTable{
		Name:          t.Name,
		Parameters:    t.Parameters,
		Columns:       cols,
		PartitionKeys: partKeys,
		CreateTime:    t.CreateTime,
	}
}

// wireLambdaS3 lets Lambda fetch Zip code from S3 (Code.S3Bucket/S3Key, optionally S3ObjectVersion).
func wireLambdaS3(lambdaReg, s3Reg service.Registerable) {
	lambdaH, ok := lambdaReg.(*lambdabackend.Handler)
	if !ok {
		return
	}

	lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	lambdaBk.SetS3CodeFetcher(lambdaS3Fetcher{backend: s3H.Backend})
}

// wireLambdaECR connects the Lambda backend to ECR so Code.ImageUri on an
// Image package-type CreateFunction/UpdateFunctionCode is validated against
// real ECR state -- see lambdaECRResolverAdapter and lambda.ECRResolver's
// doc comment (gopherstack-zkp9).
func wireLambdaECR(lambdaReg, ecrReg service.Registerable) {
	lambdaH, ok := lambdaReg.(*lambdabackend.Handler)
	if !ok {
		return
	}

	lambdaBk, bkOk := lambdaH.Backend.(*lambdabackend.InMemoryBackend)
	if !bkOk {
		return
	}

	ecrH, ecrOk := ecrReg.(*ecrbackend.Handler)
	if !ecrOk {
		return
	}

	if _, ecrBkOk := ecrH.Backend.(*ecrbackend.InMemoryBackend); !ecrBkOk {
		return
	}

	lambdaBk.SetECRResolver(&lambdaECRResolverAdapter{handler: ecrH})
}

// lambdaECRResolverAdapter adapts the ECR backend to the lambda.ECRResolver
// interface, parsing the repository and tag-or-digest out of an ECR-style
// image URI. A URI whose host does not look like an ECR endpoint (e.g. a
// public Docker Hub image) is accepted unvalidated: real AWS only validates
// Code.ImageUri against ECR when it is in fact an ECR reference.
type lambdaECRResolverAdapter struct {
	handler *ecrbackend.Handler
}

func (a *lambdaECRResolverAdapter) ResolveImage(imageURI string) bool {
	repo, id, ok := parseECRImageURI(imageURI)
	if !ok {
		return true
	}

	bk, ok := a.handler.BackendFor(ecrImageURIRegion(imageURI)).(*ecrbackend.InMemoryBackend)
	if !ok {
		return true
	}

	_, err := bk.DescribeImages(context.Background(), repo, []ecrbackend.ImageIdentifier{id})

	return err == nil
}

// ecrImageURIRegion returns the region in <acct>.dkr.ecr.<region>.amazonaws.com, or "" for the home region.
func ecrImageURIRegion(imageURI string) string {
	host, _, _ := strings.Cut(imageURI, "/")
	_, rest, found := strings.Cut(host, ".dkr.ecr.")

	if !found {
		return ""
	}

	region, _, _ := strings.Cut(rest, ".")

	return region
}

// parseECRImageURI splits an ECR-style image URI
// (<acct>.dkr.ecr.<region>.amazonaws.com/<repo>:<tag> or
// .../<repo>@<digest>) into a repository name and image identifier. A
// repository name may itself contain slashes, so only the host segment and
// the final "@" (digest) or ":" (tag) separator are treated as structural.
// ok is false when the host segment doesn't look like an ECR endpoint.
func parseECRImageURI(imageURI string) (string, ecrbackend.ImageIdentifier, bool) {
	host, rest, found := strings.Cut(imageURI, "/")
	if !found || !strings.Contains(host, ".dkr.ecr.") {
		return "", ecrbackend.ImageIdentifier{}, false
	}

	if before, after, ok := strings.CutLast(rest, "@"); ok {
		return before, ecrbackend.ImageIdentifier{ImageDigest: after}, true
	}

	if before, after, ok := strings.CutLast(rest, ":"); ok {
		return before, ecrbackend.ImageIdentifier{ImageTag: after}, true
	}

	return rest, ecrbackend.ImageIdentifier{}, true
}

// wireTimestreamQueryTags connects the Timestream Query backend to
// Timestream Write's shared tag store (see timestreamquery.TagWriteBackend).
// timestreamwrite.InMemoryBackend.TagResource already matches the seam's
// interface signature, so no adapter type is needed.
func wireTimestreamQueryTags(tsqReg, tswReg service.Registerable) {
	tsqH, ok := tsqReg.(*timestreamquerybackend.Handler)
	if !ok {
		return
	}

	tsqBk, bkOk := tsqH.Backend.(*timestreamquerybackend.InMemoryBackend)
	if !bkOk {
		return
	}

	if tswH, tswOk := tswReg.(*timestreamwritebackend.Handler); tswOk {
		tsqBk.SetTagWriteBackend(&timestreamTagWriter{handler: tswH})
		tsqBk.SetRecordSource(newTimestreamRecordSource(tswH))
	}
}
