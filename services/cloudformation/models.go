package cloudformation

import "time"

// Stack represents a CloudFormation stack.
type Stack struct {
	// RollbackConfiguration uses a long AWS-compatible JSON field name; line length accepted.
	RollbackConfiguration *RollbackConfiguration `xml:"RollbackConfiguration,omitempty" json:"rollbackConfiguration,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	CreationTime          time.Time              `xml:"CreationTime"                    json:"creationTime"`
	LastUpdatedTime       *time.Time             `xml:"LastUpdatedTime,omitempty"       json:"lastUpdatedTime,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	DeletionTime          *time.Time             `xml:"DeletionTime,omitempty"          json:"deletionTime,omitempty"`    //nolint:lll // goimports struct-tag alignment exceeds line limit.
	// ResourceAttrs stashes Fn::GetAtt side-channel values not derivable from
	// PhysicalID+Type alone (e.g. CodeArtifact Domain's Name), so delete-time
	// resolution sees them too -- see extractAttrStash (gopherstack-9e44r).
	ResourceAttrs               map[string]string `xml:"-"                                 json:"resourceAttrs,omitempty"`
	StackID                     string            `xml:"StackId"                           json:"stackID"`
	StackName                   string            `xml:"StackName"                         json:"stackName"`
	Description                 string            `xml:"Description,omitempty"             json:"description,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	StackStatus                 string            `xml:"StackStatus"                       json:"stackStatus"`
	StackStatusReason           string            `xml:"StackStatusReason,omitempty"       json:"stackStatusReason,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	RoleARN                     string            `xml:"RoleARN,omitempty"                 json:"roleARN,omitempty"`
	TemplateBody                string            `xml:"-"                                 json:"templateBody,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	ParentID                    string            `xml:"ParentId,omitempty"                json:"parentID,omitempty"`
	RootID                      string            `xml:"RootId,omitempty"                  json:"rootID,omitempty"`
	Parameters                  []Parameter       `xml:"Parameters>member,omitempty"       json:"parameters,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	Outputs                     []Output          `xml:"Outputs>member,omitempty"          json:"outputs,omitempty"`
	Tags                        []Tag             `xml:"Tags>member,omitempty"             json:"tags,omitempty"`
	Capabilities                []string          `xml:"Capabilities>member,omitempty"     json:"capabilities,omitempty"`      //nolint:lll // goimports struct-tag alignment exceeds line limit.
	NotificationARNs            []string          `xml:"NotificationARNs>member,omitempty" json:"notificationARNs,omitempty"`  //nolint:lll // goimports struct-tag alignment exceeds line limit.
	TimeoutInMinutes            int               `xml:"TimeoutInMinutes,omitempty"        json:"timeoutInMinutes,omitempty"`  //nolint:lll // goimports struct-tag alignment exceeds line limit.
	EnableTerminationProtection bool              `xml:"EnableTerminationProtection"       json:"enableTerminationProtection"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	DisableRollback             bool              `xml:"DisableRollback,omitempty"         json:"disableRollback,omitempty"`   //nolint:lll // goimports struct-tag alignment exceeds line limit.
}

// RollbackConfiguration holds rollback trigger configuration for a stack.
type RollbackConfiguration struct {
	RollbackTriggers        []RollbackTrigger `xml:"RollbackTriggers>member,omitempty" json:"rollbackTriggers,omitempty"`
	MonitoringTimeInMinutes int               `xml:"MonitoringTimeInMinutes,omitempty" json:"monitoringTime,omitempty"`
}

// RollbackTrigger defines a CloudWatch alarm ARN used as a rollback trigger.
type RollbackTrigger struct {
	ARN  string `xml:"Arn"  json:"arn"`
	Type string `xml:"Type" json:"type"`
}

// Parameter is a CloudFormation stack parameter.
type Parameter struct {
	ParameterKey     string `xml:"ParameterKey"               json:"parameterKey"`
	ParameterValue   string `xml:"ParameterValue,omitempty"   json:"parameterValue,omitempty"`
	ResolvedValue    string `xml:"ResolvedValue,omitempty"    json:"resolvedValue,omitempty"`
	UsePreviousValue bool   `xml:"UsePreviousValue,omitempty" json:"usePreviousValue,omitempty"`
	NoEcho           bool   `xml:"-"                          json:"noEcho,omitempty"`
}

// Output is a CloudFormation stack output.
type Output struct {
	OutputKey   string `xml:"OutputKey"             json:"outputKey"`
	OutputValue string `xml:"OutputValue"           json:"outputValue"`
	Description string `xml:"Description,omitempty" json:"description,omitempty"`
	ExportName  string `xml:"ExportName,omitempty"  json:"exportName,omitempty"`
}

// Export represents a cross-stack export (from ListExports).
type Export struct {
	ExportingStackID string `xml:"ExportingStackId" json:"exportingStackID"`
	Name             string `xml:"Name"             json:"name"`
	Value            string `xml:"Value"            json:"value"`
}

// StackResourceSummary is a brief summary of a resource within a stack (for ListStackResources).
type StackResourceSummary struct {
	Timestamp            time.Time `xml:"LastUpdatedTimestamp"           json:"timestamp"`
	LogicalResourceID    string    `xml:"LogicalResourceId"              json:"logicalResourceID"`
	PhysicalResourceID   string    `xml:"PhysicalResourceId,omitempty"   json:"physicalResourceID,omitempty"`
	ResourceType         string    `xml:"ResourceType"                   json:"resourceType"`
	ResourceStatus       string    `xml:"ResourceStatus"                 json:"resourceStatus"`
	ResourceStatusReason string    `xml:"ResourceStatusReason,omitempty" json:"resourceStatusReason,omitempty"`
}

// Tag is a CloudFormation resource tag.
type Tag struct {
	Key   string `xml:"Key"   json:"key"`
	Value string `xml:"Value" json:"value"`
}

// StackSummary is a brief summary of a stack for ListStacks.
type StackSummary struct {
	CreationTime        time.Time  `xml:"CreationTime"                  json:"creationTime"`
	DeletionTime        *time.Time `xml:"DeletionTime,omitempty"        json:"deletionTime,omitempty"`
	LastUpdatedTime     *time.Time `xml:"LastUpdatedTime,omitempty"     json:"lastUpdatedTime,omitempty"`
	StackID             string     `xml:"StackId"                       json:"stackID"`
	StackName           string     `xml:"StackName"                     json:"stackName"`
	StackStatus         string     `xml:"StackStatus"                   json:"stackStatus"`
	StackStatusReason   string     `xml:"StackStatusReason,omitempty"   json:"stackStatusReason,omitempty"`
	ParentID            string     `xml:"ParentId,omitempty"            json:"parentID,omitempty"`
	RootID              string     `xml:"RootId,omitempty"              json:"rootID,omitempty"`
	TemplateDescription string     `xml:"TemplateDescription,omitempty" json:"templateDescription,omitempty"` //nolint:lll // AWS-compatible JSON field name exceeds line limit
}

// StackEvent is a single event in a stack's history.
type StackEvent struct {
	Timestamp            time.Time `xml:"Timestamp"                      json:"timestamp"`
	EventID              string    `xml:"EventId"                        json:"eventID"`
	StackID              string    `xml:"StackId"                        json:"stackID"`
	StackName            string    `xml:"StackName"                      json:"stackName"`
	LogicalResourceID    string    `xml:"LogicalResourceId"              json:"logicalResourceID"`
	PhysicalResourceID   string    `xml:"PhysicalResourceId,omitempty"   json:"physicalResourceID,omitempty"`
	ResourceType         string    `xml:"ResourceType"                   json:"resourceType"`
	ResourceStatus       string    `xml:"ResourceStatus"                 json:"resourceStatus"`
	ResourceStatusReason string    `xml:"ResourceStatusReason,omitempty" json:"resourceStatusReason,omitempty"`
}

// StackResource represents a resource within a stack.
type StackResource struct {
	Timestamp      time.Time      `json:"timestamp"`
	Properties     map[string]any `json:"properties,omitempty"`
	LogicalID      string         `json:"logicalID"`
	PhysicalID     string         `json:"physicalID"`
	Type           string         `json:"type"`
	Status         string         `json:"status"`
	StackID        string         `json:"stackID"`
	StackName      string         `json:"stackName"`
	DeletionPolicy string         `json:"deletionPolicy,omitempty"`
}

// ChangeSet represents a CloudFormation change set.
type ChangeSet struct {
	CreationTime          time.Time              `xml:"CreationTime"                    json:"creationTime"`
	RollbackConfiguration *RollbackConfiguration `xml:"RollbackConfiguration,omitempty" json:"rollbackConfiguration,omitempty"` //nolint:lll // AWS-compatible JSON field name exceeds line limit
	ChangeSetID           string                 `xml:"ChangeSetId"                     json:"changeSetID"`
	// RoleARN, ResourceTypes, NotificationARNs and DisableValidation are applied on ExecuteChangeSet and are not
	// part of DescribeChangeSetOutput.
	RoleARN             string      `xml:"-"                         json:"roleARN,omitempty"`
	StackID             string      `xml:"StackId"                   json:"stackID"`
	StackName           string      `xml:"StackName"                 json:"stackName"`
	Status              string      `xml:"Status"                    json:"status"`
	StatusReason        string      `xml:"StatusReason,omitempty"    json:"statusReason,omitempty"`
	ExecutionStatus     string      `xml:"ExecutionStatus,omitempty" json:"executionStatus,omitempty"`
	ChangeSetType       string      `xml:"ChangeSetType,omitempty"   json:"changeSetType,omitempty"`
	Description         string      `xml:"Description,omitempty"     json:"description,omitempty"`
	ChangeSetName       string      `xml:"ChangeSetName"             json:"changeSetName"`
	RootChangeSetID     string      `xml:"-"                         json:"rootChangeSetID,omitempty"`
	TemplateBody        string      `xml:"-"                         json:"templateBody,omitempty"`
	ParentChangeSetID   string      `xml:"-"                         json:"parentChangeSetID,omitempty"`
	Capabilities        []string    `xml:"-"                         json:"capabilities,omitempty"`
	Parameters          []Parameter `xml:"-"                         json:"parameters,omitempty"`
	ResourceTypes       []string    `xml:"-"                         json:"resourceTypes,omitempty"`
	NotificationARNs    []string    `xml:"-"                         json:"notificationARNs,omitempty"`
	Tags                []Tag       `xml:"-"                         json:"tags,omitempty"`
	Changes             []Change    `xml:"-"                         json:"changes,omitempty"`
	DisableValidation   bool        `xml:"-"                         json:"disableValidation,omitempty"`
	IncludeNestedStacks bool        `xml:"-"                         json:"includeNestedStacks,omitempty"`
}

// ChangeSetSummary is a brief summary of a change set.
type ChangeSetSummary struct {
	ChangeSetID     string    `xml:"ChangeSetId"`
	ChangeSetName   string    `xml:"ChangeSetName"`
	StackID         string    `xml:"StackId"`
	StackName       string    `xml:"StackName"`
	Status          string    `xml:"Status"`
	StatusReason    string    `xml:"StatusReason,omitempty"`
	ExecutionStatus string    `xml:"ExecutionStatus,omitempty"`
	CreationTime    time.Time `xml:"CreationTime"`
	Description     string    `xml:"Description,omitempty"`

	ParentChangeSetID   string `xml:"ParentChangeSetId,omitempty"`
	RootChangeSetID     string `xml:"RootChangeSetId,omitempty"`
	IncludeNestedStacks bool   `xml:"IncludeNestedStacks"`
}

// Change represents a single change in a change set.
type Change struct {
	Type           string         `xml:"Type"           json:"type"`
	ResourceChange ResourceChange `xml:"ResourceChange" json:"resourceChange"`
}

// ResourceChange describes a resource-level change.
type ResourceChange struct {
	Action       string                 `xml:"Action"                       json:"action"`
	LogicalID    string                 `xml:"LogicalResourceId"            json:"logicalID"`
	PhysicalID   string                 `xml:"PhysicalResourceId,omitempty" json:"physicalID,omitempty"`
	ResourceType string                 `xml:"ResourceType"                 json:"resourceType"`
	ChangeSetID  string                 `xml:"ChangeSetId,omitempty"        json:"changeSetID,omitempty"`
	Replacement  string                 `xml:"Replacement,omitempty"        json:"replacement,omitempty"`
	Scope        []string               `xml:"Scope,omitempty"              json:"scope,omitempty"`
	Details      []ResourceChangeDetail `xml:"Details,omitempty"            json:"details,omitempty"`
}

// ResourceChangeDetail describes a single property-level detail of a resource change,
// mirroring the AWS CloudFormation ResourceChangeDetail shape.
type ResourceChangeDetail struct {
	Target       *ResourceTargetDefinition `xml:"Target,omitempty"       json:"target,omitempty"`
	Evaluation   string                    `xml:"Evaluation,omitempty"   json:"evaluation,omitempty"`
	ChangeSource string                    `xml:"ChangeSource,omitempty" json:"changeSource,omitempty"`
}

// ResourceTargetDefinition identifies the property targeted by a change detail and
// whether changing it requires the resource to be recreated (replaced).
type ResourceTargetDefinition struct {
	Attribute          string `xml:"Attribute,omitempty"          json:"attribute,omitempty"`
	Name               string `xml:"Name,omitempty"               json:"name,omitempty"`
	RequiresRecreation string `xml:"RequiresRecreation,omitempty" json:"requiresRecreation,omitempty"`
}

// DriftDetectionStatus holds the status of a stack drift detection operation.
type DriftDetectionStatus struct {
	Timestamp                 time.Time `xml:"Timestamp"                       json:"timestamp"`
	StackID                   string    `xml:"StackId"                         json:"stackID"`
	StackDriftDetectionID     string    `xml:"StackDriftDetectionId"           json:"stackDriftDetectionID"`
	StackDriftStatus          string    `xml:"StackDriftStatus"                json:"stackDriftStatus"`
	DetectionStatus           string    `xml:"DetectionStatus"                 json:"detectionStatus"`
	DetectionStatusReason     string    `xml:"DetectionStatusReason,omitempty" json:"detectionStatusReason,omitempty"`
	DriftedStackResourceCount int       `xml:"DriftedStackResourceCount"       json:"driftedStackResourceCount"`
}

// StackResourceDrift holds drift information for a single stack resource.
type StackResourceDrift struct {
	Timestamp                time.Time            `xml:"Timestamp"                    json:"timestamp"`
	StackID                  string               `xml:"StackId"                      json:"stackID"`
	LogicalResourceID        string               `xml:"LogicalResourceId"            json:"logicalResourceID"`
	PhysicalResourceID       string               `xml:"PhysicalResourceId,omitempty" json:"physicalResourceID,omitempty"`
	ResourceType             string               `xml:"ResourceType"                 json:"resourceType"`
	StackResourceDriftStatus string               `xml:"StackResourceDriftStatus"     json:"stackResourceDriftStatus"`
	ExpectedProperties       string               `xml:"ExpectedProperties,omitempty" json:"expectedProperties,omitempty"`
	ActualProperties         string               `xml:"ActualProperties,omitempty"   json:"actualProperties,omitempty"`
	PropertyDifferences      []PropertyDifference `xml:"PropertyDifferences>member"   json:"propertyDifferences,omitempty"`
}

// PropertyDifference describes a single property-level difference between the
// expected (template) state and the actual (live) state of a stack resource.
type PropertyDifference struct {
	PropertyPath   string `xml:"PropertyPath"   json:"propertyPath"`
	ExpectedValue  string `xml:"ExpectedValue"  json:"expectedValue"`
	ActualValue    string `xml:"ActualValue"    json:"actualValue"`
	DifferenceType string `xml:"DifferenceType" json:"differenceType"`
}

// ParameterDeclaration describes a parameter declared in a CloudFormation template.
type ParameterDeclaration struct {
	ParameterKey          string   `xml:"ParameterKey"                    json:"parameterKey"`
	ParameterType         string   `xml:"ParameterType"                   json:"parameterType"`
	DefaultValue          string   `xml:"DefaultValue,omitempty"          json:"defaultValue,omitempty"`
	Description           string   `xml:"Description,omitempty"           json:"description,omitempty"`
	ConstraintDescription string   `xml:"ConstraintDescription,omitempty" json:"constraintDescription,omitempty"`
	AllowedPattern        string   `xml:"AllowedPattern,omitempty"        json:"allowedPattern,omitempty"`
	AllowedValues         []string `xml:"AllowedValues>member,omitempty"  json:"allowedValues,omitempty"`
	NoEcho                bool     `xml:"NoEcho,omitempty"                json:"noEcho,omitempty"`
}

// TemplateSummary holds summary information about a CloudFormation template.
type TemplateSummary struct {
	Description        string                 `xml:"Description,omitempty"               json:"description,omitempty"`
	CapabilitiesReason string                 `xml:"CapabilitiesReason,omitempty"        json:"capabilitiesReason,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
	Parameters         []ParameterDeclaration `xml:"Parameters>member,omitempty"         json:"parameters,omitempty"`
	ResourceTypes      []string               `xml:"ResourceTypes>member,omitempty"      json:"resourceTypes,omitempty"`
	Capabilities       []string               `xml:"Capabilities>member,omitempty"       json:"capabilities,omitempty"`
	DeclaredTransforms []string               `xml:"DeclaredTransforms>member,omitempty" json:"declaredTransforms,omitempty"` //nolint:lll // goimports struct-tag alignment exceeds line limit.
}

// AccountLimit holds a single CloudFormation account limit.
type AccountLimit struct {
	Name  string `xml:"Name"  json:"name"`
	Value int    `xml:"Value" json:"value"`
}

// StackSet represents a CloudFormation StackSet.
type StackSet struct {
	AutoDeployment        *AutoDeployment   `xml:"-"                     json:"autoDeployment,omitempty"`
	ManagedExecution      *ManagedExecution `xml:"-"                     json:"managedExecution,omitempty"`
	StackSetID            string            `xml:"StackSetId"            json:"stackSetID"`
	StackSetName          string            `xml:"StackSetName"          json:"stackSetName"`
	Description           string            `xml:"Description,omitempty" json:"description,omitempty"`
	Status                string            `xml:"Status"                json:"status"`
	TemplateBody          string            `xml:"-"                     json:"templateBody,omitempty"`
	StackSetARN           string            `xml:"-"                     json:"stackSetARN,omitempty"`
	AdministrationRoleARN string            `xml:"-"                     json:"administrationRoleARN,omitempty"` //nolint:lll // AWS-compatible JSON field name exceeds line limit
	ExecutionRoleName     string            `xml:"-"                     json:"executionRoleName,omitempty"`
	PermissionModel       string            `xml:"-"                     json:"permissionModel,omitempty"`
	Capabilities          []string          `xml:"-"                     json:"capabilities,omitempty"`
	Parameters            []Parameter       `xml:"-"                     json:"parameters,omitempty"`
	Tags                  []Tag             `xml:"-"                     json:"tags,omitempty"`
	OrganizationalUnitIDs []string          `xml:"-"                     json:"organizationalUnitIDs,omitempty"` //nolint:lll // AWS-compatible JSON field name exceeds line limit
}

// AutoDeployment describes whether a service-managed StackSet automatically
// deploys to Organizations accounts added to a target organization/OU.
type AutoDeployment struct {
	Enabled                      bool `json:"enabled,omitempty"`
	RetainStacksOnAccountRemoval bool `json:"retainStacksOnAccountRemoval,omitempty"` //nolint:lll // AWS-compatible JSON field name exceeds line limit
}

// ManagedExecution describes whether StackSets performs non-conflicting
// operations concurrently for a StackSet.
type ManagedExecution struct {
	Active bool `json:"active,omitempty"`
}

// StackSetSummary is a brief summary of a StackSet.
type StackSetSummary struct {
	AutoDeployment   *AutoDeployment   `xml:"-"`
	ManagedExecution *ManagedExecution `xml:"-"`
	StackSetID       string            `xml:"StackSetId"`
	StackSetName     string            `xml:"StackSetName"`
	Status           string            `xml:"Status"`
	Description      string            `xml:"Description,omitempty"`
	PermissionModel  string            `xml:"-"`
}

// StackInstance represents an instance of a StackSet in a specific account/region.
type StackInstance struct {
	// LastDriftCheckTimestamp is set by DetectStackSetDrift (types.go:1862 on
	// both StackInstance and StackInstanceSummary); nil until a drift check
	// has run for this instance, matching the real "NULL if never checked"
	// semantics.
	LastDriftCheckTimestamp *time.Time `xml:"LastDriftCheckTimestamp,omitempty" json:"lastDriftCheckTimestamp,omitempty"`
	StackSetID              string     `xml:"StackSetId,omitempty"              json:"stackSetID,omitempty"`
	StackSetName            string     `xml:"StackSetName,omitempty"            json:"stackSetName,omitempty"`
	StackID                 string     `xml:"StackId,omitempty"                 json:"stackID,omitempty"`
	Account                 string     `xml:"Account,omitempty"                 json:"account,omitempty"`
	Region                  string     `xml:"Region,omitempty"                  json:"region,omitempty"`
	Status                  string     `xml:"Status,omitempty"                  json:"status,omitempty"`
	StatusReason            string     `xml:"StatusReason,omitempty"            json:"statusReason,omitempty"`
	DriftStatus             string     `xml:"DriftStatus,omitempty"             json:"driftStatus,omitempty"`
	LastOperationID         string     `xml:"LastOperationId,omitempty"         json:"lastOperationID,omitempty"`
	// DetailedStatus is StackInstanceStatus.DetailedStatus: where the last operation on the instance stands.
	DetailedStatus string `xml:"-" json:"detailedStatus,omitempty"`
	// OrganizationalUnitID is set only for SERVICE_MANAGED instances created
	// via a DeploymentTargets OU expansion (types.go:1836+ OrganizationalUnitId).
	OrganizationalUnitID string `xml:"OrganizationalUnitId,omitempty" json:"organizationalUnitID,omitempty"`
	// ParameterOverrides override the stack set's parameters for this instance only.
	ParameterOverrides []Parameter `xml:"-" json:"parameterOverrides,omitempty"`
}

// GeneratedTemplate holds a CloudFormation generated template.
type GeneratedTemplate struct {
	GeneratedTemplateID   string `xml:"GeneratedTemplateId,omitempty"   json:"generatedTemplateID,omitempty"`
	GeneratedTemplateName string `xml:"GeneratedTemplateName,omitempty" json:"generatedTemplateName,omitempty"`
	Status                string `xml:"Status,omitempty"                json:"status,omitempty"`
	TemplateBody          string `xml:"-"                               json:"templateBody,omitempty"`
}

// ResourceScan holds the status of a resource scan.
type ResourceScan struct {
	ResourceScanID string `xml:"ResourceScanId,omitempty" json:"resourceScanID,omitempty"`
	Status         string `xml:"Status,omitempty"         json:"status,omitempty"`
	// ScanType mirrors types.ResourceScanSummary.ScanType (FULL|PARTIAL) --
	// StartResourceScan (generated_templates.go) always performs a full
	// scan, so this backend only ever produces "FULL".
	ScanType            string  `xml:"ScanType,omitempty"            json:"scanType,omitempty"`
	PercentageCompleted float64 `xml:"PercentageCompleted,omitempty" json:"percentageCompleted,omitempty"`
}

// TypeSummary holds a brief summary of a CloudFormation type. Visibility is
// computed for filtering (see ListTypes) but, like every field below with an
// xml tag no handler actually serializes, is not itself wire-visible on the
// real ListTypesOutput.TypeSummary shape (confirmed against
// awsAwsquery_deserializeDocumentTypeSummary, cloudformation@v1.76.1
// deserializers.go).
type TypeSummary struct {
	TypeName         string `xml:"TypeName,omitempty"`
	TypeArn          string `xml:"TypeArn,omitempty"`
	Type             string `xml:"Type,omitempty"`
	Visibility       string `xml:"Visibility,omitempty"`
	Description      string `xml:"Description,omitempty"`
	DefaultVersionID string `xml:"DefaultVersionId,omitempty"`
	PublisherID      string `xml:"PublisherId,omitempty"`
	IsActivated      bool   `xml:"IsActivated,omitempty"`
}

// OperationPreferences mirrors types.StackSetOperationPreferences.
type OperationPreferences struct {
	FailureToleranceCount      *int32   `json:"failureToleranceCount,omitempty"`
	FailureTolerancePercentage *int32   `json:"failureTolerancePercentage,omitempty"`
	MaxConcurrentCount         *int32   `json:"maxConcurrentCount,omitempty"`
	MaxConcurrentPercentage    *int32   `json:"maxConcurrentPercentage,omitempty"`
	ConcurrencyMode            string   `json:"concurrencyMode,omitempty"`
	RegionConcurrencyType      string   `json:"regionConcurrencyType,omitempty"`
	RegionOrder                []string `json:"regionOrder,omitempty"`
}

// StackSetOperation represents a StackSet operation (create/update/delete instances, etc.).
type StackSetOperation struct {
	CreatedAt   time.Time
	EndedAt     *time.Time            `json:"endedAt,omitempty"`
	Preferences *OperationPreferences `json:"preferences,omitempty"`
	OperationID string
	// StackSetName is the owning StackSet.
	StackSetName string
	// Action is one of the real StackSetOperationAction values: CREATE /
	// UPDATE / DELETE / DETECT_DRIFT.
	Action string
	// Status is QUEUED / RUNNING / STOPPING / STOPPED / SUCCEEDED / FAILED.
	Status       string
	StatusReason string `json:"statusReason,omitempty"`
	// RequestKey fingerprints the admitting request so an OperationId replay is recognised.
	RequestKey   string `json:"requestKey,omitempty"`
	RetainStacks bool   `json:"retainStacks,omitempty"`
	FailedCount  int    `json:"failedCount,omitempty"`
}

// RegisteredType holds registration info for a CloudFormation type.
type RegisteredType struct {
	AutoUpdate       *bool
	VersionID        string
	Type             string
	TypeArn          string
	DefaultVersion   string
	Status           string
	Configuration    string
	TypeName         string
	ExecutionRoleArn string
	LogGroupName     string
	LogRoleArn       string
	PublisherID      string
	OriginalTypeName string
	OriginalTypeArn  string
	IsActivated      bool
	IsPublished      bool
}

// ActivateTypeOptions carries ActivateTypeInput's AutoUpdate, ExecutionRoleArn
// and LoggingConfig members.
type ActivateTypeOptions struct {
	AutoUpdate       *bool
	MajorVersion     *int64
	ExecutionRoleArn string
	LogGroupName     string
	LogRoleArn       string
	PublisherID      string
	TypeNameAlias    string
	VersionBump      string
}

// TypeRegistrationRecord holds the state of a type registration request.
type TypeRegistrationRecord struct {
	Token     string
	TypeName  string
	TypeArn   string
	VersionID string
	Status    string // COMPLETE / IN_PROGRESS / FAILED
}

// Publisher holds publisher registration info.
type Publisher struct {
	PublisherID   string
	ConnectionArn string
	Status        string // VERIFIED / UNVERIFIED
}

// StackRefactor holds info about a stack refactor operation.
type StackRefactor struct {
	RefactorID          string
	Description         string
	Status              string // StackRefactorStatus: CREATE_COMPLETE once created
	ExecutionStatus     string `json:"ExecutionStatus,omitempty"` // AVAILABLE until executed, then EXECUTE_COMPLETE
	ResourceMappings    []ResourceMapping
	StackDefinitions    []StackDefinition
	EnableStackCreation bool
}

// StackDefinition is a stack being refactored, keyed by StackName
// (types.StackDefinition, cloudformation@v1.76.1 types/types.go). When
// EnableStackCreation is set, ExecuteStackRefactor creates any mapping
// destination stack that doesn't already exist from its TemplateBody here.
type StackDefinition struct {
	StackName    string
	TemplateBody string
	TemplateURL  string
}

// ResourceLocation identifies a resource by stack and logical ID
// (aws-sdk-go-v2 cloudformation/types.ResourceLocation, types.go:1178).
type ResourceLocation struct {
	StackName         string
	LogicalResourceID string
}

// ResourceMapping is the source/destination pair ExecuteStackRefactor moves a
// resource along (types.ResourceMapping, types.go:1195).
type ResourceMapping struct {
	Source      ResourceLocation
	Destination ResourceLocation
}

// HookResult holds the result of a CloudFormation hook invocation.
type HookResult struct {
	Token      string
	HookStatus string // IN_PROGRESS / SUCCEEDED / FAILED / SKIPPED
	ErrorCode  string
}

// SignalRecord holds a single resource signal.
type SignalRecord struct {
	UniqueID string
	Status   string
}

// TypeDetails holds full detail about a registered CloudFormation type, returned by DescribeType.
type TypeDetails struct {
	AutoUpdate         *bool  `xml:"-"`
	DefaultVersionID   string `xml:"DefaultVersionId,omitempty"`
	DeprecatedStatus   string `xml:"DeprecatedStatus,omitempty"`
	Visibility         string `xml:"Visibility,omitempty"`
	Status             string `xml:"TypeVersionStatus,omitempty"`
	Description        string `xml:"Description,omitempty"`
	Schema             string `xml:"Schema,omitempty"`
	VersionID          string `xml:"VersionId,omitempty"`
	TypeName           string `xml:"TypeName,omitempty"`
	Type               string `xml:"Type,omitempty"`
	LogRoleArn         string `xml:"-"`
	PublisherID        string `xml:"PublisherId,omitempty"`
	LogGroupName       string `xml:"-"`
	ExecutionRoleArn   string `xml:"-"`
	TypeArn            string `xml:"Arn,omitempty"`
	OriginalTypeName   string `xml:"OriginalTypeName,omitempty"`
	OriginalTypeArn    string `xml:"OriginalTypeArn,omitempty"`
	IsActivatableInOrg bool   `xml:"IsActivatableInOrg,omitempty"`
	IsDefaultVersion   bool   `xml:"IsDefaultVersion,omitempty"`
	IsActivated        bool   `xml:"IsActivated,omitempty"`
}

// RegisteredTypeVersion holds version-level info for a registered type.
type RegisteredTypeVersion struct {
	TypeArn   string
	VersionID string
	Status    string // COMPLETE / DEPRECATED
	IsDefault bool
}

// StackSetOperationResult holds per-account/region result for a StackSet operation.
type StackSetOperationResult struct {
	AccountGateResult *AccountGateResult `xml:"AccountGateResult,omitempty"`
	Account           string             `xml:"Account,omitempty"`
	Region            string             `xml:"Region,omitempty"`
	Status            string             `xml:"Status,omitempty"` // SUCCEEDED / FAILED / CANCELLED / PENDING / RUNNING
	StatusReason      string             `xml:"StatusReason,omitempty"`
}

// AccountGateResult holds the result of the account gate function execution.
type AccountGateResult struct {
	FunctionArn string `xml:"FunctionArn,omitempty"`
	Status      string `xml:"Status,omitempty"` // SUCCEEDED / FAILED / SKIPPED
}

// ScannedResource represents a single resource discovered during a resource
// scan. ResourceIdentifier is a map (schema primary-identifier name -> value)
// on the wire, not a scalar (cloudformation@v1.76.1 types/types.go:1470) --
// it is marshaled separately in the handler, hence "xml:-" here.
type ScannedResource struct {
	ResourceType       string            `xml:"ResourceType,omitempty"`
	ResourceIdentifier map[string]string `xml:"-"`
	StackID            string            `xml:"StackId,omitempty"`
	ManagedByStack     bool              `xml:"ManagedByStack,omitempty"`
}

// ChangeSetHook holds a single hook invocation for a change set.
type ChangeSetHook struct {
	InvocationPoint   string `xml:"InvocationPoint,omitempty"` // PRE_PROVISION
	FailureMode       string `xml:"FailureMode,omitempty"`     // FAIL / WARN
	TypeName          string `xml:"TypeName,omitempty"`
	TypeVersionID     string `xml:"TypeVersionId,omitempty"`
	TypeConfigVersion string `xml:"TypeConfigVersionId,omitempty"`
}

// StackSetOperationSummary is a brief summary of a StackSet operation.
type StackSetOperationSummary struct {
	CreationTime time.Time             `xml:"CreationTimestamp,omitempty"`
	EndTime      *time.Time            `xml:"-"`
	Preferences  *OperationPreferences `xml:"-"`
	OperationID  string                `xml:"OperationId"`
	Action       string                `xml:"Action"`
	Status       string                `xml:"Status"`
	StatusReason string                `xml:"-"`
	FailedCount  int                   `xml:"-"`
}

// AutoDeploymentTarget represents a deployment target for a SERVICE_MANAGED StackSet.
type AutoDeploymentTarget struct {
	OrganizationalUnitID string   `xml:"OrganizationalUnitId,omitempty"`
	Regions              []string `xml:"Regions>member,omitempty"`
}

// StackRefactorSummary is a brief summary of a stack refactor operation.
type StackRefactorSummary struct {
	StackRefactorID string `xml:"StackRefactorId"`
	Status          string `xml:"Status,omitempty"`
	ExecutionStatus string `xml:"ExecutionStatus,omitempty"`
	Description     string `xml:"Description,omitempty"`
}

// StackRefactorAction is a single action performed during a stack refactor.
// StackName/LogicalResourceID/ResourceType are retained for internal/JSON use
// only (json tags omitted here as this type predates that convention) --
// types.StackRefactorAction (types.go:2118) has no such top-level members;
// the real wire shape nests source/destination under ResourceMapping.
type StackRefactorAction struct {
	Action             string          `xml:"Action,omitempty"`
	Description        string          `xml:"Description,omitempty"`
	StackName          string          `xml:"StackName,omitempty"`
	LogicalResourceID  string          `xml:"LogicalResourceId,omitempty"`
	PhysicalResourceID string          `xml:"PhysicalResourceId,omitempty"`
	ResourceType       string          `xml:"ResourceType,omitempty"`
	ResourceMapping    ResourceMapping `xml:"-"`
}

// TypeConfigurationDetail holds configuration detail for a CloudFormation type.
type TypeConfigurationDetail struct {
	Arn                    string `xml:"Arn,omitempty"`
	TypeArn                string `xml:"TypeArn,omitempty"`
	TypeName               string `xml:"TypeName,omitempty"`
	Alias                  string `xml:"Alias,omitempty"`
	Configuration          string `xml:"Configuration,omitempty"`
	IsDefaultConfiguration bool   `xml:"IsDefaultConfiguration,omitempty"`
}

// TypeConfigurationIdentifier identifies a type configuration in a
// BatchDescribeTypeConfigurations request or response (types.go:3360).
type TypeConfigurationIdentifier struct {
	Type                   string `xml:"Type,omitempty"`
	TypeArn                string `xml:"TypeArn,omitempty"`
	TypeConfigurationAlias string `xml:"TypeConfigurationAlias,omitempty"`
	TypeConfigurationArn   string `xml:"TypeConfigurationArn,omitempty"`
	TypeName               string `xml:"TypeName,omitempty"`
}

// BatchDescribeTypeConfigurationsError reports a per-identifier failure
// (types.go:147).
type BatchDescribeTypeConfigurationsError struct {
	TypeConfigurationIdentifier *TypeConfigurationIdentifier `xml:"TypeConfigurationIdentifier,omitempty"`
	ErrorCode                   string                       `xml:"ErrorCode,omitempty"`
	ErrorMessage                string                       `xml:"ErrorMessage,omitempty"`
}
