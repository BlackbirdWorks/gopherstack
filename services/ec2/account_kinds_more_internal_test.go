package ec2

import (
	"testing"
)

func moreScopeKinds() []scopeKind {
	return []scopeKind{
		{name: "import image task", create: "ImportImage", prefix: prefixImpAMI,
			foreignAction: "CancelImportTask", foreignParam: "ImportTaskId",
			describe: "DescribeImportImageTasks", code: ErrImportTaskNotFound.Error()},
		{name: "import snapshot task", create: "ImportSnapshot", prefix: prefixImpSnap,
			foreignAction: "CancelImportTask", foreignParam: "ImportTaskId",
			describe: "DescribeImportSnapshotTasks", code: ErrImportTaskNotFound.Error()},
		{name: "import volume task", create: "ImportVolume", prefix: prefixImpVol,
			createVals: map[string]string{
				"AvailabilityZone": "us-east-1a", "Image.Bytes": "1", "Image.Format": "RAW", "Volume.Size": "1",
			},
			foreignAction: "CancelConversionTask", foreignParam: "ConversionTaskId",
			describe: "DescribeConversionTasks", code: ErrConversionTaskNotFound.Error()},
		{name: "import instance task", create: "ImportInstance", prefix: prefixImpInst,
			createVals:    map[string]string{"Platform": "Windows"},
			foreignAction: "CancelConversionTask", foreignParam: "ConversionTaskId",
			describe: "DescribeConversionTasks", code: ErrConversionTaskNotFound.Error()},
		{name: "instance export task", create: "CreateInstanceExportTask", prefix: prefixExpInst,
			createVals:    map[string]string{"InstanceId": "@instance", "TargetEnvironment": "vmware"},
			foreignAction: "CancelExportTask", foreignParam: "ExportTaskId",
			describe: "DescribeExportTasks", code: ErrExportTaskNotFound.Error()},
		{name: "replace root volume task", create: "CreateReplaceRootVolumeTask", prefix: prefixReplVol,
			createVals:    map[string]string{"InstanceId": "@instance"},
			foreignAction: "DescribeReplaceRootVolumeTasks", foreignParam: "ReplaceRootVolumeTaskId.1",
			describe: "DescribeReplaceRootVolumeTasks", code: ErrReplaceRootTaskNotFound.Error()},
		{
			name:          "capacity manager data export",
			releases:      true,
			create:        "CreateCapacityManagerDataExport",
			prefix:        prefixCMDE,
			createVals:    map[string]string{"OutputFormat": "csv", "S3BucketName": "b", "Schedule": "hourly"},
			foreignAction: "DeleteCapacityManagerDataExport",
			foreignParam:  "CapacityManagerDataExportId",
			describe:      "DescribeCapacityManagerDataExports",
			code:          ErrCapacityManagerDataExportNotFound.Error(),
		},
		{name: "metric category", releases: true, create: "CreateMetricCategory", prefix: prefixMetCat,
			createVals:    map[string]string{"Metric.1": "m"},
			foreignAction: "DeleteMetricCategory", foreignParam: "MetricCategoryId",
			describe: "DescribeMetricCategories", code: ErrMetricCategoryNotFound.Error()},
		{
			name:     "flex cost allocation policy",
			releases: true,
			create:   "CreateNetworkingFlexCostAllocationPolicy",
			prefix:   prefixFCAP,
			createVals: map[string]string{
				"NetworkResourceType": fcaTypeNat, "NatFcaPolicyDocument.Dimensions.1": fcaDimTransfer,
				"NatFcaPolicyDocument.ReportingGranularity.1": "vpc",
			},
			foreignAction: "DeleteNetworkingFlexCostAllocationPolicies",
			foreignParam:  "FcaPolicyIds.1",
			describe:      "DescribeNetworkingFlexCostAllocationPolicies",
			code:          ErrFcaPolicyNotFound.Error(),
		},
		{name: "fpga image", releases: true, create: "CreateFpgaImage", prefix: prefixAFI,
			createVals:    map[string]string{"InputStorageLocation.Bucket": "b", "InputStorageLocation.Key": "k"},
			foreignAction: "DeleteFpgaImage", foreignParam: "FpgaImageId",
			describe: "DescribeFpgaImages", code: ErrFpgaImageNotFound.Error()},
		{name: "application status check", create: "CreateApplicationStatusCheck", prefix: prefixASC,
			releases:      true,
			createVals:    map[string]string{"Protocol": "http", "Port": "80"},
			foreignAction: "DeleteApplicationStatusCheck", foreignParam: "ApplicationStatusCheckId",
			describe: "DescribeApplicationStatusChecks", code: ErrApplicationStatusCheckNotFound.Error()},
		{name: "image usage report", create: "CreateImageUsageReport", prefix: prefixImgRpt, releases: true,
			createVals:    map[string]string{"ImageId": "@ami", "ResourceType.1.ResourceType": "ec2:Instance"},
			foreignAction: "DeleteImageUsageReport", foreignParam: "ReportId", code: ErrUsageReportNotFound.Error()},
		{
			name:   "mac modification task",
			create: "CreateMacSystemIntegrityProtectionModificationTask",
			prefix: prefixMacTask,
			createVals: map[string]string{
				"InstanceId": "@macinstance", "MacSystemIntegrityProtectionStatus": "disabled",
			},
			foreignAction: "DescribeMacModificationTasks",
			foreignParam:  "MacModificationTaskId.1",
			describe:      "DescribeMacModificationTasks",
			code:          "InvalidMacModificationTaskId.NotFound",
		},
		{name: "vpn concentrator", releases: true, create: "CreateVpnConcentrator", prefix: prefixVPNC,
			foreignAction: "DeleteVpnConcentrator", foreignParam: "VpnConcentratorId",
			describe: "DescribeVpnConcentrators", code: ErrVpnConcentratorNotFound.Error()},
		{name: "vpc encryption control", releases: true, create: "CreateVpcEncryptionControl", prefix: prefixVPCEC,
			createVals:    map[string]string{"VpcId": "@vpc"},
			foreignAction: "DeleteVpcEncryptionControl", foreignParam: "VpcEncryptionControlId",
			describe: "DescribeVpcEncryptionControls", code: ErrVpcEncryptionControlNotFound.Error()},
		{name: "vpc block public access exclusion", releases: true, create: "CreateVpcBlockPublicAccessExclusion",
			prefix:        prefixVPCBPA,
			createVals:    map[string]string{"InternetGatewayExclusionMode": "allow-bidirectional", "VpcId": "@vpc"},
			foreignAction: "DeleteVpcBlockPublicAccessExclusion", foreignParam: "ExclusionId",
			describe: "DescribeVpcBlockPublicAccessExclusions", code: ErrVpcBlockPublicAccessExclusionNotFound.Error()},
		{name: "coip pool", releases: true, create: "CreateCoipPool", prefix: prefixCoipPool,
			createVals:    map[string]string{"LocalGatewayRouteTableId": "lgw-rtb-x"},
			foreignAction: "DeleteCoipPool", foreignParam: "CoipPoolId",
			describe: "DescribeCoipPools", code: ErrCoipPoolNotFound.Error()},
		{name: "public ipv4 pool", releases: true, create: "CreatePublicIpv4Pool", prefix: prefixV4Pool,
			foreignAction: "DeletePublicIpv4Pool", foreignParam: "PoolId",
			describe: "DescribePublicIpv4Pools", code: ErrIpv4PoolNotFound.Error()},
	}
}

func TestMoreResourceAccountScopeKinds(t *testing.T) {
	t.Parallel()

	for _, tt := range moreScopeKinds() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runScopeKind(t, tt)
		})
	}
}
