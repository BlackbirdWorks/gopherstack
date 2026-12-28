package storage

import "github.com/blackbirdworks/gopherstack/pkgs/service"

// WireAthena wires Athena to Glue, S3 and S3 Tables.
func WireAthena(byName map[string]service.Registerable) {
	wireAthenaGlue(byName["Athena"], byName["Glue"])
	wireAthenaStorage(byName)
}

// WireFirehoseDelivery wires Firehose delivery to S3, Lambda and the Glue schema source.
func WireFirehoseDelivery(byName map[string]service.Registerable) {
	wireFirehoseDelivery(byName["Firehose"], byName["S3"], byName["Lambda"])
	wireFirehoseGlue(byName["Firehose"], byName["Glue"])
}

// WireBackupResources wires Backup resource adapters and S3 validation.
func WireBackupResources(byName map[string]service.Registerable) {
	wireBackupResources(byName)
}

// WireBackupStacks wires Backup stack restore to CloudFormation.
func WireBackupStacks(backupReg, cfnReg service.Registerable) {
	wireBackupStacks(backupReg, cfnReg)
}

// WireBudgets wires Budgets to Cost Explorer spend, notifications and actions.
func WireBudgets(byName map[string]service.Registerable) {
	wireBudgets(byName)
}

// WireCostMetering wires Cost Explorer usage metering from service backends.
func WireCostMetering(byName map[string]service.Registerable, resourceLevel bool) {
	wireCostMetering(byName, resourceLevel)
}
