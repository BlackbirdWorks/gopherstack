package identity

import "github.com/blackbirdworks/gopherstack/pkgs/service"

// WireCognitoDelivery wires Cognito code delivery to SES, SNS and STS, and custom-sender code encryption to KMS.
func WireCognitoDelivery(byName map[string]service.Registerable) {
	wireCognitoMessageDelivery(byName["CognitoIDP"], byName["SES"], byName["SNS"], byName["STS"])
	wireCognitoCodeEncryption(byName["CognitoIDP"], byName["KMS"])
}

// WireSignin wires console sign-in authorization targets to Organizations.
func WireSignin(byName map[string]service.Registerable) {
	wireSignin(byName)
}

// WireSecurityHub wires Security Hub Scopes.AwsOrganizations to the Organizations OU tree.
func WireSecurityHub(byName map[string]service.Registerable) {
	wireSecurityHubOrganizations(byName)
}

// WireAWSKeyLookups wires customer-managed KMS key references on AWS services to KMS.
func WireAWSKeyLookups(byName map[string]service.Registerable) {
	wireAWSKeyLookups(byName)
}

// WireSSMAndKinesisKMS wires SSM to KMS and EventBridge, and Kinesis to KMS.
func WireSSMAndKinesisKMS(byName map[string]service.Registerable) {
	// Wire SSM → KMS for SecureString encryption with customer-managed keys.
	wireSSMKMS(byName["SSM"], byName["KMS"])

	// Wire SSM → EventBridge so parameter-policy notifications are actually emitted.
	wireSSMParameterPolicyNotifications(byName["SSM"], byName["EventBridge"])

	// Wire Kinesis → KMS so StartStreamEncryption validates KeyId against real key state.
	wireKinesisKMS(byName["Kinesis"], byName["KMS"])
}

// WireSecretsManager wires Secrets Manager rotation to Lambda and secret encryption to KMS.
func WireSecretsManager(byName map[string]service.Registerable) {
	// Wire Lambda invoker → SecretsManager rotation.
	wireSecretsManagerLambda(byName["SecretsManager"], byName["Lambda"])

	// Wire SecretsManager → KMS so secret values are encrypted/decrypted via
	// the real KMS backend instead of stored opaquely.
	wireSecretsManagerKMS(byName["SecretsManager"], byName["KMS"])

	wireSecretsManagerOrganizations(byName)
}

// WireIAMAndWorkloadIdentity wires IAM role lookups into STS and STS workload identity to IAM and ACM PCA.
func WireIAMAndWorkloadIdentity(byName map[string]service.Registerable) {
	// Wire IAM → STS for ExternalId validation and MaxSessionDuration enforcement.
	wireIAMToSTS(byName["IAM"], byName["STS"])
	wireWorkloadIdentity(byName)
}

// WireCognitoIdentity wires Cognito Identity to STS and Cognito IDP, and Verified Permissions to Cognito IDP keys.
func WireCognitoIdentity(byName map[string]service.Registerable) {
	wireCognitoIdentity(byName["CognitoIdentity"], byName["STS"], byName["CognitoIDP"])
	wireVerifiedPermissionsCognito(byName["VerifiedPermissions"], byName["CognitoIDP"])
}
