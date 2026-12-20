---
service: marketplaceentitlementservice
sdk_module: aws-sdk-go-v2/service/marketplaceentitlementservice@v1.47.0
last_audit_commit: 17d1c1d89
last_audit_date: 2026-12-19
overall: A            # 2026-12-19: SDK-driven integration suite added (entitlements derived from ResolveCustomer). Authorization item closed: --enforce-iam evaluates identity policies on aws-marketplace:GetEntitlements and the denial is now a CBOR AccessDeniedException; product-owner binding has no source (no listing system, see structural_gaps).
ops:
  GetEntitlements: {wire: ok, errors: ok, state: ok, persist: ok, note: "filters CUSTOMER_IDENTIFIER, DIMENSION, CUSTOMER_AWS_ACCOUNT_ID, LICENSE_ARN (values of one key unioned, keys intersected; the two customer filters are mutually exclusive); MaxResults 1-100, default 25; Value is the IntegerValue/BooleanValue/DoubleValue/StringValue union; ExpirationDate omitted when unset"}
families:
  Protocol: {status: ok, note: "The pinned SDK speaks Smithy RPCv2 CBOR (POST /service/AWSMPEntitlementService/operation/GetEntitlements, ExpirationDate as CBOR tag 1); the legacy awsjson1.1 X-Amz-Target form is served too. Both run the same operation code."}
gaps: []
items_still_open: []
structural_gaps:
  - "No AWS Marketplace listing or contract system exists, so entitlement values and expiry dates cannot come from real buyer agreements."
deferred: []
leaks: {status: clean, note: "leak_main_test.go runs goleak over the package; there are no goroutines or timers."}
---

## Notes

SigV4 signing name `aws-marketplace`. The matcher accepts the `AWSMPEntitlementService.` target prefix or the RPCv2 CBOR service path; because it also matches a path it is not listed in `internal/routegates` TargetGates. Invalid filters, MaxResults and tokens are `InvalidParameterException` (400).

## Emulator choices where the vendor is silent

- Entitlements come from Marketplace Metering subscriptions (ResolveCustomer, Subscribe, license grants) on products declared through the seeding endpoints POST /_gopherstack/marketplace/*; there is no seller-side catalog beyond that.
- ThrottlingException and InternalServiceErrorException are never raised on their own: no limit or fault condition is published.

## Integration tests

SDK-driven against the real server in test/integration/marketplace_parity_test.go:

- `TestIntegration_Marketplace_ResolveCustomerEntitlements`

Under `--enforce-iam` the shared middleware previously answered rpc-v2-cbor services with an XML body the SDK could not decode; it now writes a CBOR `AccessDeniedException` (services/iam/access_denied_protocol_test.go).
