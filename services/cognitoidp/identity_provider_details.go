package cognitoidp

import (
	"encoding/base64"
	"maps"
)

const (
	detailAddAttributes = "attributes_url_add_attributes"
	detailTokenMethod   = "token_request_method"
	detailEncrypted     = "EncryptedResponses"
	valueTrue           = "true"
	valueFalse          = "false"
	valuePOST           = "POST"
)

// describedProviderDetails is ProviderDetails as the Describe/Create/Update responses show it: the
// keys Cognito derives for the IdP type are filled in (api_op_CreateIdentityProvider.go, types.IdentityProviderType).
func (h *Handler) describedProviderDetails(idp *IdentityProvider) idpProviderDetails {
	out := maps.Clone(idp.ProviderDetails)
	if out == nil {
		out = map[string]string{}
	}

	fill := func(k, v string) {
		if _, ok := out[k]; !ok && v != "" {
			out[k] = v
		}
	}

	switch idp.ProviderType {
	case providerTypeOID:
		fill(detailAddAttributes, valueFalse)
	case providerTypeAmazon:
		d := socialProviders[providerTypeAmazon]
		fill(detailAttributes, d.attributes)
		fill(detailAddAttributes, valueFalse)
		fill(detailAuthorize, d.authorize)
		fill(detailTokenMethod, valuePOST)
		fill(detailToken, d.codeURL)
	case providerTypeGoogle:
		d := socialProviders[providerTypeGoogle]
		fill(detailAttributes, "https://people.googleapis.com/v1/people/me?personFields=")
		fill(detailAddAttributes, valueTrue)
		fill(detailAuthorize, d.authorize)
		fill(detailIssuer, d.issuer)
		fill(detailTokenMethod, valuePOST)
		fill(detailToken, d.codeURL)
	case providerTypeApple:
		d := socialProviders[providerTypeApple]
		delete(out, detailApplePrivateKey)
		fill(detailAddAttributes, valueFalse)
		fill(detailAuthorize, d.authorize)
		fill(detailIssuer, d.issuer)
		fill(detailTokenMethod, valuePOST)
		fill(detailToken, d.codeURL)
	case providerTypeFacebook:
		fill(detailAPIVersion, facebookAPIVersion)
		ver := out[detailAPIVersion]
		authorize, token, _ := facebookEndpoints(ver)
		fill(detailAttributes, facebookGraphHost+ver+"/me?fields=")
		fill(detailAddAttributes, valueTrue)
		fill(detailAuthorize, authorize)
		fill(detailTokenMethod, "GET")
		fill(detailToken, token)
	case providerTypeSAML:
		h.describeSAMLDetails(idp, out)
	}

	return out
}

func (h *Handler) describeSAMLDetails(idp *IdentityProvider, out map[string]string) {
	addMetadataBindings(idp.ProviderDetails[detailMetadataFile], out)

	if !detailTrue(idp.ProviderDetails, detailEncrypted) {
		return
	}

	if sp, err := h.Backend.spIdentity(idp.UserPoolID); err == nil {
		out["ActiveEncryptionCertificate"] = base64.StdEncoding.EncodeToString(sp.certDER)
	}
}

func addMetadataBindings(raw string, out map[string]string) {
	if raw == "" {
		return
	}

	md, err := parseSAMLMetadata([]byte(raw))
	if err != nil {
		return
	}

	if md.ssoRedirect != "" {
		out["SSORedirectBindingURI"] = md.ssoRedirect
	}

	if md.sloRedirect != "" {
		out["SLORedirectBindingURI"] = md.sloRedirect
	}
}
