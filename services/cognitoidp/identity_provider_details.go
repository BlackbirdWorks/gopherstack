package cognitoidp

import (
	"context"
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
func (h *Handler) describedProviderDetails(ctx context.Context, idp *IdentityProvider) idpProviderDetails {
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
		discoverOIDCDetails(ctx, out)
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
		h.describeSAMLDetails(ctx, idp, out)
	}

	return out
}

// discoverOIDCDetails fills the endpoints a generic OIDC provider leaves unset from its issuer's discovery
// document; explicit endpoints are kept and a failed discovery adds nothing.
func discoverOIDCDetails(ctx context.Context, out map[string]string) {
	cfg := &oidcConfig{
		issuer: out[detailIssuer], authorizeURL: out[detailAuthorize], tokenURL: out[detailToken],
		attributesURL: out[detailAttributes], jwksURI: out[detailJWKS],
	}

	if cfg.issuer == "" ||
		(cfg.authorizeURL != "" && cfg.tokenURL != "" && cfg.attributesURL != "" && cfg.jwksURI != "") {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, idpHTTPTimeout)
	defer cancel()

	if cfg.discover(ctx) != nil {
		return
	}

	for k, v := range map[string]string{
		detailAuthorize: cfg.authorizeURL, detailToken: cfg.tokenURL,
		detailAttributes: cfg.attributesURL, detailJWKS: cfg.jwksURI,
	} {
		if _, ok := out[k]; !ok && v != "" {
			out[k] = v
		}
	}
}

func (h *Handler) describeSAMLDetails(ctx context.Context, idp *IdentityProvider, out map[string]string) {
	addMetadataBindings(ctx, idp.ProviderDetails, out)

	if !detailTrue(idp.ProviderDetails, detailEncrypted) {
		return
	}

	if sp, err := h.Backend.spIdentity(idp.UserPoolID); err == nil {
		out["ActiveEncryptionCertificate"] = base64.StdEncoding.EncodeToString(sp.certDER)
	}
}

func addMetadataBindings(ctx context.Context, details, out map[string]string) {
	if details[detailMetadataFile] == "" && details[detailMetadataURL] == "" {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, idpHTTPTimeout)
	defer cancel()

	md, err := loadSAMLMetadata(ctx, details)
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
