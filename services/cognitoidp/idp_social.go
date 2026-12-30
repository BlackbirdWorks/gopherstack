package cognitoidp

import (
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

const (
	providerTypeSAML     = "SAML"
	providerTypeGoogle   = "Google"
	providerTypeFacebook = "Facebook"
	providerTypeAmazon   = "LoginWithAmazon"
	providerTypeApple    = "SignInWithApple"

	detailApplePrivateKey = "private_key"
	detailAppleTeamID     = "team_id"
	detailAppleKeyID      = "key_id"

	formAppleUser      = "user"
	appleAudience      = "https://appleid.apple.com"
	appleSecretTTL     = 5 * time.Minute
	facebookAPIVersion = "v17.0"
	facebookGraphHost  = "https://graph.facebook.com/"
)

type socialDefaults struct {
	issuer, authorize, codeURL, attributes, jwks, scopes, subject string
	idToken                                                       bool
}

var socialProviders = map[string]socialDefaults{ //nolint:gochecknoglobals // immutable provider endpoint table
	providerTypeGoogle: {
		issuer: "https://accounts.google.com", authorize: "https://accounts.google.com/o/oauth2/v2/auth",
		codeURL: "https://www.googleapis.com/oauth2/v4/token", jwks: "https://www.googleapis.com/oauth2/v3/certs",
		scopes: "openid email profile", subject: claimSub, idToken: true,
	},
	providerTypeApple: {
		issuer: appleAudience, authorize: appleAudience + "/auth/authorize", codeURL: appleAudience + "/auth/token",
		jwks: appleAudience + "/auth/keys", scopes: "email name", subject: claimSub, idToken: true,
	},
	providerTypeFacebook: {
		authorize:  "https://www.facebook.com/" + facebookAPIVersion + "/dialog/oauth",
		codeURL:    facebookGraphHost + facebookAPIVersion + "/oauth/access_token",
		attributes: facebookGraphHost + facebookAPIVersion + "/me?fields=id,name,email",
		scopes:     "public_profile,email", subject: "id",
	},
	providerTypeAmazon: {
		authorize: "https://www.amazon.com/ap/oa", codeURL: "https://api.amazon.com/auth/o2/token",
		attributes: "https://api.amazon.com/user/profile", scopes: "profile", subject: "user_id",
	},
}

// facebookEndpoints returns the endpoints of a Facebook Graph API version.
func facebookEndpoints(ver string) (string, string, string) {
	return "https://www.facebook.com/" + ver + "/dialog/oauth",
		facebookGraphHost + ver + "/oauth/access_token",
		facebookGraphHost + ver + "/me?fields=id,name,email"
}

// applySocialDefaults fills the well-known endpoints of Google/Apple/Facebook/Amazon; explicit ProviderDetails win.
func applySocialDefaults(cfg *oidcConfig) {
	d, ok := socialProviders[cfg.providerType]
	if !ok {
		return
	}

	fill := func(dst *string, v string) {
		if *dst == "" {
			*dst = v
		}
	}

	fill(&cfg.issuer, d.issuer)
	fill(&cfg.authorizeURL, d.authorize)
	fill(&cfg.tokenURL, d.codeURL)
	fill(&cfg.attributesURL, d.attributes)
	fill(&cfg.jwksURI, d.jwks)
	fill(&cfg.scopes, d.scopes)

	cfg.subjectClaim = d.subject
	cfg.hasIDToken = d.idToken
}

// clientSecret returns the static secret, or for Sign in with Apple a freshly signed ES256 client-secret JWT.
func (c *oidcConfig) clientSecret() (string, error) {
	if c.providerType != providerTypeApple || c.appleKeyPEM == "" {
		return c.secret, nil
	}

	block, _ := pem.Decode([]byte(c.appleKeyPEM))
	if block == nil {
		return "", idpErrorf("private_key is not valid PEM")
	}

	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return "", idpErrorf("private_key is not a PKCS8 key: %v", err)
	}

	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return "", idpErrorf("private_key is not an EC key")
	}

	now := time.Now()
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iss": c.appleTeamID, "iat": now.Unix(), "exp": now.Add(appleSecretTTL).Unix(),
		"aud": appleAudience, "sub": c.clientID,
	})
	tok.Header["kid"] = c.appleKeyID

	signed, err := tok.SignedString(key)
	if err != nil {
		return "", idpErrorf("signing client secret: %v", err)
	}

	return signed, nil
}

type appleUserField struct {
	Name struct {
		FirstName string `json:"firstName"`
		LastName  string `json:"lastName"`
	} `json:"name"`
	Email string `json:"email"`
}

// mergeAppleUser fills claims the id_token lacks from the one-time `user` form field Apple posts on first sign-in.
// The unsigned field never supplies identityClaim, the claim that selects the signed-in user.
func mergeAppleUser(claims map[string]any, raw, identityClaim string) {
	var u appleUserField
	if raw == "" || json.Unmarshal([]byte(raw), &u, jsonx.V1()) != nil {
		return
	}

	set := func(k, v string) {
		if _, has := claims[k]; !has && v != "" && k != identityClaim {
			claims[k] = v
		}
	}

	set("given_name", u.Name.FirstName)
	set("family_name", u.Name.LastName)
	set("name", strings.TrimSpace(u.Name.FirstName+" "+u.Name.LastName))
	set("email", u.Email)
}

// selectAttributeFields makes a Facebook userinfo request ask for the IdP attributes the mapping reads,
// as attributes_url_add_attributes=true documents (types.go IdentityProviderType.ProviderDetails).
func (c *oidcConfig) selectAttributeFields(idp *IdentityProvider) {
	if c.providerType != providerTypeFacebook || c.attributesURL == "" ||
		idp.ProviderDetails[detailAddAttributes] == valueFalse {
		return
	}

	fields := map[string]struct{}{"id": {}}

	for _, v := range idp.AttributeMapping {
		if v != "" && v != claimSub {
			fields[v] = struct{}{}
		}
	}

	u, err := url.Parse(c.attributesURL)
	if err != nil {
		return
	}

	q := u.Query()
	q.Set("fields", strings.Join(slices.Sorted(maps.Keys(fields)), ","))
	u.RawQuery = q.Encode()
	c.attributesURL = u.String()
}
