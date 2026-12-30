package opensearch

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

const (
	bearerPrefix   = "Bearer "
	defaultJWTSub  = "sub"
	jwtRolesSplit  = ","
	pemKeyBlockEnd = "PUBLIC KEY"
)

// parseJWTPublicKey reads a PKIX public key given as PEM or as bare base64 DER.
func parseJWTPublicKey(raw string) (any, error) {
	raw = strings.TrimSpace(raw)

	var der []byte

	if block, _ := pem.Decode([]byte(raw)); block != nil && strings.HasSuffix(block.Type, pemKeyBlockEnd) {
		der = block.Bytes
	} else {
		dec, err := base64.StdEncoding.DecodeString(strings.Join(strings.Fields(raw), ""))
		if err != nil {
			return nil, fmt.Errorf("jwt public key: %w", err)
		}

		der = dec
	}

	return x509.ParsePKIXPublicKey(der)
}

// jwtMethodsFor limits accepted algorithms to the key's family so an HMAC token cannot be verified with a public key.
func jwtMethodsFor(key any) []string {
	switch key.(type) {
	case *rsa.PublicKey:
		return []string{"RS256", "RS384", "RS512", "PS256", "PS384", "PS512"}
	case *ecdsa.PublicKey:
		return []string{"ES256", "ES384", "ES512"}
	case ed25519.PublicKey:
		return []string{"EdDSA"}
	}

	return nil
}

func jwtClaimString(claims jwt.MapClaims, key string) string {
	if v, ok := claims[key].(string); ok {
		return v
	}

	return ""
}

func jwtClaimRoles(claims jwt.MapClaims, key string) []string {
	switch v := claims[key].(type) {
	case string:
		var out []string

		for r := range strings.SplitSeq(v, jwtRolesSplit) {
			if r = strings.TrimSpace(r); r != "" {
				out = append(out, r)
			}
		}

		return out
	case []any:
		var out []string

		for _, e := range v {
			if s, ok := e.(string); ok && s != "" {
				out = append(out, s)
			}
		}

		return out
	}

	return nil
}

// jwtPrincipal verifies a bearer token against the domain's configured public key. The JwksUrl form
// needs a key server the emulator does not reach, so such tokens are rejected.
func jwtPrincipal(r *http.Request, opts *JWTOptions) (SecurityPrincipal, bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
	if !ok || opts == nil || !opts.Enabled || opts.PublicKey == "" {
		return SecurityPrincipal{}, false
	}

	key, err := parseJWTPublicKey(opts.PublicKey)
	if err != nil {
		return SecurityPrincipal{}, false
	}

	methods := jwtMethodsFor(key)
	if methods == nil {
		return SecurityPrincipal{}, false
	}

	claims := jwt.MapClaims{}
	parsed, err := jwt.NewParser(jwt.WithValidMethods(methods)).ParseWithClaims(
		strings.TrimSpace(token), claims, func(*jwt.Token) (any, error) { return key, nil },
	)

	if err != nil || !parsed.Valid {
		return SecurityPrincipal{}, false
	}

	subjectKey := opts.SubjectKey
	if subjectKey == "" {
		subjectKey = defaultJWTSub
	}

	name := jwtClaimString(claims, subjectKey)
	if name == "" {
		return SecurityPrincipal{}, false
	}

	return SecurityPrincipal{Name: name, BackendRoles: jwtClaimRoles(claims, opts.RolesKey)}, true
}
