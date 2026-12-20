package cognitoidp

import (
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/totp"
)

// GenerateTOTPCode computes the RFC 6238 TOTP code for a base32 secret at t, the way a real
// authenticator app would; exported so SDK-driven tests can answer MFA challenges.
func GenerateTOTPCode(secretBase32 string, t time.Time) (string, error) {
	return totp.Generate(secretBase32, t)
}

func verifyTOTPCode(secretBase32, code string, t time.Time) bool {
	return totp.Verify(secretBase32, code, t)
}
