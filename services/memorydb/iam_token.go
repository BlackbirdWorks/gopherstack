package memorydb

import (
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/strs"
)

const (
	iamTokenMaxExpires = 15 * time.Minute
	iamTokenSkew       = 5 * time.Minute
	iamTokenDateLayout = "20060102T150405Z"
	iamCredentialParts = 5
	iamSigningService  = "memorydb"
)

var iamSignatureRE = regexp.MustCompile(`^[0-9a-f]{64}$`)

// iamTokenValid checks the shape and freshness of a MemoryDB IAM auth token (a SigV4 presigned
// "<cluster>/?Action=connect&User=<user>" URL). The signature is not verified against a secret key.
func iamTokenValid(token, cluster, user, region string, now time.Time) bool {
	if !strings.Contains(token, "://") {
		token = "http://" + token
	}

	u, err := url.Parse(token)
	if err != nil || !strs.Equal(u.Hostname(), cluster) || (u.Path != "/" && u.Path != "") {
		return false
	}

	q := u.Query()
	if q.Get("Action") != "connect" || !strs.Equal(q.Get("User"), user) ||
		q.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" || !iamSignatureRE.MatchString(q.Get("X-Amz-Signature")) {
		return false
	}

	if !strings.Contains(";"+q.Get("X-Amz-SignedHeaders")+";", ";host;") {
		return false
	}

	return iamCredentialValid(q.Get("X-Amz-Credential"), region) &&
		iamTokenFresh(q.Get("X-Amz-Date"), q.Get("X-Amz-Expires"), now)
}

func iamCredentialValid(cred, region string) bool {
	parts := strings.Split(cred, "/")

	return len(parts) == iamCredentialParts && parts[0] != "" && parts[2] == region &&
		parts[3] == iamSigningService && parts[4] == "aws4_request"
}

func iamTokenFresh(date, expires string, now time.Time) bool {
	signed, err := time.Parse(iamTokenDateLayout, date)
	if err != nil {
		return false
	}

	secs, err := strconv.Atoi(expires)
	ttl := time.Duration(secs) * time.Second

	if err != nil || ttl <= 0 || ttl > iamTokenMaxExpires {
		return false
	}

	return !now.After(signed.Add(ttl)) && !signed.After(now.Add(iamTokenSkew))
}
