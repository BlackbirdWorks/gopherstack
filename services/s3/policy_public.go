package s3

import (
	"encoding/json/v2"
	"net"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// Public-policy definition: S3 user guide "The meaning of public" (bucket
// policies), https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-control-block-public-access.html
// "When evaluating a bucket policy, Amazon S3 begins by assuming that the policy
// is public. It then evaluates the policy to determine whether it qualifies as
// non-public." Only Allow statements grant access, so Deny never makes a policy public.

const minPublicIPv4Prefix, minPublicIPv6Prefix, ipv4Bits = 8, 32, 32

func restrictingConditionKeys() map[string]bool {
	return map[string]bool{
		"aws:sourcearn":             true,
		"aws:sourcevpc":             true,
		"aws:sourcevpce":            true,
		"aws:sourceowner":           true,
		"aws:sourceaccount":         true,
		"aws:userid":                true,
		"aws:sourceip":              true,
		"aws:principalorgid":        true,
		"s3:dataaccesspointarn":     true,
		"s3:dataaccesspointaccount": true,
	}
}

// policyIsPublic reports whether any Allow statement grants to a public principal
// without a restricting condition.
func policyIsPublic(policyJSON string) bool {
	var doc bucketPolicyDocument
	if err := json.Unmarshal([]byte(arn.Canonical(policyJSON)), &doc, jsonx.V1()); err != nil {
		return false
	}

	return doc.isPublic()
}

func (d *bucketPolicyDocument) isPublic() bool {
	for i := range d.Statement {
		st := &d.Statement[i]
		if strings.EqualFold(st.Effect, "allow") && principalIsWildcard(st.Principal) &&
			!conditionRestrictsPublic(st.Condition) {
			return true
		}
	}

	return false
}

// conditionRestrictsPublic reports whether cond limits a wildcard-principal
// Allow to fixed values of one of the keys S3 treats as restricting.
func conditionRestrictsPublic(cond map[string]map[string]any) bool {
	keys := restrictingConditionKeys()

	for op, kvs := range cond {
		if !positiveMatchOperator(op) {
			continue
		}

		for k, v := range kvs {
			lk := strings.ToLower(k)
			if keys[lk] && fixedRestrictingValues(lk, anyStringList(v)) {
				return true
			}
		}
	}

	return false
}

func positiveMatchOperator(op string) bool {
	lop := strings.ToLower(op)
	if strings.HasSuffix(lop, "ifexists") {
		return false
	}

	qualifier, base, qualified := strings.Cut(lop, ":")
	if !qualified {
		base = lop
	} else if qualifier == "forallvalues" {
		return false
	}

	switch base {
	case "stringequals", "stringequalsignorecase", "stringlike", "arnequals", "arnlike", "ipaddress":
		return true
	}

	return false
}

func anyStringList(v any) []string {
	switch val := v.(type) {
	case string:
		return []string{val}
	case []any:
		out := make([]string, 0, len(val))
		for _, item := range val {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}

		return out
	}

	return nil
}

func fixedRestrictingValues(key string, vals []string) bool {
	if len(vals) == 0 {
		return false
	}

	for _, v := range vals {
		switch key {
		case "aws:sourceip":
			if !narrowEnoughIP(v) {
				return false
			}
		case "s3:dataaccesspointarn":
			if !fixedAccessPointARN(v) {
				return false
			}
		default:
			if v == "" || strings.ContainsAny(v, "*?") || strings.Contains(v, "${") {
				return false
			}
		}
	}

	return true
}

// fixedAccessPointARN allows a wildcard only in the access point name.
func fixedAccessPointARN(v string) bool {
	prefix, name, ok := strings.Cut(v, "accesspoint/")
	if !ok {
		return !strings.ContainsAny(v, "*?") && !strings.Contains(v, "${")
	}

	return !strings.ContainsAny(prefix, "*?") && !strings.Contains(v, "${") && name != ""
}

func narrowEnoughIP(v string) bool {
	if !strings.Contains(v, "/") {
		return net.ParseIP(v) != nil
	}

	_, ipNet, err := net.ParseCIDR(v)
	if err != nil {
		return false
	}

	if isPrivateRange(ipNet) {
		return true
	}

	ones, bits := ipNet.Mask.Size()
	if bits == ipv4Bits {
		return ones >= minPublicIPv4Prefix
	}

	return ones >= minPublicIPv6Prefix
}

func isPrivateRange(n *net.IPNet) bool {
	for _, cidr := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"} {
		_, priv, _ := net.ParseCIDR(cidr)
		po, _ := priv.Mask.Size()
		no, _ := n.Mask.Size()

		if priv.Contains(n.IP) && no >= po {
			return true
		}
	}

	return false
}
