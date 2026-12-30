package cognitoidp

import (
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
)

const (
	claimName    = "name"
	claimAddress = "address"
)

const googlePeopleBase = "https://people.googleapis.com/v1/people/me?personFields="

// googlePeopleFields are the People API fields a Google attribute mapping can read, with the standard claim each fills.
var googlePeopleFields = map[string]string{ //nolint:gochecknoglobals // immutable People API field table
	"names": claimName, "emailAddresses": "email", "photos": "picture", "phoneNumbers": "phone_number",
	"genders": "gender", "birthdays": "birthdate", "addresses": claimAddress, "locales": "locale",
	"nicknames": "nickname", "urls": "profile",
}

// googlePersonFields returns the People API fields the attribute mapping reads, sorted.
func googlePersonFields(mapping map[string]string) []string {
	set := map[string]struct{}{}

	for _, v := range mapping {
		if _, ok := googlePeopleFields[v]; ok {
			set[v] = struct{}{}
		}
	}

	return slices.Sorted(maps.Keys(set))
}

// selectGoogleFields requests the mapped People API fields from the (default or explicit) attributes endpoint.
func (c *oidcConfig) selectGoogleFields(idp *IdentityProvider) {
	if c.providerType != providerTypeGoogle || idp.ProviderDetails[detailAddAttributes] == valueFalse {
		return
	}

	fields := googlePersonFields(idp.AttributeMapping)
	if len(fields) == 0 {
		return
	}

	u, err := url.Parse(c.peopleURL)
	if err != nil {
		return
	}

	q := u.Query()
	have := slices.DeleteFunc(strings.Split(q.Get("personFields"), ","), func(s string) bool { return s == "" })
	q.Set("personFields", strings.Join(slices.Compact(slices.Sorted(slices.Values(append(have, fields...)))), ","))
	u.RawQuery = q.Encode()
	c.attributesURL = u.String()
}

// flattenPeople turns a People API person into claims keyed by People field name and by the standard claim.
func flattenPeople(person map[string]any) map[string]any {
	out := map[string]any{}

	for field, claim := range googlePeopleFields {
		v := primaryPeopleValue(person[field], field)
		if v == "" {
			continue
		}

		out[field] = v
		out[claim] = v
	}

	if name := primaryEntry(person["names"]); name != nil {
		setStr(out, "given_name", name["givenName"])
		setStr(out, "family_name", name["familyName"])
	}

	return out
}

func setStr(m map[string]any, k string, v any) {
	if s := claimString(v); s != "" {
		m[k] = s
	}
}

// primaryEntry returns the entry marked metadata.primary, else the first.
func primaryEntry(raw any) map[string]any {
	list, _ := raw.([]any)

	var first map[string]any

	for _, e := range list {
		m, ok := e.(map[string]any)
		if !ok {
			continue
		}

		if first == nil {
			first = m
		}

		if md, _ := m["metadata"].(map[string]any); md != nil && md["primary"] == true {
			return m
		}
	}

	return first
}

func primaryPeopleValue(raw any, field string) string {
	e := primaryEntry(raw)
	if e == nil {
		return ""
	}

	switch field {
	case "names":
		return claimString(e["displayName"])
	case "photos", "urls":
		return claimString(e["url"])
	case "addresses":
		return claimString(e["formattedValue"])
	case "birthdays":
		d, _ := e["date"].(map[string]any)

		return formatPeopleDate(d)
	default:
		return claimString(e["value"])
	}
}

// formatPeopleDate renders a People API date as YYYY-MM-DD, "" when year, month or day is missing.
func formatPeopleDate(d map[string]any) string {
	y, m, day := intOf(d["year"]), intOf(d["month"]), intOf(d["day"])
	if y == 0 || m == 0 || day == 0 {
		return ""
	}

	return fmt.Sprintf("%04d-%02d-%02d", y, m, day)
}

func intOf(v any) int {
	f, _ := v.(float64)

	return int(f)
}

// overlayPeople keeps the ID token's standard claims and adds the People API ones it lacks.
func overlayPeople(claims, flat map[string]any) map[string]any {
	for k := range flat {
		if _, isField := googlePeopleFields[k]; isField {
			continue
		}

		if _, has := claims[k]; has {
			delete(flat, k)
		}
	}

	return flat
}
