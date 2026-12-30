package iot

import (
	"context"
	"errors"
	"net/url"
	"strings"
)

// ErrCustomAuthDenied is returned when a custom authorizer does not authorize an HTTP request.
var ErrCustomAuthDenied = errors.New("custom authorizer denied the request")

// AuthorizeHTTPPublish runs the named custom authorizer for an HTTP Publish and checks that its policy
// documents allow iot:Publish on the topic. Headers are keyed in lower case.
func (b *InMemoryBackend) AuthorizeHTTPPublish(
	ctx context.Context, name string, headers map[string]string, rawQuery, topic string,
) error {
	auth, err := b.DescribeAuthorizer(name)
	if err != nil {
		return ErrCustomAuthDenied
	}

	params, err := url.ParseQuery(rawQuery)
	if err != nil {
		return ErrCustomAuthDenied
	}

	param := func(key string) string {
		if v := headers[strings.ToLower(key)]; v != "" {
			return v
		}

		return params.Get(key)
	}

	req := AuthorizerRequest{
		HTTP:           &AuthorizerHTTPContext{Headers: headers, QueryString: rawQuery},
		TokenSignature: param(authorizerSignatureParam),
	}

	if auth.TokenKeyName != "" {
		req.Token = param(auth.TokenKeyName)
	}

	res, err := b.InvokeAuthorizer(ctx, name, &req)
	if err != nil || !res.IsAuthenticated {
		return ErrCustomAuthDenied
	}

	if !b.authorizeDocs(res.PolicyDocuments, "", "iot:Publish", "topic/"+topic) {
		return ErrCustomAuthDenied
	}

	return nil
}
