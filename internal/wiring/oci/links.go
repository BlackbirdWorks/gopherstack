package oci

import (
	"context"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ocioke "github.com/blackbirdworks/gopherstack/services/ocicontainerengine"
	ocicorebackend "github.com/blackbirdworks/gopherstack/services/ocicore"
	ocidatabase "github.com/blackbirdworks/gopherstack/services/ocidatabase"
	ocifunctionsbackend "github.com/blackbirdworks/gopherstack/services/ocifunctions"
	ociidentitybackend "github.com/blackbirdworks/gopherstack/services/ociidentity"
	ocimysqlbackend "github.com/blackbirdworks/gopherstack/services/ocimysql"
	ocinotificationsbackend "github.com/blackbirdworks/gopherstack/services/ocinotifications"
	ociobjectstoragebackend "github.com/blackbirdworks/gopherstack/services/ociobjectstorage"
	ociqueuebackend "github.com/blackbirdworks/gopherstack/services/ociqueue"
	ocistreamingbackend "github.com/blackbirdworks/gopherstack/services/ocistreaming"
	ocivaultbackend "github.com/blackbirdworks/gopherstack/services/ocivault"
)

// wireOCIStreamingVault lets OCI Streaming validate customEncryptionKey references against OCI Vault keys.
func wireOCIStreamingVault(byName map[string]service.Registerable) {
	streamingH, sok := byName["OCIStreaming"].(*ocistreamingbackend.Handler)
	vaultH, vok := byName["OCIVault"].(*ocivaultbackend.Handler)

	if sok && vok {
		streamingH.Backend.SetKeyChecker(vaultH.Backend.KeyState)
	}

	if osH, ook := byName["OCIObjectStorage"].(*ociobjectstoragebackend.Handler); ook && vok {
		osH.Backend.SetKeyChecker(vaultH.Backend.KeyState)
		vaultH.Backend.SetBlobStore(osH.Backend)
	}

	if dbH, dok := byName["OCIDatabase"].(*ocidatabase.Handler); dok && vok {
		vaultH.Backend.SetAdbTarget(dbH.Backend)
	}

	if coreH, cok := byName["OCICore"].(*ocicorebackend.Handler); cok && vok {
		vaultH.Backend.SetSubnetResolver(func(id string) (string, bool) {
			ref, found := coreH.Backend.LookupSubnet(id)

			return ref.CidrBlock, found
		})
	}

	if fnH, fok := byName["OCIFunctions"].(*ocifunctionsbackend.Handler); fok && vok {
		vaultH.Backend.SetFunctionInvoker(func(ctx context.Context, fnID string, body []byte) error {
			out, err := fnH.Backend.Invoke(ctx, fnID, ocifunctionsbackend.InvokeIn{Body: body})
			if err != nil {
				return err
			}

			if out.Status >= http.StatusMultipleChoices {
				return fmt.Errorf("%w: status %d", ocivaultbackend.ErrFunctionFailed, out.Status)
			}

			return nil
		})
	}
}

// wireOCIQueueNotifications lets OCI Queue validate customEncryptionKeyId against OCI Vault keys and lets OCI
// Notifications invoke OCI Functions for ORACLE_FUNCTIONS subscriptions.
func wireOCIQueueNotifications(byName map[string]service.Registerable) {
	if queueH, ok := byName["OCIQueue"].(*ociqueuebackend.Handler); ok {
		if vaultH, found := byName["OCIVault"].(*ocivaultbackend.Handler); found {
			queueH.Backend.SetKeyChecker(vaultH.Backend.KeyState)
		}
	}

	if notifyH, ok := byName["OCINotifications"].(*ocinotificationsbackend.Handler); ok {
		if fnH, found := byName["OCIFunctions"].(*ocifunctionsbackend.Handler); found {
			notifyH.Backend.SetFunctionInvoker(
				func(ctx context.Context, fnID string, h http.Header, body []byte) error {
					_, err := fnH.Backend.Invoke(ctx, fnID, ocifunctionsbackend.InvokeIn{Header: h, Body: body})

					return err
				})
		}
	}
}

// wireOCIIdentityKeys lets API keys uploaded through OCI Identity authenticate requests to every OCI service.
func wireOCIIdentityKeys(byName map[string]service.Registerable) {
	identityH, ok := byName["OCIIdentity"].(*ociidentitybackend.Handler)
	if !ok {
		return
	}

	if h, found := byName["OCIObjectStorage"].(*ociobjectstoragebackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
		identityH.Backend.AddCompartmentUsage(h.Backend.HoldsInCompartment)
	}

	if h, found := byName["OCIVault"].(*ocivaultbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIStreaming"].(*ocistreamingbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTokenVerifier(func(user, token string) bool {
			_, valid := identityH.Backend.VerifyAuthToken(user, token)

			return valid
		})
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
		identityH.Backend.AddCompartmentUsage(h.Backend.HoldsInCompartment)
	}

	if h, found := byName["OCIFunctions"].(*ocifunctionsbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCICore"].(*ocicorebackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetCompartmentChecker(identityH.Backend.CompartmentActive)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIQueue"].(*ociqueuebackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCINotifications"].(*ocinotificationsbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIContainerEngine"].(*ocioke.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetCompartmentChecker(identityH.Backend.CompartmentActive)
		h.Backend.SetTagLookup(identityH.Backend.TagDefinition)
	}

	if h, found := byName["OCIMySQL"].(*ocimysqlbackend.Handler); found {
		h.Backend.Auth.Link(identityH.Backend.Auth)
		h.Backend.SetCompartmentChecker(identityH.Backend.CompartmentActive)
	}
}
