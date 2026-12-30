package cognitoidp

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

const (
	medEmail = "EMAIL"
)

func (h *Handler) handleJWKS(c *echo.Context) error {
	path := c.Request().URL.Path
	trimmed := strings.TrimPrefix(path, "/")
	parts := strings.Split(trimmed, "/")

	if len(parts) == 0 || parts[0] == "" {
		return c.JSON(http.StatusBadRequest, service.JSONErrorResponse{
			Type:    errInvalidParameterException,
			Message: "missing user pool ID in path",
		})
	}

	userPoolID := parts[0]
	if path == rootJWKSPath {
		userPoolID, _ = h.Backend.domainPoolID(c.Request().Host)
	}

	jwks, err := h.Backend.GetUserPoolJWKS(userPoolID)
	if err != nil {
		return c.JSON(http.StatusNotFound, service.JSONErrorResponse{
			Type:    ErrUserPoolNotFound.Error(),
			Message: err.Error(),
		})
	}

	data, marshalErr := jwksResponseJSON(*jwks)
	if marshalErr != nil {
		return c.JSON(http.StatusInternalServerError, service.JSONErrorResponse{
			Type:    "InternalFailure",
			Message: marshalErr.Error(),
		})
	}

	c.Response().Header().Set("Content-Type", "application/json")

	return c.JSONBlob(http.StatusOK, data)
}

// authResultFromTokenResult converts a TokenResult to an authResult. nil in (an unknown
// ChallengeName's empty AuthResult, routed through respondToChallengeRound's shared
// tokens-or-challenge shaping same as every other case) yields nil out, not a panic.
func authResultFromTokenResult(tokens *TokenResult) *authResult {
	if tokens == nil {
		return nil
	}

	return &authResult{
		AccessToken:  tokens.AccessToken,
		IDToken:      tokens.IDToken,
		RefreshToken: tokens.RefreshToken,
		TokenType:    authTypeBearer,
		ExpiresIn:    tokens.ExpiresIn,
	}
}

// authOutputFromResult converts an AuthResult to an authOutput.
func authOutputFromResult(result *AuthResult) *authOutput {
	if result.MFASession != "" {
		name := result.ChallengeName

		params := result.ChallengeParameters
		if params == nil {
			params = map[string]string{}
		}

		return &authOutput{
			ChallengeName:       &name,
			Session:             &result.MFASession,
			ChallengeParameters: params,
			AvailableChallenges: result.AvailableChallenges,
		}
	}

	return &authOutput{
		AuthenticationResult: authResultFromTokenResult(result.Tokens),
	}
}

// withNewDevice sets NewDeviceMetadata on a token result when the pool remembers devices and
// the sign-in did not present a registered device key.
func (h *Handler) withNewDevice(ar *authResult, deviceKey string) *authResult {
	if ar == nil || ar.AccessToken == "" {
		return ar
	}

	poolID, username, _, err := h.Backend.AccessTokenIdentity(ar.AccessToken)
	if err != nil {
		return ar
	}

	if nd := h.Backend.NewDeviceMetadataFor(poolID, username, deviceKey); nd != nil {
		ar.NewDeviceMetadata = &newDeviceMetadataType{DeviceGroupKey: nd.DeviceGroupKey, DeviceKey: nd.DeviceKey}
	}

	return ar
}

// withNewDeviceOutput applies withNewDevice to an InitiateAuth-style output.
func (h *Handler) withNewDeviceOutput(out *authOutput, deviceKey string) *authOutput {
	out.AuthenticationResult = h.withNewDevice(out.AuthenticationResult, deviceKey)

	return out
}

func (h *Handler) handleAdminConfirmSignUp(
	_ context.Context,
	in *adminConfirmSignUpInput,
) (*adminConfirmSignUpOutput, error) {
	if err := h.Backend.AdminConfirmSignUp(in.UserPoolID, in.Username, in.ClientMetadata); err != nil {
		return nil, err
	}

	return &adminConfirmSignUpOutput{}, nil
}

func (h *Handler) handleChangePassword(
	_ context.Context,
	in *changePasswordInput,
) (*changePasswordOutput, error) {
	if err := h.Backend.ChangePassword(in.AccessToken, in.PreviousPassword, in.ProposedPassword); err != nil {
		return nil, err
	}

	return &changePasswordOutput{}, nil
}

func (h *Handler) handleAdminResetUserPassword(
	ctx context.Context,
	in *adminResetUserPasswordInput,
) (*adminResetUserPasswordOutput, error) {
	code, err := h.Backend.AdminResetUserPasswordCode(in.UserPoolID, in.Username)
	if err != nil {
		return nil, err
	}

	message, subject, err := h.Backend.InvokeCustomMessageTriggerForUser(
		in.UserPoolID, adminClientID, in.Username, code, triggerSourceCustomMessageForgotPwd, in.ClientMetadata,
	)
	if err != nil {
		return nil, err
	}

	if err = h.deliverCode(ctx, in.UserPoolID, &MessageRequest{
		Username: in.Username, Code: code, Kind: MessageForgotPassword, Flow: FlowForgotPassword,
		CustomMessage: message, CustomSubject: subject, ClientMetadata: in.ClientMetadata,
	}, nil); err != nil {
		return nil, err
	}

	return &adminResetUserPasswordOutput{}, nil
}

// mfaChallengeCodeKey returns the ChallengeResponses key holding the user-supplied code for
// challengeName ("" for a challenge that isn't a code-based MFA challenge). Shared by
// RespondToAuthChallenge and AdminRespondToAuthChallenge, which accept the same two
// code-based MFA challenge names (EMAIL_OTP/SMS_OTP as USER_AUTH first factors have their
// own key lookup, firstFactorCodeKey in user_auth.go, since they route to a different
// backend continuation).
func mfaChallengeCodeKey(challengeName string) string {
	switch challengeName {
	case challengeSoftwareTokenMFA:
		return "SOFTWARE_TOKEN_MFA_CODE"
	case challengeSMSMFA:
		// SMS MFA: accept any numeric code (simulation — no real SMS gateway).
		return "SMS_MFA_CODE"
	default:
		return ""
	}
}

// respondToChallengeRound dispatches one RespondToAuthChallenge round to the backend by
// ChallengeName and returns a uniform AuthResult (tokens, or a further challenge) --
// shared by handleRespondToAuthChallengeAccurate and
// handleAdminRespondToAuthChallengeAccurate, which behave identically given a session
// token, exactly like RespondToMFAChallenge/RespondToNewPasswordRequired/
// RespondToSRPChallenge already did before USER_AUTH was added (gopherstack-5f20).
func (h *Handler) respondToChallengeRound(
	clientID, session, challengeName string, challengeResponses map[string]string, cm map[string]string,
) (*AuthResult, error) {
	switch challengeName {
	case challengeSoftwareTokenMFA, challengeSMSMFA:
		code := challengeResponses[mfaChallengeCodeKey(challengeName)]

		tokens, err := h.Backend.RespondToMFAChallenge(clientID, session, code, cm)
		if err != nil {
			return nil, err
		}

		return &AuthResult{Tokens: tokens}, nil

	case challengeMFASetup:
		tokens, err := h.Backend.RespondToMFASetupChallenge(clientID, session, cm)
		if err != nil {
			return nil, err
		}

		return &AuthResult{Tokens: tokens}, nil

	case challengeNewPasswordRequired:
		tokens, err := h.Backend.RespondToNewPasswordRequired(
			clientID, session, challengeResponses["NEW_PASSWORD"], cm,
		)
		if err != nil {
			return nil, err
		}

		return &AuthResult{Tokens: tokens}, nil

	case challengePasswordVerifier:
		return h.Backend.RespondToSRPChallenge(clientID, session, challengeResponses, cm)

	case challengeDeviceSRPAuth:
		return h.Backend.RespondToDeviceSRPChallenge(clientID, session, challengeResponses)

	case challengeDevicePasswordVerifer:
		return h.Backend.RespondToDevicePasswordVerifier(clientID, session, challengeResponses, cm)

	case challengeCustomChallenge:
		return h.Backend.RespondToCustomAuthChallenge(clientID, session, challengeResponses["ANSWER"], cm)

	case challengeSelectChallenge:
		return h.Backend.RespondToSelectChallenge(clientID, session, challengeResponses["ANSWER"])

	case authFactorPassword, challengeEmailOTP, authFactorSMSOTP, authFactorWebAuthn:
		return h.Backend.RespondToFirstFactorChallenge(clientID, session, challengeResponses, cm)

	default:
		return &AuthResult{}, nil
	}
}

func (h *Handler) handleRespondToAuthChallengeAccurate(
	_ context.Context,
	in *respondToAuthChallengeAccurateInput,
) (*respondToAuthChallengeAccurateOutput, error) {
	result, err := h.respondToChallengeRound(
		in.ClientID, in.Session, in.ChallengeName, in.ChallengeResponses, in.ClientMetadata,
	)
	if err != nil {
		return nil, err
	}

	out := respondToAuthChallengeOutputFromResult(result)
	out.AuthenticationResult = h.withNewDevice(out.AuthenticationResult, in.ChallengeResponses[deviceKeyParam])

	return out, nil
}

// respondToAuthChallengeOutputFromResult converts an AuthResult from a CUSTOM_AUTH
// round into a respondToAuthChallengeAccurateOutput: either completed tokens, or
// another pending challenge (same MFASession/ChallengeName/ChallengeParameters shape
// authOutputFromResult uses for InitiateAuth, since CUSTOM_AUTH is the only flow whose
// RespondToAuthChallenge can itself return a further challenge rather than always
// terminating in tokens or an error).
func respondToAuthChallengeOutputFromResult(result *AuthResult) *respondToAuthChallengeAccurateOutput {
	if result.MFASession != "" {
		params := result.ChallengeParameters
		if params == nil {
			params = map[string]string{}
		}

		return &respondToAuthChallengeAccurateOutput{
			ChallengeName:       result.ChallengeName,
			Session:             result.MFASession,
			ChallengeParameters: params,
		}
	}

	return &respondToAuthChallengeAccurateOutput{
		AuthenticationResult: authResultFromTokenResult(result.Tokens),
	}
}

func (h *Handler) handleAdminRespondToAuthChallengeAccurate(
	_ context.Context,
	in *adminRespondToAuthChallengeInput,
) (*adminRespondToAuthChallengeOutput, error) {
	result, err := h.respondToChallengeRound(
		in.ClientID, in.Session, in.ChallengeName, in.ChallengeResponses, in.ClientMetadata,
	)
	if err != nil {
		return nil, err
	}

	out := adminChallengeOutputFromResult(result)
	out.AuthenticationResult = h.withNewDevice(out.AuthenticationResult, in.ChallengeResponses[deviceKeyParam])

	return out, nil
}

// adminChallengeOutputFromResult converts an AuthResult into an
// adminRespondToAuthChallengeOutput: either completed tokens, or another pending
// challenge. Mirrors respondToAuthChallengeOutputFromResult for the admin output type.
func adminChallengeOutputFromResult(result *AuthResult) *adminRespondToAuthChallengeOutput {
	if result.MFASession != "" {
		params := result.ChallengeParameters
		if params == nil {
			params = map[string]string{}
		}

		return &adminRespondToAuthChallengeOutput{
			ChallengeName:       result.ChallengeName,
			Session:             result.MFASession,
			ChallengeParameters: params,
		}
	}

	return &adminRespondToAuthChallengeOutput{
		AuthenticationResult: authResultFromTokenResult(result.Tokens),
	}
}

func (h *Handler) handleSignUpAccurate(
	ctx context.Context,
	in *signUpAccurateInput,
) (*signUpAccurateOutput, error) {
	if err := h.Backend.ValidateSecretHash(in.ClientID, in.Username, in.SecretHash); err != nil {
		return nil, err
	}

	attrs := attributeListToMap(in.UserAttributes)

	user, err := h.Backend.SignUpWithTriggerData(in.ClientID, in.Username, in.Password, attrs, TriggerData{
		ClientMetadata: in.ClientMetadata,
		ValidationData: attributeListToMap(in.ValidationData),
	})
	if err != nil {
		return nil, err
	}

	out := &signUpAccurateOutput{
		UserSub:       user.Sub,
		UserConfirmed: user.Status == UserStatusConfirmed,
		Session:       h.Backend.NewSignUpSession(in.ClientID, user.Username),
	}

	if user.ConfirmCode != "" {
		out.CodeDeliveryDetails = map[string]string{
			keyDeliveryMedium:   medEmail,
			keyDestination:      mockDestination,
			keyAttributeName:    attrEmail,
			keyConfirmationCode: user.ConfirmCode,
		}

		message, subject, cmErr := h.Backend.InvokeCustomMessageTrigger(
			in.ClientID, in.Username, user.ConfirmCode, triggerSourceCustomMessageSignUp, in.ClientMetadata,
		)
		if cmErr != nil {
			return nil, cmErr
		}

		if message != "" {
			out.CodeDeliveryDetails[keyCustomMessage] = message
		}

		if subject != "" {
			out.CodeDeliveryDetails[keyCustomMessageSubject] = subject
		}

		if err = h.deliverCode(ctx, user.UserPoolID, &MessageRequest{
			Username: user.Username, Code: user.ConfirmCode, Kind: MessageVerification, Flow: FlowSignUp,
			CustomMessage: message, CustomSubject: subject, ClientMetadata: in.ClientMetadata,
		}, out.CodeDeliveryDetails); err != nil {
			return nil, err
		}
	}

	return out, nil
}

func (h *Handler) handleInitiateAuthAccurate(
	_ context.Context,
	in *initiateAuthAccurateInput,
) (*authOutput, error) {
	if err := validateAuthFlowType(in.AuthFlow); err != nil {
		return nil, err
	}

	username := in.AuthParameters["USERNAME"]

	if err := h.Backend.ValidateSecretHash(
		in.ClientID, username, in.AuthParameters["SECRET_HASH"],
	); err != nil {
		return nil, err
	}

	if in.AuthFlow == authFlowRefreshTokenAuth || in.AuthFlow == authFlowRefreshToken {
		refreshToken := in.AuthParameters[authFlowRefreshToken]

		tokens, err := h.Backend.InitiateAuthRefreshToken(in.ClientID, refreshToken, in.ClientMetadata)
		if err != nil {
			return nil, err
		}

		return &authOutput{
			AuthenticationResult: authResultFromTokenResult(tokens),
		}, nil
	}

	if in.AuthFlow == authFlowUserSRP {
		result, err := h.Backend.InitiateAuthSRP(
			in.ClientID, in.AuthFlow, username, in.AuthParameters["SRP_A"], in.ClientMetadata,
		)
		if err != nil {
			return nil, err
		}

		return authOutputFromResult(result), nil
	}

	if in.AuthFlow == authFlowUserAuth {
		result, err := h.Backend.InitiateUserAuthSession(
			in.ClientID, username, in.AuthParameters["PREFERRED_CHALLENGE"], in.Session, in.ClientMetadata,
		)
		if err != nil {
			return nil, err
		}

		return authOutputFromResult(result), nil
	}

	password := in.AuthParameters["PASSWORD"]

	deviceKey := in.AuthParameters[deviceKeyParam]

	result, err := h.Backend.InitiateAuthWithDevice(
		in.ClientID, in.AuthFlow, username, password, deviceKey, in.ClientMetadata)
	if err != nil {
		return nil, err
	}

	return h.withNewDeviceOutput(authOutputFromResult(result), deviceKey), nil
}

func (h *Handler) handleAdminInitiateAuthAccurate(
	_ context.Context,
	in *adminInitiateAuthAccurateInput,
) (*authOutput, error) {
	if err := validateAuthFlowType(in.AuthFlow); err != nil {
		return nil, err
	}

	username := in.AuthParameters["USERNAME"]

	if err := h.Backend.ValidateSecretHash(
		in.ClientID, username, in.AuthParameters["SECRET_HASH"],
	); err != nil {
		return nil, err
	}

	if in.AuthFlow == authFlowRefreshTokenAuth || in.AuthFlow == authFlowRefreshToken {
		refreshToken := in.AuthParameters[authFlowRefreshToken]

		tokens, err := h.Backend.InitiateAuthRefreshToken(in.ClientID, refreshToken, in.ClientMetadata)
		if err != nil {
			return nil, err
		}

		return &authOutput{
			AuthenticationResult: authResultFromTokenResult(tokens),
		}, nil
	}

	if in.AuthFlow == authFlowAdminUserSRP {
		result, err := h.Backend.AdminInitiateAuthSRP(
			in.UserPoolID, in.ClientID, in.AuthFlow, username, in.AuthParameters["SRP_A"], in.ClientMetadata,
		)
		if err != nil {
			return nil, err
		}

		return authOutputFromResult(result), nil
	}

	if in.AuthFlow == authFlowUserAuth {
		result, err := h.Backend.AdminInitiateUserAuth(
			in.UserPoolID, in.ClientID, username, in.AuthParameters["PREFERRED_CHALLENGE"], in.ClientMetadata,
		)
		if err != nil {
			return nil, err
		}

		return authOutputFromResult(result), nil
	}

	password := in.AuthParameters["PASSWORD"]

	deviceKey := in.AuthParameters[deviceKeyParam]

	result, err := h.Backend.AdminInitiateAuthWithDevice(
		in.UserPoolID, in.ClientID, in.AuthFlow, username, password, deviceKey, in.ClientMetadata,
	)
	if err != nil {
		return nil, err
	}

	return h.withNewDeviceOutput(authOutputFromResult(result), deviceKey), nil
}

func (h *Handler) handleConfirmSignUpAccurate(
	_ context.Context,
	in *confirmSignUpAccurateInput,
) (*confirmSignUpAccurateOutput, error) {
	if err := h.Backend.ValidateSecretHash(in.ClientID, in.Username, in.SecretHash); err != nil {
		return nil, err
	}

	if err := h.Backend.ConfirmSignUpWithOptions(
		in.ClientID, in.Username, in.ConfirmationCode,
		ConfirmSignUpOptions{ClientMetadata: in.ClientMetadata, ForceAliasCreation: in.ForceAliasCreation},
	); err != nil {
		return nil, err
	}

	return &confirmSignUpAccurateOutput{
		Session: h.Backend.ConfirmSignUpSession(in.ClientID, in.Username, in.Session),
	}, nil
}

func (h *Handler) handleForgotPasswordAccurate(
	ctx context.Context,
	in *forgotPasswordAccurateInput,
) (*forgotPasswordAccurateOutput, error) {
	if err := h.Backend.ValidateSecretHash(in.ClientID, in.Username, in.SecretHash); err != nil {
		return nil, err
	}

	code, err := h.Backend.ForgotPassword(in.ClientID, in.Username, in.ClientMetadata)
	if err != nil {
		return nil, err
	}

	details := map[string]string{
		keyDestination:      "mock@example.com",
		keyDeliveryMedium:   medEmail,
		keyAttributeName:    attrEmail,
		keyConfirmationCode: code,
	}

	message, subject, cmErr := h.Backend.InvokeCustomMessageTrigger(
		in.ClientID, in.Username, code, triggerSourceCustomMessageForgotPwd, in.ClientMetadata,
	)
	if cmErr != nil {
		return nil, cmErr
	}

	if message != "" {
		details[keyCustomMessage] = message
	}

	if subject != "" {
		details[keyCustomMessageSubject] = subject
	}

	if err = h.deliverForClient(ctx, in.ClientID, &MessageRequest{
		Username: in.Username, Code: code, Kind: MessageForgotPassword, Flow: FlowForgotPassword,
		CustomMessage: message, CustomSubject: subject, ClientMetadata: in.ClientMetadata,
	}, details); err != nil {
		return nil, err
	}

	return &forgotPasswordAccurateOutput{CodeDeliveryDetails: details}, nil
}

func (h *Handler) handleConfirmForgotPasswordAccurate(
	_ context.Context,
	in *confirmForgotPasswordAccurateInput,
) (*confirmForgotPasswordAccurateOutput, error) {
	if err := h.Backend.ValidateSecretHash(in.ClientID, in.Username, in.SecretHash); err != nil {
		return nil, err
	}

	if err := h.Backend.ConfirmForgotPassword(
		in.ClientID, in.Username, in.ConfirmationCode, in.Password, in.ClientMetadata,
	); err != nil {
		return nil, err
	}

	return &confirmForgotPasswordAccurateOutput{}, nil
}

func (h *Handler) handleResendConfirmationCodeAccurate(
	ctx context.Context,
	in *resendConfirmationCodeAccurateInput,
) (*resendConfirmationCodeAccurateOutput, error) {
	if err := h.Backend.ValidateSecretHash(in.ClientID, in.Username, in.SecretHash); err != nil {
		return nil, err
	}

	code, err := h.Backend.ResendConfirmationCode(in.ClientID, in.Username)
	if err != nil {
		return nil, err
	}

	details := map[string]string{
		keyDeliveryMedium:   medEmail,
		keyDestination:      mockDestination,
		keyAttributeName:    attrEmail,
		keyConfirmationCode: code,
	}

	message, subject, cmErr := h.Backend.InvokeCustomMessageTrigger(
		in.ClientID, in.Username, code, triggerSourceCustomMessageResendCode, in.ClientMetadata,
	)
	if cmErr != nil {
		return nil, cmErr
	}

	if message != "" {
		details[keyCustomMessage] = message
	}

	if subject != "" {
		details[keyCustomMessageSubject] = subject
	}

	if err = h.deliverForClient(ctx, in.ClientID, &MessageRequest{
		Username: in.Username, Code: code, Kind: MessageVerification, Flow: FlowResendCode,
		CustomMessage: message, CustomSubject: subject,
	}, details); err != nil {
		return nil, err
	}

	return &resendConfirmationCodeAccurateOutput{CodeDeliveryDetails: details}, nil
}

// authOpsA registers the ops in this file that have no SecretHash-validating
// "*Accurate" twin in authOpsC (SignUp, ConfirmSignUp, InitiateAuth,
// AdminInitiateAuth, ForgotPassword, ConfirmForgotPassword,
// ResendConfirmationCode, and RespondToAuthChallenge all moved to authOpsC
// only -- see de-stub-hygiene note in PARITY.md).
func (h *Handler) authOpsA() map[string]service.JSONOpFunc {
	return map[string]service.JSONOpFunc{
		"AdminConfirmSignUp":     service.WrapOp(h.handleAdminConfirmSignUp),
		"AdminResetUserPassword": service.WrapOp(h.handleAdminResetUserPassword),
		"ChangePassword":         service.WrapOp(h.handleChangePassword),
	}
}

func (h *Handler) authOpsC() map[string]service.JSONOpFunc {
	return map[string]service.JSONOpFunc{
		opSignUp:                      wrapAccuracy(h.handleSignUpAccurate),
		opRespondToAuthChallenge:      wrapAccuracy(h.handleRespondToAuthChallengeAccurate),
		opAdminRespondToAuthChallenge: wrapAccuracy(h.handleAdminRespondToAuthChallengeAccurate),
		opInitiateAuth:                wrapAccuracy(h.handleInitiateAuthAccurate),
		opAdminInitiateAuth:           wrapAccuracy(h.handleAdminInitiateAuthAccurate),
		opConfirmSignUp:               wrapAccuracy(h.handleConfirmSignUpAccurate),
		opForgotPassword:              wrapAccuracy(h.handleForgotPasswordAccurate),
		opConfirmForgotPassword:       wrapAccuracy(h.handleConfirmForgotPasswordAccurate),
		opResendConfirmationCode:      wrapAccuracy(h.handleResendConfirmationCodeAccurate),
	}
}

// validateAuthFlowType rejects AuthFlow values outside the SDK's types.AuthFlowType enum.
func validateAuthFlowType(flow string) error {
	known := strings.Fields("USER_SRP_AUTH REFRESH_TOKEN_AUTH REFRESH_TOKEN CUSTOM_AUTH ADMIN_NO_SRP_AUTH " +
		"USER_PASSWORD_AUTH ADMIN_USER_PASSWORD_AUTH USER_AUTH ADMIN_USER_SRP_AUTH")
	if slices.Contains(known, flow) {
		return nil
	}

	return fmt.Errorf("%w: 1 validation error detected: invalid AuthFlow %q", ErrInvalidParameter, flow)
}

// deliverCode sends a verification message and, when the destination resolves, fills the CodeDeliveryDetails
// destination/medium/attribute from the user's real contact info instead of the placeholder.
func (h *Handler) deliverCode(
	ctx context.Context, poolID string, req *MessageRequest, details map[string]string,
) error {
	req.PoolID = poolID

	res, err := h.Backend.DeliverMessage(ctx, req)
	if err != nil {
		return err
	}

	if res.Resolved && details != nil {
		details[keyDeliveryMedium], details[keyDestination], details[keyAttributeName] =
			res.Medium, res.Destination, res.AttributeName
	}

	return nil
}

func (h *Handler) deliverForClient(
	ctx context.Context, clientID string, req *MessageRequest, details map[string]string,
) error {
	client, ok := h.Backend.oauthClient(clientID, "")
	if !ok {
		return nil
	}

	return h.deliverCode(ctx, client.UserPoolID, req, details)
}
