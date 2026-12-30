package sts

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// GetSessionToken generates temporary credentials without role assumption.
func (b *InMemoryBackend) GetSessionToken(
	input *GetSessionTokenInput,
) (*GetSessionTokenResponse, error) {
	b.cntGetSessionToken.Add(1)

	if err := validateMFAFields(input.SerialNumber, input.TokenCode); err != nil {
		return nil, err
	}

	duration := input.DurationSeconds
	if duration == 0 {
		duration = DefaultSessionTokenDurationSeconds
	}

	if duration < MinSessionTokenDurationSeconds || duration > MaxSessionTokenDurationSeconds {
		return nil, fmt.Errorf(
			"%w: DurationSeconds must be between %d and %d for GetSessionToken",
			ErrInvalidDuration, MinSessionTokenDurationSeconds, MaxSessionTokenDurationSeconds,
		)
	}

	creds, err := generateCredentialSet()
	if err != nil {
		return nil, err
	}

	expiration := time.Now().UTC().Add(time.Duration(duration) * time.Second)

	callerArn, callerAccount, callerID := MockUserArn, b.accountID, MockUserID
	if input.CallerArn != "" {
		callerArn, callerAccount, callerID = input.CallerArn, input.CallerAccountID, input.CallerUserID
	}

	// Store session for GetCallerIdentity lookups.
	session := &SessionInfo{
		Expiration:      expiration,
		AssumedRoleArn:  callerArn,
		AccountID:       callerAccount,
		SessionName:     "session-token",
		AccessKeyID:     creds.AccessKeyID,
		SecretAccessKey: creds.SecretAccessKey,
		SessionToken:    creds.SessionToken,
		AssumedRoleID:   callerID,
	}

	b.storeSession(session)

	return &GetSessionTokenResponse{
		Xmlns: STSNamespace,
		GetSessionTokenResult: GetSessionTokenResult{
			Credentials: Credentials{
				AccessKeyID:     creds.AccessKeyID,
				SecretAccessKey: creds.SecretAccessKey,
				SessionToken:    creds.SessionToken,
				Expiration:      expiration.Format(time.RFC3339),
			},
		},
		ResponseMetadata: ResponseMetadata{RequestID: uuid.NewString()},
	}, nil
}
