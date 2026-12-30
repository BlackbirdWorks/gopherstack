package backup

import (
	"encoding/json/v2"
	"net/http"
	"strings"

	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

type createBackupVaultBody struct {
	BackupVaultTags  map[string]string `json:"BackupVaultTags"`
	EncryptionKeyArn string            `json:"EncryptionKeyArn"`
	CreatorRequestID string            `json:"CreatorRequestId"`
}

func (h *Handler) handleCreateBackupVault(c *echo.Context, name string, body []byte) error {
	if name == "" {
		return c.JSON(
			http.StatusBadRequest,
			errResp("MissingParameterValueException", "BackupVaultName is required"),
		)
	}

	var in createBackupVaultBody
	if len(body) > 0 {
		if err := json.Unmarshal(body, &in, jsonx.V1()); err != nil {
			return c.JSON(
				http.StatusBadRequest,
				errResp("InvalidParameterValueException", "invalid request body"),
			)
		}
	}

	v, err := h.Backend.CreateBackupVault(
		name,
		in.EncryptionKeyArn,
		in.CreatorRequestID,
		in.BackupVaultTags,
	)
	if err != nil {
		return h.handleError(c, err)
	}

	return c.JSON(http.StatusOK, map[string]any{
		keyBackupVaultArn:  v.BackupVaultArn,
		keyBackupVaultName: v.BackupVaultName,
		keyCreationDate:    epochSeconds(v.CreationTime),
	})
}

func (h *Handler) handleDescribeBackupVault(c *echo.Context, name string) error {
	v, err := h.Backend.DescribeBackupVault(name)
	if err != nil {
		return h.handleError(c, err)
	}

	vaultType := v.VaultType
	if vaultType == "" {
		vaultType = VaultTypeBackupVault
	}

	resp := map[string]any{
		keyBackupVaultName:       v.BackupVaultName,
		keyBackupVaultArn:        v.BackupVaultArn,
		keyCreationDate:          epochSeconds(v.CreationTime),
		"NumberOfRecoveryPoints": v.NumberOfRecoveryPoints,
		keyVaultState:            vaultStateFor(v),
		keyVaultType:             vaultType,
	}
	setOptionalStr(resp, "EncryptionKeyArn", v.EncryptionKeyArn)
	setOptionalStr(resp, "CreatorRequestId", v.CreatorRequestID)
	setOptionalStr(resp, "ApplianceArn", v.ApplianceArn)
	// EncryptionKeyType has no dedicated backend field -- it is fully
	// determined by whether an EncryptionKeyArn was supplied, matching AWS's
	// two valid values (CUSTOMER_MANAGED_KMS_KEY / AWS_OWNED_KMS_KEY).
	if v.EncryptionKeyArn != "" {
		resp["EncryptionKeyType"] = "CUSTOMER_MANAGED_KMS_KEY"
	} else {
		resp["EncryptionKeyType"] = "AWS_OWNED_KMS_KEY"
	}
	if teamArn, ok := h.Backend.GetVaultMpaApprovalTeamArn(name); ok {
		resp["MpaApprovalTeamArn"] = teamArn
	}
	if v.Tags != nil {
		if t := v.Tags.Clone(); len(t) > 0 {
			resp["Tags"] = t
		}
	}

	// Include vault lock fields. AWS always returns Locked; when a lock config
	// exists the retention bounds and optional LockDate are also included.
	if cfg, cfgErr := h.Backend.GetBackupVaultLockConfig(name); cfgErr == nil {
		resp["Locked"] = true
		resp["MinRetentionDays"] = cfg.MinRetentionDays
		resp["MaxRetentionDays"] = cfg.MaxRetentionDays
		if cfg.LockDate != nil {
			resp["LockDate"] = epochSeconds(*cfg.LockDate)
		}
	} else {
		resp["Locked"] = false
	}

	return c.JSON(http.StatusOK, resp)
}

func (h *Handler) handleListBackupVaults(c *echo.Context) error {
	q := c.Request().URL.Query()
	f := ListVaultsFilter{
		VaultType:  q.Get("vaultType"),
		NextToken:  q.Get("nextToken"),
		MaxResults: parseInt(q.Get("maxResults")),
	}

	vaults, nextToken := h.Backend.ListBackupVaultsFiltered(f)
	items := make([]map[string]any, 0, len(vaults))

	for _, v := range vaults {
		vt := v.VaultType
		if vt == "" {
			vt = VaultTypeBackupVault
		}

		item := map[string]any{
			keyBackupVaultName:       v.BackupVaultName,
			keyBackupVaultArn:        v.BackupVaultArn,
			keyCreationDate:          epochSeconds(v.CreationTime),
			"NumberOfRecoveryPoints": v.NumberOfRecoveryPoints,
			keyVaultState:            vaultStateFor(v),
			keyVaultType:             vt,
		}
		setOptionalStr(item, "EncryptionKeyArn", v.EncryptionKeyArn)
		setOptionalStr(item, "CreatorRequestId", v.CreatorRequestID)
		// EncryptionKeyType mirrors handleDescribeBackupVault's derivation:
		// no dedicated backend field, fully determined by whether an
		// EncryptionKeyArn was supplied.
		if v.EncryptionKeyArn != "" {
			item["EncryptionKeyType"] = "CUSTOMER_MANAGED_KMS_KEY"
		} else {
			item["EncryptionKeyType"] = "AWS_OWNED_KMS_KEY"
		}

		// Locked/LockDate/retention bounds mirror handleDescribeBackupVault's
		// lock-config lookup -- BackupVaultListMember carries the same
		// members as DescribeBackupVaultOutput here.
		if cfg, cfgErr := h.Backend.GetBackupVaultLockConfig(v.BackupVaultName); cfgErr == nil {
			item["Locked"] = true
			item["MinRetentionDays"] = cfg.MinRetentionDays
			item["MaxRetentionDays"] = cfg.MaxRetentionDays
			if cfg.LockDate != nil {
				item["LockDate"] = epochSeconds(*cfg.LockDate)
			}
		} else {
			item["Locked"] = false
		}
		items = append(items, item)
	}

	resp := map[string]any{"BackupVaultList": items}
	if nextToken != "" {
		resp["NextToken"] = nextToken
	}

	return c.JSON(http.StatusOK, resp)
}

func (h *Handler) handleDeleteBackupVault(c *echo.Context, name string) error {
	if err := h.Backend.DeleteBackupVaultChecked(name); err != nil {
		return h.handleError(c, err)
	}

	return c.NoContent(http.StatusOK)
}

// --- Plan handlers ---

type associateMpaApprovalTeamBody struct {
	MpaApprovalTeamArn string `json:"MpaApprovalTeamArn"`
	RequesterComment   string `json:"RequesterComment,omitempty"`
}

func (h *Handler) handleAssociateBackupVaultMpaApprovalTeam(
	c *echo.Context,
	vaultName string,
	body []byte,
) error {
	if vaultName == "" {
		return c.JSON(
			http.StatusBadRequest,
			errResp("MissingParameterValueException", "BackupVaultName is required"),
		)
	}

	var in associateMpaApprovalTeamBody
	if len(body) > 0 {
		if err := json.Unmarshal(body, &in, jsonx.V1()); err != nil {
			return c.JSON(
				http.StatusBadRequest,
				errResp("InvalidParameterValueException", "invalid request body"),
			)
		}
	}

	if err := h.Backend.AssociateBackupVaultMpaApprovalTeam(vaultName, in.MpaApprovalTeamArn); err != nil {
		return h.handleError(c, err)
	}

	// Real AWS: responseCode 204.
	return c.NoContent(http.StatusNoContent)
}

type createLogicallyAirGappedBody struct {
	BackupVaultTags  map[string]string `json:"BackupVaultTags,omitempty"`
	CreatorRequestID string            `json:"CreatorRequestId,omitempty"`
	EncryptionKeyArn string            `json:"EncryptionKeyArn,omitempty"`
	MaxRetentionDays int64             `json:"MaxRetentionDays"`
	MinRetentionDays int64             `json:"MinRetentionDays"`
}

func (h *Handler) handleCreateLogicallyAirGappedBackupVault(
	c *echo.Context,
	name string,
	body []byte,
) error {
	if name == "" {
		return c.JSON(
			http.StatusBadRequest,
			errResp("MissingParameterValueException", "BackupVaultName is required"),
		)
	}

	var in createLogicallyAirGappedBody
	if len(body) > 0 {
		if err := json.Unmarshal(body, &in, jsonx.V1()); err != nil {
			return c.JSON(
				http.StatusBadRequest,
				errResp("InvalidParameterValueException", "invalid request body"),
			)
		}
	}

	v, err := h.Backend.CreateLogicallyAirGappedBackupVault(
		name, in.EncryptionKeyArn, in.CreatorRequestID, in.MinRetentionDays, in.MaxRetentionDays, in.BackupVaultTags,
	)
	if err != nil {
		return h.handleError(c, err)
	}

	return c.JSON(http.StatusOK, map[string]any{
		keyBackupVaultArn:  v.BackupVaultArn,
		keyBackupVaultName: v.BackupVaultName,
		keyCreationDate:    epochSeconds(v.CreationTime),
		keyVaultState:      statusCreating,
		keyVaultType:       VaultTypeAirGapped,
	})
}

type createLocalBackupVaultBody struct {
	BackupVaultTags  map[string]string `json:"BackupVaultTags,omitempty"`
	ApplianceArn     string            `json:"ApplianceArn"`
	EncryptionKeyArn string            `json:"EncryptionKeyArn"`
	CreatorRequestID string            `json:"CreatorRequestId,omitempty"`
}

func (h *Handler) handleCreateLocalBackupVault(c *echo.Context, name string, body []byte) error {
	var in createLocalBackupVaultBody
	if len(body) > 0 {
		if err := json.Unmarshal(body, &in, jsonx.V1()); err != nil {
			return c.JSON(
				http.StatusBadRequest,
				errResp("InvalidParameterValueException", "invalid request body"),
			)
		}
	}

	v, err := h.Backend.CreateLocalBackupVault(
		c.Request().Context(), name, in.ApplianceArn, in.EncryptionKeyArn, in.CreatorRequestID, in.BackupVaultTags,
	)
	if err != nil {
		return h.handleError(c, err)
	}

	return c.JSON(http.StatusOK, map[string]any{
		keyBackupVaultArn:  v.BackupVaultArn,
		keyBackupVaultName: v.BackupVaultName,
		keyCreationDate:    epochSeconds(v.CreationTime),
	})
}

type createRestoreAccessVaultBody struct {
	SourceBackupVaultArn string            `json:"SourceBackupVaultArn"`
	BackupVaultName      string            `json:"BackupVaultName,omitempty"`
	BackupVaultTags      map[string]string `json:"BackupVaultTags,omitempty"`
	CreatorRequestID     string            `json:"CreatorRequestId,omitempty"`
	RequesterComment     string            `json:"RequesterComment,omitempty"`
}

func (h *Handler) handleCreateRestoreAccessBackupVault(c *echo.Context, body []byte) error {
	var in createRestoreAccessVaultBody
	if err := json.Unmarshal(body, &in, jsonx.V1()); err != nil {
		return c.JSON(http.StatusBadRequest, errResp("InvalidParameterValueException", "invalid request body"))
	}

	if in.SourceBackupVaultArn == "" {
		return c.JSON(
			http.StatusBadRequest,
			errResp("MissingParameterValueException", "SourceBackupVaultArn is required"),
		)
	}

	rav, err := h.Backend.CreateRestoreAccessBackupVault(
		in.SourceBackupVaultArn, in.BackupVaultName, in.CreatorRequestID, in.BackupVaultTags,
	)
	if err != nil {
		return h.handleError(c, err)
	}

	return c.JSON(http.StatusOK, map[string]any{
		"RestoreAccessBackupVaultArn":  rav.RestoreAccessBackupVaultArn,
		"RestoreAccessBackupVaultName": rav.RestoreAccessBackupVaultName,
		keyCreationDate:                epochSeconds(rav.CreationDate),
		keyVaultState:                  rav.VaultState,
	})
}

// dispatchRestoreAccessVaultOps handles restore-access-vault and MPA
// approval team operations. ListRestoreAccessBackupVaults/
// RevokeRestoreAccessBackupVault are always scoped to a source vault name
// (see parseRestoreAccessVaultSubRoute) -- there is no real "list/revoke
// across all vaults" op.
func (h *Handler) dispatchRestoreAccessVaultOps(c *echo.Context, route backupRoute) (bool, error) {
	switch route.operation {
	case opListRestoreAccessBackupVaults:
		all, err := h.Backend.ListRestoreAccessBackupVaults(route.resource)
		if err != nil {
			return true, h.handleError(c, err)
		}

		vaults, next := pageQuery(
			c.Request().URL.Query(), all, func(v *RestoreAccessVault) string { return v.RestoreAccessBackupVaultName },
		)
		items := make([]map[string]any, 0, len(vaults))
		for _, v := range vaults {
			items = append(items, map[string]any{
				"RestoreAccessBackupVaultArn": v.RestoreAccessBackupVaultArn,
				keyCreationDate:               epochSeconds(v.CreationDate),
				keyVaultState:                 v.VaultState,
			})
		}

		return true, c.JSON(http.StatusOK, withNextToken(map[string]any{"RestoreAccessBackupVaults": items}, next))
	case opRevokeRestoreAccessBackupVault:
		vaultName, restoreAccessArn, ok := strings.Cut(route.resource, "|")
		if !ok {
			return true, c.JSON(
				http.StatusBadRequest,
				errResp("InvalidParameterValueException", "invalid resource path"),
			)
		}
		if err := h.Backend.RevokeRestoreAccessBackupVault(vaultName, restoreAccessArn); err != nil {
			return true, h.handleError(c, err)
		}

		return true, c.NoContent(http.StatusOK)
	case opDisassociateBackupVaultMpaApprovalTeam:
		_ = h.Backend.DisassociateBackupVaultMpaApprovalTeam(route.resource)

		// Real AWS: responseCode 204 (same as AssociateBackupVaultMpaApprovalTeam).
		return true, c.NoContent(http.StatusNoContent)
	}

	return false, nil
}
