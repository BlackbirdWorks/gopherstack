package guards_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rdsUnscopedAllowed lists the RDS backend functions that may read instances or clusters regardless of the
// request's account: engine and reconciler paths, relational lookups from stored objects, and identifier
// uniqueness checks. Anything that resolves a request-supplied identifier uses instanceLocked/clusterLocked.
func rdsUnscopedAllowed() []string {
	return []string{
		"DeleteDBClusterWithOptions", "ModifyDBClusterEndpoint", "PromoteReadReplica", "PromoteReadReplicaDBCluster",
		"RestoreDBClusterFromS3", "RestoreDBClusterFromSnapshot", "RestoreDBClusterToPointInTime",
		"RestoreDBInstanceFromS3", "RestoreDBInstanceToPointInTime", "cancelPauseLocked",
		"cascadeInstanceParameterGroupLocked", "checkNewClusterLocked", "checkNewInstanceIDLocked",
		"checkNewInstanceLocked", "deleteDBInstanceLocked", "detachClusterReplicaLocked", "endpointMembersLocked",
		"execPause", "execResume", "executeGroupRestore", "fillIAMTarget", "finalTenantSnapshotLocked",
		"instanceHasRoleLocked", "promoteReplicasOfLocked", "reconcileInstancesLocked", "recordedPortLocked",
		"refInvisibleLocked", "restoreWindowFor", "restoredReplicaSourceLocked", "stepMoveLocked", "unitHasRole",
		"unitRetentionLocked", "unitSecurityGroupsLocked", "unitStatusesLocked", "wakeClusterLocked",
	}
}

// rdsScopedTables are the account-owned resource tables: reads go through viewOf; raw Get/Has is only for the
// identifier-collision checks of create and rename paths, which must see every account's identifiers.
func rdsScopedTables() []string {
	return []string{
		"proxies", "proxyTargetGroups", "proxyEndpoints", "globalClusters", "exportTasks", "dbSecurityGroups",
		"blueGreenDeployments", "reservedInstances", "shardGroups", "integrations", "customEngineVersions",
		"clusterEndpoints", "tenantDatabases", "clusterGroups", "clusterGroupSnapshots", "clusterGroupBackups",
		"capacityReservations", "branches", "dataGroups", "clusterAutomatedBackups",
	}
}

func rdsCollisionCheckers() []string {
	return []string{
		"CreateDBClusterGroup", "commitGroupSnapshot", "planGroupSnapshot", "restoreGroupRecordLocked",
		"CreateCustomDBEngineVersion", "StartExportTask", "CreateDBProxy", "renameTargetGroupLocked",
		"CreateDBProxyEndpoint", "CreateDBShardGroup", "CreateDBClusterEndpoint", "CreateBlueGreenDeployment",
		"CreateTenantDatabaseWithSecret", "ModifyTenantDatabaseWithSecret", "CreateGlobalClusterFromSource",
		"ModifyGlobalCluster", "CreateIntegration", "ModifyIntegration", "PurchaseReservedDBInstancesOffering",
		"CreateDBSecurityGroup", "upstream",
	}
}

func rdsScopeHelpers() []string {
	return []string{"instanceUnscopedLocked", "clusterUnscopedLocked", "instanceAsLocked", "clusterAsLocked"}
}

// TestRDSLookupsGoThroughScopedHelpers keeps services/rds from reading the instance or cluster tables directly:
// the scoped helpers hide other accounts' resources under the lock the caller already holds, so a new method that
// bypasses them reopens the cross-account window.
func TestRDSLookupsGoThroughScopedHelpers(t *testing.T) {
	t.Parallel()

	files, err := filepath.Glob("services/rds/*.go")
	require.NoError(t, err)

	allowed := rdsUnscopedAllowed()
	seenUnscoped := map[string]bool{}

	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}

		f, perr := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		require.NoError(t, perr)

		for _, decl := range f.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}

			ast.Inspect(fd.Body, func(n ast.Node) bool {
				call, isCall := n.(*ast.CallExpr)
				if !isCall {
					return true
				}

				sel, isSel := call.Fun.(*ast.SelectorExpr)
				if !isSel {
					return true
				}

				if inner, isInner := sel.X.(*ast.SelectorExpr); isInner && sel.Sel.Name == "Get" &&
					(inner.Sel.Name == "instances" || inner.Sel.Name == "clusters") {
					assert.Contains(t, rdsScopeHelpers(), fd.Name.Name,
						"%s: %s reads the %s table directly; use instanceLocked/clusterLocked",
						file, fd.Name.Name, inner.Sel.Name)
				}

				inner, isInner := sel.X.(*ast.SelectorExpr)
				if isInner && slices.Contains(rdsScopedTables(), inner.Sel.Name) {
					switch sel.Sel.Name {
					case "All":
						assert.Fail(t, "unscoped table read", "%s: %s lists %s directly; use viewOf",
							file, fd.Name.Name, inner.Sel.Name)
					case "Get", "Has":
						assert.Contains(t, rdsCollisionCheckers(), fd.Name.Name,
							"%s: %s reads %s directly; use viewOf or justify it as a collision check",
							file, fd.Name.Name, inner.Sel.Name)
					}
				}

				if sel.Sel.Name == "instanceUnscopedLocked" || sel.Sel.Name == "clusterUnscopedLocked" {
					seenUnscoped[fd.Name.Name] = true

					assert.Contains(
						t,
						allowed,
						fd.Name.Name,
						"%s: %s uses an unscoped lookup; use instanceLocked/clusterLocked or justify it in the allowlist",
						file,
						fd.Name.Name,
					)
				}

				return true
			})
		}
	}

	for _, name := range allowed {
		assert.True(t, seenUnscoped[name], "allowlisted %s no longer uses an unscoped lookup; remove it", name)
	}
}
