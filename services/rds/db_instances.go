package rds

import (
	"cmp"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/quotalimit"
	svcTags "github.com/blackbirdworks/gopherstack/pkgs/tags"
)

// normalizeDBInstanceDefaults fills in empty/zero values with AWS defaults.
func normalizeDBInstanceDefaults(
	engine, instanceClass string,
	allocatedStorage int,
	masterUser, region string,
	catalogDefaults bool,
	opts *DBInstanceOptions,
) (string, string, int, string) {
	if engine == "" {
		engine = "postgres"
	}
	if instanceClass == "" {
		instanceClass = defaultInstanceClass
	}
	if allocatedStorage <= 0 {
		allocatedStorage = defaultAllocatedStorage
	}
	if masterUser == "" {
		masterUser = "admin"
	}
	if catalogDefaults && opts.EngineVersion == "" && opts.DBClusterIdentifier == "" {
		opts.EngineVersion = defaultEngineVersion(engine)
	}
	if opts.StorageType == "" {
		opts.StorageType = "gp2"
	}
	if opts.AvailabilityZone == "" {
		opts.AvailabilityZone = region + "a"
	}

	return engine, instanceClass, allocatedStorage, masterUser
}

// dbSecurityGroupMembershipsLocked validates that every named DB security
// group already exists and returns their membership records. Caller must
// hold b.mu. Real AWS: CreateDBInstance's own declared error switch includes
// DBSecurityGroupNotFound.
func (b *InMemoryBackend) dbSecurityGroupMembershipsLocked(names []string) ([]DBSecurityGroupMembership, error) {
	dbSGs := make([]DBSecurityGroupMembership, 0, len(names))

	for _, sgName := range names {
		if _, exists := viewOf(b.caller, b.dbSecurityGroups).Get(sgName); !exists {
			return nil, fmt.Errorf("%w: security group %s not found", ErrDBSecurityGroupNotFound, sgName)
		}

		dbSGs = append(dbSGs, DBSecurityGroupMembership{DBSecurityGroupName: sgName, Status: subscriptionStatusActive})
	}

	return dbSGs, nil
}

func vpcSecurityGroupMemberships(ids []string) []VpcSecurityGroupMembership {
	out := make([]VpcSecurityGroupMembership, 0, len(ids))
	for _, sgID := range ids {
		out = append(out, VpcSecurityGroupMembership{VpcSecurityGroupID: sgID, Status: subscriptionStatusActive})
	}

	return out
}

// createDBInstanceLocked validates and inserts a new DB instance under b.mu,
// returning a copy of the stored instance. Extracted from CreateDBInstance to
// keep the locked region out of the parent's funlen count; the parent still
// needs the endpoint afterward to register it with the DNS registrar (which
// must happen without the lock held).
// requireClusterLocked fails unless the caller can see the cluster an instance asks to join.
func (b *InMemoryBackend) requireClusterLocked(id string) error {
	if id == "" {
		return nil
	}

	if _, found := b.clusterLocked(normalizeID(id)); !found {
		return fmt.Errorf("%w: cluster %s not found", ErrClusterNotFound, id)
	}

	return nil
}

// joinClusterLocked lists instance id as a member of its cluster; a no-op for a standalone instance.
func (b *InMemoryBackend) joinClusterLocked(clusterID, id string) {
	cluster, found := b.clusterLocked(normalizeID(clusterID))
	if !found {
		return
	}

	cluster.DBClusterMembers = append(cluster.DBClusterMembers, DBClusterMember{
		DBInstanceIdentifier: id,
		IsClusterWriter:      len(cluster.DBClusterMembers) == 0,
	})
}

func (b *InMemoryBackend) createDBInstanceLocked(
	id, engine, instanceClass, dbName, masterUser, paramGroupName string,
	allocatedStorage int,
	opts DBInstanceOptions, quota quotalimit.Limit,
) (*DBInstance, error) {
	b.mu.Lock("CreateDBInstance")
	defer b.mu.Unlock()

	b.reconcileInstancesLocked()
	dbiResourceID, err := b.checkNewInstanceLocked(id, opts.PinnedDbiResourceID, quota)
	if err != nil {
		return nil, err
	}

	if err = b.requireClusterLocked(opts.DBClusterIdentifier); err != nil {
		return nil, err
	}

	dbSGs, err := b.dbSecurityGroupMembershipsLocked(opts.DBSecurityGroupNames)
	if err != nil {
		return nil, err
	}

	engine, instanceClass, allocatedStorage, masterUser = normalizeDBInstanceDefaults(
		engine, instanceClass, allocatedStorage, masterUser, b.region, b.engine == nil, &opts,
	)

	secret, err := b.validateCreateLogin(engine, masterUser, dbName, opts)
	if err != nil {
		return nil, err
	}

	port := enginePort(engine)
	endpoint := fmt.Sprintf("%s.%s.%s.rds.amazonaws.com", id, b.accountID, b.region)
	inst := &DBInstance{
		MasterSecret:                       secret,
		InstanceCreateTime:                 time.Now().UTC(),
		DBInstanceIdentifier:               id,
		DBInstanceArn:                      b.rdsARN("db", id),
		DbiResourceID:                      dbiResourceID,
		DBInstanceClass:                    instanceClass,
		DBClusterIdentifier:                opts.DBClusterIdentifier,
		Engine:                             engine,
		EngineVersion:                      opts.EngineVersion,
		DBInstanceStatus:                   instanceStatusCreating,
		MasterUsername:                     masterUser,
		DBName:                             dbName,
		Endpoint:                           endpoint,
		Port:                               port,
		AllocatedStorage:                   allocatedStorage,
		DBParameterGroupName:               paramGroupName,
		DBSubnetGroupName:                  opts.DBSubnetGroupName,
		OptionGroupName:                    opts.OptionGroupName,
		MultiAZ:                            opts.MultiAZ,
		StorageType:                        opts.StorageType,
		StorageEncrypted:                   opts.StorageEncrypted,
		AvailabilityZone:                   opts.AvailabilityZone,
		BackupRetentionPeriod:              opts.BackupRetentionPeriod,
		IAMDatabaseAuthenticationEnabled:   opts.IAMDatabaseAuthenticationEnabled,
		DeletionProtection:                 opts.DeletionProtection,
		Iops:                               opts.Iops,
		StorageThroughput:                  opts.StorageThroughput,
		LicenseModel:                       opts.LicenseModel,
		MonitoringInterval:                 opts.MonitoringInterval,
		MonitoringRoleArn:                  opts.MonitoringRoleArn,
		PreferredMaintenanceWindow:         opts.PreferredMaintenanceWindow,
		PreferredBackupWindow:              opts.PreferredBackupWindow,
		KmsKeyID:                           opts.KmsKeyID,
		CopyTagsToSnapshot:                 opts.CopyTagsToSnapshot,
		EnabledCloudwatchLogsExports:       opts.EnabledCloudwatchLogsExports,
		VpcSecurityGroups:                  vpcSecurityGroupMemberships(opts.VpcSecurityGroupIDs),
		DBSecurityGroups:                   dbSGs,
		ReadReplicaIdentifiers:             []string{},
		PubliclyAccessible:                 opts.PubliclyAccessible,
		PerformanceInsightsEnabled:         opts.PerformanceInsightsEnabled,
		StorageOptimized:                   opts.StorageOptimized,
		OptimizedWrites:                    opts.OptimizedWrites,
		EngineLifecycleSupport:             opts.EngineLifecycleSupport,
		AutoMinorVersionUpgrade:            opts.AutoMinorVersionUpgrade,
		BackupTarget:                       opts.BackupTarget,
		MultiTenant:                        opts.MultiTenant,
		PromotionTier:                      opts.PromotionTier,
		PerformanceInsightsKMSKeyID:        opts.PerformanceInsightsKMSKeyID,
		PerformanceInsightsRetentionPeriod: opts.PerformanceInsightsRetentionPeriod,
	}
	applyCreateNetworkOpts(inst, opts)
	b.instances.Put(inst)
	b.publishInstanceEventLocked(id, "DB instance created")

	b.joinClusterLocked(opts.DBClusterIdentifier, id)
	b.maybeRegisterAutomatedBackup(id, engine, port, allocatedStorage, opts)
	if !b.provisionInstanceLocked(inst, opts.MasterUserPassword) {
		b.instanceReadyAt[id] = time.Now().Add(instanceTransitionDelay)
		b.scheduleReconcilerLocked()
	}
	cp := *inst

	return &cp, nil
}

// validateCreateLogin checks the engine login and provisions the managed master secret, if requested.
func (b *InMemoryBackend) validateCreateLogin(
	engine, masterUser, dbName string, opts DBInstanceOptions,
) (MasterSecret, error) {
	if err := b.validateEngineLogin(engine, masterUser); err != nil {
		return MasterSecret{}, err
	}

	if err := b.validateSQLServerCreate(engine, dbName, opts.MasterUserPassword, masterUser); err != nil {
		return MasterSecret{}, err
	}

	return b.createMasterSecret("db", masterUser, opts.MasterSecretRequest, opts.MasterUserPassword)
}

func (b *InMemoryBackend) CreateDBInstance(
	id, engine, instanceClass, dbName, masterUser, paramGroupName string,
	allocatedStorage int,
	opts DBInstanceOptions,
) (*DBInstance, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: DBInstanceIdentifier is required", ErrInvalidParameter)
	}
	if !dbInstanceIDRegex.MatchString(id) {
		return nil, fmt.Errorf(
			"%w: DBInstanceIdentifier %q is invalid (must start with a letter, 1–63 alphanumeric/hyphen chars)",
			ErrInvalidParameter, id,
		)
	}
	if err := validateDBInstanceEngine(engine); err != nil {
		return nil, err
	}
	if err := ValidateEngineLifecycleSupport(opts.EngineLifecycleSupport); err != nil {
		return nil, err
	}
	if err := validateNetworkType(opts.NetworkType); err != nil {
		return nil, err
	}
	if err := validateDBInstanceClass(instanceClass); err != nil {
		return nil, err
	}

	result, err := b.createDBInstanceLocked(
		id, engine, instanceClass, dbName, masterUser, paramGroupName, allocatedStorage, opts,
		b.quotaLimit(quotaDBInstances),
	)
	if err != nil {
		return nil, err
	}

	if b.dnsRegistrar != nil && !b.engineManaged(result.Engine) {
		b.dnsRegistrar.Register(result.Endpoint)
	}

	return result, nil
}

// DeleteDBInstance removes the DB instance with the given identifier, skipping
// the AWS final-snapshot contract (SkipFinalSnapshot=true). It exists for
// existing callers (e.g. CloudFormation resource cleanup) that pre-date the
// SkipFinalSnapshot/FinalDBSnapshotIdentifier parameters and manage their own
// snapshot semantics. New callers that need AWS-accurate DeleteDBInstance
// behavior (final snapshot, DeleteAutomatedBackups) should use
// DeleteDBInstanceWithOptions.
func (b *InMemoryBackend) DeleteDBInstance(id string) (*DBInstance, error) {
	return b.DeleteDBInstanceWithOptions(id, true, "", true)
}

// validateDeleteDBInstanceLocked checks the SkipFinalSnapshot/
// FinalDBSnapshotIdentifier contract and the instance's deletion-eligibility
// state (deletion protection, already-deleting). Caller must hold b.mu for
// writing. Extracted from deleteDBInstanceLocked to keep its gocognit down.
func validateDeleteDBInstanceLocked(
	id string,
	inst *DBInstance,
	skipFinalSnapshot bool,
	finalSnapshotID string,
) error {
	// Aurora cluster member instances don't take a final snapshot on delete
	// (that's the cluster's own SkipFinalSnapshot, at DeleteDBCluster time),
	// so real AWS doesn't require either parameter here for them -- only for
	// standalone instances.
	if inst.DBClusterIdentifier == "" && !skipFinalSnapshot && finalSnapshotID == "" {
		return fmt.Errorf(
			"%w: FinalDBSnapshotIdentifier is required unless SkipFinalSnapshot is specified",
			ErrInvalidParameterCombination,
		)
	}
	if skipFinalSnapshot && finalSnapshotID != "" {
		return fmt.Errorf(
			"%w: the FinalDBSnapshotIdentifier parameter cannot be specified when SkipFinalSnapshot is enabled",
			ErrInvalidParameterCombination,
		)
	}

	if inst.DeletionProtection {
		return fmt.Errorf(
			"%w: cannot delete protected DB Instance %s, disable deletion protection first",
			ErrInvalidDBInstanceState, id,
		)
	}

	if inst.DBInstanceStatus == instanceStatusDeleting {
		return fmt.Errorf("%w: instance %s is already being deleted", ErrInvalidDBInstanceState, id)
	}

	return nil
}

// deleteDBInstanceLocked performs the validated delete of instance id under
// b.mu, returning a copy of the instance as it was immediately before removal.
// Extracted from DeleteDBInstanceWithOptions to keep the locked region out of
// the parent's funlen/gocognit count; the parent still needs the endpoint
// afterward to deregister it with the DNS registrar (which must happen
// without the lock held).
func (b *InMemoryBackend) deleteDBInstanceLocked(
	id string,
	skipFinalSnapshot bool,
	finalSnapshotID string,
	deleteAutomatedBackups bool,
	final engineData,
) (*DBInstance, error) {
	b.mu.Lock("DeleteDBInstance")
	defer b.mu.Unlock()

	b.reconcileInstancesLocked()

	// AWS resolves the target instance before validating the
	// SkipFinalSnapshot/FinalDBSnapshotIdentifier combination: deleting a
	// nonexistent instance returns DBInstanceNotFoundFault even when the
	// snapshot parameters are also missing/invalid.
	inst, exists := b.instanceLocked(normalizeID(id))
	if !exists {
		return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
	}

	if err := validateDeleteDBInstanceLocked(id, inst, skipFinalSnapshot, finalSnapshotID); err != nil {
		return nil, err
	}

	if !skipFinalSnapshot {
		if !final.boundTo(inst.InstanceCreateTime) {
			return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
		}

		if _, snapExists := b.snapshots.Get(normalizeID(finalSnapshotID)); snapExists {
			return nil, fmt.Errorf("%w: snapshot %s already exists", ErrSnapshotAlreadyExists, finalSnapshotID)
		}
		b.snapshots.Put(b.newManualSnapshotLocked(finalSnapshotID, inst))
		b.storeSnapDataLocked(snapKindInstance, finalSnapshotID, final)
	}

	// canonicalID is the identifier as originally stored (preserving its
	// creation-time casing), which may differ from the caller-supplied id
	// here only in case since normalizeID folds both to the same table row.
	// Every auxiliary map below (tags, roles, reconciler scheduling,
	// automated backups) must be keyed/matched off the SAME casing that was
	// used when the instance was created and those maps were populated, or a
	// delete issued under different casing than create would silently leave
	// ghost entries behind in maps that -- unlike b.instances -- are not
	// normalized (see normalizeID's doc comment on scope).
	canonicalID := inst.DBInstanceIdentifier
	inst.DBInstanceStatus = instanceStatusDeleting
	b.publishInstanceEventLocked(canonicalID, "DB instance deletion started")
	cp := *inst
	b.publishInstanceEventLocked(canonicalID, "DB instance deleted")

	// Remove this instance from its source's ReadReplicaIdentifiers.
	if inst.ReplicaSourceDBInstanceIdentifier != "" {
		if src, srcExists := b.instanceUnscopedLocked(normalizeID(inst.ReplicaSourceDBInstanceIdentifier)); srcExists {
			src.ReadReplicaIdentifiers = slices.DeleteFunc(src.ReadReplicaIdentifiers, func(s string) bool {
				return idEqual(s, canonicalID)
			})
		}
	}

	b.detachClusterReplicaLocked(inst)
	b.promoteReplicasOfLocked(inst)

	// Remove this instance from its cluster's DBClusterMembers, if any.
	if inst.DBClusterIdentifier != "" {
		if cluster, clusterExists := b.clusterUnscopedLocked(normalizeID(inst.DBClusterIdentifier)); clusterExists {
			cluster.DBClusterMembers = slices.DeleteFunc(cluster.DBClusterMembers, func(m DBClusterMember) bool {
				return idEqual(m.DBInstanceIdentifier, canonicalID)
			})
		}
	}

	b.releaseMasterSecret(inst.MasterSecret)
	b.instances.Delete(normalizeID(id))
	b.dropUnitLocked(unitKeyForInstance(canonicalID))
	delete(b.tags, b.rdsARN("db", canonicalID))
	delete(b.instanceRoles, canonicalID)
	delete(b.instanceReadyAt, canonicalID)
	if deleteAutomatedBackups {
		delete(b.automatedBackups, canonicalID)
	}

	return &cp, nil
}

// DeleteDBInstanceWithOptions removes the DB instance with the given identifier,
// honoring the AWS DeleteDBInstance parameter contract:
//   - SkipFinalSnapshot=false (the AWS default) requires a non-empty
//     finalSnapshotID; a manual snapshot of the instance is taken before it is
//     removed.
//   - SkipFinalSnapshot=true is mutually exclusive with a non-empty
//     finalSnapshotID (AWS: InvalidParameterCombination either way).
//   - deleteAutomatedBackups (AWS default true) controls whether the
//     instance's automated backup record is removed along with the instance.
func (b *InMemoryBackend) DeleteDBInstanceWithOptions(
	id string,
	skipFinalSnapshot bool,
	finalSnapshotID string,
	deleteAutomatedBackups bool,
) (*DBInstance, error) {
	var final engineData
	if err := b.captureFinalInstance(&final, skipFinalSnapshot, finalSnapshotID, id); err != nil {
		return nil, err
	}

	result, err := b.deleteDBInstanceLocked(id, skipFinalSnapshot, finalSnapshotID, deleteAutomatedBackups, final)
	if err != nil {
		return nil, err
	}

	if b.dnsRegistrar != nil {
		b.dnsRegistrar.Deregister(result.Endpoint)
	}

	return result, nil
}

// DescribeDBInstances returns instances. If id is non-empty, returns only that instance.
// id may be a bare DBInstanceIdentifier or the instance's ARN (real AWS accepts both).
func (b *InMemoryBackend) DescribeDBInstances(id string) ([]DBInstance, error) {
	id = rdsIDFromARN(id)

	var (
		result []DBInstance
		err    error
	)

	func() {
		b.mu.RLock("DescribeDBInstances")
		defer b.mu.RUnlock()

		if id != "" {
			inst, exists := b.instanceLocked(normalizeID(id))
			if !exists {
				err = fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)

				return
			}
			result = []DBInstance{*inst}
			b.overlayInstanceRestorableRLocked(&result[0])
			b.overlayInstanceReplicaRLocked(&result[0])

			return
		}

		instances := make([]DBInstance, 0, b.instances.Len())
		for _, inst := range b.instances.All() {
			cp := *inst
			b.overlayInstanceRestorableRLocked(&cp)
			b.overlayInstanceReplicaRLocked(&cp)
			instances = append(instances, cp)
		}
		result = instances
	}()

	if err != nil {
		return nil, err
	}

	if id == "" {
		slices.SortFunc(result, func(a, b DBInstance) int {
			if a.DBInstanceIdentifier < b.DBInstanceIdentifier {
				return -1
			}
			if a.DBInstanceIdentifier > b.DBInstanceIdentifier {
				return 1
			}

			return 0
		})
	}

	return result, nil
}

// applyParamGroupUpdate validates and applies a parameter group change.
func (b *InMemoryBackend) applyParamGroupUpdate(inst *DBInstance, paramGroupName string) error {
	if paramGroupName == "" {
		return nil
	}

	if _, pgExists := b.parameterGroupLocked(normalizeID(paramGroupName)); !pgExists {
		return fmt.Errorf("%w: parameter group %s not found", ErrParameterGroupNotFound, paramGroupName)
	}

	if inst.DBParameterGroupName != paramGroupName {
		inst.ParameterApplyStatus = dbParameterApplyStatusPendingReboot
	}

	inst.DBParameterGroupName = paramGroupName

	return nil
}

// applyVpcSecurityGroups updates VPC security group memberships on an instance.
func applyVpcSecurityGroups(inst *DBInstance, sgIDs []string) {
	if len(sgIDs) == 0 {
		return
	}

	vpcSGs := make([]VpcSecurityGroupMembership, 0, len(sgIDs))
	for _, sgID := range sgIDs {
		vpcSGs = append(vpcSGs, VpcSecurityGroupMembership{VpcSecurityGroupID: sgID, Status: subscriptionStatusActive})
	}

	inst.VpcSecurityGroups = vpcSGs
}

// applyDBInstanceSchedulingOpts applies monitoring/maintenance window fields.
func applyDBInstanceSchedulingOpts(inst *DBInstance, opts DBInstanceOptions) {
	if opts.MonitoringInterval >= 0 && opts.MonitoringInterval != inst.MonitoringInterval {
		inst.MonitoringInterval = opts.MonitoringInterval
	}
	if opts.MonitoringRoleArn != "" {
		inst.MonitoringRoleArn = opts.MonitoringRoleArn
	}
	if opts.PreferredMaintenanceWindow != "" {
		inst.PreferredMaintenanceWindow = opts.PreferredMaintenanceWindow
	}
	if opts.PreferredBackupWindow != "" {
		inst.PreferredBackupWindow = opts.PreferredBackupWindow
	}
}

func (b *InMemoryBackend) applyDBInstanceModifications(
	inst *DBInstance,
	instanceClass string,
	allocatedStorage int,
	opts DBInstanceOptions,
	applyImmediately bool,
) error {
	if applyImmediately {
		applyDeferrableFields(inst, instanceClass, allocatedStorage, opts)
	} else {
		inst.PendingModifiedValues = mergePendingModifiedValues(inst, instanceClass, allocatedStorage, opts)
	}

	return b.applyImmediateFields(inst, opts)
}

// applyDeferrableFields applies fields that can be deferred to a maintenance window.
// Called only when ApplyImmediately=true — clears any previously pending values.
func applyDeferrableFields(inst *DBInstance, instanceClass string, allocatedStorage int, opts DBInstanceOptions) {
	inst.PendingModifiedValues = nil
	if instanceClass != "" {
		inst.DBInstanceClass = instanceClass
	}
	if allocatedStorage > 0 {
		inst.AllocatedStorage = allocatedStorage
	}
	if opts.StorageType != "" {
		inst.StorageType = opts.StorageType
	}
	if opts.Iops > 0 {
		inst.Iops = opts.Iops
	}
	if opts.StorageThroughput > 0 {
		inst.StorageThroughput = opts.StorageThroughput
	}
	if opts.EngineVersion != "" {
		inst.EngineVersion = opts.EngineVersion
	}
	if opts.MultiAZSet || opts.MultiAZ {
		inst.MultiAZ = opts.MultiAZ
	}
}

// applyImmediateFields applies fields that always take effect right away regardless of ApplyImmediately.
func (b *InMemoryBackend) applyImmediateFields(inst *DBInstance, opts DBInstanceOptions) error {
	if err := b.applyInstanceNetworkOpts(inst, opts); err != nil {
		return err
	}
	if opts.BackupRetentionPeriod >= 0 {
		inst.BackupRetentionPeriod = opts.BackupRetentionPeriod
	}
	applyDBInstanceFlagsImmediate(inst, opts)
	if err := b.applyParamGroupUpdate(inst, opts.DBParameterGroupName); err != nil {
		return err
	}
	if opts.OptionGroupName != "" {
		inst.OptionGroupName = opts.OptionGroupName
	}
	if opts.LicenseModel != "" {
		inst.LicenseModel = opts.LicenseModel
	}
	applyDBInstanceSchedulingOpts(inst, opts)
	applyVpcSecurityGroups(inst, opts.VpcSecurityGroupIDs)
	if len(opts.EnabledCloudwatchLogsExports) > 0 {
		inst.EnabledCloudwatchLogsExports = opts.EnabledCloudwatchLogsExports
	}
	if opts.PromotionTier > 0 {
		inst.PromotionTier = opts.PromotionTier
	}
	if opts.ReplicaMode != "" {
		inst.ReplicaMode = opts.ReplicaMode
	}
	if opts.UseDefaultProcessorFeatures {
		inst.UseDefaultProcessorFeatures = true
	}
	if opts.PerformanceInsightsKMSKeyID != "" {
		inst.PerformanceInsightsKMSKeyID = opts.PerformanceInsightsKMSKeyID
	}
	if opts.PerformanceInsightsRetentionPeriod > 0 {
		inst.PerformanceInsightsRetentionPeriod = opts.PerformanceInsightsRetentionPeriod
	}
	if opts.DBPortNumber > 0 {
		inst.Port = opts.DBPortNumber
	}

	return nil
}

// mergePendingModifiedValues folds a deferred modification into the instance's
// existing pending values: a value differing from the current one is queued, a
// value equal to the current one cancels that pending field. Returns nil when
// nothing remains pending.
func mergePendingModifiedValues(
	inst *DBInstance,
	instanceClass string,
	allocatedStorage int,
	opts DBInstanceOptions,
) *PendingModifiedValues {
	pv := &PendingModifiedValues{}
	if inst.PendingModifiedValues != nil {
		*pv = *inst.PendingModifiedValues
	}

	if instanceClass != "" {
		pv.DBInstanceClass = pendingString(instanceClass, inst.DBInstanceClass)
	}
	if allocatedStorage > 0 {
		pv.AllocatedStorage = pendingInt(allocatedStorage, inst.AllocatedStorage)
	}
	if opts.StorageType != "" {
		pv.StorageType = pendingString(opts.StorageType, inst.StorageType)
	}
	if opts.Iops > 0 {
		pv.Iops = pendingInt(opts.Iops, inst.Iops)
	}
	if opts.EngineVersion != "" {
		pv.EngineVersion = pendingString(opts.EngineVersion, inst.EngineVersion)
	}
	if opts.MultiAZSet || opts.MultiAZ {
		pv.MultiAZChange = nil
		if opts.MultiAZ != inst.MultiAZ {
			m := opts.MultiAZ
			pv.MultiAZChange = &m
		}
	}

	if *pv == (PendingModifiedValues{}) {
		return nil
	}

	return pv
}

func pendingString(want, current string) string {
	if want == current {
		return ""
	}

	return want
}

func pendingInt(want, current int) int {
	if want == current {
		return 0
	}

	return want
}

// applyDBInstanceFlagsImmediate applies boolean flags that always take effect immediately.
// It excludes MultiAZ which is deferred when ApplyImmediately=false.
func applyDBInstanceFlagsImmediate(inst *DBInstance, opts DBInstanceOptions) {
	if opts.IAMDatabaseAuthSet {
		inst.IAMDatabaseAuthenticationEnabled = opts.IAMDatabaseAuthenticationEnabled
	} else if opts.IAMDatabaseAuthenticationEnabled {
		inst.IAMDatabaseAuthenticationEnabled = opts.IAMDatabaseAuthenticationEnabled
	}
	if opts.DeletionProtectionSet {
		inst.DeletionProtection = opts.DeletionProtection
	} else if opts.DeletionProtection {
		inst.DeletionProtection = opts.DeletionProtection
	}
	if opts.CopyTagsToSnapshot {
		inst.CopyTagsToSnapshot = opts.CopyTagsToSnapshot
	}
	if opts.PubliclyAccessible {
		inst.PubliclyAccessible = opts.PubliclyAccessible
	}
	if opts.PerformanceInsightsEnabled {
		inst.PerformanceInsightsEnabled = opts.PerformanceInsightsEnabled
	}
	if opts.StorageOptimized {
		inst.StorageOptimized = true
	}
	if opts.OptimizedWrites {
		inst.OptimizedWrites = true
	}
	if opts.EngineLifecycleSupport != "" {
		inst.EngineLifecycleSupport = opts.EngineLifecycleSupport
	}
}

// applyPendingModifications applies deferred changes stored in inst.PendingModifiedValues
// and clears the pending values. Called by the reconciler when the instance becomes available.
func applyPendingModifications(inst *DBInstance) {
	pv := inst.PendingModifiedValues
	if pv == nil {
		return
	}
	if pv.DBInstanceClass != "" {
		inst.DBInstanceClass = pv.DBInstanceClass
	}
	if pv.AllocatedStorage > 0 {
		inst.AllocatedStorage = pv.AllocatedStorage
	}
	if pv.StorageType != "" {
		inst.StorageType = pv.StorageType
	}
	if pv.Iops > 0 {
		inst.Iops = pv.Iops
	}
	if pv.EngineVersion != "" {
		inst.EngineVersion = pv.EngineVersion
	}
	if pv.MultiAZChange != nil {
		inst.MultiAZ = *pv.MultiAZChange
	}
	inst.PendingModifiedValues = nil
}

func (b *InMemoryBackend) ModifyDBInstance(
	id, instanceClass string,
	allocatedStorage int,
	opts DBInstanceOptions,
) (*DBInstance, error) {
	if err := b.guardEngineModify(id, opts.MasterUserPassword); err != nil {
		return nil, err
	}
	if err := validateNetworkType(opts.NetworkType); err != nil {
		return nil, err
	}

	sw, err := b.prepareInstancePort(id, opts.DBPortNumber)
	if err != nil {
		return nil, err
	}

	inst, err := b.modifyDBInstanceLocked(id, instanceClass, allocatedStorage, opts)
	if err != nil {
		sw.abort()

		return nil, err
	}

	sw.commit()

	return inst, nil
}

func (b *InMemoryBackend) modifyDBInstanceLocked(
	id, instanceClass string,
	allocatedStorage int,
	opts DBInstanceOptions,
) (*DBInstance, error) {
	b.mu.Lock("ModifyDBInstance")
	b.reconcileInstancesLocked()
	defer b.mu.Unlock()

	inst, exists := b.instanceLocked(normalizeID(id))
	if !exists {
		return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
	}

	secret, err := b.updateMasterSecret(
		inst.MasterSecret, "db", inst.MasterUsername, opts.MasterSecretRequest, opts.MasterUserPassword,
	)
	if err != nil {
		return nil, err
	}
	mode, resumeAt, err := resolveAutomation(inst, opts)
	if err != nil {
		return nil, err
	}
	if err = b.applyDBInstanceModifications(
		inst, instanceClass, allocatedStorage, opts, opts.ApplyImmediately,
	); err != nil {
		return nil, err
	}
	inst.MasterSecret = secret
	inst.AutomationMode, inst.ResumeFullAutomationModeTime = mode, resumeAt
	if inst.PendingModifiedValues != nil && inst.PendingModifiedValues.EngineVersion != "" {
		b.registerDBUpgradeActionLocked(inst)
	} else {
		b.clearDBUpgradeActionLocked(inst.DBInstanceIdentifier)
	}
	inst.DBInstanceStatus = instanceStatusModifying
	b.instanceReadyAt[inst.DBInstanceIdentifier] = time.Now().Add(instanceTransitionDelay)
	b.scheduleReconcilerLocked()
	b.publishInstanceEventLocked(inst.DBInstanceIdentifier, "DB instance modification started")
	cp := *inst

	return &cp, nil
}

// RestoreDBInstanceToPointInTime creates a new DB instance as a point-in-time
// restore of the source. DBParameterGroupName defaults to the source's group
// when omitted (pre-existing behavior; left unchanged even though
// api_op_RestoreDBInstanceToPointInTime.go:210 documents the absent case as
// "the default DBParameterGroup for the specified DB engine" -- correcting
// that default is out of this pass's scope) and is honored when the caller
// supplies one. OptionGroupName has no documented default and is honored
// only when supplied.
func (b *InMemoryBackend) RestoreDBInstanceToPointInTime(
	id, sourceID string,
	opts DBInstanceOptions,
) (*DBInstance, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: TargetDBInstanceIdentifier is required", ErrInvalidParameter)
	}
	if sourceID == "" {
		return nil, fmt.Errorf("%w: SourceDBInstanceIdentifier is required", ErrInvalidParameter)
	}

	var (
		result   *DBInstance
		endpoint string
		err      error
	)

	quota := b.quotaLimit(quotaDBInstances)

	func() {
		b.mu.Lock("RestoreDBInstanceToPointInTime")
		defer b.mu.Unlock()

		b.reconcileInstancesLocked()

		if _, exists := b.instanceUnscopedLocked(normalizeID(id)); exists {
			err = fmt.Errorf("%w: instance %s already exists", ErrInstanceAlreadyExists, id)

			return
		}

		if err = b.checkInstanceQuotaLocked(quota); err != nil {
			return
		}

		source, exists := b.instanceLocked(normalizeID(sourceID))
		if !exists {
			err = fmt.Errorf("%w: source instance %s not found", ErrInstanceNotFound, sourceID)

			return
		}

		if opts.StorageType == "" {
			opts.StorageType = source.StorageType
		}
		if opts.AvailabilityZone == "" {
			opts.AvailabilityZone = source.AvailabilityZone
		}
		if opts.DBParameterGroupName == "" {
			opts.DBParameterGroupName = source.DBParameterGroupName
		}

		srcUnit := b.instanceUnitLocked(source)

		var seed engineSeed
		seed, err = b.restoreSeedLocked(
			srcUnit, opts.restoreRequest(), source.InstanceCreateTime, source.BackupRetentionPeriod)
		if err != nil {
			return
		}

		var secret MasterSecret
		if secret, err = b.createMasterSecret("db", source.MasterUsername, opts.MasterSecretRequest, ""); err != nil {
			return
		}

		endpoint = fmt.Sprintf("%s.%s.%s.rds.amazonaws.com", id, b.accountID, b.region)
		inst := b.pitrInstance(id, endpoint, source, opts, secret)
		applyVpcSecurityGroups(inst, opts.VpcSecurityGroupIDs)
		b.instances.Put(inst)
		b.seedRestoredInstanceLocked(inst, srcUnit, seed)
		b.publishInstanceEventLocked(id, "DB instance restored to point in time")
		cp := *inst
		result = &cp
	}()

	if err != nil {
		return nil, err
	}

	if b.dnsRegistrar != nil {
		b.dnsRegistrar.Register(endpoint)
	}

	return result, nil
}

func (b *InMemoryBackend) pitrInstance(
	id, endpoint string, source *DBInstance, opts DBInstanceOptions, secret MasterSecret,
) *DBInstance {
	return &DBInstance{
		MasterSecret:                     secret,
		OwnerAccountID:                   opts.CallerAccount,
		DBInstanceIdentifier:             id,
		DBInstanceArn:                    b.rdsARN("db", id),
		DbiResourceID:                    id,
		DBInstanceClass:                  source.DBInstanceClass,
		Engine:                           source.Engine,
		EngineVersion:                    source.EngineVersion,
		DBInstanceStatus:                 instanceStatusAvailable,
		MasterUsername:                   source.MasterUsername,
		DBName:                           source.DBName,
		Endpoint:                         endpoint,
		Port:                             source.Port,
		AllocatedStorage:                 source.AllocatedStorage,
		DBParameterGroupName:             opts.DBParameterGroupName,
		OptionGroupName:                  opts.OptionGroupName,
		StorageType:                      opts.StorageType,
		StorageEncrypted:                 source.StorageEncrypted,
		AvailabilityZone:                 opts.AvailabilityZone,
		MultiAZ:                          opts.MultiAZ,
		DeletionProtection:               opts.DeletionProtection,
		IAMDatabaseAuthenticationEnabled: opts.IAMDatabaseAuthenticationEnabled,
		UseDefaultProcessorFeatures:      opts.UseDefaultProcessorFeatures,
		BackupTarget:                     opts.BackupTarget,
		EnabledCloudwatchLogsExports:     opts.EnabledCloudwatchLogsExports,
	}
}

// StartDBInstance starts a stopped DB instance.
func (b *InMemoryBackend) StartDBInstance(id string) (*DBInstance, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: DBInstanceIdentifier must not be empty", ErrInvalidParameter)
	}

	b.mu.Lock("StartDBInstance")
	b.reconcileInstancesLocked()
	defer b.mu.Unlock()

	inst, exists := b.instanceLocked(normalizeID(id))
	if !exists {
		return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
	}
	if inst.DBInstanceStatus != instanceStatusStopped {
		return nil, fmt.Errorf("%w: instance %s is not in stopped state", ErrInvalidDBInstanceState, id)
	}

	handled, err := b.beginInstanceOpLocked(inst, opStart, instanceStatusStarting)
	if err != nil {
		return nil, err
	}
	if handled {
		cp := *inst

		return &cp, nil
	}

	inst.DBInstanceStatus = instanceStatusAvailable
	cp := *inst

	return &cp, nil
}

// StopDBInstance stops a running DB instance.
func (b *InMemoryBackend) StopDBInstance(id string) (*DBInstance, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: DBInstanceIdentifier must not be empty", ErrInvalidParameter)
	}

	b.mu.Lock("StopDBInstance")
	b.reconcileInstancesLocked()
	defer b.mu.Unlock()

	inst, exists := b.instanceLocked(normalizeID(id))
	if !exists {
		return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
	}
	if inst.DBInstanceStatus != instanceStatusAvailable {
		return nil, fmt.Errorf("%w: instance %s is not in available state", ErrInvalidDBInstanceState, id)
	}

	handled, err := b.beginInstanceOpLocked(inst, opStop, instanceStatusStopping)
	if err != nil {
		return nil, err
	}
	if handled {
		cp := *inst

		return &cp, nil
	}

	inst.DBInstanceStatus = instanceStatusStopped
	cp := *inst

	return &cp, nil
}

// CreateDBInstanceReadReplica creates a read replica of the given source
// instance. sourceRegion is optional; when non-empty it indicates a
// cross-region replica. paramGroupName and optionGroupName are honored when
// supplied; their documented defaults are contingent on the source's region
// (rds@v1.124.1 api_op_CreateDBInstanceReadReplica.go:157,412) and are left
// unimplemented rather than guessed.
func (b *InMemoryBackend) CreateDBInstanceReadReplica(
	id, sourceID, sourceRegion, paramGroupName, optionGroupName string,
	opts DBInstanceOptions,
) (*DBInstance, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: DBInstanceIdentifier must not be empty", ErrInvalidParameter)
	}
	quota := b.quotaLimit(quotaDBInstances)
	b.mu.Lock("CreateDBInstanceReadReplica")
	b.reconcileInstancesLocked()
	defer b.mu.Unlock()
	if err := b.checkNewInstanceIDLocked(id, quota); err != nil {
		return nil, err
	}

	var (
		instanceClass    string
		engine           string
		engineVersion    string
		masterUser       string
		port             int
		allocatedStorage int
	)

	source, sourceCluster, err := b.resolveReplicaSourceLocked(sourceID, sourceRegion, opts.SourceDBClusterIdentifier)
	if err != nil {
		return nil, err
	}
	switch {
	case source != nil:
		instanceClass = source.DBInstanceClass
		engine = source.Engine
		engineVersion = source.EngineVersion
		masterUser = source.MasterUsername
		port = source.Port
		allocatedStorage = source.AllocatedStorage
	case sourceCluster != nil:
		engine = sourceCluster.Engine
		engineVersion = sourceCluster.EngineVersion
		masterUser = sourceCluster.MasterUsername
		port = sourceCluster.Port
		allocatedStorage = sourceCluster.AllocatedStorage
	default:
		// Cross-region replica: source instance lives in another region.
		// Use defaults; the caller should supply a valid ARN as sourceID.
		engine = enginePostgres
		port = defaultPort
		allocatedStorage = defaultAllocatedStorage
	}

	var inherited DBInstance
	if source != nil {
		inherited = *source
	}

	if opts.DBSubnetGroupName != "" && !b.subnetGroupVisibleLocked(opts.DBSubnetGroupName) {
		return nil, fmt.Errorf("%w: subnet group %s not found", ErrSubnetGroupNotFound, opts.DBSubnetGroupName)
	}

	endpoint := fmt.Sprintf("%s.%s.%s.rds.amazonaws.com", id, b.accountID, b.region)
	replica := &DBInstance{
		DBInstanceIdentifier:               id,
		DBInstanceArn:                      b.rdsARN("db", id),
		DbiResourceID:                      id,
		DBInstanceClass:                    cmp.Or(opts.DBInstanceClass, instanceClass),
		Engine:                             engine,
		EngineVersion:                      engineVersion,
		DBInstanceStatus:                   instanceStatusAvailable,
		MasterUsername:                     masterUser,
		Endpoint:                           endpoint,
		Port:                               cmp.Or(opts.DBPortNumber, port),
		AllocatedStorage:                   allocatedStorage,
		ReplicaSourceDBInstanceIdentifier:  sourceID,
		ReplicaSourceDBClusterIdentifier:   replicaSourceClusterID(sourceCluster),
		DBParameterGroupName:               paramGroupName,
		OptionGroupName:                    optionGroupName,
		AutoMinorVersionUpgrade:            opts.AutoMinorVersionUpgrade,
		IAMDatabaseAuthenticationEnabled:   opts.IAMDatabaseAuthenticationEnabled,
		ReplicaMode:                        opts.ReplicaMode,
		UseDefaultProcessorFeatures:        opts.UseDefaultProcessorFeatures,
		PerformanceInsightsKMSKeyID:        opts.PerformanceInsightsKMSKeyID,
		PerformanceInsightsRetentionPeriod: opts.PerformanceInsightsRetentionPeriod,
	}
	applyReplicaOverrides(replica, &inherited, opts)
	applyVpcSecurityGroups(replica, opts.VpcSecurityGroupIDs)
	b.instances.Put(replica)
	b.seedReplicaLocked(replica, b.replicaSourceUnitLocked(source, sourceCluster))
	b.publishInstanceEventLocked(id, "DB read replica created")

	// Track reverse read replica reference on source instance or cluster.
	if source != nil {
		source.ReadReplicaIdentifiers = append(source.ReadReplicaIdentifiers, id)
	}
	if sourceCluster != nil {
		sourceCluster.ReadReplicaIdentifiers = append(sourceCluster.ReadReplicaIdentifiers, id)
	}

	if b.dnsRegistrar != nil {
		b.dnsRegistrar.Register(endpoint)
	}

	cp := *replica

	return &cp, nil
}

func (b *InMemoryBackend) replicaSourceUnitLocked(source *DBInstance, sourceCluster *DBCluster) *liveDB {
	switch {
	case source != nil:
		return b.instanceUnitLocked(source)
	case sourceCluster != nil:
		return b.clusterUnitLocked(sourceCluster.DBClusterIdentifier)
	default:
		return nil
	}
}

// seedRestoredInstanceLocked gives inst its own engine loaded with seed; no-op without a live src.
func (b *InMemoryBackend) seedRestoredInstanceLocked(inst *DBInstance, src *liveDB, seed engineSeed) {
	if src == nil {
		return
	}

	inst.DBName = cmp.Or(inst.DBName, src.dbName)
	inst.DBInstanceStatus = instanceStatusCreating

	if !b.provisionSeededInstanceLocked(inst, "", seed) {
		inst.DBInstanceStatus = instanceStatusAvailable
	}
}

// detachClusterReplicaLocked drops inst from its source cluster's ReadReplicaIdentifiers and clears the link.
func (b *InMemoryBackend) detachClusterReplicaLocked(inst *DBInstance) {
	if inst.ReplicaSourceDBClusterIdentifier == "" {
		return
	}
	if src, ok := b.clusterUnscopedLocked(normalizeID(inst.ReplicaSourceDBClusterIdentifier)); ok {
		src.ReadReplicaIdentifiers = slices.DeleteFunc(src.ReadReplicaIdentifiers, func(s string) bool {
			return idEqual(s, inst.DBInstanceIdentifier)
		})
	}
	inst.ReplicaSourceDBClusterIdentifier = ""
}

func replicaSourceClusterID(c *DBCluster) string {
	if c == nil {
		return ""
	}

	return c.DBClusterIdentifier
}

// resolveReplicaSourceLocked finds the replica's source instance or cluster; both nil means cross-region.
func (b *InMemoryBackend) resolveReplicaSourceLocked(
	sourceID, sourceRegion, sourceClusterID string,
) (*DBInstance, *DBCluster, error) {
	if sourceClusterID != "" {
		if sourceID != "" {
			return nil, nil, fmt.Errorf(
				"%w: SourceDBInstanceIdentifier can't be specified with SourceDBClusterIdentifier",
				ErrInvalidParameterCombination,
			)
		}
		cluster, ok := b.clusterLocked(normalizeID(rdsIDFromARN(sourceClusterID)))
		if !ok {
			return nil, nil, fmt.Errorf("%w: cluster %s not found", ErrClusterNotFound, sourceClusterID)
		}
		if cluster.BackupRetentionPeriod == 0 {
			return nil, nil, fmt.Errorf(
				"%w: cluster %s must have automated backups enabled", ErrInvalidDBClusterStateFault, sourceClusterID,
			)
		}

		return nil, cluster, nil
	}
	if source, ok := b.instanceLocked(normalizeID(sourceID)); ok {
		return source, nil, nil
	}
	if sourceRegion == "" {
		return nil, nil, fmt.Errorf("%w: source instance %s not found", ErrInstanceNotFound, sourceID)
	}

	return nil, nil, nil
}

// PromoteReadReplica promotes a read replica to a standalone instance.
func (b *InMemoryBackend) PromoteReadReplica(id string) (*DBInstance, error) {
	b.mu.Lock("PromoteReadReplica")
	b.reconcileInstancesLocked()
	defer b.mu.Unlock()
	inst, exists := b.instanceLocked(normalizeID(id))
	if !exists {
		return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
	}

	// Remove promoted instance from source's ReadReplicaIdentifiers. Compare
	// case-insensitively: the list may hold the identifier under whatever
	// casing was live when the replica was created, which can differ purely
	// in case from the id this call was invoked with (see normalizeID).
	if inst.ReplicaSourceDBInstanceIdentifier != "" {
		if src, srcExists := b.instanceUnscopedLocked(normalizeID(inst.ReplicaSourceDBInstanceIdentifier)); srcExists {
			src.ReadReplicaIdentifiers = slices.DeleteFunc(src.ReadReplicaIdentifiers, func(s string) bool {
				return idEqual(s, inst.DBInstanceIdentifier)
			})
		}
	}

	b.detachClusterReplicaLocked(inst)
	inst.ReplicaSourceDBInstanceIdentifier = ""
	b.promoteReplicaUnitLocked(inst)
	cp := *inst

	return &cp, nil
}

// RebootDBInstance reboots the given instance.
// AWS returns the instance in "rebooting" state; it transitions to "available" after the delay.
func (b *InMemoryBackend) RebootDBInstance(id string) (*DBInstance, error) {
	b.mu.Lock("RebootDBInstance")
	b.reconcileInstancesLocked()
	defer b.mu.Unlock()
	inst, exists := b.instanceLocked(normalizeID(id))
	if !exists {
		return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
	}
	handled, err := b.beginInstanceOpLocked(inst, opRestart, instanceStatusRebooting)
	if err != nil {
		return nil, err
	}
	inst.ParameterApplyStatus = ""
	if !handled {
		inst.DBInstanceStatus = instanceStatusRebooting
		b.instanceReadyAt[inst.DBInstanceIdentifier] = time.Now().Add(instanceTransitionDelay)
		b.scheduleReconcilerLocked()
	}
	b.publishInstanceEventLocked(inst.DBInstanceIdentifier, "DB instance reboot initiated")
	cp := *inst

	return &cp, nil
}

// DescribeValidDBInstanceModifications returns the valid modifications for the given instance.
// This is a stub that returns a minimal set of valid instance classes.
func (b *InMemoryBackend) DescribeValidDBInstanceModifications(id string) (*DBInstance, error) {
	b.mu.RLock("DescribeValidDBInstanceModifications")
	defer b.mu.RUnlock()
	inst, exists := b.instanceLocked(normalizeID(id))
	if !exists {
		return nil, fmt.Errorf("%w: instance %s not found", ErrInstanceNotFound, id)
	}
	cp := *inst

	return &cp, nil
}

// isKnownDBInstanceFilterName reports whether name is a Filters.Filter.N.Name
// value AWS recognizes for DescribeDBInstances. "domain" is accepted by AWS
// but has no meaningful analog in this emulator (Directory Service domain
// membership), so it is not implemented as a match predicate — an instance
// passes it vacuously.
func isKnownDBInstanceFilterName(name string) bool {
	switch name {
	case filterNameDBClusterID, filterNameDBInstanceID, filterNameDbiResourceID, filterNameDomain, filterNameEngine:
		return true
	default:
		return false
	}
}

// applyDBInstanceFilters narrows instances per the AWS DescribeDBInstances
// Filters contract: each filter ANDs together, and a filter's Values list is
// OR-matched against the corresponding instance field. An unrecognized filter
// name returns InvalidParameterValue, matching real AWS.
func applyDBInstanceFilters(vals url.Values, instances []DBInstance) ([]DBInstance, error) {
	caller := vals.Get(callerAccountParam)
	instances = slices.DeleteFunc(instances, func(i DBInstance) bool { return !visibleTo(caller, i.OwnerAccountID) })

	filters := parseDescribeFilters(vals)
	if len(filters) == 0 {
		return instances, nil
	}

	for name := range filters {
		if !isKnownDBInstanceFilterName(name) {
			return nil, fmt.Errorf("%w: Unrecognized filter name: %s", ErrInvalidParameter, name)
		}
	}

	filtered := make([]DBInstance, 0, len(instances))
	for _, inst := range instances {
		if matchesAllDBInstanceFilters(inst, filters) {
			filtered = append(filtered, inst)
		}
	}

	return filtered, nil
}

func matchesAllDBInstanceFilters(inst DBInstance, filters map[string][]string) bool {
	for name, values := range filters {
		switch name {
		case filterNameDBClusterID:
			if !containsFoldIDOrARN(values, inst.DBClusterIdentifier) {
				return false
			}
		case filterNameDBInstanceID:
			if !containsFoldIDOrARN(values, inst.DBInstanceIdentifier) {
				return false
			}
		case filterNameDbiResourceID:
			if !slices.Contains(values, inst.DbiResourceID) {
				return false
			}
		case filterNameEngine:
			if !slices.Contains(values, inst.Engine) {
				return false
			}
		case filterNameDomain:
			// No domain-membership state is modeled; accept unconditionally.
		}
	}

	return true
}

// parseTagKeyMembers parses TagKeys.member.N form values.
// parseMultiValueParam extracts indexed values from a form param prefix
// (e.g. "VpcSecurityGroupIds.VpcSecurityGroupId.N").
// validMonitoringInterval returns true if v is one of the AWS-allowed monitoring intervals.
func validMonitoringInterval(v int) bool {
	switch v {
	case 0,
		1,
		monitoringInterval5,
		monitoringInterval10,
		monitoringInterval15,
		monitoringInterval30,
		monitoringInterval60:
		return true
	}

	return false
}

// SwitchoverReadReplica converts a read replica to a standalone instance.
func (b *InMemoryBackend) SwitchoverReadReplica(instanceID string) (*DBInstance, error) {
	b.mu.Lock("SwitchoverReadReplica")
	defer b.mu.Unlock()
	inst, ok := b.instanceLocked(normalizeID(instanceID))
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrInstanceNotFound, instanceID)
	}
	inst.ReplicaSourceDBInstanceIdentifier = ""
	cp := *inst

	return &cp, nil
}

// RestoreDBInstanceFromS3 restores a DB instance from an S3 backup.
// s3IngestionRoleArn, sourceEngine and sourceEngineVersion are required
// members of RestoreDBInstanceFromS3Input (api_op_RestoreDBInstanceFromS3.go:84,91,100)
// describing the source backup; the real DBInstance response shape has no
// fields for them (grepped types/types.go), so they're validated as
// required but not persisted -- there's no real state to echo them into.
// paramGroupName defaults to "default.<engine>" when omitted, matching the
// documented "default DBParameterGroup for the specified DB engine"
// (api_op_RestoreDBInstanceFromS3.go:171). optionGroupName has no
// established default convention in this backend and is honored only when
// supplied.
func (b *InMemoryBackend) RestoreDBInstanceFromS3(
	id, engine, dbInstanceClass, s3Bucket, s3IngestionRoleArn, sourceEngine, sourceEngineVersion string,
	paramGroupName, optionGroupName string,
	opts DBInstanceOptions,
) (*DBInstance, error) {
	if s3Bucket == "" {
		return nil, fmt.Errorf("%w: s3BucketName is required", ErrInvalidParameter)
	}
	if id == "" {
		return nil, fmt.Errorf("%w: dbInstanceIdentifier is required", ErrInvalidParameter)
	}
	if engine == "" {
		return nil, fmt.Errorf("%w: engine is required", ErrInvalidParameter)
	}
	if dbInstanceClass == "" {
		return nil, fmt.Errorf("%w: dbInstanceClass is required", ErrInvalidParameter)
	}
	if s3IngestionRoleArn == "" {
		return nil, fmt.Errorf("%w: s3IngestionRoleArn is required", ErrInvalidParameter)
	}
	if sourceEngine == "" {
		return nil, fmt.Errorf("%w: sourceEngine is required", ErrInvalidParameter)
	}
	if sourceEngineVersion == "" {
		return nil, fmt.Errorf("%w: sourceEngineVersion is required", ErrInvalidParameter)
	}
	if paramGroupName == "" {
		paramGroupName = "default." + engine
	}
	quota := b.quotaLimit(quotaDBInstances)
	b.mu.Lock("RestoreDBInstanceFromS3")
	defer b.mu.Unlock()
	if _, exists := b.instanceUnscopedLocked(normalizeID(id)); exists {
		return nil, fmt.Errorf("%w: %s", ErrInstanceAlreadyExists, id)
	}
	if err := b.checkInstanceQuotaLocked(quota); err != nil {
		return nil, err
	}
	secret, err := b.createMasterSecret("db", "", opts.MasterSecretRequest, opts.MasterUserPassword)
	if err != nil {
		return nil, err
	}
	inst := &DBInstance{
		MasterSecret:                       secret,
		OwnerAccountID:                     opts.CallerAccount,
		DBInstanceIdentifier:               id,
		DBInstanceArn:                      b.rdsARN("db", id),
		DBInstanceClass:                    dbInstanceClass,
		Engine:                             engine,
		DBInstanceStatus:                   "creating",
		AllocatedStorage:                   defaultAllocatedStorage,
		StorageType:                        "gp2",
		DBParameterGroupName:               paramGroupName,
		OptionGroupName:                    optionGroupName,
		AutoMinorVersionUpgrade:            opts.AutoMinorVersionUpgrade,
		IAMDatabaseAuthenticationEnabled:   opts.IAMDatabaseAuthenticationEnabled,
		UseDefaultProcessorFeatures:        opts.UseDefaultProcessorFeatures,
		PerformanceInsightsKMSKeyID:        opts.PerformanceInsightsKMSKeyID,
		PerformanceInsightsRetentionPeriod: opts.PerformanceInsightsRetentionPeriod,
		PerformanceInsightsEnabled:         opts.PerformanceInsightsEnabled,
		EnabledCloudwatchLogsExports:       opts.EnabledCloudwatchLogsExports,
		VpcSecurityGroups:                  vpcSecurityGroupMemberships(opts.VpcSecurityGroupIDs),
	}
	b.instances.Put(inst)
	b.instanceReadyAt[id] = time.Now().Add(instanceReadyDelaySeconds * time.Second)
	b.scheduleReconcilerLocked()
	cp := *inst

	return &cp, nil
}

const instanceReadyDelaySeconds = 2

const (
	networkTypeIPv4 = "IPV4"
	networkTypeDual = "DUAL"
)

// validateNetworkType accepts the documented NetworkType values (IPV4 | DUAL); empty means unset.
func validateNetworkType(v string) error {
	if v == "" || v == networkTypeIPv4 || v == networkTypeDual {
		return nil
	}

	return fmt.Errorf("%w: NetworkType must be IPV4 or DUAL, got %q", ErrInvalidParameter, v)
}

// applyInstanceNetworkOpts applies the subnet group, network type and storage ceiling from a modify.
func (b *InMemoryBackend) applyInstanceNetworkOpts(inst *DBInstance, opts DBInstanceOptions) error {
	if opts.DBSubnetGroupName != "" {
		if !b.subnetGroupVisibleLocked(opts.DBSubnetGroupName) {
			return fmt.Errorf("%w: subnet group %s not found", ErrSubnetGroupNotFound, opts.DBSubnetGroupName)
		}

		inst.DBSubnetGroupName = opts.DBSubnetGroupName
	}

	inst.NetworkType = cmp.Or(opts.NetworkType, inst.NetworkType)
	inst.MaxAllocatedStorage = cmp.Or(opts.MaxAllocatedStorage, inst.MaxAllocatedStorage)

	return nil
}

// applyReplicaOverrides sets the replica members that default to the source (inherited) unless the request overrides.
func applyReplicaOverrides(replica, inherited *DBInstance, opts DBInstanceOptions) {
	replica.OwnerAccountID = opts.CallerAccount
	replica.DBSubnetGroupName = cmp.Or(opts.DBSubnetGroupName, inherited.DBSubnetGroupName)
	replica.StorageType = cmp.Or(opts.StorageType, inherited.StorageType)
	replica.Iops = cmp.Or(opts.Iops, inherited.Iops)
	replica.StorageThroughput = cmp.Or(opts.StorageThroughput, inherited.StorageThroughput)
	replica.MaxAllocatedStorage = opts.MaxAllocatedStorage
	replica.KmsKeyID = cmp.Or(opts.KmsKeyID, inherited.KmsKeyID)
	replica.StorageEncrypted = inherited.StorageEncrypted || opts.KmsKeyID != ""
	replica.MultiAZ = opts.MultiAZ
	replica.PubliclyAccessible = opts.PubliclyAccessible
	replica.AvailabilityZone = opts.AvailabilityZone
	replica.MonitoringInterval = opts.MonitoringInterval
	replica.MonitoringRoleArn = opts.MonitoringRoleArn
	replica.DeletionProtection = opts.DeletionProtection
	replica.CopyTagsToSnapshot = opts.CopyTagsToSnapshot
	replica.PerformanceInsightsEnabled = opts.PerformanceInsightsEnabled
	replica.EnabledCloudwatchLogsExports = opts.EnabledCloudwatchLogsExports
	replica.NetworkType = cmp.Or(opts.NetworkType, inherited.NetworkType, networkTypeIPv4)
}

// applyCreateNetworkOpts sets the network type (default IPV4) and storage ceiling on a new instance.
func applyCreateNetworkOpts(inst *DBInstance, opts DBInstanceOptions) {
	inst.OwnerAccountID = opts.CallerAccount
	inst.NetworkType = cmp.Or(opts.NetworkType, networkTypeIPv4)
	inst.MaxAllocatedStorage = opts.MaxAllocatedStorage
}

var dbiResourceIDPattern = regexp.MustCompile(`^db-[A-Z0-9]{26}$`)

// checkNewInstanceLocked rejects an existing identifier or a reached quota and returns the instance's DbiResourceId.
func (b *InMemoryBackend) checkNewInstanceLocked(id, pinned string, quota quotalimit.Limit) (string, error) {
	if _, exists := b.instanceUnscopedLocked(normalizeID(id)); exists {
		return "", fmt.Errorf("%w: instance %s already exists", ErrInstanceAlreadyExists, id)
	}

	if quota.Reached(len(b.instances.All())) {
		return "", quotaExceededErr(ErrInstanceQuotaExceeded, "DB instances", quota)
	}

	return b.resolveDbiResourceIDLocked(id, pinned)
}

// resolveDbiResourceIDLocked returns the pinned DbiResourceId, or the instance identifier when unpinned.
func (b *InMemoryBackend) resolveDbiResourceIDLocked(id, pinned string) (string, error) {
	if pinned == "" {
		return id, nil
	}

	if err := svcTags.ValidatePinnedID(
		pinned,
		dbiResourceIDPattern,
		"db- followed by 26 uppercase alphanumerics",
	); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidParameter, err)
	}

	for _, other := range b.instances.All() {
		if other.DbiResourceID == pinned {
			return "", fmt.Errorf("%w: DbiResourceId %s already in use", ErrInstanceAlreadyExists, pinned)
		}
	}

	return pinned, nil
}
