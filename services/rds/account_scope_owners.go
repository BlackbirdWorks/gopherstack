package rds

// ownerAccount reports the account that created the resource; empty means visible to every caller.
func (r *DBProxy) ownerAccount() string { return r.OwnerAccountID }

func (r *DBProxyTargetGroup) ownerAccount() string { return r.OwnerAccountID }

func (r *DBProxyEndpoint) ownerAccount() string { return r.OwnerAccountID }

func (r *GlobalCluster) ownerAccount() string { return r.OwnerAccountID }

func (r *ExportTask) ownerAccount() string { return r.OwnerAccountID }

func (r *DBSecurityGroup) ownerAccount() string { return r.OwnerAccountID }

func (r *BlueGreenDeployment) ownerAccount() string { return r.OwnerAccountID }

func (r *ReservedDBInstance) ownerAccount() string { return r.OwnerAccountID }

func (r *DBShardGroup) ownerAccount() string { return r.OwnerAccountID }

func (r *Integration) ownerAccount() string { return r.OwnerAccountID }

func (r *CustomDBEngineVersion) ownerAccount() string { return r.OwnerAccountID }

func (r *DBClusterGroup) ownerAccount() string { return r.OwnerAccountID }

func (r *DBClusterGroupSnapshot) ownerAccount() string { return r.OwnerAccountID }

func (r *DBClusterGroupAutomatedBackup) ownerAccount() string { return r.OwnerAccountID }

func (r *DBClusterEndpoint) ownerAccount() string { return r.OwnerAccountID }

func (r *TenantDatabase) ownerAccount() string { return r.OwnerAccountID }

func (r *DBCapacityReservation) ownerAccount() string { return r.OwnerAccountID }

func (r *Branch) ownerAccount() string { return r.OwnerAccountID }

func (r *DataGroup) ownerAccount() string { return r.OwnerAccountID }

func (r *DBClusterAutomatedBackup) ownerAccount() string { return r.OwnerAccountID }
