package cloudformation

import (
	"maps"
	"slices"
)

const (
	samLambdaTypePrefix     = "AWS::Lambda::" // split so cfnattrgen does not list these as provisionable
	samTypeCapacityProvider = samLambdaTypePrefix + "CapacityProvider"
	samTypeNetworkConnector = samLambdaTypePrefix + "NetworkConnector"
	samComputeMicroVM       = "MicroVm"
	samComputeWebFunction   = "WebFunction"
	samKeyVpcConfig         = "VpcConfig"
	samKeyOperatorRole      = "OperatorRole"
	samKeyPropagate         = "PropagateTags"
	samKeySubnetIDs         = "SubnetIds"
	samKeySGIDs             = "SecurityGroupIds"
	samElasticIPPolicy      = "NetworkConnectorElasticIpPolicy"
	samKeyKmsKeyArn         = "KmsKeyArn"
	samKeyLoggingConfig     = "LoggingConfig"
	samKeyArchitectures     = "Architectures"
	samElasticIPNone        = "None"
)

type samKind int

const (
	kindStr samKind = iota
	kindStrList
	kindInt
	kindNum
	kindBool
	kindDict
	kindAny
	kindObj
)

type samField struct {
	fields   map[string]samField
	required []string
	kind     samKind
}

func samIntrinsicValue(v any) bool {
	m, ok := v.(map[string]any)

	return ok && isSAMIntrinsic(m)
}

func samKindOK(kind samKind, v any) bool {
	if samIntrinsicValue(v) && kind != kindBool {
		return true
	}

	switch kind {
	case kindStr:
		_, ok := v.(string)

		return ok
	case kindStrList:
		return samStrList(v)
	case kindInt:
		f, ok := v.(float64)

		return ok && f == float64(int64(f))
	case kindNum:
		_, ok := v.(float64)

		return ok
	case kindBool:
		_, ok := v.(bool)

		return ok
	case kindDict, kindObj:
		_, ok := v.(map[string]any)

		return ok
	case kindAny:
		switch v.(type) {
		case string, map[string]any:
			return true
		}
	}

	return false
}

func samStrList(v any) bool {
	list, ok := v.([]any)
	if !ok {
		return false
	}

	for _, e := range list {
		if _, isStr := e.(string); !isStr && !samIntrinsicValue(e) {
			return false
		}
	}

	return true
}

// validateSAMShape checks v against f: known keys only, value kinds, required keys.
func validateSAMShape(id, path string, v any, f samField) error {
	if !samKindOK(f.kind, v) {
		return samErr(id, "Property '%s' is of an invalid type.", path)
	}

	obj, isObj := v.(map[string]any)
	if f.kind != kindObj || !isObj || samIntrinsicValue(v) {
		return nil
	}

	for _, k := range slices.Sorted(maps.Keys(obj)) {
		sub, known := f.fields[k]
		if !known {
			return samErr(id, "Property '%s.%s' is not supported.", path, k)
		}

		if err := validateSAMShape(id, path+"."+k, obj[k], sub); err != nil {
			return err
		}
	}

	for _, k := range f.required {
		if obj[k] == nil {
			return samErr(id, "Property '%s.%s' is required.", path, k)
		}
	}

	return nil
}

func samTopShape(id string, props map[string]any, f samField) error {
	for _, k := range slices.Sorted(maps.Keys(props)) {
		sub, known := f.fields[k]
		if !known {
			return samErr(id, "Property '%s' is not supported.", k)
		}

		if err := validateSAMShape(id, k, props[k], sub); err != nil {
			return err
		}
	}

	for _, k := range f.required {
		if props[k] == nil {
			return samErr(id, "Property '%s' is required.", k)
		}
	}

	return nil
}

func samCapacityProviderShape() samField {
	return samField{kind: kindObj, required: []string{samKeyVpcConfig}, fields: map[string]samField{
		"CapacityProviderName": {kind: kindAny},
		samKeyVpcConfig: {kind: kindObj, required: []string{samKeySubnetIDs}, fields: map[string]samField{
			samKeySubnetIDs: {kind: kindStrList}, samKeySGIDs: {kind: kindStrList},
		}},
		samKeyOperatorRole: {kind: kindAny},
		scopeTags:          {kind: kindDict},
		samKeyPropagate:    {kind: kindBool},
		"InstanceRequirements": {kind: kindObj, fields: map[string]samField{
			samKeyArchitectures: {
				kind: kindStrList,
			},
			"AllowedTypes":  {kind: kindStrList},
			"ExcludedTypes": {kind: kindStrList},
		}},
		"ScalingConfig": {kind: kindObj, fields: map[string]samField{
			"MaxVCpuCount": {
				kind: kindInt,
			},
			"AverageCPUUtilization": {kind: kindNum},
			"AverageGPUUtilization": {kind: kindNum},
		}},
		samKeyKmsKeyArn:       {kind: kindAny},
		samKeyLoggingConfig:   {kind: kindAny},
		"ManagedResourceTags": {kind: kindObj, fields: map[string]samField{scopeTags: {kind: kindDict}}},
	}}
}

func samNetworkConnectorShape() samField {
	return samField{kind: kindObj, required: []string{samKeyVpcConfig}, fields: map[string]samField{
		attrNameName: {kind: kindStr},
		samKeyVpcConfig: {
			kind:     kindObj,
			required: []string{samKeySubnetIDs, samKeySGIDs, "NetworkProtocol"},
			fields: map[string]samField{
				samKeySubnetIDs: {
					kind: kindStrList,
				},
				samKeySGIDs:       {kind: kindStrList},
				"NetworkProtocol": {kind: kindStr},
				"ElasticIpConfiguration": {kind: kindObj, required: []string{samKeyType}, fields: map[string]samField{
					samKeyType: {kind: kindStr},
				}},
			},
		},
		"ComputeTypes":     {kind: kindDict},
		samKeyOperatorRole: {kind: kindStr},
		scopeTags:          {kind: kindDict},
		samKeyPropagate:    {kind: kindBool},
	}}
}

// managedTags is the generated resource's Tags: the user's tags then SAM's createdBy tag.
func managedTags(tags map[string]any) []any {
	out := samTagList(tags)

	return append(out, map[string]any{samKeyKey: "lambda:createdBy", samKValue: samCreatedBy})
}

func combineManagedTags(existing []any, tags map[string]any) []any {
	merged := map[string]any{}
	order := []string{}

	for _, e := range slices.Concat(existing, samTagList(tags)) {
		m := asMap(e)
		k, _ := m[samKeyKey].(string)

		if _, seen := merged[k]; !seen {
			order = append(order, k)
		}

		merged[k] = m[samKValue]
	}

	out := make([]any, 0, len(order))
	for _, k := range order {
		out = append(out, map[string]any{samKeyKey: k, samKValue: merged[k]})
	}

	return out
}

func (t *samTranslator) putManagedRole(id string, props map[string]any, policy string, inline []any) (string, error) {
	roleID := id + "Role"
	role := map[string]any{
		samKeyAssumeRole:  servicePrincipalTrust("lambda.amazonaws.com"),
		samKeyManagedARNs: toSubs([]any{"arn:${AWS::Partition}:iam::aws:policy/" + policy}),
		samKeyTags:        managedTags(nil),
	}

	if len(inline) > 0 {
		role["Policies"] = inline
	}

	if props[samKeyPropagate] == true {
		if tags := asMap(props[scopeTags]); len(tags) > 0 {
			role[samKeyTags] = combineManagedTags(asList(role[samKeyTags]), tags)
		}
	}

	return roleID, t.put(roleID, map[string]any{samKeyType: resTypeIAMRole, samKeyProps: role})
}

func (t *samTranslator) translateCapacityProvider(id string, r map[string]any) error {
	props := asMap(r[samKeyProps])
	if err := samTopShape(id, props, samCapacityProviderShape()); err != nil {
		return err
	}

	inst := asMap(props["InstanceRequirements"])
	if inst["AllowedTypes"] != nil && inst["ExcludedTypes"] != nil {
		return samErr(id, "Properties 'InstanceRequirements.AllowedTypes' and 'InstanceRequirements.ExcludedTypes' "+
			"are mutually exclusive.")
	}

	t.pass = passAttrs(r)
	defer func() { t.pass = nil }()

	cp := map[string]any{
		samKeyVpcConfig: samCapacityVpc(asMap(props[samKeyVpcConfig])),
		samKeyTags:      managedTags(asMap(props[scopeTags])),
	}
	if v := props["CapacityProviderName"]; v != nil {
		cp["CapacityProviderName"] = v
	}

	operator := props[samKeyOperatorRole]
	if operator == nil {
		roleID, err := t.putManagedRole(id+"Operator", props, "AWSLambdaManagedEC2ResourceOperator", nil)
		if err != nil {
			return err
		}

		operator = samGetAtt(roleID, attrNameArn)
	}

	cp["PermissionsConfig"] = map[string]any{"CapacityProviderOperatorRoleArn": operator}
	samCapacityOptional(cp, props, inst)

	if props[samKeyPropagate] == true {
		if tags := asMap(props[scopeTags]); len(tags) > 0 {
			cp[samKeyTags] = combineManagedTags(asList(cp[samKeyTags]), tags)
		}
	}

	base := map[string]any{samKeyType: samTypeCapacityProvider, samKeyProps: cp}
	carryAttrs(r, base)

	return t.put(id, base)
}

func samCapacityVpc(vpc map[string]any) map[string]any {
	out := map[string]any{samKeySubnetIDs: vpc[samKeySubnetIDs]}
	if v := vpc[samKeySGIDs]; v != nil {
		out[samKeySGIDs] = v
	}

	return out
}

func samCapacityOptional(cp, props, inst map[string]any) {
	if len(inst) > 0 {
		req := map[string]any{}
		for from, to := range map[string]string{
			samKeyArchitectures: samKeyArchitectures,
			"AllowedTypes":      "AllowedInstanceTypes",
			"ExcludedTypes":     "ExcludedInstanceTypes",
		} {
			if v := inst[from]; v != nil {
				req[to] = v
			}
		}

		cp["InstanceRequirements"] = req
	}

	if sc := asMap(props["ScalingConfig"]); len(sc) > 0 {
		cp["CapacityProviderScalingConfig"] = samScalingConfig(sc)
	}

	if v := props[samKeyKmsKeyArn]; v != nil {
		cp[samKeyKmsKeyArn] = v
	}

	if v := props[samKeyLoggingConfig]; v != nil {
		cp["TelemetryConfig"] = map[string]any{samKeyLoggingConfig: v}
	}

	if mrt := asMap(props["ManagedResourceTags"]); len(mrt) > 0 {
		if tags, has := mrt[scopeTags]; has {
			cp["PropagateTags"] = map[string]any{"Mode": "Explicit", "ExplicitTags": samTagList(asMap(tags))}
		}
	}
}

func samScalingConfig(sc map[string]any) map[string]any {
	out := map[string]any{}
	if v := sc["MaxVCpuCount"]; v != nil {
		out["MaxVCpuCount"] = v
	}

	var policies []any

	for _, p := range []struct{ key, metric string }{
		{"AverageCPUUtilization", "LambdaCapacityProviderAverageCPUUtilization"},
		{"AverageGPUUtilization", "LambdaCapacityProviderAverageGPUUtilization"},
	} {
		if v := sc[p.key]; v != nil {
			policies = append(policies, map[string]any{"PredefinedMetricType": p.metric, "TargetValue": v})
		}
	}

	if len(policies) > 0 {
		out["ScalingMode"], out["ScalingPolicies"] = "Manual", policies
	} else {
		out["ScalingMode"] = "Auto"
	}

	return out
}

func samComputeTypesCheck(id string, props map[string]any) error {
	raw, present := props["ComputeTypes"]
	if !present || raw == nil {
		return nil
	}

	ct, ok := raw.([]any)
	if !ok {
		return samErr(id, "Property 'ComputeTypes' is of an invalid type.")
	}

	if len(ct) != 1 {
		return samErr(id, "'ComputeTypes' must contain exactly one value, got %d.", len(ct))
	}

	for _, c := range ct {
		if s, isStr := c.(string); !samIntrinsicValue(c) &&
			(!isStr || (s != samComputeMicroVM && s != samComputeWebFunction)) {
			return samErr(
				id,
				"'ComputeTypes' values must be one of [%s %s], got %v.",
				samComputeMicroVM,
				samComputeWebFunction,
				c,
			)
		}
	}

	return nil
}

func samNetworkConnectorChecks(id string, props map[string]any) error {
	if err := samComputeTypesCheck(id, props); err != nil {
		return err
	}

	vpc := asMap(props[samKeyVpcConfig])
	if p, ok := vpc["NetworkProtocol"].(string); ok && p != "IPv4" && p != "DualStack" {
		return samErr(id, "'VpcConfig.NetworkProtocol' must be one of [IPv4 DualStack], got %q.", p)
	}

	if ip := asMap(vpc["ElasticIpConfiguration"]); !samIntrinsicValue(ip) {
		if ty, ok := ip[samKeyType].(string); ok && ty != samElasticIPNone && ty != "ServiceManaged" {
			return samErr(
				id,
				"'VpcConfig.ElasticIpConfiguration.Type' must be one of [None ServiceManaged], got %q.",
				ty,
			)
		}
	}

	return nil
}

func samMayUseElasticIP(vpc map[string]any) bool {
	cfg, present := vpc["ElasticIpConfiguration"]
	if !present || cfg == nil {
		return false
	}

	m := asMap(cfg)
	if m == nil || samIntrinsicValue(cfg) {
		return true
	}

	return m[samKeyType] != samElasticIPNone
}

func samElasticIPPolicyDoc() map[string]any {
	sub := func(res string) any { return map[string]any{samKeyFnSub: "arn:${AWS::Partition}:ec2:*:*:" + res} }

	return map[string]any{
		"PolicyName": samElasticIPPolicy,
		"PolicyDocument": map[string]any{
			samKeyVersion: samPolicyVersion,
			samKeyStatement: []any{
				map[string]any{
					samKeyEffect:   stackPolicyEffectAllow,
					samKeyAction:   "ec2:AllocateAddress",
					samKeyResource: sub("elastic-ip/*"),
				},
				map[string]any{
					samKeyEffect:   stackPolicyEffectAllow,
					samKeyAction:   "ec2:AssociateAddress",
					samKeyResource: sub("elastic-ip/*"),
					samKeyCondition: map[string]any{
						"StringLike": map[string]any{"aws:ResourceTag/aws:lambda:networkConnectorId": "nc-*"},
					},
				},
				map[string]any{
					samKeyEffect:   stackPolicyEffectAllow,
					samKeyAction:   []any{"ec2:AllocateAddress", "ec2:AssociateAddress"},
					samKeyResource: sub("network-interface/*"),
					samKeyCondition: map[string]any{condStringEquals: map[string]any{
						"ec2:ManagedResourceOperator": "network-connectors.lambda.amazonaws.com",
					}},
				},
			},
		},
	}
}

func (t *samTranslator) translateNetworkConnector(id string, r map[string]any) error {
	props := asMap(r[samKeyProps])
	if err := samNetworkConnectorChecks(id, props); err != nil {
		return err
	}

	if err := samTopShape(id, props, samNetworkConnectorShape()); err != nil {
		return err
	}

	t.pass = passAttrs(r)
	defer func() { t.pass = nil }()

	vpc := asMap(props[samKeyVpcConfig])
	compute := []any{samComputeMicroVM}

	if ct, ok := props["ComputeTypes"].([]any); ok && len(ct) > 0 {
		compute = ct
	}

	operator := props[samKeyOperatorRole]
	if operator == nil {
		var inline []any
		if samMayUseElasticIP(vpc) {
			inline = []any{samElasticIPPolicyDoc()}
		}

		roleID, err := t.putManagedRole(id+"Operator", props, "AWSLambdaNetworkConnectorOperatorPolicy", inline)
		if err != nil {
			return err
		}

		operator = samGetAtt(roleID, attrNameArn)
	}

	egress := maps.Clone(vpc)
	egress["AssociatedComputeResourceTypes"] = compute
	nc := map[string]any{
		"Configuration":    map[string]any{"VpcEgressConfiguration": egress},
		samKeyOperatorRole: operator,
		samKeyTags:         managedTags(asMap(props[scopeTags])),
	}

	if v := props[attrNameName]; v != nil {
		nc["Name"] = v
	}

	if props[samKeyPropagate] == true {
		if tags := asMap(props[scopeTags]); len(tags) > 0 {
			nc[samKeyTags] = combineManagedTags(asList(nc[samKeyTags]), tags)
		}
	}

	base := map[string]any{samKeyType: samTypeNetworkConnector, samKeyProps: nc}
	carryAttrs(r, base)

	return t.put(id, base)
}
