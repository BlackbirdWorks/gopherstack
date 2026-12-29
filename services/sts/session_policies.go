package sts

func inlineSessionPolicies(policy string) []string {
	if policy == "" {
		return nil
	}

	return []string{policy}
}
