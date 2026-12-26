package image

import (
	mobyimage "github.com/moby/moby/api/types/image"

	compatfilters "github.com/blackbirdworks/gopherstack/internal/dockercompat/api/types/filters"
)

// Summary aliases the Moby image summary type.
type Summary = mobyimage.Summary

// DeleteResponse aliases the Moby image delete response type.
type DeleteResponse = mobyimage.DeleteResponse

// PullOptions models the subset of image pull options used in this repo.
type PullOptions struct {
	// RegistryAuth is the base64url-encoded AuthConfig JSON sent as X-Registry-Auth.
	RegistryAuth string
	// Platform is "os/arch[/variant]"; empty pulls for the daemon's platform.
	Platform string
	All      bool
}

// ListOptions models the subset of image list options used in this repo.
type ListOptions struct {
	Filters    compatfilters.Args
	All        bool
	Identity   bool
	Manifests  bool
	SharedSize bool
}

// RemoveOptions models the subset of image remove options used in this repo.
type RemoveOptions struct {
	Force         bool
	PruneChildren bool
}
