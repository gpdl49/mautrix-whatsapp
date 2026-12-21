//go:build !linux

package callvideo

// Development hosts have no Linux procfs. Deployment is Linux only.
func protectParent() error { return nil }
