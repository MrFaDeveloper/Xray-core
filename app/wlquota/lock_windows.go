//go:build windows

package wlquota

import "os"

// The journal collector runs only on Linux nodes; Windows builds append
// without an advisory lock.
func lockFile(*os.File) error   { return nil }
func unlockFile(*os.File) error { return nil }
