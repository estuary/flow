// Package testsupport configures child processes used by catalog-building tests.
package testsupport

import (
	"os"
	"path/filepath"
)

// AddFlowBinaries makes the Bazel-built tools available to flowctl and its children.
func AddFlowBinaries() {
	var root = os.Getenv("TEST_SRCDIR")
	if root == "" {
		return
	}
	var dir = filepath.Join(root, os.Getenv("TEST_WORKSPACE"), "go", "bindings", "stack-bin")
	if err := os.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH")); err != nil {
		panic(err)
	}
}
