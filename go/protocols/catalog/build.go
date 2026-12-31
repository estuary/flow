package catalog

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/estuary/flow/go/pkgbin"
	pf "github.com/estuary/flow/go/protocols/flow"
)

// BuildArgs are arguments of the Build function.
type BuildArgs struct {
	pf.BuildAPI_Config
	// Directory which roots fetched file:// resolutions. Required.
	FileRoot string
}

// Build runs the configured catalog build by executing the `flowctl` binary.
func Build(args BuildArgs) error {
	if err := args.BuildAPI_Config.Validate(); err != nil {
		return fmt.Errorf("validating configuration: %w", err)
	} else if args.FileRoot == "" {
		return fmt.Errorf("FileRoot is required")
	}

	var flowctl, err = pkgbin.Locate("flowctl")
	if err != nil {
		return fmt.Errorf("finding flowctl binary: %w", err)
	}

	// Tests use a relative FileRoot, but `flowctl` requires an absolute path.
	if args.FileRoot, err = filepath.Abs(args.FileRoot); err != nil {
		return fmt.Errorf("resolving FileRoot: %w", err)
	}

	var v = []string{
		"raw",
		"build",
		"--network", args.ConnectorNetwork,
		"--build-id", args.BuildId,
		"--db-path", args.BuildDb,
		"--file-root", args.FileRoot,
		"--source", args.Source,
	}

	var cmd = exec.Command(flowctl, v...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, os.Stdout, os.Stderr

	if err = cmd.Run(); err != nil {
		return fmt.Errorf("catalog build failed: %w", err)
	}
	return nil
}
