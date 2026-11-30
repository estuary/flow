package bindings

import (
	"os"
	"testing"

	"github.com/estuary/flow/go/bindings/testsupport"
)

// BuildCatalog and its child processes locate Flow executables on PATH.
func TestMain(m *testing.M) {
	testsupport.AddFlowBinaries()
	os.Exit(m.Run())
}
