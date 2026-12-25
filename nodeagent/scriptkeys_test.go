package nodeagent

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport/script"
)

func TestManagedPackageKeys(t *testing.T) {
	for id, data := range managedScriptPkgs {
		path := filepath.Join(t.TempDir(), id+".flux")
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if key, err := script.ProjectPackageKey(path, id); err != nil || key != script.OfficialKeyHex {
			t.Fatalf("%s: %v", id, err)
		}
		if _, err := script.ProjectPackageKey(path, "wrong"); err == nil {
			t.Fatal("accepted mismatched package")
		}
	}
	if path := os.Getenv("OPENFLUX_TEST_PREVIOUS_PACKAGE"); path != "" {
		if key, err := script.ProjectPackageKey(path, "bitrix"); err != nil || key != script.ForkKeyHex {
			t.Fatalf("old catalog: %v", err)
		}
	}
}
