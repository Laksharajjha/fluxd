package tx

import (
	"path/filepath"
	"testing"
)

func tempCoordinatorPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "coordinator.wal")
}
