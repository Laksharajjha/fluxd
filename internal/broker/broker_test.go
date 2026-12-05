package broker

import (
	"path/filepath"
	"testing"

)

func tempBrokerPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "broker.log")
}
