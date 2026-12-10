package core

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestOverseasBuildTargetsUseOneActiveServicePerImage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.json")
	const compose = `{"services":{
		"migrate":{"image":"posthog:test","build":{"context":"."}},
		"web":{"image":"posthog:test","build":{"context":"."}},
		"ingestion":{"image":"posthog-node:test","build":{"context":"."}},
		"db":{"image":"postgres:15"},
		"disabled":{"image":"worker:test","build":{"context":"."}}
	}}`
	if err := os.WriteFile(path, []byte(compose), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := overseasBuildTargets(path, []string{"migrate", "web", "db", "ingestion"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"migrate", "ingestion"}; !slices.Equal(got, want) {
		t.Fatalf("build targets = %v, want %v", got, want)
	}
}
