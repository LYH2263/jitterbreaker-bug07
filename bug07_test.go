package jitterbreaker_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	jb "github.com/LYH2263/go-jitterbreaker"
)

func TestBug07_ShutdownExportPreserves(t *testing.T) {
	reg := newReg(t)
	_ = reg.Register("shutdown/keep", nil)
	_, _ = reg.Execute(context.Background(), "shutdown/keep", func(ctx context.Context) error {
		return jb.ErrOpen
	})
	path := filepath.Join(t.TempDir(), "export.json")
	if err := reg.ShutdownExport(path); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var payload struct {
		Targets []jb.TargetInfo `json:"targets"`
	}
	if err := json.Unmarshal(b, &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Targets) == 0 {
		t.Fatal("export empty after shutdown")
	}
	found := false
	for _, ti := range payload.Targets {
		if ti.Name == "shutdown/keep" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("target missing from export")
	}
}
