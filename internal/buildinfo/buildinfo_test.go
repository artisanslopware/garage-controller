package buildinfo

import (
	"runtime"
	"runtime/debug"
	"testing"
)

func TestFromBuildInfo(t *testing.T) {
	t.Run("defaults when build info is nil", func(t *testing.T) {
		got := fromBuildInfo("", nil)
		want := Info{Version: "dev", Commit: "unknown", GoVersion: runtime.Version()}
		if got != want {
			t.Fatalf("fromBuildInfo = %+v, want %+v", got, want)
		}
	})

	t.Run("extracts vcs revision and go version", func(t *testing.T) {
		bi := &debug.BuildInfo{
			GoVersion: "go1.26.0",
			Settings: []debug.BuildSetting{
				{Key: "vcs.revision", Value: "abcdef123456"},
				{Key: "vcs.modified", Value: "false"},
			},
		}
		got := fromBuildInfo("v0.1.0-alpha.1", bi)
		want := Info{Version: "v0.1.0-alpha.1", Commit: "abcdef123456", GoVersion: "go1.26.0"}
		if got != want {
			t.Fatalf("fromBuildInfo = %+v, want %+v", got, want)
		}
		if got.String() != "garage-controller v0.1.0-alpha.1 (commit abcdef123456, go1.26.0)" {
			t.Fatalf("String() = %q", got.String())
		}
	})

	t.Run("marks dirty commits", func(t *testing.T) {
		bi := &debug.BuildInfo{
			GoVersion: "go1.26.0",
			Settings: []debug.BuildSetting{
				{Key: "vcs.revision", Value: "abcdef123456"},
				{Key: "vcs.modified", Value: "true"},
			},
		}
		got := fromBuildInfo("dev", bi)
		if got.Commit != "abcdef123456-dirty" {
			t.Fatalf("Commit = %q, want abcdef123456-dirty", got.Commit)
		}
	})
}
