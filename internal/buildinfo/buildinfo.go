// Package buildinfo exposes binary version and Go build metadata.
package buildinfo

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

// version is overridden at link time via -ldflags.
var version = "dev"

// Info describes the running binary build.
type Info struct {
	Version   string
	Commit    string
	GoVersion string
}

// Get returns build metadata for the current binary.
func Get() Info {
	bi, _ := debug.ReadBuildInfo()
	return fromBuildInfo(version, bi)
}

func fromBuildInfo(ver string, bi *debug.BuildInfo) Info {
	if ver == "" {
		ver = "dev"
	}
	info := Info{
		Version:   ver,
		Commit:    "unknown",
		GoVersion: runtime.Version(),
	}
	if bi == nil {
		return info
	}
	if bi.GoVersion != "" {
		info.GoVersion = bi.GoVersion
	}
	var modified bool
	for _, setting := range bi.Settings {
		switch setting.Key {
		case "vcs.revision":
			if setting.Value != "" {
				info.Commit = setting.Value
			}
		case "vcs.modified":
			modified = setting.Value == "true"
		}
	}
	if modified && info.Commit != "unknown" {
		info.Commit += "-dirty"
	}
	return info
}

// String formats build metadata for CLI output.
func (i Info) String() string {
	return fmt.Sprintf("garage-controller %s (commit %s, %s)", i.Version, i.Commit, i.GoVersion)
}
