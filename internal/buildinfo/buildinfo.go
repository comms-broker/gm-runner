// Package buildinfo reports the version, VCS state, protocol library version and source of the running binary.
package buildinfo

import (
	"regexp"
	"runtime/debug"
)

const (
	unreleased      = "dev"
	SourceURL       = "https://github.com/comms-broker/gm-runner"
	ProtocolModule  = "go.mau.fi/mautrix-gmessages"
	unknownProtocol = "unknown"
)

var (
	Version = unreleased
	Commit  = ""
)

var releaseVersion = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)

type Info struct {
	Version         string
	Revision        string
	Modified        bool
	ProtocolVersion string
	SourceURL       string
}

func Read() Info {
	bi, _ := debug.ReadBuildInfo()
	return withCommit(fromBuildInfo(Version, bi), Commit)
}

func withCommit(info Info, commit string) Info {
	if commit != "" && commit != info.Revision {
		info.Revision, info.Modified = commit, false
	}
	return info
}

func fromBuildInfo(version string, bi *debug.BuildInfo) Info {
	info := Info{Version: version, ProtocolVersion: unknownProtocol, SourceURL: SourceURL}
	if bi == nil {
		return info
	}
	if version == unreleased && releaseVersion.MatchString(bi.Main.Version) {
		info.Version = bi.Main.Version
	}
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			info.Revision = s.Value
		case "vcs.modified":
			info.Modified = s.Value == "true"
		}
	}
	for _, dep := range bi.Deps {
		if dep.Path != ProtocolModule {
			continue
		}
		if dep.Replace != nil && dep.Replace.Version != "" {
			info.ProtocolVersion = dep.Replace.Version
		} else if dep.Version != "" {
			info.ProtocolVersion = dep.Version
		}
	}
	return info
}
