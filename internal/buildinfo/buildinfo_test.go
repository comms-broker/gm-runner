package buildinfo

import (
	"runtime/debug"
	"testing"
)

func TestFromBuildInfo(t *testing.T) {
	tests := []struct {
		name         string
		bi           *debug.BuildInfo
		wantRevision string
		wantModified bool
		wantProtocol string
	}{
		{name: "no build info", bi: nil, wantProtocol: unknownProtocol},
		{name: "no vcs settings", bi: &debug.BuildInfo{Settings: []debug.BuildSetting{{Key: "-trimpath", Value: "true"}}}, wantProtocol: unknownProtocol},
		{
			name: "clean checkout",
			bi: &debug.BuildInfo{
				Settings: []debug.BuildSetting{
					{Key: "vcs", Value: "git"},
					{Key: "vcs.revision", Value: "0123456789abcdef0123456789abcdef01234567"},
					{Key: "vcs.modified", Value: "false"},
				},
				Deps: []*debug.Module{{Path: "github.com/rs/zerolog", Version: "v1.35.1"}, {Path: ProtocolModule, Version: "v0.2611.0"}},
			},
			wantRevision: "0123456789abcdef0123456789abcdef01234567",
			wantProtocol: "v0.2611.0",
		},
		{
			name: "modified checkout with a replaced protocol library",
			bi: &debug.BuildInfo{
				Settings: []debug.BuildSetting{
					{Key: "vcs.revision", Value: "fedcba9876543210fedcba9876543210fedcba98"},
					{Key: "vcs.modified", Value: "true"},
				},
				Deps: []*debug.Module{{Path: ProtocolModule, Version: "v0.2611.0", Replace: &debug.Module{Path: "../fork", Version: "v0.2611.1"}}},
			},
			wantRevision: "fedcba9876543210fedcba9876543210fedcba98",
			wantModified: true,
			wantProtocol: "v0.2611.1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := fromBuildInfo(Version, tt.bi)
			want := Info{Version: Version, Revision: tt.wantRevision, Modified: tt.wantModified, ProtocolVersion: tt.wantProtocol, SourceURL: SourceURL}
			if got != want {
				t.Fatalf("fromBuildInfo() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestVersionFromTheModule(t *testing.T) {
	tests := []struct {
		name, linked, module, want string
	}{
		{name: "go install of a release", linked: "dev", module: "v1.2.3", want: "v1.2.3"},
		{name: "a build outside version control", linked: "dev", module: "(devel)", want: "dev"},
		{name: "no module version", linked: "dev", module: "", want: "dev"},
		{name: "a commit after a tag", linked: "dev", module: "v1.2.4-0.20261014010000-f7d12a47976a", want: "dev"},
		{name: "a pre-release", linked: "dev", module: "v1.2.3-rc.1", want: "dev"},
		{name: "a leading zero", linked: "dev", module: "v1.02.3", want: "dev"},
		{name: "a version set at link time", linked: "v1.3.0", module: "v1.2.3", want: "v1.3.0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bi := &debug.BuildInfo{Main: debug.Module{Path: "github.com/comms-broker/gm-runner", Version: tt.module}}
			if got := fromBuildInfo(tt.linked, bi).Version; got != tt.want {
				t.Fatalf("version linked %q, module %q: got %q, want %q", tt.linked, tt.module, got, tt.want)
			}
		})
	}
}

func TestReadDefaults(t *testing.T) {
	got := Read()
	if got.Version != "dev" || got.SourceURL != "https://github.com/comms-broker/gm-runner" {
		t.Fatalf("Read() = %+v, want version dev and the public source URL", got)
	}
}

func TestLinkedCommitReplacesTheVCSRevision(t *testing.T) {
	vcs := Info{Version: "v1.0.0", Revision: "0123", Modified: true, SourceURL: SourceURL}
	if got := withCommit(vcs, ""); got != vcs {
		t.Fatalf("no linked commit changed the info: %+v", got)
	}
	if got := withCommit(vcs, "0123"); got != vcs {
		t.Fatalf("the same commit changed the info: %+v", got)
	}
	got := withCommit(Info{Version: "v1.0.0", SourceURL: SourceURL}, "abcdef")
	if got.Revision != "abcdef" || got.Modified {
		t.Fatalf("linked commit = %+v", got)
	}
}
