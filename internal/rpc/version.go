package rpc

import (
	"github.com/comms-broker/gm-runner/internal/metrics"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	SourceURL = "https://github.com/comms-broker/gm-runner"
	License   = "AGPL-3.0-or-later"
)

type VersionInfo struct {
	Version         string
	Commit          string
	Engine          string
	ProtocolVersion string
}

func (v VersionInfo) Response() *runnerv1.VersionResponse {
	return &runnerv1.VersionResponse{
		Version:         v.Version,
		Commit:          v.Commit,
		Channel:         runnerv1.Channel_CHANNEL_GM,
		Engine:          v.Engine,
		ProtocolVersion: v.ProtocolVersion,
		SourceUrl:       SourceURL,
		License:         License,
	}
}

type Metrics interface {
	SendOutcome(outcome string)
}

type registryMetrics struct{ sends *metrics.CounterVec }

func NewMetrics(reg *metrics.Registry) Metrics {
	return registryMetrics{sends: reg.CounterVec("commsbroker_runner_send_total", "Send calls answered, by outcome.", "outcome")}
}

func (m registryMetrics) SendOutcome(outcome string) { m.sends.With(outcome).Inc() }

type nopMetrics struct{}

func (nopMetrics) SendOutcome(string) {}
