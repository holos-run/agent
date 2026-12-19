// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"context"
	"io"
	"testing"

	"github.com/choria-io/go-choria/config"
	"github.com/choria-io/go-choria/inter"
	imock "github.com/choria-io/go-choria/inter/imocks"
	"github.com/choria-io/go-choria/server"
	"github.com/choria-io/go-choria/server/agents"
	"github.com/sirupsen/logrus"
	"go.uber.org/mock/gomock"

	"github.com/holos-run/agent/internal/status"
)

// fakeManager is the agent manager Choria hands a provider.
type fakeManager struct{ fw inter.Framework }

func (m *fakeManager) RegisterAgent(context.Context, string, agents.Agent, inter.AgentConnector) error {
	return nil
}
func (m *fakeManager) UnregisterAgent(string, inter.AgentConnector) error { return nil }
func (m *fakeManager) ReplaceAgent(string, agents.Agent) error            { return nil }
func (m *fakeManager) Logger() *logrus.Entry                              { return quietLog() }
func (m *fakeManager) Choria() inter.Framework                            { return m.fw }

var _ server.AgentManager = (*fakeManager)(nil)

func quietLog() *logrus.Entry {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return logrus.NewEntry(l)
}

// TestProvider: the provider is an agent provider; it starts nothing while
// the server enrolls; and a site it cannot report for says why in
// Reporting.
func TestProvider(t *testing.T) {
	pl := Plugin(Options{})
	if pl.PluginType() != inter.AgentProviderPlugin {
		t.Fatalf("plugin type = %v, want an agent provider", pl.PluginType())
	}
	p, ok := pl.PluginInstance().(server.AgentProvider)
	if !ok {
		t.Fatalf("the plugin instance %T is not a server.AgentProvider", pl.PluginInstance())
	}

	cases := []struct {
		name      string
		provision bool
		options   map[string]string
		want      status.Reason
	}{
		{name: "provisioning", provision: true, want: ""},
		{name: "no agent id", options: map[string]string{"plugin.holos.project": "web", "plugin.holos.cluster": "dev-east"}, want: status.SubmitFailed},
		{name: "no cluster", options: map[string]string{"plugin.holos.project": "web", "plugin.holos.agent_id": "0f8b"}, want: status.NotPlaced},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			fw := imock.NewMockFramework(ctrl)
			cfg := config.NewConfigForTests()
			for k, v := range c.options {
				cfg.SetOption(k, v)
			}
			fw.EXPECT().ProvisionMode().Return(c.provision).AnyTimes()
			fw.EXPECT().Configuration().Return(cfg).AnyTimes()
			cond := &fakeConditions{}
			p := Plugin(Options{Conditions: cond}).PluginInstance().(server.AgentProvider)
			if err := p.RegisterAgents(context.Background(), &fakeManager{fw: fw}, nil, quietLog()); err != nil {
				t.Fatalf("RegisterAgents: %v; it must not stop the server", err)
			}
			if cond.last.Reason != c.want {
				t.Errorf("Reporting reason = %q (%s), want %q", cond.last.Reason, cond.last.Message, c.want)
			}
			if c.want != "" && cond.last.Status != status.False {
				t.Errorf("Reporting status = %s, want False", cond.last.Status)
			}
		})
	}
	_ = p
}
