// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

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
// the server enrolls; and a server whose connection it cannot read from
// says why in Records, and runs on.
func TestProvider(t *testing.T) {
	pl := Plugin(Options{})
	if pl.PluginType() != inter.AgentProviderPlugin {
		t.Fatalf("plugin type = %v, want an agent provider", pl.PluginType())
	}
	if _, ok := pl.PluginInstance().(server.AgentProvider); !ok {
		t.Fatalf("the plugin instance %T is not a server.AgentProvider", pl.PluginInstance())
	}

	for _, provision := range []bool{true, false} {
		ctrl := gomock.NewController(t)
		fw := imock.NewMockFramework(ctrl)
		cfg := config.NewConfigForTests()
		fw.EXPECT().ProvisionMode().Return(provision).AnyTimes()
		fw.EXPECT().Configuration().Return(cfg).AnyTimes()
		cond := &conditions{}
		p := Plugin(Options{Conditions: cond}).PluginInstance().(server.AgentProvider)
		// The connection is nil, which has no NATS connection.
		if err := p.RegisterAgents(t.Context(), &fakeManager{fw: fw}, nil, quietLog()); err != nil {
			t.Fatalf("RegisterAgents: %v; it must not stop the server", err)
		}
		c := cond.last()
		switch {
		case provision && c.Reason != "":
			t.Errorf("while enrolling, Records = %+v, want none set", c)
		case !provision && (c.Status != status.False || c.Reason != BucketUnavailable):
			t.Errorf("Records = %+v, want False, %s", c, BucketUnavailable)
		}
	}
}
