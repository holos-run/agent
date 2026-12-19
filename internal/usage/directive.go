// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/encoding/protojson"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// The names of the hub that the agent shares with the console.
const (
	// Subject is the Machine Room submission subject of a usage snapshot.
	// The site's SUBMIT stream holds it as
	// choria.submission.in.holos.console.usage, and Machine Room
	// replicates it to the hub as machine_room.submit.holos.console.usage.
	Subject = "holos.console.usage"
	// ConfigBucket is the key-value bucket Machine Room copies down from
	// the hub to the site, where the console writes each agent's
	// directive.
	ConfigBucket = "CONFIG"
)

// DirectiveKey returns the key of ConfigBucket that holds the directive of
// the agent whose ID, the last part of its name, is agentID.
func DirectiveKey(agentID string) string {
	return "holos.console.agents." + agentID + ".directive"
}

// Mode is what the agent does about its reports.
type Mode int

// The modes of the agent.
const (
	// Report: the agent sends its counts each interval.
	Report Mode = iota
	// Pause: the agent sends a snapshot with no counts each interval, so
	// the console still sees it run.
	Pause
	// Stop: the agent sends nothing until its Pod restarts.
	Stop
)

func (m Mode) String() string {
	switch m {
	case Pause:
		return "pause"
	case Stop:
		return "stop"
	}
	return "report"
}

// Directive is what the console told the agent last.
type Directive struct {
	// Interval is how long the agent waits between reports. Zero keeps the
	// agent's own interval.
	Interval time.Duration
	Mode     Mode
}

// ParseDirective reads a directive, a ReportUsageSnapshotResponse in
// protobuf JSON, as the console writes it.
func ParseDirective(b []byte) (Directive, error) {
	var m consolev1.ReportUsageSnapshotResponse
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(b, &m); err != nil {
		return Directive{}, fmt.Errorf("not a ReportUsageSnapshotResponse in protobuf JSON: %w", err)
	}
	var d Directive
	if ri := m.GetReportInterval(); ri != nil && ri.CheckValid() == nil && ri.AsDuration() > 0 {
		d.Interval = ri.AsDuration()
	}
	switch m.GetReportingMode() {
	case consolev1.Agent_REPORTING_MODE_PAUSE:
		d.Mode = Pause
	case consolev1.Agent_REPORTING_MODE_STOP:
		d.Mode = Stop
	default:
		// Unset, REPORT, and a mode this release does not know keep the
		// agent reporting, as the contract says of unset.
		d.Mode = Report
	}
	return d, nil
}

// DirectiveSource reads the agent's directive. It returns nil and no error
// while there is none.
type DirectiveSource interface {
	Directive(ctx context.Context) ([]byte, error)
}

// KVDirective reads the directive from the site's own copy of the CONFIG
// bucket, through the site's connection to its broker.
type KVDirective struct {
	JetStream jetstream.JetStream
	Key       string

	kv jetstream.KeyValue
}

// Directive returns the value of the key, or nil while the bucket or the
// key does not exist.
func (k *KVDirective) Directive(ctx context.Context) ([]byte, error) {
	if k.kv == nil {
		kv, err := k.JetStream.KeyValue(ctx, ConfigBucket)
		if errors.Is(err, jetstream.ErrBucketNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("bucket %s: %w", ConfigBucket, err)
		}
		k.kv = kv
	}
	e, err := k.kv.Get(ctx, k.Key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s of bucket %s: %w", k.Key, ConfigBucket, err)
	}
	return e.Value(), nil
}
