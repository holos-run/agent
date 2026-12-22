// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package status

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/kubernetes"
)

// The intervals a Writer uses when its own are not set.
const (
	// DefaultInterval is how often a Writer writes the status when nothing
	// changed, so its LastProbeTime shows the agent still looks.
	DefaultInterval = time.Minute
	// DefaultLogInterval is how often a Writer logs again a condition that
	// is not True and has not changed.
	DefaultLogInterval = time.Minute
)

// The backoff of a Writer after the API refused or failed a write.
const (
	minBackoff = 5 * time.Second
	maxBackoff = 5 * time.Minute
)

// flushTick is how often Run looks whether a write is due.
const flushTick = 5 * time.Second

// Writer holds the agent's conditions in memory, logs each when it changes,
// and writes them as status.json to the ConfigMap holos-agent-status by
// server-side apply, as the field manager holos-agent, or to the ConfigMap
// and as the field manager its fields name. It writes when a
// condition changes and each Interval, and backs off when the API fails. It
// never stops the agent: a write that fails is logged and tried again.
//
// The Writer does not make the ConfigMap. A HolosAgent and holos-agent.yaml
// both make it, and an agent that made it again while its HolosAgent is
// deleted would leave it behind.
type Writer struct {
	// Client writes the ConfigMap. With none, the Writer only logs.
	Client kubernetes.Interface
	// Namespace is the site's namespace, which holds the ConfigMap.
	Namespace string
	// ConfigMap is the name of the ConfigMap. ConfigMapName if empty.
	ConfigMap string
	// FieldManager is the field manager the Writer applies Key with.
	// The package's FieldManager if empty.
	FieldManager string
	// Remedies are the remedies the Writer ends each message with.
	// AgentRemedies if ByReason is nil.
	Remedies Remedies
	// Log is where the Writer logs the conditions.
	Log *logrus.Entry
	// File, if set, is a file the Writer writes the same JSON to, which the
	// agent's facts read.
	File string
	// Interval is how often to write when nothing changed.
	// DefaultInterval if not positive.
	Interval time.Duration
	// LogInterval is how often to log again a condition that is not True
	// and has not changed. DefaultLogInterval if not positive.
	LogInterval time.Duration
	// Now returns the time. time.Now if nil.
	Now func() time.Time

	mu         sync.Mutex
	status     Status
	logged     map[ConditionType]time.Time
	reconnects func() int64
	denied     func() int64
	changed    chan struct{}

	// Flush's own state, under flushMu.
	flushMu   sync.Mutex
	written   []byte
	writtenAt time.Time
	retryAt   time.Time
	backoff   time.Duration
	filed     []byte
	filedAt   time.Time
	fileErr   bool
}

// NewWriter returns a Writer of the namespace's status whose conditions are
// those of an agent that has not looked yet: Enrolled, UplinkConnected and
// IdentityValid and Reporting are Unknown, Starting.
func NewWriter(client kubernetes.Interface, namespace string, log *logrus.Entry) *Writer {
	return NewWriterWith(client, namespace, log, []Condition{
		{Type: Enrolled, Status: Unknown, Reason: Starting, Message: "the agent is starting"},
		{Type: UplinkConnected, Status: Unknown, Reason: Starting, Message: "the agent has not probed the uplink yet"},
		{Type: Reporting, Status: Unknown, Reason: Starting, Message: "the agent has not sent a usage report yet"},
		{Type: IdentityValid, Status: Unknown, Reason: Starting, Message: "the agent has not read the site's identity yet"},
	})
}

// NewWriterWith returns a Writer of the namespace's status whose
// conditions are initial, in that order. A program whose conditions are
// not the agent's makes its Writer with it, and sets the Writer's
// ConfigMap, FieldManager and Remedies.
func NewWriterWith(client kubernetes.Interface, namespace string, log *logrus.Entry, initial []Condition) *Writer {
	w := &Writer{
		Client:    client,
		Namespace: namespace,
		Log:       log,
		logged:    map[ConditionType]time.Time{},
		changed:   make(chan struct{}, 1),
	}
	w.status.Conditions = append([]Condition(nil), initial...)
	return w
}

// Set sets the condition of c's type, and the time the agent last looked.
// It ends c's message with the remedy of its reason, logs c in the same
// words when its status or reason changes, and each LogInterval while it is
// not True, and has Run write it soon if its status or reason changed.
func (w *Writer) Set(c Condition) {
	c = w.withRemedy(c)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.set(c)
}

// Remedy returns the remedy of the reason, as the Writer's Remedies say
// it, or "" if it needs nothing done.
func (w *Writer) Remedy(r Reason) string {
	if w.Remedies.ByReason == nil {
		return AgentRemedies.Of(r)
	}
	return w.Remedies.Of(r)
}

// withRemedy ends c's message with the remedy of its reason.
func (w *Writer) withRemedy(c Condition) Condition {
	if r := w.Remedy(c.Reason); r != "" {
		if c.Message == "" {
			c.Message = "Remedy: " + r
		} else {
			c.Message += ". Remedy: " + r
		}
	}
	return c
}

// set is Set with w.mu held.
func (w *Writer) set(c Condition) {
	now := w.now()
	w.status.LastProbeTime = now.UTC().Truncate(time.Second)
	prev, _ := w.status.Get(c.Type)
	w.status.Set(c)
	if prev.Status != c.Status || prev.Reason != c.Reason {
		w.signal()
	}
	if prev.Status == c.Status && prev.Reason == c.Reason &&
		(c.Status == True || now.Sub(w.logged[c.Type]) < positive(w.LogInterval, DefaultLogInterval)) {
		return
	}
	if w.logged == nil {
		w.logged = map[ConditionType]time.Time{}
	}
	w.logged[c.Type] = now
	log := w.Log.WithFields(logrus.Fields{"condition": c.Type, "status": c.Status, "reason": c.Reason})
	if w.Remedy(c.Reason) == "" {
		log.Infof("%s: %s", c.Reason, c.Message)
		return
	}
	log.Warnf("%s: %s", c.Reason, c.Message)
}

// SetIf sets c, as Set does, only if the condition of c's type has the
// reason given, and reports whether it did. The check and the set hold the
// Writer's lock together, so a condition another goroutine set since is
// kept.
func (w *Writer) SetIf(reason Reason, c Condition) bool {
	c = w.withRemedy(c)
	w.mu.Lock()
	defer w.mu.Unlock()
	if cur, _ := w.status.Get(c.Type); cur.Reason != reason {
		return false
	}
	w.set(c)
	return true
}

// Touch sets the time the agent last looked, with no condition changed.
func (w *Writer) Touch() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.status.LastProbeTime = w.now().UTC().Truncate(time.Second)
}

// Has reports whether the Writer holds a condition of the type.
func (w *Writer) Has(t ConditionType) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.status.Get(t)
	return ok
}

// Get returns the condition of the type.
func (w *Writer) Get(t ConditionType) Condition {
	w.mu.Lock()
	defer w.mu.Unlock()
	c, _ := w.status.Get(t)
	return c
}

// CountReconnects has the status carry the count f returns as
// UplinkReconnects.
func (w *Writer) CountReconnects(f func() int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reconnects = f
	w.signal()
}

// CountDenied has the status carry the count f returns as DeniedMessages.
// It does not have Run write: a program calls it before it looked at any
// condition.
func (w *Writer) CountDenied(f func() int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.denied = f
}

// Status returns a copy of the status.
func (w *Writer) Status() Status {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := Status{
		Conditions:    append([]Condition(nil), w.status.Conditions...),
		LastProbeTime: w.status.LastProbeTime,
	}
	if w.reconnects != nil {
		n := w.reconnects()
		s.UplinkReconnects = &n
	}
	if w.denied != nil {
		n := w.denied()
		s.DeniedMessages = &n
	}
	return s
}

// Run writes the status when it changes and each Interval until the
// context ends. It writes nothing before the first change, so the status it
// writes first is one the agent looked at.
func (w *Writer) Run(ctx context.Context) {
	t := time.NewTicker(flushTick)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return
	case <-w.changed:
	}
	for {
		_ = w.Flush(ctx)
		select {
		case <-ctx.Done():
			return
		case <-w.changed:
		case <-t.C:
		}
	}
}

// Flush writes the status to File and to the ConfigMap, each if a
// condition's status or reason, or a count, changed since
// its last write, or Interval passed since then. A message that changed
// alone waits for the Interval, so a message that names an address does
// not make a write at each probe. The ConfigMap is not written while the
// Writer backs off after a failed write; File is, and a failed write of File
// is tried again at the next Flush. Flush returns the error of a failed
// write to the ConfigMap, which it logged. Run calls it; the agent calls it
// once more as it stops. It is safe to call from more than one goroutine.
func (w *Writer) Flush(ctx context.Context) error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()
	now := w.now()
	s := w.Status()
	key, err := changeKey(s)
	if err != nil {
		return err
	}
	due := func(last []byte, at time.Time) bool {
		return !bytes.Equal(key, last) || now.Sub(at) >= positive(w.Interval, DefaultInterval)
	}
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if w.File != "" && due(w.filed, w.filedAt) {
		if err := writeFile(w.File, b); err != nil {
			if !w.fileErr {
				w.Log.Warnf("Could not write the status to %s, will try again: %v", w.File, err)
			}
			w.fileErr = true
		} else {
			w.filed, w.filedAt, w.fileErr = key, now, false
		}
	}
	if now.Before(w.retryAt) || !due(w.written, w.writtenAt) {
		return nil
	}
	if w.Client != nil {
		if err := w.apply(ctx, b); err != nil {
			w.backoff = min(max(2*w.backoff, minBackoff), maxBackoff)
			// Up to a fifth more, so agents that lost the API together do
			// not come back together.
			wait := w.backoff + rand.N(w.backoff/5+1)
			w.retryAt = now.Add(wait)
			w.Log.Warnf("Could not write the status to the ConfigMap %s, will try again in %s: %v", w.configMap(), wait.Round(time.Second), err)
			return err
		}
	}
	w.backoff, w.retryAt = 0, time.Time{}
	w.written, w.writtenAt = key, now
	return nil
}

// changeKey returns what of s a change of makes a write: each condition's
// type, status and reason, and the counts.
func changeKey(s Status) ([]byte, error) {
	k := Status{UplinkReconnects: s.UplinkReconnects, DeniedMessages: s.DeniedMessages}
	for _, c := range s.Conditions {
		k.Conditions = append(k.Conditions, Condition{Type: c.Type, Status: c.Status, Reason: c.Reason})
	}
	return json.Marshal(k)
}

// apply writes b to the key status.json of the ConfigMap by server-side
// apply. The apply carries the ConfigMap's uid, so it fails rather than
// make a ConfigMap deleted since the get. It forces: the agent alone writes
// the key, and takes it back from anyone who edited it.
func (w *Writer) apply(ctx context.Context, b []byte) error {
	name := w.configMap()
	cms := w.Client.CoreV1().ConfigMaps(w.Namespace)
	cm, err := cms.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if name == ConfigMapName {
			return fmt.Errorf("the ConfigMap %s does not exist in namespace %s; apply the HolosAgent or holos-agent.yaml again to make it", name, w.Namespace)
		}
		return fmt.Errorf("the ConfigMap %s does not exist in namespace %s; apply the manifest that made it again", name, w.Namespace)
	}
	if err != nil {
		return err
	}
	ac := corev1ac.ConfigMap(name, w.Namespace).
		WithUID(cm.UID).
		WithData(map[string]string{Key: string(b)})
	fm := w.FieldManager
	if fm == "" {
		fm = FieldManager
	}
	_, err = cms.Apply(ctx, ac, metav1.ApplyOptions{FieldManager: fm, Force: true})
	return err
}

// configMap returns the name of the ConfigMap the Writer writes.
func (w *Writer) configMap() string {
	if w.ConfigMap != "" {
		return w.ConfigMap
	}
	return ConfigMapName
}

// ReadFile reads a status a Writer wrote to its File.
func ReadFile(name string) (Status, error) {
	var s Status
	b, err := os.ReadFile(name)
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("read %s: %w", name, err)
	}
	return s, nil
}

// writeFile writes a temporary file and renames it, so a reader never sees
// a partial file.
func writeFile(name string, b []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(name), "."+filepath.Base(name)+".*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), name)
}

// signal has Run write soon. A Writer made without NewWriter has no
// channel, so Run writes at its next tick.
func (w *Writer) signal() {
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

func (w *Writer) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func positive(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}
