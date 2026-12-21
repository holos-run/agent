// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/holos-run/api/brokerupdate"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
)

const updateRepo = "ghcr.io/holos-run/holos-broker"

func updateImage(v string) string {
	return updateRepo + "@" + updateDigest(v)
}

// updateDigest makes a digest that names the version v.
func updateDigest(v string) string { return fmt.Sprintf("sha256:%064x", []byte(v)) }

func releaseKey(seed byte) ed25519.PrivateKey {
	return ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
}

// directive is the record of an update to version, signed with key.
func directive(t *testing.T, key ed25519.PrivateKey, n int, version string, expire time.Time, replaces ...string) Record {
	t.Helper()
	d, err := brokerupdate.Sign(&consolev1.EmergencyUpdate{
		UpdateId: updateID(n), Image: updateRepo, ImageDigest: updateDigest(version), Version: version, ReplacesVersions: replaces,
		IssueTime: timestamppb.New(expire.Add(-24 * time.Hour)), ExpireTime: timestamppb.New(expire), Reason: "HOLOS-2026-1",
	}, key)
	if err != nil {
		t.Fatal(err)
	}
	b, err := protojson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return Record{Key: EmergencyUpdateKey, Value: b, Revision: uint64(n)}
}

func updateID(n int) string { return fmt.Sprintf("0f8b5c2e-1a3d-4e5f-9a0b-%012d", n) }

// updateWorld is a real API server with the broker's StatefulSet, as Argo CD
// applies it, and the broker's account.
type updateWorld struct {
	t      *testing.T
	admin  kubernetes.Interface
	broker kubernetes.Interface
	dir    string
	now    time.Time
	cond   *conditions
}

// apply writes the StatefulSet as the package renders it with the pin
// version, by server-side apply as Argo CD does. Argo CD leaves the image out
// of what it changes while UpdateFieldManager owns it.
func (w *updateWorld) apply(version string) {
	w.t.Helper()
	image := updateImage(version)
	if cur, err := w.admin.AppsV1().StatefulSets(brokerNS).Get(w.t.Context(), Name, metav1.GetOptions{}); err == nil && ownsImage(cur) {
		image, _ = imageOf(cur)
	}
	body := fmt.Sprintf(`{"apiVersion":"apps/v1","kind":"StatefulSet","metadata":{"name":%q,"namespace":%q,
		"annotations":{%q:%q,%q:%q}},
		"spec":{"serviceName":"x","selector":{"matchLabels":{"a":"b"}},"template":{"metadata":{"labels":{"a":"b"}},
		"spec":{"containers":[{"name":"broker","image":%q,"env":[{"name":"A","value":"1"}]}]}}}}`,
		Name, brokerNS, PinnedVersionAnnotation, version, PinnedImageAnnotation, updateImage(version), image)
	if _, err := w.admin.AppsV1().StatefulSets(brokerNS).Patch(w.t.Context(), Name, types.ApplyPatchType, []byte(body),
		metav1.PatchOptions{FieldManager: "argocd-controller", Force: ptr(true)}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *updateWorld) sts() *appsv1.StatefulSet {
	w.t.Helper()
	s, err := w.admin.AppsV1().StatefulSets(brokerNS).Get(w.t.Context(), Name, metav1.GetOptions{})
	if err != nil {
		w.t.Fatal(err)
	}
	return s
}

// updater is the broker of version after a start, on the same volume.
func (w *updateWorld) updater(version string) *Updater {
	return &Updater{
		Client: w.broker, Namespace: brokerNS, Version: version, Key: releaseKey(1).Public().(ed25519.PublicKey),
		File: filepath.Join(w.dir, layout.UpdateFile), Conditions: w.cond, Log: quietLog(), Now: func() time.Time { return w.now },
	}
}

func (w *updateWorld) want(step, image string, st status.ConditionStatus, reason status.Reason, running, seen string, state UpdateState) {
	w.t.Helper()
	if got, _ := imageOf(w.sts()); got != image {
		w.t.Errorf("%s: the image is %s, want %s", step, got, image)
	}
	if c := w.cond.last(); c.Type != ImagePinned || c.Status != st || c.Reason != reason {
		w.t.Errorf("%s: the condition is %+v, want %s %s", step, c, st, reason)
	}
	f := UpdateFacts(w.dir)
	str := func(k string) string { s, _ := f[k].(string); return s }
	if str(UpdateIDFact) != running || str(UpdateSeenIDFact) != seen || str(UpdateStateFact) != string(state) {
		w.t.Errorf("%s: the facts are %v, want running %q, seen %q %s", step, f, running, seen, state)
	}
}

func (w *updateWorld) handle(u *Updater, r Record) {
	w.t.Helper()
	if err := u.Handle(w.t.Context(), r); err != nil {
		w.t.Fatal(err)
	}
}

func (w *updateWorld) check(u *Updater) {
	w.t.Helper()
	if err := u.check(w.t.Context()); err != nil {
		w.t.Fatal(err)
	}
}

func (w *updateWorld) events(reason string) int {
	w.t.Helper()
	l, err := w.admin.CoreV1().Events(brokerNS).List(w.t.Context(), metav1.ListOptions{})
	if err != nil {
		w.t.Fatal(err)
	}
	n := 0
	for _, e := range l.Items {
		if e.Reason == reason && e.InvolvedObject.Name == Name {
			n++
		}
	}
	return n
}

// reset puts back a StatefulSet that git pins at version, and an empty
// volume.
func (w *updateWorld) reset(version string) {
	w.t.Helper()
	_ = w.admin.AppsV1().StatefulSets(brokerNS).Delete(w.t.Context(), Name, metav1.DeleteOptions{})
	_ = w.admin.CoreV1().Events(brokerNS).DeleteCollection(w.t.Context(), metav1.DeleteOptions{}, metav1.ListOptions{})
	w.dir = w.t.TempDir()
	w.cond = &conditions{}
	w.apply(version)
}

// grant gives the broker the rights the distro's package gives it for the
// emergency update.
func (w *updateWorld) grant() {
	w.t.Helper()
	const name = "holos-broker-emergency-update"
	rbac := w.admin.RbacV1()
	if _, err := rbac.Roles(brokerNS).Create(w.t.Context(), &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{"apps"}, Resources: []string{"statefulsets"}, ResourceNames: []string{Name}, Verbs: []string{"get", "patch"}},
		{APIGroups: []string{""}, Resources: []string{"events"}, Verbs: []string{"create"}},
	}}, metav1.CreateOptions{}); err != nil {
		w.t.Fatal(err)
	}
	if _, err := rbac.RoleBindings(brokerNS).Create(w.t.Context(), &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser}}}, metav1.CreateOptions{}); err != nil {
		w.t.Fatal(err)
	}
}

// TestUpdaterAgainstAPIServer runs the emergency update against a real
// kube-apiserver, which keeps the managed fields Argo CD reads.
func TestUpdaterAgainstAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	user, err := env.AddUser(envtest.User{Name: brokerUser}, nil)
	if err != nil {
		t.Fatal(err)
	}
	w := &updateWorld{t: t, admin: kubernetes.NewForConfigOrDie(cfg), broker: kubernetes.NewForConfigOrDie(user.Config()), now: time.Now()}
	if _, err := w.admin.CoreV1().Namespaces().Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: brokerNS}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	key, tomorrow := releaseKey(1), w.now.Add(24*time.Hour)
	run := func(name, pin string, f func(w *updateWorld)) {
		t.Run(name, func(t *testing.T) {
			sub := *w
			sub.t = t
			sub.reset(pin)
			f(&sub)
		})
	}

	run("a platform that opted out declines", "v0.11.0", func(w *updateWorld) {
		u := w.updater("v0.11.0")
		w.check(u)
		w.want("before", updateImage("v0.11.0"), status.True, EmergencyUpdateOff, "", "", "")
		w.handle(u, directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		w.want("the update", updateImage("v0.11.0"), status.True, EmergencyUpdateDeclined, "", updateID(1), UpdateDeclined)
		w.check(u)
		w.want("after", updateImage("v0.11.0"), status.True, EmergencyUpdateDeclined, "", updateID(1), UpdateDeclined)
	})

	w.grant()
	eventually(t, "the grant", func() bool {
		_, err := w.broker.AppsV1().StatefulSets(brokerNS).Get(t.Context(), Name, metav1.GetOptions{})
		return err == nil
	})

	run("an update is applied, stands, and gives way to git's next pin", "v0.11.0", func(w *updateWorld) {
		u := w.updater("v0.11.0")
		w.check(u)
		w.want("before", updateImage("v0.11.0"), status.True, Pinned, "", "", "")
		before := w.sts()
		rec := directive(t, key, 1, "v0.11.1", tomorrow, "v0.10.0", "v0.11.0")
		w.handle(u, rec)
		w.want("the update", updateImage("v0.11.1"), status.False, EmergencyUpdateInEffect, updateID(1), updateID(1), UpdateRunning)
		after := w.sts()
		if !ownsImage(after) {
			t.Error("UpdateFieldManager does not own the image, so Argo CD would undo it")
		}
		after.Spec.Template.Spec.Containers[0].Image = before.Spec.Template.Spec.Containers[0].Image
		if !reflect.DeepEqual(after.Spec, before.Spec) {
			t.Error("the update changed more than the image")
		}
		if n := w.events(string(EmergencyUpdateInEffect)); n != 1 {
			t.Errorf("%d events of the update, want 1", n)
		}

		// The new pod starts, and reads the directive again.
		u = w.updater("v0.11.1")
		w.check(u)
		w.want("the new pod", updateImage("v0.11.1"), status.False, EmergencyUpdateInEffect, updateID(1), updateID(1), UpdateRunning)
		w.handle(u, rec)
		w.want("a replay", updateImage("v0.11.1"), status.False, EmergencyUpdateInEffect, updateID(1), updateID(1), UpdateRunning)
		if n := w.events(string(EmergencyUpdateInEffect)); n != 1 {
			t.Errorf("%d events after a replay, want 1", n)
		}
		// It stays past the expiry.
		w.now = w.now.Add(48 * time.Hour)
		w.handle(u, rec)
		w.check(u)
		w.want("past the expiry", updateImage("v0.11.1"), status.False, EmergencyUpdateInEffect, updateID(1), updateID(1), UpdateRunning)

		// Git moves to another replaced version: the update stands.
		w.apply("v0.10.0")
		w.check(u)
		w.want("a pin the update replaces", updateImage("v0.11.1"), status.False, EmergencyUpdateInEffect, updateID(1), updateID(1), UpdateRunning)

		// Git moves past it.
		w.apply("v0.12.0")
		w.check(u)
		if got, _ := imageOf(w.sts()); got != updateImage("v0.12.0") {
			t.Errorf("the image is %s once git pins v0.12.0", got)
		}
		if ownsImage(w.sts()) {
			t.Error("UpdateFieldManager still owns the image, so Argo CD would ignore the next release")
		}
		if n := w.events("EmergencyUpdateEnded"); n != 1 {
			t.Errorf("%d events of the end, want 1", n)
		}
		if f := UpdateFacts(w.dir); f[UpdateIDFact] != nil {
			t.Errorf("the facts still name a running update: %v", f)
		}

		// The next release is Argo CD's again, and the directive read
		// again does nothing.
		u = w.updater("v0.12.0")
		w.handle(u, rec)
		w.want("a replay to a newer broker", updateImage("v0.12.0"), status.True, Pinned, "", updateID(1), UpdateNotNeeded)
		w.apply("v0.13.0")
		if got, _ := imageOf(w.sts()); got != updateImage("v0.13.0") {
			t.Errorf("Argo CD could not move the image to v0.13.0: %s", got)
		}
	})

	run("git pins the update's own image", "v0.11.0", func(w *updateWorld) {
		w.handle(w.updater("v0.11.0"), directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		w.apply("v0.11.1")
		u := w.updater("v0.11.1")
		w.check(u)
		w.want("after", updateImage("v0.11.1"), status.True, Pinned, "", updateID(1), UpdateRunning)
		if ownsImage(w.sts()) {
			t.Error("UpdateFieldManager still owns the image, so Argo CD would ignore the next release")
		}
		if !slices.ContainsFunc(w.sts().ManagedFields, func(m metav1.ManagedFieldsEntry) bool { return m.Manager == "argocd-controller" }) {
			t.Error("the hand over took Argo CD's fields away too")
		}
		// The directive read again keeps it so.
		w.handle(u, directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		w.want("a replay", updateImage("v0.11.1"), status.True, Pinned, "", updateID(1), UpdateNotNeeded)
	})

	run("a second update keeps the versions of the first", "v0.11.0", func(w *updateWorld) {
		w.handle(w.updater("v0.11.0"), directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		w.handle(w.updater("v0.11.1"), directive(t, key, 2, "v0.11.2", tomorrow, "v0.11.1"))
		u := w.updater("v0.11.2")
		w.check(u)
		w.want("the second", updateImage("v0.11.2"), status.False, EmergencyUpdateInEffect, updateID(2), updateID(2), UpdateRunning)
	})

	run("a broker that lost its volume learns what it runs", "v0.11.0", func(w *updateWorld) {
		rec := directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0")
		w.handle(w.updater("v0.11.0"), rec)
		w.dir = t.TempDir()
		u := w.updater("v0.11.1")
		w.check(u)
		w.want("before it reads its bucket", updateImage("v0.11.1"), status.False, ImageNotPinned, "", "", "")
		w.handle(u, rec)
		w.want("after", updateImage("v0.11.1"), status.False, EmergencyUpdateInEffect, updateID(1), updateID(1), UpdateRunning)
	})

	run("an admin who sets the image ends the update", "v0.11.0", func(w *updateWorld) {
		w.handle(w.updater("v0.11.0"), directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		if _, err := w.admin.AppsV1().StatefulSets(brokerNS).Patch(t.Context(), Name, types.StrategicMergePatchType,
			[]byte(`{"spec":{"template":{"spec":{"containers":[{"name":"broker","image":"`+updateImage("v0.11.0")+`"}]}}}}`),
			metav1.PatchOptions{FieldManager: "kubectl-set"}); err != nil {
			t.Fatal(err)
		}
		if ownsImage(w.sts()) {
			t.Error("UpdateFieldManager still owns the image")
		}
		w.check(w.updater("v0.11.0"))
		if c := w.cond.last(); c.Reason != Pinned {
			t.Errorf("the condition is %+v", c)
		}
		if f := UpdateFacts(w.dir); f[UpdateIDFact] != nil {
			t.Errorf("the facts still name a running update: %v", f)
		}
		// The directive still stands in the bucket. The broker does not
		// apply it again, however often it reads it.
		for range 2 {
			w.handle(w.updater("v0.11.0"), directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
			w.want("a replay", updateImage("v0.11.0"), status.True, EmergencyUpdateRefused, "", updateID(1), UpdateRefused)
		}
		// Another update is another matter.
		w.handle(w.updater("v0.11.0"), directive(t, key, 2, "v0.11.2", tomorrow, "v0.11.0", "v0.11.1"))
		w.want("the next update", updateImage("v0.11.2"), status.False, EmergencyUpdateInEffect, updateID(2), updateID(2), UpdateRunning)
	})

	run("an update whose change never landed is applied", "v0.11.0", func(w *updateWorld) {
		u := w.updater("v0.11.0")
		if err := u.write(updateFile{Running: &runningUpdate{UpdateID: updateID(1), Image: updateImage("v0.11.1"), Version: "v0.11.1"}}); err != nil {
			t.Fatal(err)
		}
		w.handle(u, directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		w.want("the update", updateImage("v0.11.1"), status.False, EmergencyUpdateInEffect, updateID(1), updateID(1), UpdateRunning)
	})

	for _, tc := range []struct {
		name   string
		rec    Record
		state  UpdateState
		seen   string
		reason status.Reason
		msg    string
	}{
		{"another key", directive(t, releaseKey(2), 1, "v0.11.1", tomorrow, "v0.11.0"), UpdateRefused, updateID(1), EmergencyUpdateRefused, "not signed by a trusted release key"},
		{"expired", directive(t, key, 1, "v0.11.1", w.now, "v0.11.0"), UpdateRefused, updateID(1), EmergencyUpdateRefused, "expired"},
		{"not a directive", Record{Key: EmergencyUpdateKey, Value: []byte("{")}, UpdateRefused, "", EmergencyUpdateRefused, "cannot be read"},
		{"a version it does not replace", directive(t, key, 1, "v0.11.1", tomorrow, "v0.10.0"), UpdateNotNeeded, updateID(1), Pinned, ""},
	} {
		run(tc.name, "v0.11.0", func(w *updateWorld) {
			w.handle(w.updater("v0.11.0"), tc.rec)
			state := tc.state
			if tc.seen == "" {
				state = ""
			}
			w.want("the update", updateImage("v0.11.0"), status.True, tc.reason, "", tc.seen, state)
			if m := w.cond.last().Message; !strings.Contains(m, tc.msg) {
				t.Errorf("the condition says %q, without %q", m, tc.msg)
			}
		})
	}

	run("git already moved past the replaced versions", "v0.12.0", func(w *updateWorld) {
		w.handle(w.updater("v0.11.0"), directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		w.want("the update", updateImage("v0.12.0"), status.True, Pinned, "", updateID(1), UpdateNotNeeded)
	})

	run("Run keeps looking", "v0.11.0", func(w *updateWorld) {
		w.handle(w.updater("v0.11.0"), directive(t, key, 1, "v0.11.1", tomorrow, "v0.11.0"))
		ctx, cancel := context.WithCancel(t.Context())
		u := w.updater("v0.11.1")
		u.Interval = 20 * time.Millisecond
		done := make(chan struct{})
		go func() { u.Run(ctx); close(done) }()
		defer func() { cancel(); <-done }()
		w.apply("v0.12.0")
		eventually(t, "the move to git's pin", func() bool { i, _ := imageOf(w.sts()); return i == updateImage("v0.12.0") })
	})
}

// TestReleaseKey: the key compiled in is one, and no test key.
func TestReleaseKey(t *testing.T) {
	k, err := brokerupdate.ParsePublicKey(ReleaseKey)
	if err != nil {
		t.Fatal(err)
	}
	if k.Equal(releaseKey(1).Public()) {
		t.Error("the release key is the tests'")
	}
}
