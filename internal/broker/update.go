// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/holos-run/api/brokerupdate"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
)

// ReleaseKey is the public half of the offline Holos release key, the one
// key that signs an emergency update of the broker: ed25519, in its PKIX
// form in base64. A site trusts another key in its place with
// HOLOS_BROKER_RELEASE_KEY, to test the path with a key of its own.
const ReleaseKey = "MCowBQYDK2VwAyEAre/EX/2YMscUR1knEdWrLEucOqYQkdLmdbTCAOkkhnw="

// What the broker's package stamps on the broker's StatefulSet, and what
// the broker changes of it.
const (
	// PinnedVersionAnnotation and PinnedImageAnnotation are the release of
	// the broker git pins, such as v0.11.0, and its image by digest. The
	// broker moves back to them once git pins a release an emergency update
	// does not replace.
	PinnedVersionAnnotation = "console.holos.run/broker-version"
	PinnedImageAnnotation   = "console.holos.run/broker-image"
	// ContainerName is the broker's container in its StatefulSet.
	ContainerName = "broker"
	// UpdateFieldManager is the field manager the broker sets its image as
	// for an emergency update, and for nothing else. The package has Argo CD
	// ignore a field this manager owns, so Argo CD leaves the image alone
	// while an update is in effect, and at no other time.
	UpdateFieldManager = "holos-broker-emergency-update"
)

// DefaultUpdateInterval is how often the broker compares the image it runs
// with git's pin.
const DefaultUpdateInterval = 30 * time.Second

// The facts of an emergency update, which the console reads from the
// broker's registration.
const (
	// UpdateIDFact is the update_id of the update the broker runs. It is
	// absent while the broker runs git's pin.
	UpdateIDFact = "emergency_update_id"
	// UpdateSeenIDFact is the update_id of the last update the broker read,
	// and UpdateStateFact what the broker did with it, an UpdateState.
	UpdateSeenIDFact = "emergency_update_seen_id"
	UpdateStateFact  = "emergency_update_state"
)

// UpdateState is what the broker did with an emergency update.
type UpdateState string

// The states of an update, in the words of the fact UpdateStateFact.
const (
	// UpdateRunning: the broker runs the update's image.
	UpdateRunning UpdateState = "running"
	// UpdateDeclined: the platform opted out, so the broker holds no right
	// on its StatefulSet.
	UpdateDeclined UpdateState = "declined"
	// UpdateRefused: the update is not signed by the key the broker trusts,
	// or expired, or the cluster refused the change.
	UpdateRefused UpdateState = "refused"
	// UpdateNotNeeded: the update does not replace the broker's version, or
	// git pins one it does not replace.
	UpdateNotNeeded UpdateState = "not-needed"
)

// ImagePinned is the broker's condition of its own image: True while the
// broker runs the image git pins, False while it runs an emergency update.
const ImagePinned status.ConditionType = "ImagePinned"

// The reasons of ImagePinned.
const (
	// Pinned: the broker runs git's pin.
	Pinned status.Reason = "Pinned"
	// EmergencyUpdateOff: the platform opted out of the emergency update.
	EmergencyUpdateOff status.Reason = "EmergencyUpdateOff"
	// EmergencyUpdateDeclined: an update came, and the platform opted out.
	EmergencyUpdateDeclined status.Reason = "EmergencyUpdateDeclined"
	// EmergencyUpdateRefused: an update came that the broker did not accept.
	EmergencyUpdateRefused status.Reason = "EmergencyUpdateRefused"
	// EmergencyUpdateInEffect: the broker runs an emergency update.
	EmergencyUpdateInEffect status.Reason = "EmergencyUpdateInEffect"
	// ImageNotPinned: the broker's StatefulSet runs an image that is neither
	// git's pin nor an emergency update the broker knows.
	ImageNotPinned status.Reason = "ImageNotPinned"
	// StatefulSetUnreadable: the broker could not read its StatefulSet.
	StatefulSetUnreadable status.Reason = "StatefulSetUnreadable"
)

// Updater is the emergency update of the broker's own image, the one change
// Holos may make to a cluster outside GitOps.
//
// Handle reads the directive the console delivers at EmergencyUpdateKey. It
// acts only on one the release key signed, whose replaces_versions list the
// version the broker runs and the one git pins, and which has not expired.
// It then sets the image of the broker's own StatefulSet to the update's,
// by digest, and Kubernetes replaces the broker's pod.
//
// Run compares the StatefulSet with git's pin, which the broker's package
// stamps on it. Once git pins a version the update does not replace, the
// broker sets its image back to the pin, so the next release supersedes the
// update.
//
// A platform opts out by granting the broker no right on its StatefulSet.
// The broker then reports each update as declined.
type Updater struct {
	Client kubernetes.Interface
	// Namespace is the broker's namespace, which holds the StatefulSet Name.
	Namespace string
	// Version is the version the broker runs, such as v0.11.0.
	Version string
	// Key is the release public key the broker trusts.
	Key ed25519.PublicKey
	// File keeps the update in effect over a restart, and is where the
	// broker's facts read it: UpdateFile of the configuration directory.
	File       string
	Conditions Conditions
	Log        *logrus.Entry
	// Interval is DefaultUpdateInterval if not positive.
	Interval time.Duration
	// Now returns the time. time.Now if nil.
	Now func() time.Time

	// mu holds one of Handle and check at a time.
	mu sync.Mutex
}

// updateFile is what the broker keeps in File.
type updateFile struct {
	// Running is the update in effect.
	Running *runningUpdate `json:"running,omitempty"`
	// Seen is the last update the broker read, and what it did with it.
	Seen *seenUpdate `json:"seen,omitempty"`
	// Undone is the update_id of an update that was in effect until someone
	// on the cluster set another image. The broker does not apply it again.
	Undone string `json:"undone,omitempty"`
}

// undone reports whether the update id was in effect, and someone set
// another image since. A patch that never landed is not one: the broker says
// running only after it.
func (f *updateFile) undone(id string) bool {
	return f.Undone == id || (f.Seen != nil && f.Seen.UpdateID == id && f.Seen.State == UpdateRunning)
}

type runningUpdate struct {
	UpdateID string `json:"update_id"`
	// Image is the update's image, by digest, and Version its version.
	Image   string `json:"image"`
	Version string `json:"version"`
	// Replaces are the versions the update replaces, with those of an
	// update before it that git's pin has not moved past yet.
	Replaces   []string  `json:"replaces_versions"`
	ExpireTime time.Time `json:"expire_time"`
	Reason     string    `json:"reason,omitempty"`
	// PinnedVersion is the version git pinned when the update was applied.
	PinnedVersion string `json:"pinned_version"`
}

type seenUpdate struct {
	UpdateID string      `json:"update_id,omitempty"`
	State    UpdateState `json:"state"`
	Message  string      `json:"message,omitempty"`
}

// UpdateFacts returns the facts of the emergency update the broker keeps in
// the configuration directory dir, or none.
func UpdateFacts(dir string) map[string]any {
	m := map[string]any{}
	f, err := readUpdateFile(filepath.Join(dir, layout.UpdateFile))
	if err != nil {
		return m
	}
	if f.Running != nil {
		m[UpdateIDFact] = f.Running.UpdateID
	}
	if f.Seen != nil && f.Seen.UpdateID != "" {
		m[UpdateSeenIDFact] = f.Seen.UpdateID
		m[UpdateStateFact] = string(f.Seen.State)
	}
	return m
}

// Route is the route of the emergency update, for a Loop.
func (u *Updater) Route() Route { return Route{Prefix: EmergencyUpdateKey, Handler: u} }

// Run compares the broker's image with git's pin at once and every Interval,
// until ctx ends.
func (u *Updater) Run(ctx context.Context) {
	for {
		if err := u.check(ctx); err != nil && ctx.Err() == nil {
			u.Log.Warnf("Could not compare the broker's image with git's pin, will try again: %v", err)
			u.Conditions.Set(status.Condition{Type: ImagePinned, Status: status.Unknown, Reason: StatefulSetUnreadable,
				Message: "the broker could not compare its image with git's pin: " + err.Error()})
		}
		if sleep(ctx, positive(u.Interval, DefaultUpdateInterval)) != nil {
			return
		}
	}
}

// Handle acts on the directive in r, as Updater says. It returns an error
// only for a failure that may pass.
func (u *Updater) Handle(ctx context.Context, r Record) error {
	if r.Key != EmergencyUpdateKey {
		return fmt.Errorf("%w: the key %s is not %s", ErrUnknownKind, r.Key, EmergencyUpdateKey)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	f, err := u.read()
	if err != nil {
		return err
	}

	d := &consolev1.EmergencyUpdateDirective{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(r.Value, d); err != nil {
		return u.answer(ctx, f, nil, "", UpdateRefused, "the directive cannot be read: "+err.Error())
	}
	up, err := brokerupdate.Verify(d, u.Key)
	if err != nil {
		// The update is not trusted. Its ID is read only to say to the
		// console which one the broker refused.
		id := ""
		if unverified, err := brokerupdate.Read(d); err == nil {
			id = unverified.GetUpdateId()
		}
		return u.answer(ctx, f, nil, id, UpdateRefused, err.Error())
	}
	id, image := up.GetUpdateId(), up.GetImage()+"@"+up.GetImageDigest()

	sts, err := u.statefulSet(ctx)
	if apierrors.IsForbidden(err) {
		return u.answer(ctx, f, nil, id, UpdateDeclined, "the platform opted out: the broker may not read or change its StatefulSet")
	}
	if err != nil {
		return err
	}
	live, err := imageOf(sts)
	if err != nil {
		return err
	}
	pinVersion, pinImage := sts.Annotations[PinnedVersionAnnotation], sts.Annotations[PinnedImageAnnotation]

	if live == image && live != pinImage {
		// The update is in effect, and the console signed nothing new. A
		// broker that lost its volume learns again what it runs.
		if f.Running == nil || f.Running.UpdateID != id {
			f.Running = running(up, image, pinVersion, f.Running)
		}
		return u.answer(ctx, f, sts, id, UpdateRunning, "")
	}
	switch {
	case !slices.Contains(up.GetReplacesVersions(), u.Version):
		return u.answer(ctx, f, sts, id, UpdateNotNeeded, fmt.Sprintf("it does not replace %s, the version the broker runs", u.Version))
	case pinVersion == "" || pinImage == "":
		return u.answer(ctx, f, sts, id, UpdateRefused, fmt.Sprintf("the StatefulSet %s carries no annotations %s and %s, which say what git pins, so the broker could not move back", Name, PinnedVersionAnnotation, PinnedImageAnnotation))
	case !slices.Contains(up.GetReplacesVersions(), pinVersion) && (f.Running == nil || !slices.Contains(f.Running.Replaces, pinVersion)):
		return u.answer(ctx, f, sts, id, UpdateNotNeeded, fmt.Sprintf("git pins %s, which it does not replace", pinVersion))
	case f.undone(id):
		// The directive stands in the bucket, so a broker an admin moved
		// back, from an image that does not start, reads it again.
		f.Undone, f.Running = id, nil
		return u.answer(ctx, f, sts, id, UpdateRefused, "it was in effect, and someone on the cluster set another image since; the broker does not apply it again")
	case brokerupdate.Expired(up, u.now()):
		return u.answer(ctx, f, sts, id, UpdateRefused, "it expired at "+up.GetExpireTime().AsTime().UTC().Format(time.RFC3339))
	}

	// The file says what the broker is about to run before it runs it, so
	// the new pod knows. If the patch does not land, check drops it.
	before := f.Running
	f.Running = running(up, image, pinVersion, before)
	if err := u.write(f); err != nil {
		return err
	}
	u.Log.Warnf("Emergency update %s: moving the broker from %s to %s, %s, until git pins a version not in %s. Reason: %s",
		id, live, up.GetVersion(), image, strings.Join(f.Running.Replaces, ", "), up.GetReason())
	if err := u.setImage(ctx, sts, image, UpdateFieldManager); err != nil {
		f.Running = before
		if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			return u.answer(ctx, f, sts, id, UpdateRefused, "the cluster refused the change of the broker's image: "+err.Error())
		}
		if werr := u.write(f); werr != nil {
			err = errors.Join(err, werr)
		}
		return err
	}
	return u.answer(ctx, f, sts, id, UpdateRunning, "")
}

// running returns the record of the update up in effect. It keeps the
// versions of an update before it, since git's pin may still be one of
// them, and moving back to it would undo both.
func running(up *consolev1.EmergencyUpdate, image, pinVersion string, before *runningUpdate) *runningUpdate {
	replaces := slices.Clone(up.GetReplacesVersions())
	if before != nil {
		for _, v := range before.Replaces {
			if v != up.GetVersion() && !slices.Contains(replaces, v) {
				replaces = append(replaces, v)
			}
		}
	}
	return &runningUpdate{
		UpdateID: up.GetUpdateId(), Image: image, Version: up.GetVersion(), Replaces: replaces,
		ExpireTime: up.GetExpireTime().AsTime(), Reason: up.GetReason(), PinnedVersion: pinVersion,
	}
}

// answer keeps what the broker did with the update id, and says it in the
// log, in an event on sts, if the broker read it, and in ImagePinned.
func (u *Updater) answer(ctx context.Context, f updateFile, sts *appsv1.StatefulSet, id string, state UpdateState, msg string) error {
	seen := &seenUpdate{UpdateID: id, State: state, Message: msg}
	isNew := f.Seen == nil || *f.Seen != *seen
	f.Seen = seen
	if err := u.write(f); err != nil {
		return err
	}
	if isNew {
		name := "Emergency update " + id
		switch state {
		case UpdateRunning:
			text := fmt.Sprintf("%s is in effect: the broker runs %s, %s, valid for new uses until %s, in place of git's pin %s. %s",
				name, f.Running.Version, f.Running.Image, f.Running.ExpireTime.UTC().Format(time.RFC3339), f.Running.PinnedVersion, f.Running.Reason)
			u.Log.Warn(text)
			u.event(ctx, sts, corev1.EventTypeWarning, string(EmergencyUpdateInEffect), text)
		case UpdateRefused:
			u.Log.Warnf("%s refused: %s", name, msg)
			u.event(ctx, sts, corev1.EventTypeWarning, string(EmergencyUpdateRefused), name+" refused: "+msg)
		case UpdateDeclined:
			u.Log.Warnf("%s declined: %s", name, msg)
		case UpdateNotNeeded:
			u.Log.Infof("%s ignored: %s", name, msg)
		}
	}
	u.condition(f, sts)
	return nil
}

// check compares the image of the broker's StatefulSet with git's pin, moves
// the broker back to the pin once it supersedes the update in effect, and
// sets ImagePinned.
func (u *Updater) check(ctx context.Context) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	f, err := u.read()
	if err != nil {
		return err
	}
	sts, err := u.statefulSet(ctx)
	if apierrors.IsForbidden(err) {
		// With no right to its StatefulSet the broker cannot be running an
		// update it could end: git alone sets the image.
		if f.Running != nil {
			f.Running = nil
			if err := u.write(f); err != nil {
				return err
			}
		}
		u.condition(f, nil)
		return nil
	}
	if err != nil {
		return err
	}
	live, err := imageOf(sts)
	if err != nil {
		return err
	}
	pinVersion, pinImage := sts.Annotations[PinnedVersionAnnotation], sts.Annotations[PinnedImageAnnotation]

	if f.Running != nil && live != f.Running.Image {
		// Someone set another image, or the update's never landed.
		u.Log.Infof("Emergency update %s is no longer in effect: the StatefulSet %s runs %s", f.Running.UpdateID, Name, live)
		f.Running = nil
		if err := u.write(f); err != nil {
			return err
		}
	}
	superseded := f.Running != nil && pinVersion != "" && pinImage != "" && !slices.Contains(f.Running.Replaces, pinVersion)
	switch {
	case superseded && live != pinImage:
		text := fmt.Sprintf("Emergency update %s ends: git pins %s, which it does not replace, and the broker moves to %s", f.Running.UpdateID, pinVersion, pinImage)
		u.Log.Warn(text)
		// Another field manager's change of the image takes the field from
		// UpdateFieldManager, so Argo CD keeps it from here on.
		if err := u.setImage(ctx, sts, pinImage, Name); err != nil {
			return fmt.Errorf("move the broker back to git's pin %s: %w", pinVersion, err)
		}
		u.event(ctx, sts, corev1.EventTypeNormal, "EmergencyUpdateEnded", text)
		f.Running = nil
		if err := u.write(f); err != nil {
			return err
		}
	case live == pinImage && ownsImage(sts):
		// Git pins the very image the update runs, so there is nothing to
		// change but whose the field is.
		if err := u.release(ctx, sts); err != nil {
			return fmt.Errorf("hand the broker's image back to git: %w", err)
		}
		u.Log.Infof("Git pins the image the broker runs, %s: handed the field back to git", pinImage)
		if f.Running != nil {
			u.event(ctx, sts, corev1.EventTypeNormal, "EmergencyUpdateEnded", fmt.Sprintf("Emergency update %s ends: git pins its image", f.Running.UpdateID))
			f.Running = nil
			if err := u.write(f); err != nil {
				return err
			}
		}
	}
	u.condition(f, sts)
	return nil
}

// condition sets ImagePinned from f and the StatefulSet as it was read, nil
// where the broker may not read it.
func (u *Updater) condition(f updateFile, sts *appsv1.StatefulSet) {
	c := status.Condition{Type: ImagePinned, Status: status.True, Reason: Pinned,
		Message: "the broker runs " + u.Version + ", the image git pins"}
	var live, pin string
	if sts != nil {
		live, _ = imageOf(sts)
		pin = sts.Annotations[PinnedImageAnnotation]
	}
	switch {
	case f.Running != nil:
		c.Status, c.Reason = status.False, EmergencyUpdateInEffect
		c.Message = fmt.Sprintf("the broker runs the emergency update %s from Holos, version %s, image %s, which expires for new uses at %s; it moves back to git's pin once git pins a version other than %s",
			f.Running.UpdateID, f.Running.Version, f.Running.Image, f.Running.ExpireTime.UTC().Format(time.RFC3339), strings.Join(f.Running.Replaces, ", "))
	case f.Seen != nil && f.Seen.State == UpdateDeclined && sts == nil:
		c.Reason = EmergencyUpdateDeclined
		c.Message = fmt.Sprintf("the broker declined the emergency update %s: %s", f.Seen.UpdateID, f.Seen.Message)
	case f.Seen != nil && f.Seen.State == UpdateRefused:
		c.Reason = EmergencyUpdateRefused
		c.Message = fmt.Sprintf("the broker refused the emergency update %s: %s", f.Seen.UpdateID, f.Seen.Message)
	case sts == nil:
		c.Reason = EmergencyUpdateOff
		c.Message = "git alone sets the broker's image: the platform opted out of the emergency update"
	case pin != "" && live != pin && ownsImage(sts):
		c.Status, c.Reason = status.False, ImageNotPinned
		c.Message = fmt.Sprintf("the broker's StatefulSet runs %s, which git does not pin, from an emergency update the broker holds no record of", live)
	}
	u.Conditions.Set(c)
}

func (u *Updater) statefulSet(ctx context.Context) (*appsv1.StatefulSet, error) {
	return u.Client.AppsV1().StatefulSets(u.Namespace).Get(ctx, Name, metav1.GetOptions{})
}

// setImage sets the image of the broker's container, and nothing else, as
// the field manager. It fails if the StatefulSet changed since it was read.
func (u *Updater) setImage(ctx context.Context, sts *appsv1.StatefulSet, image, manager string) error {
	return u.patch(ctx, types.StrategicMergePatchType, manager, map[string]any{
		"metadata": map[string]any{"resourceVersion": sts.ResourceVersion},
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{"name": ContainerName, "image": image}},
		}}},
	})
}

// release takes UpdateFieldManager off the StatefulSet's managed fields, and
// changes nothing else.
func (u *Updater) release(ctx context.Context, sts *appsv1.StatefulSet) error {
	kept := slices.DeleteFunc(slices.Clone(sts.ManagedFields), func(m metav1.ManagedFieldsEntry) bool { return m.Manager == UpdateFieldManager })
	return u.patch(ctx, types.MergePatchType, Name, map[string]any{
		"metadata": map[string]any{"resourceVersion": sts.ResourceVersion, "managedFields": kept},
	})
}

func (u *Updater) patch(ctx context.Context, t types.PatchType, manager string, body map[string]any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	_, err = u.Client.AppsV1().StatefulSets(u.Namespace).Patch(ctx, Name, t, b, metav1.PatchOptions{FieldManager: manager})
	return err
}

// ownsImage reports whether the StatefulSet's image is an emergency
// update's: UpdateFieldManager owns nothing but the image.
func ownsImage(sts *appsv1.StatefulSet) bool {
	return slices.ContainsFunc(sts.ManagedFields, func(m metav1.ManagedFieldsEntry) bool { return m.Manager == UpdateFieldManager })
}

func imageOf(sts *appsv1.StatefulSet) (string, error) {
	for _, c := range sts.Spec.Template.Spec.Containers {
		if c.Name == ContainerName {
			return c.Image, nil
		}
	}
	return "", fmt.Errorf("the StatefulSet %s has no container %s", Name, ContainerName)
}

// event records an event on the StatefulSet. An event that cannot be made
// stops nothing: the log and the condition say the same.
func (u *Updater) event(ctx context.Context, sts *appsv1.StatefulSet, kind, reason, msg string) {
	if sts == nil {
		return
	}
	now := metav1.NewTime(u.now())
	// Events hold at most 1024 bytes of message.
	if len(msg) > 1024 {
		msg = strings.ToValidUTF8(msg[:1024], "")
	}
	_, err := u.Client.CoreV1().Events(u.Namespace).Create(ctx, &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{GenerateName: Name + ".", Namespace: u.Namespace},
		InvolvedObject: corev1.ObjectReference{
			APIVersion: "apps/v1", Kind: "StatefulSet", Namespace: sts.Namespace, Name: sts.Name, UID: sts.UID,
		},
		Type: kind, Reason: reason, Message: msg,
		Source:         corev1.EventSource{Component: Name},
		FirstTimestamp: now, LastTimestamp: now, Count: 1,
	}, metav1.CreateOptions{FieldManager: Name})
	if err != nil {
		u.Log.Warnf("Could not record the event %s: %v", reason, err)
	}
}

func (u *Updater) now() time.Time {
	if u.Now != nil {
		return u.Now()
	}
	return time.Now()
}

func (u *Updater) read() (updateFile, error) { return readUpdateFile(u.File) }

// readUpdateFile reads the file, which is empty until the broker reads an
// update.
func readUpdateFile(name string) (updateFile, error) {
	var f updateFile
	b, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return f, nil
	}
	if err != nil {
		return f, err
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return updateFile{}, fmt.Errorf("read %s: %w", name, err)
	}
	return f, nil
}

// write writes the file.
func (u *Updater) write(f updateFile) error {
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(u.File, append(b, '\n'))
}

// writeFile writes the file whole, by renaming a temporary one.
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
