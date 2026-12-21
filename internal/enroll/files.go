// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/holos-run/agent/internal/layout"
)

// The directories, in the configuration and the data directory, that hold
// the site's previous identity while a new token enrolls. The partial one
// holds what is being moved aside; renaming it to the backup commits the
// move.
const (
	backupName  = ".holos-agent-previous"
	partialName = backupName + ".partial"
)

// maxUsed is how many used token ids State keeps.
const maxUsed = 32

// State is the agent's record of enrollment, in layout.StateFile.
type State struct {
	// Enrolling is the id of the token the agent wrote to
	// provisioning.jwt, whose enrollment the uplink has not confirmed yet.
	// When the configuration directory holds an identity, it was enrolled
	// with this token: the agent moves any older identity aside before it
	// records a new token here.
	Enrolling string `json:"enrolling,omitempty"`
	// Started is when the agent wrote the enrolling token. An enrollment
	// over an identity moved aside gives up at MaxEnrollTime after it.
	Started time.Time `json:"started,omitzero"`
	// Used are the ids of tokens the site enrolled with, oldest first. A
	// token whose id is here is never enrolled with again.
	Used []string `json:"used,omitempty"`
	// Failed are the ids of tokens whose enrollment over an identity the
	// agent gave up, oldest first. The agent does not try them again.
	Failed []string `json:"failed,omitempty"`
	// Renewing is whether the enrolling token renews the site's identity.
	Renewing bool `json:"renewing,omitempty"`
	// RenewalFailed is when the last renewal was given up, until one
	// succeeds.
	RenewalFailed time.Time `json:"renewal_failed,omitzero"`
}

// IsUsed reports whether the site enrolled with the token id already.
func (s State) IsUsed(id string) bool { return slices.Contains(s.Used, id) }

// IsSpent reports whether the site enrolled with the token id, or gave up
// enrolling with it.
func (s State) IsSpent(id string) bool { return s.IsUsed(id) || slices.Contains(s.Failed, id) }

// markUsed records id as used and clears Enrolling.
func (s *State) markUsed(id string) {
	s.Used = appendCapped(s.Used, id)
	s.Enrolling = ""
	s.Started = time.Time{}
	s.Renewing = false
	s.RenewalFailed = time.Time{}
}

// markFailed records the enrolling token as given up at now and clears
// Enrolling.
func (s *State) markFailed(now time.Time) {
	if s.Renewing {
		s.RenewalFailed = now
	}
	s.Renewing = false
	if s.Enrolling != "" {
		s.Failed = appendCapped(s.Failed, s.Enrolling)
	}
	s.Enrolling = ""
	s.Started = time.Time{}
}

func appendCapped(ids []string, id string) []string {
	if !slices.Contains(ids, id) {
		ids = append(ids, id)
	}
	if n := len(ids); n > maxUsed {
		ids = ids[n-maxUsed:]
	}
	return ids
}

// volume is the agent's volume: Machine Room's configuration directory and
// its data directory. They are two mounts, so nothing is renamed from one
// to the other.
type volume struct {
	config string
	data   string
}

func (v volume) path(name string) string { return filepath.Join(v.config, name) }

func (v volume) readState() (State, error) {
	var s State
	b, err := os.ReadFile(v.path(layout.StateFile))
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("%s: %w", layout.StateFile, err)
	}
	return s, nil
}

func (v volume) writeState(s State) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return writeFileAtomic(v.path(layout.StateFile), b)
}

// hasIdentity reports whether the configuration directory holds every file
// of an enrolled site.
func (v volume) hasIdentity() (bool, error) {
	for _, name := range layout.Identity {
		_, err := os.Stat(v.path(name))
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	return true, nil
}

// hasBackup reports whether a previous identity is set aside.
func (v volume) hasBackup() (bool, error) {
	_, err := os.Stat(v.path(backupName))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// sweep removes what an agent stopped half way left: temporary files, and a
// move aside that was not committed, whose files go back.
func (v volume) sweep() error {
	for _, pattern := range []string{"." + layout.StateFile + ".*", "." + layout.TokenFile + ".*", "." + layout.StatusFile + ".*", "." + layout.RenewalFile + ".*", "." + layout.SiteIdentityFile + ".*"} {
		matches, err := filepath.Glob(v.path(pattern))
		if err != nil {
			return err
		}
		for _, m := range matches {
			if err := removeAll(m); err != nil {
				return err
			}
		}
	}
	for _, dir := range []string{v.config, v.data} {
		partial := filepath.Join(dir, partialName)
		names, err := entries(partial)
		if err != nil {
			return err
		}
		if err := move(partial, dir, names); err != nil {
			return err
		}
		if err := removeAll(partial); err != nil {
			return err
		}
	}
	// The data directory's move is committed by the configuration
	// directory's, which follows it: without that, the data goes back.
	backup, err := v.hasBackup()
	if err != nil || backup {
		return err
	}
	dataBackup := filepath.Join(v.data, backupName)
	names, err := entries(dataBackup)
	if err != nil {
		return err
	}
	if err := move(dataBackup, v.data, names); err != nil {
		return err
	}
	return removeAll(dataBackup)
}

// moveAside moves the site's identity, as Machine Room's reset command
// removes it, and the data directory's contents to the backup directories,
// and removes the provisioning token. The data directory goes first; the
// configuration directory's move, last, commits both: until it is made,
// sweep puts the data back.
func (v volume) moveAside() error {
	names, err := dataEntries(v.data)
	if err != nil {
		return err
	}
	if err := moveToBackup(v.data, names); err != nil {
		return err
	}
	if err := moveToBackup(v.config, layout.Reset); err != nil {
		return err
	}
	return removeAll(v.path(layout.TokenFile))
}

// renewed are the files a renewal replaces: the configuration, the server's
// JWT and seed, and what Machine Room makes from them.
var renewed = []string{layout.ConfigFile, layout.JWTFile, layout.SeedFile, layout.CredsFile, layout.CAFile, layout.CertFile, layout.KeyFile, layout.FactsFile}

// setAsideToRenew moves what a renewal replaces to the backup directory, and
// removes the provisioning token. The site keeps its NATS key, its name, its
// autonomous agents and its data, which the backup's identity needs too: the
// key and the name are copied there, so the backup is whole whatever becomes
// of the originals. Machine Room then finds no configuration, and enrolls as
// it did first.
func (v volume) setAsideToRenew() error {
	partial := v.path(partialName)
	if err := os.MkdirAll(partial, 0o700); err != nil {
		return err
	}
	for _, name := range []string{layout.NKeyFile, layout.SiteIdentityFile} {
		b, err := os.ReadFile(v.path(name))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if err := writeFileAtomic(filepath.Join(partial, name), b); err != nil {
			return err
		}
	}
	if err := moveToBackup(v.config, renewed); err != nil {
		return err
	}
	return removeAll(v.path(layout.TokenFile))
}

func moveToBackup(dir string, names []string) error {
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	partial := filepath.Join(dir, partialName)
	if err := os.MkdirAll(partial, 0o700); err != nil {
		return err
	}
	if err := move(dir, partial, names); err != nil {
		return err
	}
	if err := os.Rename(partial, filepath.Join(dir, backupName)); err != nil {
		return err
	}
	return syncDir(dir)
}

// restore puts the previous identity back, over what a failed enrollment
// left. The failed identity's configuration file goes first, so the
// directory holds no identity until the previous one is back. Each file
// replaces its namesake, so a restore stopped half way can run again. The
// configuration file goes back last, so the directory holds an identity
// only once every file of it is back.
func (v volume) restore() error {
	if err := removeAll(v.path(layout.ConfigFile)); err != nil {
		return err
	}
	if err := removeAll(v.path(layout.TokenFile)); err != nil {
		return err
	}
	dataBackup := filepath.Join(v.data, backupName)
	names, err := entries(dataBackup)
	if err != nil {
		return err
	}
	if err := move(dataBackup, v.data, names); err != nil {
		return err
	}
	if err := removeAll(dataBackup); err != nil {
		return err
	}
	backup := v.path(backupName)
	names, err = entries(backup)
	if err != nil {
		return err
	}
	names = slices.DeleteFunc(names, func(n string) bool { return n == layout.ConfigFile })
	if err := move(backup, v.config, names); err != nil {
		return err
	}
	if err := move(backup, v.config, []string{layout.ConfigFile}); err != nil {
		return err
	}
	if err := removeAll(backup); err != nil {
		return err
	}
	return syncDir(v.config)
}

// dropBackup deletes the previous identity.
func (v volume) dropBackup() error {
	if err := removeAll(filepath.Join(v.data, backupName)); err != nil {
		return err
	}
	return removeAll(v.path(backupName))
}

// discard removes the site's identity, the provisioning token and the data
// directory's contents, but not a previous identity set aside.
func (v volume) discard() error {
	for _, name := range append(slices.Clone(layout.Reset), layout.TokenFile) {
		if err := removeAll(v.path(name)); err != nil {
			return err
		}
	}
	names, err := dataEntries(v.data)
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := removeAll(filepath.Join(v.data, name)); err != nil {
			return err
		}
	}
	return syncDir(v.config)
}

// dataEntries returns the names in the data directory but the backups.
func dataEntries(dir string) ([]string, error) {
	names, err := entries(dir)
	return slices.DeleteFunc(names, func(n string) bool { return n == backupName || n == partialName }), err
}

// entries returns the names in dir, or none if it does not exist.
func entries(dir string) ([]string, error) {
	des, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(des))
	for _, de := range des {
		names = append(names, de.Name())
	}
	return names, nil
}

// move renames each name that exists in from to to, replacing its
// namesake there.
func move(from, to string, names []string) error {
	for _, name := range names {
		src := filepath.Join(from, name)
		if _, err := os.Lstat(src); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		dst := filepath.Join(to, name)
		if err := removeAll(dst); err != nil {
			return err
		}
		if err := os.Rename(src, dst); err != nil {
			return err
		}
	}
	return nil
}

func removeAll(name string) error {
	if err := os.RemoveAll(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// writeFileAtomic writes data to name through a temporary file in the same
// directory, so a reader sees the old content or the new, never a part.
func writeFileAtomic(name string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), "."+filepath.Base(name)+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, name)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(name))
}

// syncDir makes the renames in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
