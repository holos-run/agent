// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package siteid keeps the site's Choria identity: a random name the agent
// makes once and keeps in Machine Room's configuration directory, on the
// agent's volume.
//
// Choria names a server by its host name unless its configuration names
// one, and every agent's pod is holos-agent-0. Provisioner keeps a name it
// has just provisioned on its list for a while and ignores another site's
// startup under the same name, so a site that shares its name waits for
// Provisioner's next discovery to enroll. A name of the site's own avoids
// that.
//
// The name lasts as long as the volume: it survives the agent's restarts
// and Machine Room's, and a new install, a re-created HolosAgent or an
// enrollment that resets the site gets a new one.
//
// Machine Room makes the configuration it enrolls with itself, from
// Choria's defaults, so the name reaches it through Resolver, a Choria
// provisioning target resolver, which Choria lets adjust that
// configuration. The enrolled configuration names the identity the site
// enrolled with, which Resolver leaves as it is.
package siteid

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/holos-run/agent/internal/layout"
)

// prefix starts each identity the agent makes.
const prefix = "site-"

// pattern is a DNS-1123 label: at most 63 lower-case letters, digits and
// hyphens, starting and ending with a letter or digit. Such a name is a
// valid Choria identity, a host name in the certificate of the site's
// broker, and one token of a NATS subject.
var pattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// New returns a new identity: prefix and 128 random bits in lower-case
// base32, such as site-7xq2...
func New() string {
	return prefix + strings.ToLower(rand.Text())
}

// ErrInvalid is the error of an identity that is not a DNS-1123 label.
var ErrInvalid = errors.New("not a DNS-1123 label: at most 63 lower-case letters, digits and hyphens, starting and ending with a letter or digit")

// Valid returns an error wrapping ErrInvalid if id is not a DNS-1123 label.
func Valid(id string) error {
	if !pattern.MatchString(id) {
		return fmt.Errorf("identity %q is %w", id, ErrInvalid)
	}
	return nil
}

// Read returns the identity kept in dir. The error wraps fs.ErrNotExist if
// dir keeps none, and ErrInvalid if the one it keeps is not valid.
func Read(dir string) (string, error) {
	name := filepath.Join(dir, layout.SiteIdentityFile)
	b, err := os.ReadFile(name)
	if err != nil {
		return "", fmt.Errorf("read the site's identity: %w", err)
	}
	id := strings.TrimSpace(string(b))
	if err := Valid(id); err != nil {
		return "", fmt.Errorf("%s: %w", name, err)
	}
	return id, nil
}

// Ensure returns the identity kept in dir. If dir keeps none, or one that
// is not valid, it makes and keeps a new one, unless dir holds the site's
// NATS key: Machine Room made that key under another name, Choria's host
// name, and a site enrolled or enrolling under that name keeps it, since
// the hub binds a token to the key and the name together. Ensure then
// returns "", and the error wraps ErrInvalid if the identity kept is not
// valid.
func Ensure(dir string) (id string, created bool, err error) {
	id, err = Read(dir)
	if err == nil {
		return id, false, nil
	}
	if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, ErrInvalid) {
		return "", false, err
	}
	if _, serr := os.Stat(filepath.Join(dir, layout.NKeyFile)); serr == nil {
		if errors.Is(err, ErrInvalid) {
			return "", false, err
		}
		return "", false, nil
	} else if !errors.Is(serr, fs.ErrNotExist) {
		return "", false, serr
	}
	id = New()
	if err := write(filepath.Join(dir, layout.SiteIdentityFile), id); err != nil {
		return "", false, fmt.Errorf("keep the site's identity: %w", err)
	}
	return id, true, nil
}

// write writes id to name through a temporary file in the same directory,
// so a reader sees the whole identity or none.
func write(name, id string) error {
	dir := filepath.Dir(name)
	f, err := os.CreateTemp(dir, "."+filepath.Base(name)+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.WriteString(id + "\n")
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
