// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command broker-update signs and reads the emergency update of the Holos
// broker. Holos staff run it on the machine that holds the offline release
// key. It reaches no network, and no release ships it.
//
//	broker-update sign -key KEY.pem -image REPO@sha256:DIGEST -version v0.11.1 -replaces v0.11.0 -reason WHY > directive.json
//	broker-update verify [-public-key BASE64] < directive.json
//
// sign prints the directive as protobuf JSON, the form the console delivers.
// verify checks it with the release key this version of the broker trusts,
// or the one given, and prints the update.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/holos-run/api/brokerupdate"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/broker"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, time.Now()); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintf(os.Stderr, "broker-update: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer, now time.Time) error {
	if len(args) == 0 {
		return errors.New("want the command sign or verify")
	}
	fs := flag.NewFlagSet("broker-update "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	switch args[0] {
	case "sign":
		keyFile := fs.String("key", "", "the offline release key: a PEM file of a PKCS #8 ed25519 private key")
		image := fs.String("image", "", "the broker's image by digest, REPOSITORY@sha256:DIGEST")
		version := fs.String("version", "", "the broker version of the image, such as v0.11.1")
		replaces := fs.String("replaces", "", "the broker versions the update replaces, with commas between them")
		reason := fs.String("reason", "", "why Holos sends the update, such as its advisory; every platform team reads it")
		expires := fs.Duration("expires", 14*24*time.Hour, "how long brokers may still move to the image")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() > 0 {
			return fmt.Errorf("unexpected arguments %q", fs.Args())
		}
		if *reason == "" {
			return errors.New("sign wants -reason")
		}
		key, err := readKey(*keyFile)
		if err != nil {
			return err
		}
		repo, digest, _ := strings.Cut(*image, "@")
		now = now.UTC().Truncate(time.Second)
		u := &consolev1.EmergencyUpdate{
			UpdateId: newUUID(), Image: repo, ImageDigest: digest, Version: *version, ReplacesVersions: strings.Split(*replaces, ","),
			IssueTime: timestamppb.New(now), ExpireTime: timestamppb.New(now.Add(*expires)), Reason: *reason,
		}
		d, err := brokerupdate.Sign(u, key)
		if err != nil {
			return err
		}
		b, err := protojson.Marshal(d)
		if err != nil {
			return err
		}
		if err := show(stderr, u); err != nil {
			return err
		}
		_, err = fmt.Fprintln(stdout, string(b))
		return err
	case "verify":
		public := fs.String("public-key", broker.ReleaseKey, "the release public key, ed25519 in its PKIX form in base64")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		pub, err := brokerupdate.ParsePublicKey(*public)
		if err != nil {
			return err
		}
		b, err := io.ReadAll(io.LimitReader(stdin, 1<<20))
		if err != nil {
			return err
		}
		d := &consolev1.EmergencyUpdateDirective{}
		if err := protojson.Unmarshal(b, d); err != nil {
			return fmt.Errorf("read the directive: %w", err)
		}
		u, err := brokerupdate.Verify(d, pub)
		if err != nil {
			return err
		}
		if err := show(stdout, u); err != nil {
			return err
		}
		if brokerupdate.Expired(u, now) {
			return errors.New("the signature verifies, and the update has expired")
		}
		return nil
	}
	return fmt.Errorf("unknown command %q: want sign or verify", args[0])
}

func show(w io.Writer, u *consolev1.EmergencyUpdate) error {
	_, err := fmt.Fprintf(w, "update   %s\nimage    %s@%s\nversion  %s\nreplaces %s\nissued   %s\nexpires  %s\nreason   %s\n",
		u.GetUpdateId(), u.GetImage(), u.GetImageDigest(), u.GetVersion(), strings.Join(u.GetReplacesVersions(), ", "),
		u.GetIssueTime().AsTime().Format(time.RFC3339), u.GetExpireTime().AsTime().Format(time.RFC3339), u.GetReason())
	return err
}

// readKey reads the release key, and refuses a file others may read.
func readKey(name string) (ed25519.PrivateKey, error) {
	if name == "" {
		return nil, errors.New("sign wants -key")
	}
	st, err := os.Stat(name)
	if err != nil {
		return nil, err
	}
	if st.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s has mode %04o: a release key is its owner's alone, 0600", name, st.Mode().Perm())
	}
	b, err := os.ReadFile(name)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(b)
	if block == nil {
		return nil, fmt.Errorf("%s holds no PEM block", name)
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	key, ok := k.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%s holds a key of type %T, not ed25519", name, k)
	}
	return key, nil
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}
