// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(key)
	file := filepath.Join(t.TempDir(), "key.pem")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	spki, _ := x509.MarshalPKIXPublicKey(pub)
	public := base64.StdEncoding.EncodeToString(spki)
	now := time.Now()
	sign := []string{"sign", "-key", file, "-image", "ghcr.io/holos-run/holos-broker@sha256:" + strings.Repeat("0f", 32),
		"-version", "v0.11.1", "-replaces", "v0.10.0,v0.11.0", "-reason", "HOLOS-2026-1", "-expires", "1h"}
	var directive, errs bytes.Buffer
	if err := run(sign, nil, &directive, &errs, now); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"verify", "-public-key", public}, bytes.NewReader(directive.Bytes()), &out, &errs, now); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"v0.11.1", "v0.10.0, v0.11.0", "HOLOS-2026-1"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("verify printed %q, without %q", out.String(), want)
		}
	}
	if err := run([]string{"verify", "-public-key", public}, bytes.NewReader(directive.Bytes()), &out, &errs, now.Add(time.Hour)); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Errorf("verify of an expired update = %v", err)
	}
	// The release key the broker trusts parses, and is not this one.
	if err := run([]string{"verify"}, bytes.NewReader(directive.Bytes()), &out, &errs, now); err == nil || !strings.Contains(err.Error(), "not signed by a trusted release key") {
		t.Errorf("verify with the compiled-in key = %v", err)
	}
	if err := os.Chmod(file, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(sign, nil, &directive, &errs, now); err == nil || !strings.Contains(err.Error(), "0600") {
		t.Errorf("sign with a key others may read = %v", err)
	}
}
