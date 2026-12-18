// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command mint-token prints a provisioning JWT for the end-to-end test. It
// parses as the console's tokens do, with the id, enroll address and expiry
// given, but is signed by a key made for it alone, so no hub would enroll
// with it.
//
//	go run ./test/e2e/mint-token -id tok-1 -url wss://enroll.example:443 -validity 1m
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
)

func main() {
	id := flag.String("id", "", "the JWT's id")
	url := flag.String("url", "", "the enroll address")
	validity := flag.Duration("validity", time.Hour, "how long from now the JWT is valid; negative for one that expired")
	flag.Parse()
	if err := run(*id, *url, *validity); err != nil {
		fmt.Fprintf(os.Stderr, "mint-token: %v\n", err)
		os.Exit(1)
	}
}

func run(id, url string, validity time.Duration) error {
	if id == "" || url == "" {
		return fmt.Errorf("-id and -url are required")
	}
	c, err := tokens.NewProvisioningClaims(false, true, "", "", "", []string{url}, "", "", "", "", "holos-agent-e2e", time.Hour)
	if err != nil {
		return err
	}
	now := time.Now()
	c.ID = id
	c.IssuedAt = jwt.NewNumericDate(now.Add(-time.Minute))
	c.ExpiresAt = jwt.NewNumericDate(now.Add(validity))
	c.ProtoV2 = true
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	s, err := tokens.SignToken(c, key)
	if err != nil {
		return err
	}
	fmt.Println(s)
	return nil
}
