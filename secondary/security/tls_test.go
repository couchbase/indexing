//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package security

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/cbauth"
)

// revokingAuth fails CRLsValidate for any presented certificate once revoked
// is set, and records the scope of the last check. Only CRLsValidate is
// implemented; the TLS path calls nothing else.
type revokingAuth struct {
	cbauth.Authenticator
	revoked   atomic.Bool
	lastScope atomic.Value
}

var errTestRevoked = errors.New("certificate revoked")

func (a *revokingAuth) CRLsValidate(rawCerts [][]byte, _ [][]*x509.Certificate,
	scope cbauth.CRLScope) error {
	a.lastScope.Store(scope)
	if a.revoked.Load() && len(rawCerts) != 0 {
		return errTestRevoked
	}
	return nil
}

func newTestCert(t *testing.T, cn string, serial int64, isCA bool,
	parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey, tls.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  isCA,
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if parent == nil {
		parent, parentKey = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key, tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// A client certificate revoked after its TLS session was issued must be
// rejected when the client resumes that session, not only on full handshakes.
func TestServerCRLCheckOnResumedSession(t *testing.T) {
	ca, caKey, _ := newTestCert(t, "ca", 1, true, nil, nil)
	_, _, srvCert := newTestCert(t, "server", 2, false, ca, caKey)
	_, _, cliCert := newTestCert(t, "client", 3, false, ca, caKey)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw})
	pool := x509.NewCertPool()
	pool.AddCert(ca)

	oldSetting, oldAuth := GetSecuritySetting(), cbauth.Default
	t.Cleanup(func() {
		UpdateSecuritySetting(oldSetting)
		cbauth.Default = oldAuth
	})
	UpdateSecuritySetting(&SecuritySetting{
		encryptionEnabled: true,
		srvrCert:          &srvCert,
		caInBytes:         caPEM,
		tlsPreference:     &cbauth.TLSConfig{ClientAuthType: tls.RequireAndVerifyClientCert},
	})

	for _, tc := range []struct {
		name    string
		version uint16
	}{
		{"TLS1.2", tls.VersionTLS12},
		{"TLS1.3", tls.VersionTLS13},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := &revokingAuth{}
			cbauth.Default = auth

			// The same server config the indexer's listeners and HTTPS server use.
			srvCfg, err := setupServerTLSConfig(cbauth.CRLScopeClientAuth)
			if err != nil || srvCfg == nil {
				t.Fatalf("setupServerTLSConfig: cfg %v err %v", srvCfg, err)
			}
			ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			go func() {
				for {
					conn, err := ln.Accept()
					if err != nil {
						return
					}
					go func(c net.Conn) {
						defer c.Close()
						buf := make([]byte, 1)
						if _, err := io.ReadFull(c, buf); err == nil {
							c.Write(buf)
							io.Copy(io.Discard, c)
						}
					}(conn)
				}
			}()

			cliCfg := &tls.Config{
				RootCAs:            pool,
				Certificates:       []tls.Certificate{cliCert},
				ClientSessionCache: tls.NewLRUClientSessionCache(4),
				MinVersion:         tc.version,
				MaxVersion:         tc.version,
			}
			// The round trip makes the client read the TLS 1.3 session ticket
			// and surfaces a server-side handshake failure.
			dial := func() (bool, error) {
				conn, err := tls.Dial("tcp", ln.Addr().String(), cliCfg)
				if err != nil {
					return false, err
				}
				defer conn.Close()
				buf := []byte{'x'}
				if _, err := conn.Write(buf); err != nil {
					return conn.ConnectionState().DidResume, err
				}
				if _, err := io.ReadFull(conn, buf); err != nil {
					return conn.ConnectionState().DidResume, err
				}
				return conn.ConnectionState().DidResume, nil
			}

			if resumed, err := dial(); err != nil || resumed {
				t.Fatalf("first handshake: resumed %v err %v", resumed, err)
			}
			// Without resumption the revocation case below proves nothing.
			if resumed, err := dial(); err != nil || !resumed {
				t.Fatalf("session not resumed before revocation: resumed %v err %v", resumed, err)
			}

			auth.revoked.Store(true)
			resumed, err := dial()
			if err == nil {
				t.Fatalf("revoked certificate accepted (resumed %v)", resumed)
			}
			if !strings.Contains(err.Error(), "bad certificate") {
				t.Fatalf("expected the server's bad certificate alert, got %v", err)
			}
			if scope := auth.lastScope.Load(); scope != cbauth.CRLScopeClientAuth {
				t.Fatalf("CRL checked with scope %v, want %v", scope, cbauth.CRLScopeClientAuth)
			}
		})
	}
}
