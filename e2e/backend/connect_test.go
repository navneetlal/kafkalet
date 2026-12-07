//go:build e2e

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fx "kafkalet/e2e/fixtures"
	"kafkalet/internal/profile"
)

// connectBudget is the longest any "test connection" may take before we call it
// a hang. The app's own TimeoutConnection is 10s.
const connectBudget = 20 * time.Second

type connectCase struct {
	name      string
	addrs     []string
	tls       profile.TLSConfig
	sasl      profile.SASLConfig
	password  string
	wantOK    bool
	wantInErr []string // at least one must appear (case-insensitive) for the message to count as clear
	wantClass string   // B20: the category the app must name up front ("" = not asserted)
}

// Error categories TestConnection leads with (B20).
const (
	classAuth        = "authentication failed"
	classTLS         = "TLS problem"
	classUnreachable = "broker unreachable"
)

func caTLS(caFile string) profile.TLSConfig {
	return profile.TLSConfig{Enabled: true, CACertPath: fx.Cert(caFile)}
}

func mtls(cert, key string) profile.TLSConfig {
	c := caTLS("ca.pem")
	c.ClientCertPath, c.ClientKeyPath = fx.Cert(cert), fx.Cert(key)
	return c
}

func scram(user string) profile.SASLConfig {
	return profile.SASLConfig{Mechanism: "SCRAM-SHA-512", Username: user}
}

func TestE2E_Connect(t *testing.T) {
	ta := newTestApp(t)
	cases := []connectCase{
		{name: "plain/ok", addrs: fx.PlainBootstraps, wantOK: true},
		{name: "plain/single-seed", addrs: []string{fx.PlainBootstrap2}, wantOK: true},
		{name: "scram/ok", addrs: []string{fx.ScramBootstrap}, sasl: scram(fx.ScramAdminUser), password: fx.ScramAdminPass, wantOK: true},
		{name: "scram/wrong-password", addrs: []string{fx.ScramBootstrap}, sasl: scram(fx.ScramAdminUser), password: "nope",
			wantInErr: []string{"authentication", "sasl"}, wantClass: classAuth},
		{name: "scram/unknown-user", addrs: []string{fx.ScramBootstrap}, sasl: scram("ghost"), password: "x",
			wantInErr: []string{"authentication", "sasl"}, wantClass: classAuth},
		{name: "scram/wrong-mechanism-256", addrs: []string{fx.ScramBootstrap},
			sasl: profile.SASLConfig{Mechanism: "SCRAM-SHA-256", Username: fx.ScramAdminUser}, password: fx.ScramAdminPass,
			wantInErr: []string{"mechanism", "sasl", "authentication"}, wantClass: classAuth},
		{name: "scram/no-auth-against-sasl-port", addrs: []string{fx.ScramBootstrap},
			wantInErr: []string{"sasl", "authentication", "eof", "closed"}},
		{name: "tls/ok-ca", addrs: []string{fx.TLSBootstrap}, tls: caTLS("ca.pem"), wantOK: true},
		{name: "tls/wrong-ca", addrs: []string{fx.TLSBootstrap}, tls: caTLS("rogue-ca.pem"),
			wantInErr: []string{"certificate", "x509", "tls"}, wantClass: classTLS},
		{name: "tls/system-roots", addrs: []string{fx.TLSBootstrap}, tls: profile.TLSConfig{Enabled: true},
			wantInErr: []string{"certificate", "x509", "tls"}, wantClass: classTLS},
		{name: "tls/insecure-skip-verify", addrs: []string{fx.TLSBootstrap}, tls: profile.TLSConfig{Enabled: true, InsecureSkipVerify: true}, wantOK: true},
		{name: "tls/jks-truststore", addrs: []string{fx.TLSBootstrap},
			tls: profile.TLSConfig{Enabled: true, TruststorePath: fx.Cert("truststore.jks"), TruststorePassword: fx.TruststorePass}, wantOK: true},
		{name: "tls/p12-truststore", addrs: []string{fx.TLSBootstrap},
			tls: profile.TLSConfig{Enabled: true, TruststorePath: fx.Cert("truststore.p12"), TruststorePassword: fx.TruststorePass}, wantOK: true},
		{name: "tls/truststore-wrong-password", addrs: []string{fx.TLSBootstrap},
			tls:       profile.TLSConfig{Enabled: true, TruststorePath: fx.Cert("truststore.jks"), TruststorePassword: "wrong"},
			wantInErr: []string{"password"}},
		{name: "tls/missing-ca-file", addrs: []string{fx.TLSBootstrap}, tls: profile.TLSConfig{Enabled: true, CACertPath: "/nonexistent/ca.pem"},
			wantInErr: []string{"no such file", "ca"}},
		{name: "mtls/ok", addrs: []string{fx.MTLSBootstrap}, tls: mtls("client.pem", "client.key"), wantOK: true},
		{name: "mtls/no-client-cert", addrs: []string{fx.MTLSBootstrap}, tls: caTLS("ca.pem"),
			wantInErr: []string{"certificate", "tls", "handshake"}, wantClass: classTLS},
		{name: "mtls/rogue-client-cert", addrs: []string{fx.MTLSBootstrap}, tls: mtls("rogue-client.pem", "rogue-client.key"),
			wantInErr: []string{"certificate", "tls", "handshake"}, wantClass: classTLS},
		{name: "tls/against-plaintext-port", addrs: []string{fx.PlainBootstrap1}, tls: profile.TLSConfig{Enabled: true, InsecureSkipVerify: true},
			wantInErr: []string{"tls", "handshake", "eof", "record"}, wantClass: classTLS},
		{name: "plaintext/against-tls-port", addrs: []string{fx.TLSBootstrap},
			wantInErr: []string{"eof", "closed", "reset", "tls"}, wantClass: classTLS},
		{name: "unreachable/refused", addrs: []string{"127.0.0.1:1"},
			wantInErr: []string{"refused", "unreachable", "connect"}, wantClass: classUnreachable},
		{name: "unreachable/blackhole", addrs: []string{"10.255.255.1:9092"},
			wantInErr: []string{"timeout", "deadline", "unreachable", "i/o"}, wantClass: classUnreachable},
		{name: "unreachable/dns", addrs: []string{"no-such-host.invalid:9092"},
			wantInErr: []string{"no such host", "lookup", "unreachable"}, wantClass: classUnreachable},
		{name: "invalid/empty-address-list", addrs: nil,
			wantInErr: []string{"broker", "address", "seed"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err, el := withinErr(t, connectBudget, "TestConnectionDirect", func() error {
				return ta.TestConnectionDirect(tc.addrs, tc.tls, tc.sasl, tc.password)
			})
			t.Logf("took %s", el.Round(time.Millisecond))
			if tc.wantOK {
				if err != nil {
					t.Fatalf("expected success, got: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected an error, got success")
			}
			errMsg(t, tc.name, err)
			low := strings.ToLower(err.Error())
			clear := false
			for _, w := range tc.wantInErr {
				if strings.Contains(low, w) {
					clear = true
				}
			}
			if !clear {
				t.Errorf("error message not specific enough (want one of %q): %v", tc.wantInErr, err)
			}
			if tc.wantClass != "" && !strings.Contains(err.Error(), tc.wantClass) {
				t.Errorf("error does not say %q: %v", tc.wantClass, err)
			}
		})
	}
}

// Saved-profile path: the keychain-backed TestBrokerConnection and the first
// metadata call. A wrong saved password must fail every call, not just the test button.
func TestE2E_Connect_SavedProfiles(t *testing.T) {
	ta := newTestApp(t)

	good := ta.addBroker(t, "scram-good", brokerOpts{addrs: []string{fx.ScramBootstrap},
		mech: "SCRAM-SHA-512", user: fx.ScramAdminUser, pass: fx.ScramAdminPass})
	if err := ta.TestBrokerConnection(good.profileID, good.brokerID); err != nil {
		t.Fatalf("saved scram broker: %v", err)
	}
	topics, err := ta.ListTopics(good.profileID, good.brokerID)
	if err != nil || len(topics) == 0 {
		t.Fatalf("ListTopics over SCRAM: %v (%d topics)", err, len(topics))
	}

	bad := ta.addBroker(t, "scram-bad", brokerOpts{addrs: []string{fx.ScramBootstrap},
		mech: "SCRAM-SHA-512", user: fx.ScramAdminUser, pass: "wrong"})
	err, el := withinErr(t, connectBudget, "TestBrokerConnection(bad)", func() error {
		return ta.TestBrokerConnection(bad.profileID, bad.brokerID)
	})
	if err == nil {
		t.Errorf("saved broker with wrong password: TestBrokerConnection succeeded")
	} else {
		errMsg(t, "saved-wrong-password/test", err)
	}
	_, err, el2 := within(t, 40*time.Second, "ListTopics(bad)", func() (any, error) {
		return ta.ListTopics(bad.profileID, bad.brokerID)
	})
	if err == nil {
		t.Errorf("ListTopics with wrong password succeeded")
	} else {
		errMsg(t, "saved-wrong-password/list", err)
	}
	t.Logf("wrong password: test=%s list=%s", el.Round(time.Millisecond), el2.Round(time.Millisecond))

	tlsB := ta.addBroker(t, "mtls", brokerOpts{addrs: []string{fx.MTLSBootstrap}, tls: mtls("client.pem", "client.key")})
	if err := ta.TestBrokerConnection(tlsB.profileID, tlsB.brokerID); err != nil {
		t.Errorf("saved mTLS broker: %v", err)
	}
	if _, err := ta.ListTopics(tlsB.profileID, tlsB.brokerID); err != nil {
		t.Errorf("ListTopics over mTLS: %v", err)
	}

	jks := ta.addBroker(t, "tls-jks", brokerOpts{addrs: []string{fx.TLSBootstrap},
		tls: profile.TLSConfig{Enabled: true, TruststorePath: fx.Cert("truststore.jks"), TruststorePassword: fx.TruststorePass}})
	if err := ta.TestBrokerConnection(jks.profileID, jks.brokerID); err != nil {
		t.Errorf("saved JKS-truststore broker: %v", err)
	}
}

// B23: loading a JKS/PKCS12 truststore must not leave temp files behind, and
// the truststore password must never appear on a child process's command line
// (visible to every local user via ps).
func TestE2E_TLS_TruststoreNoLeaks(t *testing.T) {
	ta := newTestApp(t)
	tmpDirs := func() int {
		m, _ := filepath.Glob(filepath.Join(os.TempDir(), "kafkalet-truststore-*"))
		return len(m)
	}
	before := tmpDirs()

	// Watch every process's argv while the truststores are being converted.
	stop := make(chan struct{})
	leaked := make(chan string, 1)
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			out, _ := exec.Command("ps", "-axww", "-o", "args=").Output()
			for _, line := range strings.Split(string(out), "\n") {
				if (strings.Contains(line, "keytool") || strings.Contains(line, "openssl")) && strings.Contains(line, fx.TruststorePass) {
					select {
					case leaked <- line:
					default:
					}
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	for _, store := range []string{"truststore.jks", "truststore.p12"} {
		for i := 0; i < 3; i++ {
			err := ta.TestConnectionDirect([]string{fx.TLSBootstrap},
				profile.TLSConfig{Enabled: true, TruststorePath: fx.Cert(store), TruststorePassword: fx.TruststorePass}, profile.SASLConfig{}, "")
			if err != nil {
				t.Fatalf("%s: %v", store, err)
			}
		}
	}
	if err := ta.TestConnectionDirect([]string{fx.TLSBootstrap},
		profile.TLSConfig{Enabled: true, TruststorePath: fx.Cert("truststore.jks"), TruststorePassword: "wrong"}, profile.SASLConfig{}, ""); err == nil {
		t.Errorf("wrong truststore password accepted")
	}
	close(stop)

	if after := tmpDirs(); after != before {
		t.Errorf("truststore loading left %d kafkalet-truststore-* temp dirs behind", after-before)
	}
	select {
	case line := <-leaked:
		t.Errorf("truststore password visible in ps: %q", line)
	default:
		t.Logf("7 truststore loads: no temp dirs left, password never on a command line")
	}
}

// Every metadata call against an unreachable cluster must come back with an
// error in bounded time (the UI awaits these promises).
func TestE2E_Connect_UnreachableNeverHangs(t *testing.T) {
	ta := newTestApp(t)
	c := ta.addBroker(t, "blackhole", brokerOpts{addrs: []string{"10.255.255.1:9092"}})
	budget := 40 * time.Second
	calls := map[string]func() error{
		"ListTopics":          func() error { _, err := ta.ListTopics(c.profileID, c.brokerID); return err },
		"GetClusterInfo":      func() error { _, err := ta.GetClusterInfo(c.profileID, c.brokerID); return err },
		"GetClusterStats":     func() error { _, err := ta.GetClusterStats(c.profileID, c.brokerID); return err },
		"ListAllConsumerGroups": func() error { _, err := ta.ListAllConsumerGroups(c.profileID, c.brokerID); return err },
		"ProduceMessage": func() error {
			return ta.ProduceMessage(c.profileID, c.brokerID, brokerProduce("x", "k", "v", -1))
		},
	}
	for name, f := range calls {
		t.Run(name, func(t *testing.T) {
			err, el := withinErr(t, budget, name, f)
			t.Logf("%s returned after %s", name, el.Round(time.Millisecond))
			if err == nil {
				t.Errorf("%s against unreachable broker returned no error", name)
			} else {
				errMsg(t, "unreachable/"+name, err)
				// B20: a produce that never reached a broker must say so, not
				// "no acknowledgement" (which implies the record may have landed).
				if name == "ProduceMessage" && !strings.Contains(err.Error(), "no broker reachable") {
					t.Errorf("produce to an unreachable broker does not say no broker was reachable: %v", err)
				}
			}
		})
	}

	// Streams are started asynchronously. Does the user ever learn the broker is unreachable?
	t.Run("StartObserver", func(t *testing.T) {
		sid, err := ta.StartObserver(c.profileID, c.brokerID, fx.TopicJSON, "earliest")
		if err != nil {
			errMsg(t, "unreachable/StartObserver", err)
			return // synchronous error: good
		}
		defer ta.StopSession(sid)
		start := time.Now()
		st, ok := ta.events.waitStreamError(sid, 20*time.Second)
		if !ok {
			var other []string
			for _, n := range ta.events.names() {
				if strings.Contains(n, sid) && !strings.HasPrefix(n, "stream:") {
					other = append(other, n)
				}
			}
			t.Errorf("StartObserver on an unreachable broker returned session %s with no error status after 20s (other events: %v): the UI just shows an empty stream", sid, other)
			return
		}
		t.Logf("error status after %s: %q", time.Since(start).Round(time.Millisecond), st.Error)
		if !strings.Contains(st.Error, "10.255.255.1") {
			t.Errorf("error status does not name the unreachable address: %q", st.Error)
		}
	})
}
