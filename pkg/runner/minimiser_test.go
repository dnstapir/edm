package runner

import (
	"context"
	"net/netip"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble"
	dnstap "github.com/dnstap/golang-dnstap"
	"github.com/dnstapir/edm/pkg/protocols"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/miekg/dns"
	dto "github.com/prometheus/client_model/go"
	"go4.org/netipx"
	"google.golang.org/protobuf/proto"
)

func TestRunMinimiserFlows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		edm := newTestDnstapMinimiser(t, defaultTC)
		edm.reloadMinimiserConfigCh = []chan struct{}{make(chan struct{}, 1)}
		edm.newQnamePublisherCh = make(chan *protocols.NewQnameJSON, 1)
		edm.sessionCollectorCh = make(chan *sessionData, 1)
		cache, err := lru.New[string, struct{}](2)
		if err != nil {
			t.Fatal(err)
		}
		db := newTestPebble(t)
		finder := testDawgFinder(t, "known.example.")
		wkd, err := newWellKnownDomainsTracker(finder, time.Time{})
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() {
			edm.runMinimiser(ctx, 0, edm.reloadMinimiserConfigCh[0], cache, &pebbleSeenQnameStore{db: db}, defaultLabelLimit, wkd)
		})

		queryFrame := testPackedDnstapMessage(t, dnstap.Message_CLIENT_QUERY, dnstap.SocketFamily_INET, packedDNSMsg(t, "query.example.", dns.TypeA, dns.RcodeSuccess))
		edm.inputChannel <- queryFrame

		knownFrame := testPackedDnstapMessage(t, dnstap.Message_CLIENT_RESPONSE, dnstap.SocketFamily_INET, packedDNSMsg(t, "known.example.", dns.TypeA, dns.RcodeSuccess))
		edm.inputChannel <- knownFrame
		select {
		case <-wkd.updateCh:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for WKD update")
		}

		newFrame := testPackedDnstapMessage(t, dnstap.Message_CLIENT_RESPONSE, dnstap.SocketFamily_INET, packedDNSMsg(t, "new.example.", dns.TypeA, dns.RcodeSuccess))
		edm.inputChannel <- newFrame
		select {
		case ev := <-edm.newQnamePublisherCh:
			if ev.Qname != "new.example." {
				t.Fatalf("new qname = %s", ev.Qname)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for new_qname event")
		}

		select {
		case sd := <-edm.sessionCollectorCh:
			if sd.ResponseTime == nil {
				t.Fatalf("session missing response time: %#v", sd)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for session")
		}

		edm.conf.DisableSessionFiles = true
		// Signal a config reload, then send it a second time. The reload channel
		// has capacity 1, so the second send blocks until runMinimiser has
		// received (and therefore applied) the first, guaranteeing the
		// disabled-session config is in effect before we feed the next frame.
		// Without this, runMinimiser's select could pick the buffered input frame
		// before the buffered reload and emit a session with the stale config.
		edm.reloadMinimiserConfigCh[0] <- struct{}{}
		edm.reloadMinimiserConfigCh[0] <- struct{}{}
		edm.inputChannel <- newFrame
		synctest.Wait()
		select {
		case sd := <-edm.sessionCollectorCh:
			t.Fatalf("unexpected session while disabled: %#v", sd)
		default:
		}

		cancel()
		wg.Wait()
	})
}

// Make sure that the default setup of the pseudonymiser and the pseudonymising
// when receiving an incomming dnstap works properly
func TestRunMinimiserPseudonymising(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		edm := newTestDnstapMinimiserWithDependencies(t, defaultTC, newTestDependencies(), false)

		edm.reloadMinimiserConfigCh = []chan struct{}{make(chan struct{}, 1)}

		cache, err := lru.New[string, struct{}](2)
		if err != nil {
			t.Fatal(err)
		}
		db := newTestPebble(t)
		wkd, err := newWellKnownDomainsTracker(testDawgFinder(t, "known.example.", "example.co.uk.", "www.example.co.uk."), time.Time{})
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		go edm.runMinimiser(ctx, 0, edm.reloadMinimiserConfigCh[0], cache, &pebbleSeenQnameStore{db: db}, defaultLabelLimit, wkd)

		tests := []struct {
			// input
			family dnstap.SocketFamily
			ip     []byte
			domain string
			// expected output
			hllHash       uint64
			hllDataSource IdentifierType
		}{
			{dnstap.SocketFamily_INET, mpa("198.51.100.20").AsSlice(), "known.example.", 0x7a2943aabed3e943, IdentifierIPv4},
			{dnstap.SocketFamily_INET6, mpa("2001:db8::20").AsSlice(), "known.example.", 0xb52bfd1d71e9f635, IdentifierIPv6},
			{dnstap.SocketFamily_INET6, []byte{1, 2, 3}, "known.example.", 0x45dc3f21d5a0e917, IdentifierOther},
			// another domain should have another identity
			{dnstap.SocketFamily_INET, mpa("198.51.100.20").AsSlice(), "example.co.uk.", 0xc9a4798ac9ff5fd5, IdentifierIPv4},
			{dnstap.SocketFamily_INET6, mpa("2001:db8::20").AsSlice(), "example.co.uk.", 0xc5d8a9760a2a7a34, IdentifierIPv6},
			{dnstap.SocketFamily_INET6, []byte{1, 2, 3}, "example.co.uk.", 0x803139cfba7309b3, IdentifierOther},
			// should generate the same identity for mixed case domain names and with added sub-domains
			{dnstap.SocketFamily_INET, mpa("198.51.100.20").AsSlice(), "WwW.ExAmPlE.Co.uK.", 0xc9a4798ac9ff5fd5, IdentifierIPv4},
			{dnstap.SocketFamily_INET6, mpa("2001:db8::20").AsSlice(), "WwW.ExAmPlE.Co.uK.", 0xc5d8a9760a2a7a34, IdentifierIPv6},
			{dnstap.SocketFamily_INET6, []byte{1, 2, 3}, "WwW.ExAmPlE.Co.uK.", 0x803139cfba7309b3, IdentifierOther},
		}
		for _, tc := range tests {
			frame := testPackedDnstapMessage(t, dnstap.Message_CLIENT_RESPONSE, tc.family, packedDNSMsg(t, tc.domain, dns.TypeA, dns.RcodeSuccess), func(dt *dnstap.Dnstap) {
				dt.Message.QueryAddress = tc.ip
			})
			edm.inputChannel <- frame
			select {
			case wu := <-wkd.updateCh:
				if wu.hllHash != tc.hllHash {
					t.Fatalf("Incorrect HLL hash for %v: got 0x%x, should be 0x%x", tc.ip, wu.hllHash, tc.hllHash)
				}
				if wu.hllDataSource != tc.hllDataSource {
					t.Fatalf("Incorrect HLL data source for %v: got %d, should be %d", tc.ip, wu.hllDataSource, tc.hllDataSource)
				}
			case <-time.After(time.Second):
				t.Fatalf("timed out waiting for WKD update for %v", tc.ip)
			}
		}

		cancel()
	})
}

func TestRunMinimiserParseAndIgnoreFlows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		edm := newTestDnstapMinimiser(t, defaultTC)
		edm.reloadMinimiserConfigCh = []chan struct{}{make(chan struct{}, 1)}
		edm.newQnamePublisherCh = make(chan *protocols.NewQnameJSON)
		edm.sessionCollectorCh = make(chan *sessionData)
		cache, err := lru.New[string, struct{}](2)
		if err != nil {
			t.Fatal(err)
		}
		db := newTestPebble(t)
		wkd, err := newWellKnownDomainsTracker(testDawgFinder(t, "known.example."), time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		var builder netipx.IPSetBuilder
		builder.AddPrefix(netip.MustParsePrefix("198.51.100.20/32"))
		ipset, err := builder.IPSet()
		if err != nil {
			t.Fatal(err)
		}
		edm.ignoredClientsIPSet.Store(ipset)

		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() {
			edm.runMinimiser(ctx, 0, edm.reloadMinimiserConfigCh[0], cache, &pebbleSeenQnameStore{db: db}, defaultLabelLimit, wkd)
		})
		edm.inputChannel <- []byte("not protobuf")
		synctest.Wait()
		// Malformed frames are skipped, not fatal, so stop the minimiser
		// explicitly to unblock the goroutine.
		cancel()
		wg.Wait()

		edm = newTestDnstapMinimiser(t, defaultTC)
		edm.reloadMinimiserConfigCh = []chan struct{}{make(chan struct{}, 1)}
		edm.newQnamePublisherCh = make(chan *protocols.NewQnameJSON)
		edm.sessionCollectorCh = make(chan *sessionData)
		ipset, err = builder.IPSet()
		if err != nil {
			t.Fatal(err)
		}
		edm.ignoredClientsIPSet.Store(ipset)
		ctx, cancel = context.WithCancel(t.Context())
		wg.Go(func() {
			edm.runMinimiser(ctx, 0, edm.reloadMinimiserConfigCh[0], cache, &pebbleSeenQnameStore{db: db}, defaultLabelLimit, wkd)
		})
		edm.inputChannel <- testPackedDnstapMessage(t, dnstap.Message_CLIENT_RESPONSE, dnstap.SocketFamily_INET, packedDNSMsg(t, "ignored.example.", dns.TypeA, dns.RcodeSuccess))
		synctest.Wait()
		cancel()
		wg.Wait()
	})
}

// TestRunMinimiserSessionSendUnblocksOnContextCancel verifies that
// runMinimiser stops blocking on a full sessionCollectorCh once the context
// is cancelled.
//
// sessionCollectorCh is pre-filled to capacity so the session send blocks, and
// newQnamePublisherCh is buffered (cap 1) so runMinimiser's non-blocking
// publisher send lands in the buffer instead of being dropped by its default
// case; receiving that event proves runMinimiser is past the publisher send and
// into the (blocked) session send. With the send guarded by a select on
// ctx.Done, cancelling the context lets runMinimiser exit; an unconditional
// send would deadlock and waitOrFail would time out.
func TestRunMinimiserSessionSendUnblocksOnContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		edm := newTestDnstapMinimiser(t, defaultTC)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		edm.reloadMinimiserConfigCh = []chan struct{}{make(chan struct{}, 1)}
		edm.newQnamePublisherCh = make(chan *protocols.NewQnameJSON, 1)
		edm.sessionCollectorCh = make(chan *sessionData, 1)
		edm.sessionCollectorCh <- &sessionData{}

		seenQnameLRU, err := lru.New[string, struct{}](10)
		if err != nil {
			t.Fatalf("lru.New: %s", err)
		}
		pdb := newTestPebble(t)
		wkdTracker, err := newWellKnownDomainsTracker(testDawgFinder(t, "known.example."), time.Unix(0, 0))
		if err != nil {
			t.Fatalf("newWellKnownDomainsTracker: %s", err)
		}

		var wg sync.WaitGroup
		wg.Go(func() {
			edm.runMinimiser(ctx, 0, edm.reloadMinimiserConfigCh[0], seenQnameLRU, &pebbleSeenQnameStore{db: pdb}, defaultLabelLimit, wkdTracker)
		})

		frame := testPackedDnstapMessage(t, dnstap.Message_CLIENT_RESPONSE, dnstap.SocketFamily_INET, packedDNSMsg(t, "new.example.", dns.TypeA, dns.RcodeSuccess))
		edm.inputChannel <- frame

		// Receiving the new_qname event proves runMinimiser is past the
		// publisher send and about to perform the (blocked) session send.
		select {
		case <-edm.newQnamePublisherCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for new_qname event")
		}

		cancel()
		waitOrFail(t, &wg, 2*time.Second, "runMinimiser did not exit while blocked on a full sessionCollectorCh after context cancellation")
	})
}

func TestRunMinimiserSkipsMalformedFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		edm, seenQnameLRU, pdb, wkdTracker := newRunMinimiserTestFixture(t, "example.com.")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var wg sync.WaitGroup
		wg.Go(func() {
			edm.runMinimiser(ctx, 0, edm.reloadMinimiserConfigCh[0], seenQnameLRU, &pebbleSeenQnameStore{db: pdb}, defaultLabelLimit, wkdTracker)
		})
		defer func() {
			cancel()
			waitOrFail(t, &wg, 2*time.Second, "runMinimiser did not exit after stop")
		}()

		// Not protobuf at all.
		edm.inputChannel <- []byte{0xff, 0x01, 0x02}
		// Valid envelope but no Message.
		edm.inputChannel <- marshaledDnstap(t, &dnstap.Dnstap{Type: dnstap.Dnstap_MESSAGE.Enum()})
		// Message present but its required Type is missing.
		edm.inputChannel <- marshalPartialDnstap(t, &dnstap.Dnstap{
			Type:    dnstap.Dnstap_MESSAGE.Enum(),
			Message: &dnstap.Message{},
		})
		// only with invalid dns message
		edm.inputChannel <- testPackedDnstapMessage(t, dnstap.Message_CLIENT_RESPONSE, dnstap.SocketFamily_INET, []byte{0x00})
		// A well-formed response for a well-known domain must still be processed.
		edm.inputChannel <- testPackedDnstapMessage(t, dnstap.Message_CLIENT_RESPONSE, dnstap.SocketFamily_INET, packedDNSMsg(t, "example.com.", dns.TypeA, dns.RcodeSuccess))

		select {
		case wu := <-wkdTracker.updateCh:
			if wu.dawgIndex == dawgNotFound {
				t.Fatal("valid frame after malformed input was not treated as well-known")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("valid frame after malformed input was not processed")
		}

		// Exactly one parse error is counted: only the missing-Message frame both
		// unmarshals and reaches a parse-error guard. The non-protobuf frame and
		// the missing-Type frame fail proto.Unmarshal first (dnstap is proto2, so a
		// Message without its required Type is rejected on unmarshal) and are
		// skipped without counting. The valid frame is processed after all three,
		// so by the time it reaches wkdTracker the counter has settled.
		var m dto.Metric
		if err := edm.promDNSParseError.Write(&m); err != nil {
			t.Fatalf("write promDNSParseError: %s", err)
		}
		if got := m.GetCounter().GetValue(); got != 1 {
			t.Fatalf("promDNSParseError = %v, want 1", got)
		}
	})
}

func TestDomainSalt(t *testing.T) {
	// no question
	msg := new(dns.Msg)
	testDomainSalt(t, msg, 14695981039346656037)
	// root
	msg = new(dns.Msg)
	msg.SetQuestion(".", dns.TypeA)
	testDomainSalt(t, msg, 14695981039346656037)
	// TLDs
	msg = new(dns.Msg)
	msg.SetQuestion("com.", dns.TypeA)
	testDomainSalt(t, msg, 17727560222643414494)
	msg = new(dns.Msg)
	msg.SetQuestion("se.", dns.TypeA)
	testDomainSalt(t, msg, 637596930452040101)
	// hash of variants of example.com
	msg = new(dns.Msg)
	msg.SetQuestion("example.com.", dns.TypeA)
	testDomainSalt(t, msg, 6298361471204529350)
	msg.SetQuestion("EXAMPLE.COM.", dns.TypeA)
	testDomainSalt(t, msg, 6298361471204529350)
	msg.SetQuestion("a.example.com.", dns.TypeA)
	testDomainSalt(t, msg, 14187177919070359179)
	msg.SetQuestion("b.a.example.com.", dns.TypeA)
	testDomainSalt(t, msg, 14187177919070359179)
	msg.SetQuestion("c.b.a.example.com.", dns.TypeA)
	testDomainSalt(t, msg, 14187177919070359179)
	msg.SetQuestion("b.example.com.", dns.TypeA)
	testDomainSalt(t, msg, 7792328220404255234)
	// hash of variants of dnstapir.se
	msg = new(dns.Msg)
	msg.SetQuestion("dnstapir.se.", dns.TypeA)
	testDomainSalt(t, msg, 12030395109003130372)
	msg.SetQuestion("DNSTAPIR.SE.", dns.TypeA)
	testDomainSalt(t, msg, 12030395109003130372)
	msg.SetQuestion("a.dnstapir.se.", dns.TypeA)
	testDomainSalt(t, msg, 6735078658959609209)
	msg.SetQuestion("b.a.dnstapir.se.", dns.TypeA)
	testDomainSalt(t, msg, 6735078658959609209)
	msg.SetQuestion("c.b.a.dnstapir.se.", dns.TypeA)
	testDomainSalt(t, msg, 6735078658959609209)
	msg.SetQuestion("b.dnstapir.se.", dns.TypeA)
	testDomainSalt(t, msg, 13583114155263038240)
}

func testDomainSalt(t *testing.T, msg *dns.Msg, expected uint64) {
	t.Helper()
	got := domainSalt(msg)
	if got != expected {
		t.Fatalf("incorrect error domain salt, got: %v expected: %v", got, expected)
	}
}

func newRunMinimiserTestFixture(t *testing.T, knownDomains ...string) (*DnstapMinimiser, *lru.Cache[string, struct{}], *pebble.DB, *wellKnownDomainsTracker) {
	t.Helper()

	edm := newTestDnstapMinimiser(t, defaultTC)
	edm.reloadMinimiserConfigCh = []chan struct{}{make(chan struct{}, 1)}

	seenQnameLRU, err := lru.New[string, struct{}](10)
	if err != nil {
		t.Fatalf("lru.New: %s", err)
	}

	pdb := newTestPebble(t)

	wkdTracker, err := newWellKnownDomainsTracker(testDawgFinder(t, knownDomains...), time.Time{})
	if err != nil {
		t.Fatalf("newWellKnownDomainsTracker: %s", err)
	}

	return edm, seenQnameLRU, pdb, wkdTracker
}

// marshalPartialDnstap marshals dt without enforcing required fields, allowing
// frames that exercise the minimiser's nil/missing-field guards.
func marshalPartialDnstap(t *testing.T, dt *dnstap.Dnstap) []byte {
	t.Helper()

	frame, err := proto.MarshalOptions{AllowPartial: true}.Marshal(dt)
	if err != nil {
		t.Fatalf("proto.Marshal: %s", err)
	}
	return frame
}
