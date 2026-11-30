package postgres

import "testing"

func TestIdentitySnapshotDigestDeterministicAndSensitive(t *testing.T) {
	a := map[string][]string{
		"linux-207": {"bbbb", "aaaa"},
		"linux-211": {"cccc"},
	}
	b := map[string][]string{
		"linux-211": {"cccc"},
		"linux-207": {"aaaa", "bbbb"},
	}
	if identitySnapshotDigest("crawler.internal", a) != identitySnapshotDigest("crawler.internal", b) {
		t.Fatal("identical snapshots in different map/slice order produced different digests")
	}
	changed := map[string][]string{
		"linux-207": {"aaaa", "bbbb", "dddd"},
		"linux-211": {"cccc"},
	}
	if identitySnapshotDigest("crawler.internal", a) == identitySnapshotDigest("crawler.internal", changed) {
		t.Fatal("adding a certificate fingerprint did not change snapshot digest")
	}
	if identitySnapshotDigest("crawler.internal", a) == identitySnapshotDigest("other.internal", a) {
		t.Fatal("changing trust domain did not change snapshot digest")
	}
}
