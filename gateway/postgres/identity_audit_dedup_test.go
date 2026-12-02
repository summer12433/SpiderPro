package postgres

import "testing"

func TestIdentitySnapshotDigestDeterministicAndSensitive(t *testing.T) {
	a := map[string][]string{
		"master-node-01": {"bbbb", "aaaa"},
		"linux-worker-01": {"cccc"},
	}
	b := map[string][]string{
		"linux-worker-01": {"cccc"},
		"master-node-01": {"aaaa", "bbbb"},
	}
	if identitySnapshotDigest("crawler.internal", a) != identitySnapshotDigest("crawler.internal", b) {
		t.Fatal("identical snapshots in different map/slice order produced different digests")
	}
	changed := map[string][]string{
		"master-node-01": {"aaaa", "bbbb", "dddd"},
		"linux-worker-01": {"cccc"},
	}
	if identitySnapshotDigest("crawler.internal", a) == identitySnapshotDigest("crawler.internal", changed) {
		t.Fatal("adding a certificate fingerprint did not change snapshot digest")
	}
	if identitySnapshotDigest("crawler.internal", a) == identitySnapshotDigest("other.internal", a) {
		t.Fatal("changing trust domain did not change snapshot digest")
	}
}
