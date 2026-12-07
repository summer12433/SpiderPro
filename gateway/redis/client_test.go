package redisstream

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	redis "github.com/redis/go-redis/v9"
)

// leakMarker marks upstream transport text that must never surface through the
// adapter's code-only error boundary.
const leakMarker = "UPSTREAM-RAW-SECRET-leakme"

type groupCall struct{ stream, group, start string }
type ackCall struct {
	stream, group string
	ids           []string
}
type delCall struct {
	stream string
	ids    []string
}

// fakeUniversal implements only the six Streams commands GoRedisClient is
// allowed to issue. The full interface is embedded as a nil value, so any
// unexpected command panics instead of silently passing, and the compiler
// keeps the fake honest against future go-redis signature changes.
type fakeUniversal struct {
	redis.UniversalClient

	calls     []string
	groupArgs []groupCall
	addArgs   []*redis.XAddArgs
	readArgs  []*redis.XReadGroupArgs
	claimArgs []*redis.XAutoClaimArgs
	ackCalls  []ackCall
	delCalls  []delCall

	addID     string
	addErr    error
	groupErr  error
	readVal   []redis.XStream
	readErr   error
	claimVal  []redis.XMessage
	claimNext string
	claimErr  error
	ackVal    int64
	ackErr    error
	delVal    int64
	delErr    error
}

var _ redis.UniversalClient = (*fakeUniversal)(nil)

func (f *fakeUniversal) record(name string) { f.calls = append(f.calls, name) }

func (f *fakeUniversal) XGroupCreate(ctx context.Context, stream, group, start string) *redis.StatusCmd {
	f.record("create")
	f.groupArgs = append(f.groupArgs, groupCall{stream: stream, group: group, start: start})
	cmd := redis.NewStatusCmd(ctx, "xgroup", "create", stream, group, start)
	if f.groupErr != nil {
		cmd.SetErr(f.groupErr)
	} else {
		cmd.SetVal("OK")
	}
	return cmd
}

func (f *fakeUniversal) XGroupCreateMkStream(ctx context.Context, stream, group, start string) *redis.StatusCmd {
	f.record("mkstream")
	f.groupArgs = append(f.groupArgs, groupCall{stream: stream, group: group, start: start})
	cmd := redis.NewStatusCmd(ctx, "xgroup", "create", stream, group, start, "mkstream")
	if f.groupErr != nil {
		cmd.SetErr(f.groupErr)
	} else {
		cmd.SetVal("OK")
	}
	return cmd
}

func (f *fakeUniversal) XAdd(ctx context.Context, a *redis.XAddArgs) *redis.StringCmd {
	f.record("xadd")
	f.addArgs = append(f.addArgs, a)
	cmd := redis.NewStringCmd(ctx, "xadd", a.Stream)
	if f.addErr != nil {
		cmd.SetErr(f.addErr)
	} else {
		cmd.SetVal(f.addID)
	}
	return cmd
}

func (f *fakeUniversal) XReadGroup(ctx context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	f.record("xreadgroup")
	f.readArgs = append(f.readArgs, a)
	cmd := redis.NewXStreamSliceCmd(ctx, "xreadgroup")
	if f.readErr != nil {
		cmd.SetErr(f.readErr)
	} else {
		cmd.SetVal(f.readVal)
	}
	return cmd
}

func (f *fakeUniversal) XAutoClaim(ctx context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	f.record("xautoclaim")
	f.claimArgs = append(f.claimArgs, a)
	cmd := redis.NewXAutoClaimCmd(ctx, "xautoclaim")
	cmd.SetVal(f.claimVal, f.claimNext)
	if f.claimErr != nil {
		cmd.SetErr(f.claimErr)
	}
	return cmd
}

func (f *fakeUniversal) XAck(ctx context.Context, stream, group string, ids ...string) *redis.IntCmd {
	f.record("xack")
	f.ackCalls = append(f.ackCalls, ackCall{stream: stream, group: group, ids: append([]string(nil), ids...)})
	cmd := redis.NewIntCmd(ctx, "xack", stream, group)
	if f.ackErr != nil {
		cmd.SetErr(f.ackErr)
	} else {
		cmd.SetVal(f.ackVal)
	}
	return cmd
}

func (f *fakeUniversal) XDel(ctx context.Context, stream string, ids ...string) *redis.IntCmd {
	f.record("xdel")
	f.delCalls = append(f.delCalls, delCall{stream: stream, ids: append([]string(nil), ids...)})
	cmd := redis.NewIntCmd(ctx, "xdel", stream)
	if f.delErr != nil {
		cmd.SetErr(f.delErr)
	} else {
		cmd.SetVal(f.delVal)
	}
	return cmd
}

func newAdapter(t *testing.T, fake *fakeUniversal) *GoRedisClient {
	t.Helper()
	client, err := NewGoRedisClient(fake)
	if err != nil {
		t.Fatalf("adapter construction: %v", err)
	}
	return client
}

func expectCode(t *testing.T, err error, code string) {
	t.Helper()
	var adapterErr *Error
	if !errors.As(err, &adapterErr) || adapterErr.Code != code {
		t.Fatalf("err = %v (%T), want code %q", err, err, code)
	}
	if err.Error() != code {
		t.Fatalf("error text leaked: %q", err.Error())
	}
}

func assertNoCalls(t *testing.T, fake *fakeUniversal) {
	t.Helper()
	if len(fake.calls) != 0 {
		t.Fatalf("guard issued redis commands: %v", fake.calls)
	}
}

func assertNoLeak(t *testing.T, err error) {
	t.Helper()
	if err != nil && strings.Contains(err.Error(), leakMarker) {
		t.Fatalf("upstream transport detail leaked into adapter error: %v", err)
	}
}

func TestNewGoRedisClientRejectsNilAndTypedNilClients(t *testing.T) {
	cases := []struct {
		name  string
		value redis.UniversalClient
	}{
		{"untyped nil", nil},
		{"typed nil client", (*redis.Client)(nil)},
		{"typed nil cluster", (*redis.ClusterClient)(nil)},
		{"typed nil ring", (*redis.Ring)(nil)},
		{"typed nil fake", (*fakeUniversal)(nil)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, err := NewGoRedisClient(tc.value)
			if client != nil {
				t.Fatalf("client returned for invalid input: %+v", client)
			}
			expectCode(t, err, "REDIS_CLIENT_INVALID")
		})
	}
}

func TestNewGoRedisClientAcceptsConcreteClientsWithoutDialing(t *testing.T) {
	single := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = single.Close() })
	if _, err := NewGoRedisClient(single); err != nil {
		t.Fatalf("concrete client rejected: %v", err)
	}
	adapter := newAdapter(t, &fakeUniversal{})
	if adapter.client == nil {
		t.Fatal("adapter did not retain the caller-supplied client")
	}
}

func TestXGroupCreateGuardsRejectBeforeRedis(t *testing.T) {
	for _, tc := range []struct{ name, stream, group, start string }{
		{"empty stream", "", "g", "0"},
		{"empty group", "s", "", "0"},
		{"empty start", "s", "g", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeUniversal{}
			err := newAdapter(t, fake).XGroupCreate(context.Background(), tc.stream, tc.group, tc.start, true)
			expectCode(t, err, "REDIS_GROUP_ARGUMENT_INVALID")
			assertNoCalls(t, fake)
		})
	}
}

func TestXGroupCreateSwallowsBusyGroupOnBothBranches(t *testing.T) {
	for _, mkstream := range []bool{true, false} {
		fake := &fakeUniversal{groupErr: errors.New("BUSYGROUP Consumer Group name already exists")}
		err := newAdapter(t, fake).XGroupCreate(context.Background(), "s", "g", NewEntries, mkstream)
		if err != nil {
			t.Fatalf("BUSYGROUP must be idempotent success (mkstream=%v): %v", mkstream, err)
		}
	}
}

func TestXGroupCreateBranchSelectionKeepsBothRedisCalls(t *testing.T) {
	mk := &fakeUniversal{}
	if err := newAdapter(t, mk).XGroupCreate(context.Background(), "s", "g", "0", true); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(mk.calls, []string{"mkstream"}) {
		t.Fatalf("mkstream branch: %v", mk.calls)
	}

	plain := &fakeUniversal{}
	if err := newAdapter(t, plain).XGroupCreate(context.Background(), "s", "g", "0", false); err != nil {
		t.Fatal(err)
	}
	// Documented adapter behaviour: the mkstream command is always issued and
	// the plain create call supplies the final error when mkstream is false.
	if !reflect.DeepEqual(plain.calls, []string{"mkstream", "create"}) {
		t.Fatalf("non-mkstream branch: %v", plain.calls)
	}
	for _, call := range plain.groupArgs {
		if call != (groupCall{stream: "s", group: "g", start: "0"}) {
			t.Fatalf("group arguments altered: %+v", call)
		}
	}
}

func TestXGroupCreateMapsOtherFailureToStableCode(t *testing.T) {
	fake := &fakeUniversal{groupErr: errors.New("NOAUTH Authentication required: " + leakMarker)}
	err := newAdapter(t, fake).XGroupCreate(context.Background(), "s", "g", "0", true)
	expectCode(t, err, "REDIS_GROUP_CREATE_FAILED")
	assertNoLeak(t, err)
}

func TestXAddGuardsRejectBeforeRedis(t *testing.T) {
	cases := []struct {
		name    string
		stream  string
		values  map[string]string
		wantErr string
	}{
		{"empty stream", "", map[string]string{"k": "v"}, "REDIS_XADD_ARGUMENT_INVALID"},
		{"nil values", "s", nil, "REDIS_XADD_ARGUMENT_INVALID"},
		{"empty values", "s", map[string]string{}, "REDIS_XADD_ARGUMENT_INVALID"},
		{"empty field name", "s", map[string]string{"": "v"}, "REDIS_XADD_FIELD_INVALID"},
		{"empty field value", "s", map[string]string{"k": ""}, "REDIS_XADD_FIELD_INVALID"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeUniversal{}
			id, err := newAdapter(t, fake).XAdd(context.Background(), tc.stream, tc.values)
			expectCode(t, err, tc.wantErr)
			if id != "" {
				t.Fatalf("entry id returned on rejection: %q", id)
			}
			assertNoCalls(t, fake)
		})
	}
}

func TestXAddEncodesAllValuesAsStringsAndReturnsID(t *testing.T) {
	fake := &fakeUniversal{addID: "1700000000000-0"}
	values := map[string]string{FieldDispatchID: uuid2, FieldWorkerID: "worker-01"}
	id, err := newAdapter(t, fake).XAdd(context.Background(), DefaultStream+":worker-01", values)
	if err != nil || id != "1700000000000-0" {
		t.Fatalf("id=%q err=%v", id, err)
	}
	if len(fake.addArgs) != 1 {
		t.Fatalf("add args recorded: %d", len(fake.addArgs))
	}
	arg := fake.addArgs[0]
	if arg.Stream != DefaultStream+":worker-01" {
		t.Fatalf("stream rewritten: %q", arg.Stream)
	}
	encoded, ok := arg.Values.(map[string]any)
	if !ok {
		t.Fatalf("values type changed: %T", arg.Values)
	}
	if len(encoded) != len(values) {
		t.Fatalf("fields dropped: %d vs %d", len(encoded), len(values))
	}
	for key, want := range values {
		got, ok := encoded[key]
		if !ok || got != want {
			t.Fatalf("field %q = %#v, want %q", key, got, want)
		}
	}
}

func TestXAddFailureUsesStableCode(t *testing.T) {
	fake := &fakeUniversal{addErr: errors.New("READONLY You can't write: " + leakMarker)}
	id, err := newAdapter(t, fake).XAdd(context.Background(), "s", map[string]string{"k": "v"})
	if id != "" {
		t.Fatalf("id returned on failure: %q", id)
	}
	expectCode(t, err, "REDIS_XADD_FAILED")
	assertNoLeak(t, err)
}

func TestXReadGroupArgumentBounds(t *testing.T) {
	cases := []struct {
		name    string
		group   string
		consum  string
		stream  string
		count   int
		block   time.Duration
		wantErr string
	}{
		{"empty group", "", "c", "s", 1, 0, "REDIS_XREAD_ARGUMENT_INVALID"},
		{"empty consumer", "g", "", "s", 1, 0, "REDIS_XREAD_ARGUMENT_INVALID"},
		{"empty stream", "g", "c", "", 1, 0, "REDIS_XREAD_ARGUMENT_INVALID"},
		{"zero count", "g", "c", "s", 0, 0, "REDIS_XREAD_ARGUMENT_INVALID"},
		{"negative count", "g", "c", "s", -1, 0, "REDIS_XREAD_ARGUMENT_INVALID"},
		{"count above 256", "g", "c", "s", 257, 0, "REDIS_XREAD_ARGUMENT_INVALID"},
		{"negative block", "g", "c", "s", 1, -time.Second, "REDIS_XREAD_ARGUMENT_INVALID"},
		{"count 1 accepted", "g", "c", "s", 1, 0, ""},
		{"count 256 accepted", "g", "c", "s", 256, 0, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeUniversal{}
			entries, err := newAdapter(t, fake).XReadGroup(context.Background(), tc.group, tc.consum, tc.stream, tc.count, tc.block)
			if tc.wantErr == "" {
				if err != nil || len(entries) != 0 {
					t.Fatalf("valid request rejected: entries=%v err=%v", entries, err)
				}
				return
			}
			expectCode(t, err, tc.wantErr)
			if entries != nil {
				t.Fatalf("entries returned with error: %v", entries)
			}
			assertNoCalls(t, fake)
		})
	}
}

func TestXReadGroupPassesStreamPairCountAndBlock(t *testing.T) {
	fake := &fakeUniversal{}
	if _, err := newAdapter(t, fake).XReadGroup(context.Background(), "g", "c", "s", 7, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	if len(fake.readArgs) != 1 {
		t.Fatalf("read args recorded: %d", len(fake.readArgs))
	}
	arg := fake.readArgs[0]
	if arg.Group != "g" || arg.Consumer != "c" {
		t.Fatalf("identity altered: %+v", arg)
	}
	if !reflect.DeepEqual(arg.Streams, []string{"s", NewEntries}) {
		t.Fatalf("streams = %v, want stream + '>'", arg.Streams)
	}
	if arg.Count != 7 || arg.Block != 3*time.Second {
		t.Fatalf("count/block = %d/%v", arg.Count, arg.Block)
	}
}

func TestXReadGroupEmptyReadIsNilNotError(t *testing.T) {
	fake := &fakeUniversal{readErr: redis.Nil}
	entries, err := newAdapter(t, fake).XReadGroup(context.Background(), "g", "c", "s", 1, 0)
	if err != nil {
		t.Fatalf("empty read must not be an error: %v", err)
	}
	if entries != nil {
		t.Fatalf("empty read returned entries: %v", entries)
	}

	empty := &fakeUniversal{readVal: []redis.XStream{}}
	entries, err = newAdapter(t, empty).XReadGroup(context.Background(), "g", "c", "s", 1, 0)
	if err != nil || len(entries) != 0 {
		t.Fatalf("no-stream reply: entries=%v err=%v", entries, err)
	}
}

func TestXReadGroupFlattensMessagesAcrossStreams(t *testing.T) {
	fake := &fakeUniversal{readVal: []redis.XStream{
		{Stream: "s:worker-01", Messages: []redis.XMessage{
			{ID: "1700000000000-1", Values: map[string]any{"dispatch": uuid2}},
			{ID: "1700000000000-2", Values: map[string]any{"dispatch": []byte(uuid3)}},
		}},
		{Stream: "s:worker-02", Messages: []redis.XMessage{
			{ID: "1700000000000-3", Values: map[string]any{"dispatch": uuid4}},
		}},
	}}
	entries, err := newAdapter(t, fake).XReadGroup(context.Background(), "g", "c", "s", 8, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	wantIDs := []string{"1700000000000-1", "1700000000000-2", "1700000000000-3"}
	if len(entries) != len(wantIDs) {
		t.Fatalf("entries=%d want=%d", len(entries), len(wantIDs))
	}
	for i, id := range wantIDs {
		if entries[i].ID != id {
			t.Fatalf("entry %d id=%q want %q", i, entries[i].ID, id)
		}
	}
	if entries[1].Values["dispatch"] != uuid3 {
		t.Fatalf("[]byte value not decoded: %#v", entries[1].Values["dispatch"])
	}
}

func TestXReadGroupRejectsNonTextStreamValues(t *testing.T) {
	cases := []struct {
		name   string
		values map[string]any
	}{
		{"empty field name", map[string]any{"": "v"}},
		{"numeric value", map[string]any{"n": 1}},
		{"nil value", map[string]any{"n": nil}},
		{"nested value", map[string]any{"n": map[string]string{"a": "b"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeUniversal{readVal: []redis.XStream{{Stream: "s", Messages: []redis.XMessage{{ID: "1-1", Values: tc.values}}}}}
			entries, err := newAdapter(t, fake).XReadGroup(context.Background(), "g", "c", "s", 1, 0)
			expectCode(t, err, "REDIS_STREAM_FIELD_INVALID")
			if entries != nil {
				t.Fatalf("partial entries returned: %v", entries)
			}
		})
	}
}

func TestXReadGroupFailureUsesStableCode(t *testing.T) {
	fake := &fakeUniversal{readErr: errors.New("LOADING Redis is loading the dataset: " + leakMarker)}
	entries, err := newAdapter(t, fake).XReadGroup(context.Background(), "g", "c", "s", 1, 0)
	if entries != nil {
		t.Fatalf("entries returned on failure: %v", entries)
	}
	expectCode(t, err, "REDIS_XREAD_FAILED")
	assertNoLeak(t, err)
}

func TestXAutoClaimArgumentBounds(t *testing.T) {
	cases := []struct {
		name    string
		stream  string
		group   string
		consum  string
		idle    time.Duration
		start   string
		count   int
		wantErr string
	}{
		{"empty stream", "", "g", "c", time.Second, PendingStart, 1, "REDIS_XAUTOCLAIM_ARGUMENT_INVALID"},
		{"empty group", "s", "", "c", time.Second, PendingStart, 1, "REDIS_XAUTOCLAIM_ARGUMENT_INVALID"},
		{"empty consumer", "s", "g", "", time.Second, PendingStart, 1, "REDIS_XAUTOCLAIM_ARGUMENT_INVALID"},
		{"negative idle", "s", "g", "c", -time.Second, PendingStart, 1, "REDIS_XAUTOCLAIM_ARGUMENT_INVALID"},
		{"empty start", "s", "g", "c", time.Second, "", 1, "REDIS_XAUTOCLAIM_ARGUMENT_INVALID"},
		{"zero count", "s", "g", "c", time.Second, PendingStart, 0, "REDIS_XAUTOCLAIM_ARGUMENT_INVALID"},
		{"count above 256", "s", "g", "c", time.Second, PendingStart, 257, "REDIS_XAUTOCLAIM_ARGUMENT_INVALID"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeUniversal{}
			next, entries, err := newAdapter(t, fake).XAutoClaim(context.Background(), tc.stream, tc.group, tc.consum, tc.idle, tc.start, tc.count)
			expectCode(t, err, tc.wantErr)
			if next != "" || entries != nil {
				t.Fatalf("result returned with error: next=%q entries=%v", next, entries)
			}
			assertNoCalls(t, fake)
		})
	}
}

func TestXAutoClaimPassesArgsAndForwardsCursor(t *testing.T) {
	fake := &fakeUniversal{
		claimNext: "1700000000000-9",
		claimVal: []redis.XMessage{
			{ID: "1700000000000-5", Values: map[string]any{"dispatch": uuid2}},
			{ID: "1700000000000-6", Values: map[string]any{"dispatch": []byte(uuid3)}},
		},
	}
	next, entries, err := newAdapter(t, fake).XAutoClaim(context.Background(), "s", "g", "c", 10*time.Second, PendingStart, 64)
	if err != nil {
		t.Fatal(err)
	}
	if next != "1700000000000-9" {
		t.Fatalf("cursor not forwarded: %q", next)
	}
	if len(entries) != 2 || entries[0].ID != "1700000000000-5" || entries[1].Values["dispatch"] != uuid3 {
		t.Fatalf("entries=%v", entries)
	}
	arg := fake.claimArgs[0]
	if arg.Stream != "s" || arg.Group != "g" || arg.Consumer != "c" {
		t.Fatalf("identity altered: %+v", arg)
	}
	if arg.MinIdle != 10*time.Second || arg.Start != PendingStart || arg.Count != 64 {
		t.Fatalf("claim parameters altered: %+v", arg)
	}
}

func TestXAutoClaimEmptyAndInvalidValues(t *testing.T) {
	empty := &fakeUniversal{claimNext: "0-0", claimErr: redis.Nil}
	next, entries, err := newAdapter(t, empty).XAutoClaim(context.Background(), "s", "g", "c", 0, PendingStart, 1)
	if err != nil {
		t.Fatalf("empty claim must not be an error: %v", err)
	}
	if next != "0-0" || len(entries) != 0 {
		t.Fatalf("next=%q entries=%v", next, entries)
	}

	bad := &fakeUniversal{claimVal: []redis.XMessage{{ID: "1-1", Values: map[string]any{"n": 1.5}}}}
	next, entries, err = newAdapter(t, bad).XAutoClaim(context.Background(), "s", "g", "c", 0, PendingStart, 1)
	expectCode(t, err, "REDIS_STREAM_FIELD_INVALID")
	if next != "" || entries != nil {
		t.Fatalf("partial result on invalid value: next=%q entries=%v", next, entries)
	}
}

func TestXAutoClaimFailureUsesStableCode(t *testing.T) {
	fake := &fakeUniversal{claimErr: errors.New("WRONGTYPE Operation against a key: " + leakMarker)}
	next, entries, err := newAdapter(t, fake).XAutoClaim(context.Background(), "s", "g", "c", 0, PendingStart, 1)
	expectCode(t, err, "REDIS_XAUTOCLAIM_FAILED")
	if next != "" || entries != nil {
		t.Fatalf("result returned on failure: next=%q entries=%v", next, entries)
	}
	assertNoLeak(t, err)
}

func TestXAckGuardsRejectBeforeRedis(t *testing.T) {
	cases := []struct {
		name   string
		stream string
		group  string
		ids    []string
	}{
		{"empty stream", "", "g", []string{"1-1"}},
		{"empty group", "s", "", []string{"1-1"}},
		{"no ids", "s", "g", nil},
		{"empty id list", "s", "g", []string{}},
		{"blank id among valid ids", "s", "g", []string{"1-1", ""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeUniversal{}
			n, err := newAdapter(t, fake).XAck(context.Background(), tc.stream, tc.group, tc.ids...)
			expectCode(t, err, "REDIS_XACK_ARGUMENT_INVALID")
			if n != 0 {
				t.Fatalf("count returned with error: %d", n)
			}
			assertNoCalls(t, fake)
		})
	}
}

func TestXAckForwardsExactIDsAndCount(t *testing.T) {
	fake := &fakeUniversal{ackVal: 2}
	n, err := newAdapter(t, fake).XAck(context.Background(), DefaultStream, DefaultGroup, "1700000000000-1", "1700000000000-2")
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if len(fake.ackCalls) != 1 {
		t.Fatalf("ack calls: %d", len(fake.ackCalls))
	}
	call := fake.ackCalls[0]
	if call.stream != DefaultStream || call.group != DefaultGroup {
		t.Fatalf("target altered: %+v", call)
	}
	if !reflect.DeepEqual(call.ids, []string{"1700000000000-1", "1700000000000-2"}) {
		t.Fatalf("ids altered: %v", call.ids)
	}
}

func TestXAckZeroIsNotAnErrorAndStaysVisibleToCaller(t *testing.T) {
	fake := &fakeUniversal{ackVal: 0}
	n, err := newAdapter(t, fake).XAck(context.Background(), "s", "g", "1-1")
	if err != nil {
		t.Fatalf("zero ack must stay distinguishable from failure: %v", err)
	}
	if n != 0 {
		t.Fatalf("count masked: %d", n)
	}
}

func TestXAckFailureUsesStableCode(t *testing.T) {
	fake := &fakeUniversal{ackErr: errors.New("CLUSTERDOWN The cluster is down: " + leakMarker)}
	n, err := newAdapter(t, fake).XAck(context.Background(), "s", "g", "1-1")
	if n != 0 {
		t.Fatalf("count returned on failure: %d", n)
	}
	expectCode(t, err, "REDIS_XACK_FAILED")
	assertNoLeak(t, err)
}

func TestStreamEntryStringOmitsValues(t *testing.T) {
	entry := StreamEntry{ID: "1700000000000-1", Values: map[string]string{
		FieldTaskPayload: `{"secret":"payload"}`, FieldPayloadSHA256: strings.Repeat("a", 64),
	}}
	text := entry.String()
	if !strings.Contains(text, entry.ID) {
		t.Fatalf("id missing from projection: %q", text)
	}
	for _, want := range []string{entry.Values[FieldTaskPayload], entry.Values[FieldPayloadSHA256], "payload", "secret"} {
		if strings.Contains(text, want) {
			t.Fatalf("value leaked into String(): %q contains %q", text, want)
		}
	}
}

func TestAdapterOnlyIssuesSupportedStreamsCommands(t *testing.T) {
	fake := &fakeUniversal{addID: "1-1", claimNext: "0-0"}
	client := newAdapter(t, fake)
	ctx := context.Background()
	if err := client.XGroupCreate(ctx, "s", "g", "0", true); err != nil {
		t.Fatal(err)
	}
	if _, err := client.XAdd(ctx, "s", map[string]string{"k": "v"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.XReadGroup(ctx, "g", "c", "s", 1, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.XAutoClaim(ctx, "s", "g", "c", time.Second, PendingStart, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := client.XAck(ctx, "s", "g", "1-1"); err != nil {
		t.Fatal(err)
	}
	want := []string{"mkstream", "xadd", "xreadgroup", "xautoclaim", "xack"}
	if !reflect.DeepEqual(fake.calls, want) {
		t.Fatalf("command surface widened: %v want %v", fake.calls, want)
	}
}

func TestXDelGuardsForwardAndStableErrorCode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stream string
		ids    []string
	}{
		{"empty stream", "", []string{"1-1"}},
		{"no ids", "s", nil},
		{"blank id", "s", []string{"1-1", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeUniversal{}
			n, err := newAdapter(t, fake).XDel(context.Background(), tc.stream, tc.ids...)
			expectCode(t, err, "REDIS_XDEL_ARGUMENT_INVALID")
			if n != 0 {
				t.Fatalf("count=%d want 0", n)
			}
			assertNoCalls(t, fake)
		})
	}

	fake := &fakeUniversal{delVal: 2}
	n, err := newAdapter(t, fake).XDel(context.Background(), DefaultStream+":worker-01", "1-1", "1-2")
	if err != nil || n != 2 || len(fake.delCalls) != 1 || !reflect.DeepEqual(fake.delCalls[0].ids, []string{"1-1", "1-2"}) {
		t.Fatalf("XDel n=%d err=%v calls=%+v", n, err, fake.delCalls)
	}

	failFake := &fakeUniversal{delErr: errors.New("CLUSTERDOWN: " + leakMarker)}
	n, err = newAdapter(t, failFake).XDel(context.Background(), "s", "1-1")
	if n != 0 {
		t.Fatalf("count on error=%d want 0", n)
	}
	expectCode(t, err, "REDIS_XDEL_FAILED")
	assertNoLeak(t, err)
}
