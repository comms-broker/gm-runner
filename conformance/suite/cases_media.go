// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const maxChunk = 64 << 10

var blobIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$`)

type blobRow struct {
	BlobID    string
	ObjectKey string
	Format    string
	SyncType  *string
	RequestID *string
}

func (a *Account) blobs(t testing.TB) []blobRow {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	rows, err := a.w.super.Query(ctx, `SELECT blob_id, object_key, format, sync_type, request_id FROM history_blobs WHERE account_id = $1 ORDER BY received_at`, a.ID)
	if err != nil {
		t.Fatalf("read history_blobs: %v", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[blobRow])
	if err != nil {
		t.Fatalf("read history_blobs: %v", err)
	}
	return out
}

func (a *Account) checkBlob(t testing.TB, b blobRow) []*runnerv1.HistoryRecord {
	t.Helper()
	w := a.w
	if !blobIDPattern.MatchString(b.BlobID) {
		t.Errorf("blob_id %q does not match %s", b.BlobID, blobIDPattern)
	}
	if want := "tenants/" + a.Tenant + "/accounts/" + a.ID + "/history/" + b.BlobID; b.ObjectKey != want || b.Format != "cb-history-v1" {
		t.Errorf("history_blobs row %+v; want object_key %s and format cb-history-v1", b, want)
	}
	obj, ok := w.aws.Object(bucketName, b.ObjectKey)
	if !ok {
		t.Fatalf("no object %s in bucket %s", b.ObjectKey, bucketName)
	}
	if obj.ServerSideEncryption != "aws:kms" || (obj.KMSKeyID != kmsKeyID && obj.KMSKeyID != w.aws.KeyARN(kmsKeyID)) {
		t.Errorf("object %s has server-side encryption %q under %q; want aws:kms under %s", b.ObjectKey, obj.ServerSideEncryption, obj.KMSKeyID, kmsKeyID)
	}
	recs, err := ReadHistory(bytes.NewReader(obj.Data))
	if err != nil {
		t.Fatalf("object %s does not read as cb-history-v1: %v", b.ObjectKey, err)
	}
	return recs
}

func (a *Account) historyObjects() int {
	n := 0
	for _, k := range a.w.aws.Keys(bucketName) {
		if strings.HasPrefix(k, "tenants/"+a.Tenant+"/accounts/"+a.ID+"/history/") {
			n++
		}
	}
	return n
}

const historyKnown = `commsbroker_runner_ingest_dropped_total{reason="history_known"}`

func testHistory(t *testing.T, w *world) {
	if !w.p.Capabilities.History {
		_, r, _ := w.paired(t, Plan{}, startOptions{})
		ctx, cancel := r.ctx()
		defer cancel()
		resp, err := r.Client.RequestHistory(ctx, &runnerv1.RequestHistoryRequest{Chat: w.p.SendChat, AnchorMessageId: "x", Count: 1})
		if err != nil || resp.GetStatus() != runnerv1.HistoryRequestStatus_HISTORY_REQUEST_STATUS_UNSUPPORTED {
			t.Errorf("RequestHistory without the capability = %v, %v; want UNSUPPORTED", resp, err)
		}
		return
	}
	a, r, sc := w.paired(t, Plan{Steps: []Step{{History: true}, {Messages: 1}}}, startOptions{})
	var rows []blobRow
	eventually(t, waitDefault, "a history_blobs row", func() (bool, string) {
		rows = a.blobs(t)
		return len(rows) > 0, fmt.Sprintf("%d rows", len(rows))
	})
	b := rows[0]
	if b.SyncType == nil || *b.SyncType != sc.SyncType || b.RequestID != nil {
		t.Errorf("history_blobs row %+v; want sync_type %s and no request id", b, sc.SyncType)
	}
	recs := a.checkBlob(t, b)
	if len(recs) != len(sc.History) {
		t.Errorf("%d history records, want %d", len(recs), len(sc.History))
	}
	for i := range min(len(recs), len(sc.History)) {
		if !proto.Equal(recs[i], sc.History[i]) {
			t.Errorf("history record %d:\n got %s\nwant %s", i, protojson.Format(recs[i]), protojson.Format(sc.History[i]))
		}
	}
	a.waitRows(t, waitDefault, len(sc.Inbox))
	r.stop()
	again := a.start(t, sc, startOptions{})
	again.waitConnected(connectTimeout)
	eventually(t, waitDefault, "the redelivered notification acknowledged as known", func() (bool, string) {
		v := again.metrics()[historyKnown]
		return v > 0, fmt.Sprintf("%s = %v", historyKnown, v)
	})
	a.waitSettled(t, again, waitDefault, "the restarted runner to settle")
	if n, o := len(a.blobs(t)), a.historyObjects(); n != 1 || o != 1 {
		t.Errorf("after a redelivered notification: %d history_blobs rows and %d objects, want 1 and 1", n, o)
	}
	ctx, cancel := again.ctx()
	defer cancel()
	resp, err := again.Client.RequestHistory(ctx, w.p.HistoryRequest)
	if err != nil || resp.GetStatus() != runnerv1.HistoryRequestStatus_HISTORY_REQUEST_STATUS_ACCEPTED || resp.GetRequestId() == "" {
		t.Fatalf("RequestHistory = %v, %v; want ACCEPTED with a request id", resp, err)
	}
	eventually(t, waitDefault, "the answering blob's row with the request id", func() (bool, string) {
		for _, b := range a.blobs(t) {
			if b.RequestID != nil && *b.RequestID == resp.GetRequestId() {
				if recs := a.checkBlob(t, b); len(recs) == 0 {
					t.Errorf("the answering blob holds no records")
				}
				return true, ""
			}
		}
		return false, "no row"
	})
}

func (a *Account) mediaMessage(t testing.TB) *runnerv1.Message {
	t.Helper()
	for _, row := range a.envelopes(t) {
		if m := row.env.GetMessage(); m.GetKind() == runnerv1.MessageKind_MESSAGE_KIND_MEDIA {
			return m
		}
	}
	t.Fatalf("no media message in the inbox")
	return nil
}

func fetchRequest(m *runnerv1.Message) *runnerv1.FetchMediaRequest {
	return &runnerv1.FetchMediaRequest{MessageId: m.GetId(), Chat: m.GetChat(), Sender: m.GetSender(), Kind: m.GetMedia().GetKind(),
		DeclaredBytes: m.GetMedia().GetDeclaredBytes(), Descriptor_: m.GetMedia().GetDescriptor_()}
}

type fetched struct {
	header *runnerv1.FetchMediaHeader
	data   []byte
	chunks int
	big    int
	sum    []byte
}

func (r *Runner) fetch(client runnerv1.RunnerServiceClient, req *runnerv1.FetchMediaRequest) (fetched, error) {
	ctx, cancel := r.streamCtx()
	defer cancel()
	var f fetched
	s, err := client.FetchMedia(ctx, req)
	if err != nil {
		return f, err
	}
	for {
		msg, err := s.Recv()
		if errors.Is(err, io.EOF) {
			return f, nil
		}
		if err != nil {
			return f, err
		}
		switch p := msg.GetPart().(type) {
		case *runnerv1.FetchMediaResponse_Header:
			f.header = p.Header
		case *runnerv1.FetchMediaResponse_Chunk:
			f.chunks++
			if len(p.Chunk) > maxChunk {
				f.big++
			}
			f.data = append(f.data, p.Chunk...)
		case *runnerv1.FetchMediaResponse_Trailer:
			f.sum = p.Trailer.GetSha256()
		}
	}
}

func testMedia(t *testing.T, w *world) {
	a, r, sc := w.paired(t, Plan{Steps: []Step{{Media: true}, {MediaFailures: true}}}, startOptions{})
	a.waitRows(t, waitDefault, len(sc.Inbox))
	m := a.mediaMessage(t)
	answered := map[codes.Code]bool{}
	for _, row := range a.envelopes(t) {
		if want, ok := sc.Fetches[row.env.GetMessage().GetId()]; ok {
			_, err := r.fetch(r.Client, fetchRequest(row.env.GetMessage()))
			wantCode(t, "FetchMedia of "+row.env.GetMessage().GetId(), err, want)
			answered[want] = true
		}
	}
	for _, c := range []codes.Code{codes.NotFound, codes.Unavailable, codes.DataLoss} {
		if !answered[c] {
			t.Errorf("the profile's media failures fetch no attachment that answers %v", c)
		}
	}
	req := fetchRequest(m)
	f, err := r.fetch(r.Client, req)
	if err != nil {
		t.Fatalf("FetchMedia: %v", err)
	}
	sum := sha256.Sum256(f.data)
	if f.header == nil || f.header.GetSize() != m.GetMedia().GetDeclaredBytes() || uint64(len(f.data)) != f.header.GetSize() || f.big > 0 || !bytes.Equal(f.sum, sum[:]) || f.chunks == 0 {
		t.Errorf("FetchMedia: header %v, %d bytes in %d chunks (%d over 64 KiB), trailer %x; want the declared %d bytes in chunks of at most 64 KiB and the trailer %x",
			f.header, len(f.data), f.chunks, f.big, f.sum, m.GetMedia().GetDeclaredBytes(), sum)
	}
	small := proto.Clone(req).(*runnerv1.FetchMediaRequest)
	small.MaxBytes = m.GetMedia().GetDeclaredBytes() - 1
	_, err = r.fetch(r.Client, small)
	wantCode(t, "FetchMedia with max_bytes below the size", err, codes.ResourceExhausted)
	bad := proto.Clone(req).(*runnerv1.FetchMediaRequest)
	bad.Descriptor_[len(bad.Descriptor_)-1] ^= 0x01
	_, err = r.fetch(r.Client, bad)
	wantCode(t, "FetchMedia with a corrupted descriptor", err, codes.InvalidArgument)

	slow, err := grpc.NewClient(r.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithInitialWindowSize(1<<16), grpc.WithInitialConnWindowSize(1<<16))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = slow.Close() }()
	ctx, cancel := r.streamCtx()
	held, err := runnerv1.NewRunnerServiceClient(slow).FetchMedia(ctx, req)
	if err != nil {
		t.Fatalf("FetchMedia: %v", err)
	}
	if _, err := held.Recv(); err != nil {
		t.Fatalf("FetchMedia header: %v", err)
	}
	_, err = r.fetch(r.Client, req)
	wantCode(t, "a second concurrent FetchMedia", err, codes.ResourceExhausted)
	cancel()
	eventually(t, waitDefault, "the fetch slot to be free again", func() (bool, string) {
		_, err := r.fetch(r.Client, req)
		return err == nil, fmt.Sprint(err)
	})

	lctx, lcancel := r.ctx()
	defer lcancel()
	if _, err := r.Client.Logout(lctx, &runnerv1.LogoutRequest{}); err != nil {
		t.Fatalf("Logout: %v", err)
	}
	_, err = r.fetch(r.Client, req)
	wantCode(t, "FetchMedia while not connected", err, codes.FailedPrecondition)
}
