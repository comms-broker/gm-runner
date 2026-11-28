// Copyright 2026 comms.broker
// SPDX-License-Identifier: Apache-2.0

package awstest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/comms-broker/gm-runner/conformance/awstest"
)

const (
	testBucket = "history"
	testKey    = "key-1"
)

func sdkConfig(srv *awstest.Server) aws.Config {
	return aws.Config{
		Region:           "eu-west-1",
		Credentials:      credentials.NewStaticCredentialsProvider("AKIDTEST", "secret", ""),
		BaseEndpoint:     aws.String(srv.URL()),
		RetryMaxAttempts: 1,
	}
}

func s3Client(srv *awstest.Server) *s3.Client {
	return s3.NewFromConfig(sdkConfig(srv), func(o *s3.Options) { o.UsePathStyle = true })
}

func raw(t *testing.T, method, url, body string, headers map[string]string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func apiCode(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}

func TestPutEventsRecordsEntriesAndScriptedFailures(t *testing.T) {
	srv := awstest.New()
	defer srv.Close()
	client := eventbridge.NewFromConfig(sdkConfig(srv))
	ctx := context.Background()
	entry := ebtypes.PutEventsRequestEntry{
		EventBusName: aws.String("bus"),
		Source:       aws.String("commsbroker.runner"),
		DetailType:   aws.String("engine.state"),
		Detail:       aws.String(`{"state":"connected"}`),
		Resources:    []string{"arn:x"},
	}
	out, err := client.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{entry}})
	if err != nil || out.FailedEntryCount != 0 || aws.ToString(out.Entries[0].EventId) == "" {
		t.Fatalf("PutEvents = %+v, %v", out, err)
	}
	got := srv.Entries()
	if len(got) != 1 || got[0].EventBusName != "bus" || got[0].Source != "commsbroker.runner" || got[0].DetailType != "engine.state" || got[0].Detail != `{"state":"connected"}` || len(got[0].Resources) != 1 {
		t.Fatalf("entries = %+v", got)
	}

	srv.FailNextEntries(1, "ThrottlingException", "slow down")
	out, err = client.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{entry}})
	if err != nil || out.FailedEntryCount != 1 || aws.ToString(out.Entries[0].ErrorCode) != "ThrottlingException" {
		t.Fatalf("scripted entry failure = %+v, %v", out, err)
	}

	srv.FailNext("PutEvents", 1, awstest.Failure{Status: http.StatusServiceUnavailable, Code: "ServiceUnavailable"})
	if _, err := client.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{entry}}); apiCode(err) != "ServiceUnavailable" {
		t.Fatalf("scripted request failure = %v", err)
	}

	malformed := entry
	malformed.Detail = aws.String(`"text"`)
	out, err = client.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{malformed}})
	if err != nil || out.FailedEntryCount != 1 || aws.ToString(out.Entries[0].ErrorCode) != "MalformedDetail" {
		t.Fatalf("malformed detail = %+v, %v", out, err)
	}
	if n := len(srv.Entries()); n != 1 {
		t.Fatalf("failed entries were recorded: %d", n)
	}
	if srv.Count("PutEvents") != 4 {
		t.Fatalf("PutEvents requests = %d", srv.Count("PutEvents"))
	}
	for _, r := range srv.Requests() {
		if r.Service != awstest.ServiceEventBridge || r.AccessKeyID != "AKIDTEST" {
			t.Fatalf("request = %+v", r)
		}
	}
}

func TestKMSRoundTripRefusesWrongKeyAndContext(t *testing.T) {
	srv := awstest.New(awstest.WithKeys("k1", "k2"))
	defer srv.Close()
	client := kms.NewFromConfig(sdkConfig(srv))
	ctx := context.Background()
	ec := map[string]string{"cb:tenant": "ten_0000000000000001", "cb:account": "acc_0000000000000001"}
	plain := bytes.Repeat([]byte{7}, 32)

	enc, err := client.Encrypt(ctx, &kms.EncryptInput{KeyId: aws.String("k1"), Plaintext: plain, EncryptionContext: ec})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := client.Decrypt(ctx, &kms.DecryptInput{KeyId: aws.String(srv.KeyARN("k1")), CiphertextBlob: enc.CiphertextBlob, EncryptionContext: ec})
	if err != nil || !bytes.Equal(dec.Plaintext, plain) || aws.ToString(dec.KeyId) != srv.KeyARN("k1") {
		t.Fatalf("Decrypt = %+v, %v", dec, err)
	}

	direct, err := srv.Encrypt("k2", plain, ec)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		in   kms.DecryptInput
		code string
	}{
		{"wrong key", kms.DecryptInput{KeyId: aws.String("k2"), CiphertextBlob: enc.CiphertextBlob, EncryptionContext: ec}, "IncorrectKeyException"},
		{"unknown key", kms.DecryptInput{KeyId: aws.String("k9"), CiphertextBlob: enc.CiphertextBlob, EncryptionContext: ec}, "NotFoundException"},
		{"wrong context", kms.DecryptInput{KeyId: aws.String("k1"), CiphertextBlob: enc.CiphertextBlob, EncryptionContext: map[string]string{"cb:tenant": "ten_0000000000000001"}}, "InvalidCiphertextException"},
		{"no context", kms.DecryptInput{KeyId: aws.String("k2"), CiphertextBlob: direct}, "InvalidCiphertextException"},
		{"unknown blob", kms.DecryptInput{KeyId: aws.String("k1"), CiphertextBlob: []byte("forged"), EncryptionContext: ec}, "InvalidCiphertextException"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := client.Decrypt(ctx, &tc.in); apiCode(err) != tc.code {
				t.Fatalf("Decrypt error = %v, want %s", err, tc.code)
			}
		})
	}
	if _, err := client.Encrypt(ctx, &kms.EncryptInput{KeyId: aws.String("k9"), Plaintext: plain}); apiCode(err) != "NotFoundException" {
		t.Fatalf("Encrypt under an unknown key = %v", err)
	}
	if _, err := srv.Encrypt("k9", plain, nil); !errors.Is(err, awstest.ErrUnknownKey) {
		t.Fatalf("direct Encrypt under an unknown key = %v", err)
	}

	srv.FailNext("Decrypt", 1, awstest.Failure{Status: http.StatusBadRequest, Code: "KMSInternalException"})
	if _, err := client.Decrypt(ctx, &kms.DecryptInput{KeyId: aws.String("k1"), CiphertextBlob: enc.CiphertextBlob, EncryptionContext: ec}); apiCode(err) != "KMSInternalException" {
		t.Fatalf("scripted failure = %v", err)
	}
	calls := srv.Decrypts()
	if len(calls) != 1+len(cases) || calls[0].KeyID != srv.KeyARN("k1") || calls[0].EncryptionContext["cb:account"] != "acc_0000000000000001" {
		t.Fatalf("decrypt calls = %+v", calls)
	}
}

func TestS3ObjectRoundTrip(t *testing.T) {
	srv := awstest.New(awstest.WithBuckets(testBucket), awstest.WithKeys("k1"))
	defer srv.Close()
	client := s3Client(srv)
	ctx := context.Background()
	body := []byte("history blob")

	_, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:               aws.String(testBucket),
		Key:                  aws.String("tenants/t/accounts/a/history/b"),
		Body:                 bytes.NewReader(body),
		ContentType:          aws.String("application/octet-stream"),
		Metadata:             map[string]string{"format": "cb-history-v1"},
		ServerSideEncryption: s3types.ServerSideEncryptionAwsKms,
		SSEKMSKeyId:          aws.String("k1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(testBucket), Key: aws.String("tenants/t/accounts/a/history/b")})
	if err != nil || aws.ToInt64(head.ContentLength) != int64(len(body)) || head.ServerSideEncryption != s3types.ServerSideEncryptionAwsKms || aws.ToString(head.SSEKMSKeyId) != srv.KeyARN("k1") || head.Metadata["format"] != "cb-history-v1" {
		t.Fatalf("HeadObject = %+v, %v", head, err)
	}
	get, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(testBucket), Key: aws.String("tenants/t/accounts/a/history/b")})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(get.Body)
	_ = get.Body.Close()
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("GetObject body = %q, %v", got, err)
	}
	if o, ok := srv.Object(testBucket, "tenants/t/accounts/a/history/b"); !ok || o.ContentType != "application/octet-stream" || !bytes.Equal(o.Data, body) {
		t.Fatalf("stored object = %+v", o)
	}
	if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(testBucket), Key: aws.String("tenants/t/accounts/a/history/b")}); err != nil {
		t.Fatal(err)
	}
	if keys := srv.Keys(testBucket); len(keys) != 0 {
		t.Fatalf("keys after delete = %v", keys)
	}

	_, err = client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(testBucket), Key: aws.String(testKey)})
	var nf *s3types.NotFound
	if !errors.As(err, &nf) {
		t.Fatalf("HeadObject on a missing key = %v", err)
	}
	_, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(testBucket), Key: aws.String(testKey)})
	var nsk *s3types.NoSuchKey
	if !errors.As(err, &nsk) {
		t.Fatalf("GetObject on a missing key = %v", err)
	}
	_, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("missing"), Key: aws.String(testKey)})
	if apiCode(err) != "NoSuchBucket" {
		t.Fatalf("GetObject on a missing bucket = %v", err)
	}
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String("missing")}); err == nil {
		t.Fatal("HeadBucket on a missing bucket succeeded")
	}
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(testBucket)}); err != nil {
		t.Fatalf("HeadBucket = %v", err)
	}
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:               aws.String(testBucket),
		Key:                  aws.String(testKey),
		Body:                 bytes.NewReader(body),
		ServerSideEncryption: s3types.ServerSideEncryptionAwsKms,
		SSEKMSKeyId:          aws.String("k9"),
	})
	if apiCode(err) != "KMS.NotFoundException" {
		t.Fatalf("PutObject under an unknown key = %v", err)
	}
}

func TestS3MultipartUpload(t *testing.T) {
	srv := awstest.New(awstest.WithBuckets(testBucket))
	defer srv.Close()
	client := s3Client(srv)
	ctx := context.Background()
	parts := [][]byte{bytes.Repeat([]byte{1}, awstest.MinPartSize), []byte("tail")}

	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:               aws.String(testBucket),
		Key:                  aws.String(testKey),
		ServerSideEncryption: s3types.ServerSideEncryptionAwsKms,
		SSEKMSKeyId:          aws.String("any-key"),
		ChecksumAlgorithm:    s3types.ChecksumAlgorithmCrc32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if srv.PendingUploads(testBucket) != 1 {
		t.Fatal("the upload is not pending")
	}
	var completed []s3types.CompletedPart
	for i, p := range parts {
		out, err := client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:            aws.String(testBucket),
			Key:               aws.String(testKey),
			UploadId:          created.UploadId,
			PartNumber:        aws.Int32(int32(i + 1)),
			Body:              bytes.NewReader(p),
			ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32,
		})
		if err != nil {
			t.Fatal(err)
		}
		completed = append(completed, s3types.CompletedPart{PartNumber: aws.Int32(int32(i + 1)), ETag: out.ETag, ChecksumCRC32: out.ChecksumCRC32})
	}
	_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(testBucket),
		Key:             aws.String(testKey),
		UploadId:        created.UploadId,
		MultipartUpload: &s3types.CompletedMultipartUpload{Parts: []s3types.CompletedPart{completed[1], completed[0]}},
	})
	if apiCode(err) != "InvalidPartOrder" {
		t.Fatalf("out-of-order complete = %v", err)
	}
	_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(testBucket),
		Key:             aws.String(testKey),
		UploadId:        created.UploadId,
		MultipartUpload: &s3types.CompletedMultipartUpload{Parts: completed},
	})
	if err != nil {
		t.Fatal(err)
	}
	o, ok := srv.Object(testBucket, testKey)
	if !ok || o.Parts != 2 || !bytes.Equal(o.Data, bytes.Join(parts, nil)) || o.KMSKeyID != "any-key" || !strings.HasSuffix(o.ETag, `-2"`) {
		t.Fatalf("object = parts %d, size %d, kms %q, etag %s", o.Parts, len(o.Data), o.KMSKeyID, o.ETag)
	}
	if srv.PendingUploads(testBucket) != 0 {
		t.Fatal("completed upload still pending")
	}

	second, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(testBucket), Key: aws.String("aborted")})
	if err != nil {
		t.Fatal(err)
	}
	small, err := client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(testBucket), Key: aws.String("aborted"), UploadId: second.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader([]byte("small"))})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(testBucket),
		Key:             aws.String("aborted"),
		UploadId:        second.UploadId,
		MultipartUpload: &s3types.CompletedMultipartUpload{Parts: []s3types.CompletedPart{{PartNumber: aws.Int32(1), ETag: small.ETag}, {PartNumber: aws.Int32(2), ETag: small.ETag}}},
	})
	if apiCode(err) != "EntityTooSmall" && apiCode(err) != "InvalidPart" {
		t.Fatalf("complete with a missing part = %v", err)
	}
	if _, err := client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(testBucket), Key: aws.String("aborted"), UploadId: second.UploadId}); err != nil {
		t.Fatal(err)
	}
	if srv.PendingUploads(testBucket) != 0 {
		t.Fatal("aborted upload still pending")
	}
	if _, err := client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(testBucket), Key: aws.String("aborted"), UploadId: second.UploadId}); apiCode(err) != "NoSuchUpload" {
		t.Fatalf("second abort = %v", err)
	}
	if _, ok := srv.Object(testBucket, "aborted"); ok {
		t.Fatal("an aborted upload produced an object")
	}
	if srv.Count("UploadPart") != 3 || srv.Count("AbortMultipartUpload") != 2 || srv.Count("CreateMultipartUpload") != 2 {
		t.Fatalf("requests = %+v", srv.Requests())
	}
}

func TestS3ScriptedFailuresAndUnsupportedRequests(t *testing.T) {
	srv := awstest.New(awstest.WithBuckets(testBucket))
	defer srv.Close()
	client := s3Client(srv)
	ctx := context.Background()

	srv.FailNext("UploadPart", 1, awstest.Failure{Status: http.StatusServiceUnavailable, Code: "SlowDown"})
	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(testBucket), Key: aws.String(testKey)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(testBucket), Key: aws.String(testKey), UploadId: created.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader([]byte("x"))})
	if apiCode(err) != "SlowDown" {
		t.Fatalf("scripted UploadPart failure = %v", err)
	}
	if _, err := client.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(testBucket), Key: aws.String(testKey), UploadId: created.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader([]byte("x"))}); err != nil {
		t.Fatalf("UploadPart after the scripted failure = %v", err)
	}
	reqs := srv.Requests()
	if last := reqs[len(reqs)-1]; last.Operation != "UploadPart" || last.Bucket != testBucket || last.Key != testKey || last.Status != http.StatusOK {
		t.Fatalf("last request = %+v", last)
	}
	if reqs[len(reqs)-2].Status != http.StatusServiceUnavailable {
		t.Fatalf("scripted request = %+v", reqs[len(reqs)-2])
	}

	if status := raw(t, http.MethodGet, srv.URL()+"/", "", nil); status != http.StatusNotImplemented {
		t.Fatalf("list buckets status = %d", status)
	}
	if status := raw(t, http.MethodPut, srv.URL()+"/"+testBucket+"/chunked", "x", map[string]string{"Content-Encoding": "aws-chunked"}); status != http.StatusNotImplemented {
		t.Fatalf("aws-chunked status = %d", status)
	}
}

func TestS3RefusesOversizedAndCorruptBodies(t *testing.T) {
	srv := awstest.New(awstest.WithBuckets(testBucket), awstest.WithMaxObjectBytes(8))
	defer srv.Close()
	client := s3Client(srv)
	ctx := context.Background()
	_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(testBucket), Key: aws.String(testKey), Body: bytes.NewReader(make([]byte, 9))})
	if apiCode(err) != "EntityTooLarge" {
		t.Fatalf("oversized put = %v", err)
	}
	if status := raw(t, http.MethodPut, srv.URL()+"/"+testBucket+"/"+testKey, "abc", map[string]string{"X-Amz-Checksum-Crc32": "AAAAAA=="}); status != http.StatusBadRequest {
		t.Fatalf("bad checksum status = %d", status)
	}
	if _, ok := srv.Object(testBucket, testKey); ok {
		t.Fatal("a refused body was stored")
	}
}

func TestSeededObjectsAreServed(t *testing.T) {
	srv := awstest.New()
	defer srv.Close()
	srv.PutObject(testBucket, testKey, awstest.Object{Data: []byte("seeded"), Metadata: map[string]string{"a": "b"}})
	out, err := s3Client(srv).GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(testBucket), Key: aws.String(testKey)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Body.Close() }()
	got, _ := io.ReadAll(out.Body)
	if string(got) != "seeded" || out.Metadata["a"] != "b" || aws.ToString(out.ETag) == "" {
		t.Fatalf("seeded object = %q %+v", got, out.Metadata)
	}
}
