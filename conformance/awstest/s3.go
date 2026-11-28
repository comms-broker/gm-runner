// Copyright 2026 comms.broker
// SPDX-License-Identifier: Apache-2.0

package awstest

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/xml"
	"hash/crc32"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	MinPartSize    = 5 << 20
	maxPartNumber  = 10000
	defaultKMSKey  = "aws/s3"
	sseKMS         = "aws:kms"
	metaPrefix     = "X-Amz-Meta-"
	headerSSE      = "X-Amz-Server-Side-Encryption"
	headerSSEKey   = "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"
	headerCRC32    = "X-Amz-Checksum-Crc32"
	headerSHA256   = "X-Amz-Content-Sha256"
	xmlContentType = "application/xml"
)

type Object struct {
	Data                 []byte
	ContentType          string
	Metadata             map[string]string
	ServerSideEncryption string
	KMSKeyID             string
	ETag                 string
	LastModified         time.Time
	Parts                int
}

type part struct {
	data   []byte
	etag   string
	digest []byte
}

type upload struct {
	key   string
	attrs Object
	parts map[int]part
}

type bucket struct {
	objects map[string]Object
	uploads map[string]*upload
}

func newBucket() *bucket {
	return &bucket{objects: make(map[string]Object), uploads: make(map[string]*upload)}
}

func (s *Server) CreateBucket(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[name] == nil {
		s.buckets[name] = newBucket()
	}
}

func (s *Server) Object(bucketName, key string) (Object, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.buckets[bucketName]
	if b == nil {
		return Object{}, false
	}
	o, ok := b.objects[key]
	return cloneObject(o), ok
}

func (s *Server) PutObject(bucketName, key string, o Object) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.buckets[bucketName]
	if b == nil {
		b = newBucket()
		s.buckets[bucketName] = b
	}
	o = cloneObject(o)
	if o.ETag == "" {
		sum := sha256.Sum256(o.Data)
		o.ETag = quote(hex.EncodeToString(sum[:16]))
	}
	if o.LastModified.IsZero() {
		o.LastModified = time.Now().UTC().Truncate(time.Second)
	}
	b.objects[key] = o
}

func (s *Server) Keys(bucketName string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.buckets[bucketName]
	if b == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(b.objects))
}

func (s *Server) PendingUploads(bucketName string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b := s.buckets[bucketName]; b != nil {
		return len(b.uploads)
	}
	return 0
}

func cloneObject(o Object) Object {
	o.Data = slices.Clone(o.Data)
	o.Metadata = maps.Clone(o.Metadata)
	return o
}

func (s *Server) serveS3(w http.ResponseWriter, r *http.Request, rec *Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	rec.Bucket, rec.Key, _ = strings.Cut(path, "/")
	q := r.URL.Query()
	rec.Operation = s3Operation(r.Method, rec.Key != "", q, r.Header)
	head := r.Method == http.MethodHead
	if rec.Bucket == "" || rec.Operation == "" {
		drain(r, s.maxObject)
		writeS3Error(w, head, http.StatusNotImplemented, "NotImplemented", "awstest serves path-style object, bucket and multipart operations only")
		return
	}
	if f, ok := s.takeFailure(rec.Operation); ok {
		drain(r, s.maxObject)
		writeS3Error(w, head, f.Status, f.Code, f.Message)
		return
	}
	if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") || strings.HasPrefix(r.Header.Get(headerSHA256), "STREAMING-") {
		drain(r, s.maxObject)
		writeS3Error(w, head, http.StatusNotImplemented, "NotImplemented", "aws-chunked bodies are not supported")
		return
	}
	switch rec.Operation {
	case "CreateBucket":
		s.CreateBucket(rec.Bucket)
		w.WriteHeader(http.StatusOK)
	case "HeadBucket":
		s.mu.Lock()
		exists := s.buckets[rec.Bucket] != nil
		s.mu.Unlock()
		if !exists {
			writeS3Error(w, true, http.StatusNotFound, "NoSuchBucket", "")
			return
		}
		w.WriteHeader(http.StatusOK)
	case "PutObject":
		s.putObject(w, r, rec.Bucket, rec.Key)
	case "GetObject", "HeadObject":
		s.getObject(w, head, rec.Bucket, rec.Key)
	case "DeleteObject":
		s.mu.Lock()
		b := s.buckets[rec.Bucket]
		if b != nil {
			delete(b.objects, rec.Key)
		}
		s.mu.Unlock()
		if b == nil {
			writeS3Error(w, false, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case "CreateMultipartUpload":
		s.createUpload(w, r, rec.Bucket, rec.Key)
	case "UploadPart":
		s.uploadPart(w, r, rec.Bucket, rec.Key, q)
	case "CompleteMultipartUpload":
		s.completeUpload(w, r, rec.Bucket, rec.Key, q.Get("uploadId"))
	case "AbortMultipartUpload":
		s.mu.Lock()
		b := s.buckets[rec.Bucket]
		var found bool
		if b != nil {
			if u, ok := b.uploads[q.Get("uploadId")]; ok && u.key == rec.Key {
				delete(b.uploads, q.Get("uploadId"))
				found = true
			}
		}
		s.mu.Unlock()
		if !found {
			writeS3Error(w, false, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func s3Operation(method string, hasKey bool, q map[string][]string, h http.Header) string {
	has := func(k string) bool { _, ok := q[k]; return ok }
	if !hasKey {
		switch method {
		case http.MethodPut:
			return "CreateBucket"
		case http.MethodHead:
			return "HeadBucket"
		}
		return ""
	}
	switch method {
	case http.MethodPut:
		if h.Get("X-Amz-Copy-Source") != "" {
			return ""
		}
		if has("uploadId") && has("partNumber") {
			return "UploadPart"
		}
		if !has("uploadId") {
			return "PutObject"
		}
	case http.MethodGet:
		if !has("uploadId") {
			return "GetObject"
		}
	case http.MethodHead:
		return "HeadObject"
	case http.MethodDelete:
		if has("uploadId") {
			return "AbortMultipartUpload"
		}
		return "DeleteObject"
	case http.MethodPost:
		if has("uploads") {
			return "CreateMultipartUpload"
		}
		if has("uploadId") {
			return "CompleteMultipartUpload"
		}
	}
	return ""
}

func (s *Server) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.ContentLength < 0 {
		drain(r, s.maxObject)
		writeS3Error(w, false, http.StatusLengthRequired, "MissingContentLength", "You must provide the Content-Length HTTP header")
		return nil, false
	}
	if r.ContentLength > s.maxObject {
		drain(r, s.maxObject)
		writeS3Error(w, false, http.StatusBadRequest, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed size")
		return nil, false
	}
	data, err := readLimited(r, s.maxObject)
	if err != nil || int64(len(data)) != r.ContentLength {
		writeS3Error(w, false, http.StatusBadRequest, "IncompleteBody", "You did not provide the number of bytes specified by the Content-Length HTTP header")
		return nil, false
	}
	if want := r.Header.Get(headerSHA256); want != "" && want != "UNSIGNED-PAYLOAD" {
		if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != want {
			writeS3Error(w, false, http.StatusBadRequest, "XAmzContentSHA256Mismatch", "The provided x-amz-content-sha256 header does not match what was computed")
			return nil, false
		}
	}
	if want := r.Header.Get(headerCRC32); want != "" {
		if got := crc32Header(data); got != want {
			writeS3Error(w, false, http.StatusBadRequest, "BadDigest", "The CRC32 you specified did not match the calculated checksum")
			return nil, false
		}
		w.Header().Set(headerCRC32, want)
	}
	return data, true
}

func crc32Header(data []byte) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], crc32.ChecksumIEEE(data))
	return base64.StdEncoding.EncodeToString(b[:])
}

func (s *Server) attributes(w http.ResponseWriter, r *http.Request) (Object, bool) {
	o := Object{ContentType: r.Header.Get("Content-Type")}
	for name, values := range r.Header {
		if strings.HasPrefix(name, metaPrefix) && len(values) > 0 {
			if o.Metadata == nil {
				o.Metadata = make(map[string]string)
			}
			o.Metadata[strings.ToLower(strings.TrimPrefix(name, metaPrefix))] = values[0]
		}
	}
	switch sse := r.Header.Get(headerSSE); sse {
	case "":
	case sseKMS:
		o.ServerSideEncryption = sse
		key := r.Header.Get(headerSSEKey)
		if key == "" {
			key = defaultKMSKey
		}
		s.mu.Lock()
		id, known := s.resolveLocked(key)
		checked := len(s.keys) > 0
		s.mu.Unlock()
		switch {
		case known:
			o.KMSKeyID = s.KeyARN(id)
		case checked && key != defaultKMSKey:
			drain(r, s.maxObject)
			writeS3Error(w, false, http.StatusBadRequest, "KMS.NotFoundException", "Invalid keyId")
			return Object{}, false
		default:
			o.KMSKeyID = key
		}
	default:
		o.ServerSideEncryption = sse
	}
	return o, true
}

func (s *Server) bucketExists(w http.ResponseWriter, r *http.Request, name string) bool {
	s.mu.Lock()
	ok := s.buckets[name] != nil
	s.mu.Unlock()
	if !ok {
		drain(r, s.maxObject)
		writeS3Error(w, r.Method == http.MethodHead, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist")
	}
	return ok
}

func (s *Server) putObject(w http.ResponseWriter, r *http.Request, bucketName, key string) {
	if !s.bucketExists(w, r, bucketName) {
		return
	}
	o, ok := s.attributes(w, r)
	if !ok {
		return
	}
	data, ok := s.readBody(w, r)
	if !ok {
		return
	}
	o.Data = data
	sum := sha256.Sum256(data)
	o.ETag = quote(hex.EncodeToString(sum[:16]))
	o.LastModified = time.Now().UTC().Truncate(time.Second)
	s.mu.Lock()
	b := s.buckets[bucketName]
	if b != nil {
		b.objects[key] = o
	}
	s.mu.Unlock()
	if b == nil {
		writeS3Error(w, false, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist")
		return
	}
	setEncryptionHeaders(w.Header(), o)
	w.Header().Set("ETag", o.ETag)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) getObject(w http.ResponseWriter, head bool, bucketName, key string) {
	s.mu.Lock()
	b := s.buckets[bucketName]
	var o Object
	var found bool
	if b != nil {
		o, found = b.objects[key]
	}
	s.mu.Unlock()
	switch {
	case b == nil:
		writeS3Error(w, head, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist")
		return
	case !found:
		writeS3Error(w, head, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}
	h := w.Header()
	ct := o.ContentType
	if ct == "" {
		ct = "binary/octet-stream"
	}
	h.Set("Content-Type", ct)
	h.Set("Content-Length", strconv.Itoa(len(o.Data)))
	h.Set("ETag", o.ETag)
	h.Set("Last-Modified", o.LastModified.Format(http.TimeFormat))
	for k, v := range o.Metadata {
		h.Set(metaPrefix+k, v)
	}
	setEncryptionHeaders(h, o)
	w.WriteHeader(http.StatusOK)
	if !head {
		_, _ = w.Write(o.Data)
	}
}

func setEncryptionHeaders(h http.Header, o Object) {
	if o.ServerSideEncryption != "" {
		h.Set(headerSSE, o.ServerSideEncryption)
	}
	if o.KMSKeyID != "" {
		h.Set(headerSSEKey, o.KMSKeyID)
	}
}

type initiateResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadID string   `xml:"UploadId"`
}

type completeRequest struct {
	Parts []struct {
		PartNumber int    `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
	} `xml:"Part"`
}

type completeResult struct {
	XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
	Location string   `xml:"Location"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	ETag     string   `xml:"ETag"`
}

func (s *Server) createUpload(w http.ResponseWriter, r *http.Request, bucketName, key string) {
	drain(r, maxJSONBody)
	if !s.bucketExists(w, r, bucketName) {
		return
	}
	attrs, ok := s.attributes(w, r)
	if !ok {
		return
	}
	id := s.nextID("upload")
	s.mu.Lock()
	if b := s.buckets[bucketName]; b != nil {
		b.uploads[id] = &upload{key: key, attrs: attrs, parts: make(map[int]part)}
	}
	s.mu.Unlock()
	setEncryptionHeaders(w.Header(), attrs)
	writeXML(w, initiateResult{Bucket: bucketName, Key: key, UploadID: id})
}

func (s *Server) findUpload(w http.ResponseWriter, r *http.Request, bucketName, key, id string) *upload {
	s.mu.Lock()
	var u *upload
	if b := s.buckets[bucketName]; b != nil {
		if found, ok := b.uploads[id]; ok && found.key == key {
			u = found
		}
	}
	s.mu.Unlock()
	if u == nil {
		drain(r, s.maxObject)
		writeS3Error(w, false, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist")
	}
	return u
}

func (s *Server) uploadPart(w http.ResponseWriter, r *http.Request, bucketName, key string, q map[string][]string) {
	n, err := strconv.Atoi(first(q["partNumber"]))
	if err != nil || n < 1 || n > maxPartNumber {
		drain(r, s.maxObject)
		writeS3Error(w, false, http.StatusBadRequest, "InvalidArgument", "Part number must be an integer between 1 and 10000, inclusive")
		return
	}
	u := s.findUpload(w, r, bucketName, key, first(q["uploadId"]))
	if u == nil {
		return
	}
	data, ok := s.readBody(w, r)
	if !ok {
		return
	}
	sum := sha256.Sum256(data)
	p := part{data: data, etag: quote(hex.EncodeToString(sum[:16])), digest: sum[:16]}
	s.mu.Lock()
	u.parts[n] = p
	s.mu.Unlock()
	setEncryptionHeaders(w.Header(), u.attrs)
	w.Header().Set("ETag", p.etag)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) completeUpload(w http.ResponseWriter, r *http.Request, bucketName, key, id string) {
	body, err := readLimited(r, maxJSONBody)
	var req completeRequest
	if err != nil || xml.Unmarshal(body, &req) != nil || len(req.Parts) == 0 {
		writeS3Error(w, false, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema")
		return
	}
	u := s.findUpload(w, r, bucketName, key, id)
	if u == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var data bytes.Buffer
	digests := sha256.New()
	last := 0
	for _, rp := range req.Parts {
		if rp.PartNumber <= last {
			writeS3Error(w, false, http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order")
			return
		}
		last = rp.PartNumber
	}
	for i, rp := range req.Parts {
		p, ok := u.parts[rp.PartNumber]
		switch {
		case !ok || unquote(rp.ETag) != unquote(p.etag):
			writeS3Error(w, false, http.StatusBadRequest, "InvalidPart", "One or more of the specified parts could not be found")
			return
		case i < len(req.Parts)-1 && len(p.data) < MinPartSize:
			writeS3Error(w, false, http.StatusBadRequest, "EntityTooSmall", "Your proposed upload is smaller than the minimum allowed object size")
			return
		case int64(data.Len()+len(p.data)) > s.maxObject:
			writeS3Error(w, false, http.StatusBadRequest, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed size")
			return
		}
		data.Write(p.data)
		digests.Write(p.digest)
	}
	o := cloneObject(u.attrs)
	o.Data = data.Bytes()
	o.ETag = quote(hex.EncodeToString(digests.Sum(nil)[:16]) + "-" + strconv.Itoa(len(req.Parts)))
	o.LastModified = time.Now().UTC().Truncate(time.Second)
	o.Parts = len(req.Parts)
	b := s.buckets[bucketName]
	b.objects[key] = o
	delete(b.uploads, id)
	setEncryptionHeaders(w.Header(), o)
	writeXML(w, completeResult{Location: s.srv.URL + "/" + bucketName + "/" + key, Bucket: bucketName, Key: key, ETag: o.ETag})
}

func writeXML(w http.ResponseWriter, v any) {
	out, err := xml.Marshal(v)
	if err != nil {
		writeS3Error(w, false, http.StatusInternalServerError, "InternalError", "encoding the response failed")
		return
	}
	w.Header().Set("Content-Type", xmlContentType)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(out)
}

type s3Error struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
	Message string   `xml:"Message"`
}

func writeS3Error(w http.ResponseWriter, head bool, status int, code, message string) {
	if message == "" {
		message = "scripted failure"
	}
	if head {
		w.WriteHeader(status)
		return
	}
	out, _ := xml.Marshal(s3Error{Code: code, Message: message})
	w.Header().Set("Content-Type", xmlContentType)
	w.WriteHeader(status)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(out)
}

func drain(r *http.Request, limit int64) {
	_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, limit))
}

func first(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

func quote(s string) string { return `"` + s + `"` }

func unquote(s string) string { return strings.Trim(s, `"`) }
