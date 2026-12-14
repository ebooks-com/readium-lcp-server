package apilcp

import (
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/mattn/go-sqlite3"

	"github.com/readium/readium-lcp-server/config"
	"github.com/readium/readium-lcp-server/index"
	"github.com/readium/readium-lcp-server/license"
	"github.com/readium/readium-lcp-server/pack"
	"github.com/readium/readium-lcp-server/storage"
)

const testContentID = "content-1"

const generateBody = `{"provider":"https://example.com","user":{"id":"user-1"},` +
	`"encryption":{"user_key":{"text_hint":"hint","hex_value":"5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8"}},` +
	`"rights":{"print":10}}`

type fakeIndex struct {
	content index.Content
}

func (f fakeIndex) Get(id string) (index.Content, error) {
	if id == f.content.ID {
		return f.content, nil
	}
	return index.Content{}, index.ErrNotFound
}
func (fakeIndex) GetFromLicense(string) (index.Content, error)        { panic("not used") }
func (fakeIndex) GetByIDs([]string) (map[string]index.Content, error) { panic("not used") }
func (fakeIndex) Add(index.Content) error                             { panic("not used") }
func (fakeIndex) Update(index.Content) error                          { panic("not used") }
func (fakeIndex) Delete(string) error                                 { panic("not used") }
func (fakeIndex) List() func() (index.Content, error)                 { panic("not used") }

// fakeLicenses records inserts; winner, when set, is registered under the key
// of the next AddWithIdempotencyKey call, which then fails with a unique violation.
type fakeLicenses struct {
	byID   map[string]license.License
	byKey  map[string]string
	winner *license.License
	added  int
}

func newFakeLicenses() *fakeLicenses {
	return &fakeLicenses{byID: map[string]license.License{}, byKey: map[string]string{}}
}

func uniqueViolation() error {
	return sqlite3.Error{Code: sqlite3.ErrConstraint, ExtendedCode: sqlite3.ErrConstraintUnique}
}

func (f *fakeLicenses) Add(l license.License) error {
	f.added++
	f.byID[l.ID] = l
	return nil
}

func (f *fakeLicenses) AddWithIdempotencyKey(l license.License, key string) error {
	if f.winner != nil {
		f.byID[f.winner.ID] = *f.winner
		f.byKey[key] = f.winner.ID
		f.winner = nil
		return uniqueViolation()
	}
	if _, dup := f.byKey[key]; dup {
		return uniqueViolation()
	}
	f.added++
	f.byID[l.ID] = l
	f.byKey[key] = l.ID
	return nil
}

func (f *fakeLicenses) Get(id string) (license.License, error) {
	l, ok := f.byID[id]
	if !ok {
		return license.License{}, license.ErrNotFound
	}
	return l, nil
}

func (f *fakeLicenses) GetByIdempotencyKey(key string) (license.License, error) {
	id, ok := f.byKey[key]
	if !ok {
		return license.License{}, license.ErrNotFound
	}
	return f.byID[id], nil
}

func (f *fakeLicenses) UpdateLsdStatus(string, int32) error { return nil }

func (*fakeLicenses) ListAll(int, int) func() (license.LicenseReport, error)                 { panic("not used") }
func (*fakeLicenses) ListByContentID(string, int, int) func() (license.LicenseReport, error) { panic("not used") }
func (*fakeLicenses) UpdateRights(license.License) error                                     { panic("not used") }
func (*fakeLicenses) Update(license.License) error                                           { panic("not used") }
func (*fakeLicenses) GetByIDs([]string) (map[string]license.License, error)                  { panic("not used") }
func (*fakeLicenses) TouchByContentID(string) error                                          { panic("not used") }
func (*fakeLicenses) Count(time.Time, time.Time) (int, error)                                { panic("not used") }

type fakeServer struct {
	idx      fakeIndex
	licenses *fakeLicenses
	cert     *tls.Certificate
}

func (s fakeServer) Store() storage.Store          { return nil }
func (s fakeServer) Index() index.Index            { return s.idx }
func (s fakeServer) Licenses() license.Store       { return s.licenses }
func (s fakeServer) Certificate() *tls.Certificate { return s.cert }
func (s fakeServer) Source() *pack.ManualSource    { return nil }

func newGenerateServer(t *testing.T) fakeServer {
	t.Helper()
	config.Config.Profile = "basic"
	config.Config.LsdServer.PublicBaseUrl = ""
	license.DefaultLinks = map[string]string{
		"status": "http://localhost/status/{license_id}",
		"hint":   "http://localhost/hint/{license_id}",
	}
	cert, err := tls.LoadX509KeyPair("../../sign/cert/sample_rsa.crt", "../../sign/cert/sample_rsa.pem")
	if err != nil {
		t.Fatal(err)
	}
	return fakeServer{
		idx: fakeIndex{content: index.Content{
			ID:            testContentID,
			EncryptionKey: make([]byte, 32),
			Location:      "http://localhost/pub.epub",
			Length:        10,
			Sha256:        "abc",
			Type:          "application/epub+zip",
		}},
		licenses: newFakeLicenses(),
		cert:     &cert,
	}
}

func postGenerate(s fakeServer, key string) *httptest.ResponseRecorder {
	return postGenerateFor(s, key, testContentID, generateBody)
}

func postGenerateFor(s fakeServer, key string, contentID string, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/contents/"+contentID+"/license", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	r = mux.SetURLVars(r, map[string]string{"content_id": contentID})
	w := httptest.NewRecorder()
	GenerateLicense(w, r, s)
	return w
}

func decodeLicense(t *testing.T, w *httptest.ResponseRecorder) license.License {
	t.Helper()
	if w.Code != http.StatusCreated {
		t.Fatalf("got status %d, want 201: %s", w.Code, w.Body.String())
	}
	var l license.License
	if err := json.NewDecoder(w.Body).Decode(&l); err != nil {
		t.Fatal(err)
	}
	return l
}

func TestGenerateLicenseWithoutKeyUsesAdd(t *testing.T) {
	s := newGenerateServer(t)

	decodeLicense(t, postGenerate(s, ""))

	if s.licenses.added != 1 || len(s.licenses.byKey) != 0 {
		t.Errorf("added=%d keyed=%d, want 1 and 0", s.licenses.added, len(s.licenses.byKey))
	}
}

func TestGenerateLicenseWithKeyStoresKey(t *testing.T) {
	s := newGenerateServer(t)

	l := decodeLicense(t, postGenerate(s, "key-1"))

	if s.licenses.byKey["key-1"] != l.ID {
		t.Errorf("key-1 maps to %q, want %q", s.licenses.byKey["key-1"], l.ID)
	}
	if l.Signature == nil {
		t.Error("license is not signed")
	}
}

func TestGenerateLicenseWithSameKeyReturnsExistingLicense(t *testing.T) {
	s := newGenerateServer(t)

	first := decodeLicense(t, postGenerate(s, "key-1"))
	second := decodeLicense(t, postGenerate(s, "key-1"))

	if second.ID != first.ID {
		t.Errorf("second call returned %q, want %q", second.ID, first.ID)
	}
	if s.licenses.added != 1 {
		t.Errorf("added=%d, want 1", s.licenses.added)
	}
	if second.Rights == nil || second.Rights.Print == nil || *second.Rights.Print != 10 {
		t.Errorf("stored rights not returned: %+v", second.Rights)
	}
	if second.Signature == nil || second.Encryption.UserKey.Check == nil {
		t.Error("reused license is not rebuilt and signed")
	}
}

func TestGenerateLicenseWithKeyOnDuplicateInsertReturnsWinner(t *testing.T) {
	s := newGenerateServer(t)
	printCount := int64(10)
	s.licenses.winner = &license.License{
		ID:        "winner",
		Provider:  "https://example.com",
		Issued:    time.Now().UTC().Truncate(time.Second),
		ContentID: testContentID,
		User:      license.UserInfo{ID: "user-1"},
		Rights:    &license.UserRights{Print: &printCount},
	}

	l := decodeLicense(t, postGenerate(s, "key-1"))

	if l.ID != "winner" {
		t.Errorf("got %q, want the winning license", l.ID)
	}
	if s.licenses.added != 0 {
		t.Errorf("added=%d, want 0", s.licenses.added)
	}
}

func generateBodyWith(userID string, rights string) string {
	return `{"provider":"https://example.com","user":{"id":"` + userID + `"},` +
		`"encryption":{"user_key":{"text_hint":"hint","hex_value":"5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8"}},` +
		`"rights":` + rights + `}`
}

func assertMismatch(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("got status %d, want 422: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), ErrIdempotencyKeyMismatch.Error()) {
		t.Errorf("body %q does not carry the mismatch detail", w.Body.String())
	}
}

func TestGenerateLicenseWithSameKeyAndDifferentContentReturns422(t *testing.T) {
	s := newGenerateServer(t)

	decodeLicense(t, postGenerate(s, "key-1"))
	w := postGenerateFor(s, "key-1", "content-2", generateBody)

	assertMismatch(t, w)
	if s.licenses.added != 1 {
		t.Errorf("added=%d, want 1", s.licenses.added)
	}
}

func TestGenerateLicenseWithSameKeyAndDifferentUserReturns422(t *testing.T) {
	s := newGenerateServer(t)

	decodeLicense(t, postGenerate(s, "key-1"))
	w := postGenerateFor(s, "key-1", testContentID, generateBodyWith("user-2", `{"print":10}`))

	assertMismatch(t, w)
	if s.licenses.added != 1 {
		t.Errorf("added=%d, want 1", s.licenses.added)
	}
}

func TestGenerateLicenseWithSameKeyAndDifferentRightsReturns422(t *testing.T) {
	s := newGenerateServer(t)

	decodeLicense(t, postGenerate(s, "key-1"))
	w := postGenerateFor(s, "key-1", testContentID, generateBodyWith("user-1", `{"print":11}`))

	assertMismatch(t, w)
	if s.licenses.added != 1 {
		t.Errorf("added=%d, want 1", s.licenses.added)
	}
}

func TestGenerateLicenseWithSameKeyAndEquivalentRightsTimesReturnsExistingLicense(t *testing.T) {
	s := newGenerateServer(t)
	firstBody := generateBodyWith("user-1", `{"print":10,"start":"2026-01-01T08:00:00Z","end":"2026-02-01T08:00:00Z"}`)
	secondBody := generateBodyWith("user-1", `{"print":10,"start":"2026-01-01T10:00:00.750+02:00","end":"2026-02-01T03:00:00.250-05:00"}`)

	first := decodeLicense(t, postGenerateFor(s, "key-1", testContentID, firstBody))
	second := decodeLicense(t, postGenerateFor(s, "key-1", testContentID, secondBody))

	if second.ID != first.ID {
		t.Errorf("second call returned %q, want %q", second.ID, first.ID)
	}
	if s.licenses.added != 1 {
		t.Errorf("added=%d, want 1", s.licenses.added)
	}
}

func TestGenerateLicenseWithKeyOnDuplicateInsertWithDifferentParametersReturns422(t *testing.T) {
	s := newGenerateServer(t)
	printCount := int64(10)
	s.licenses.winner = &license.License{
		ID:        "winner",
		Provider:  "https://example.com",
		Issued:    time.Now().UTC().Truncate(time.Second),
		ContentID: "content-2",
		User:      license.UserInfo{ID: "user-1"},
		Rights:    &license.UserRights{Print: &printCount},
	}

	w := postGenerate(s, "key-1")

	assertMismatch(t, w)
	if s.licenses.added != 0 {
		t.Errorf("added=%d, want 0", s.licenses.added)
	}
}

func TestGenerateLicenseWithKeyTooLongReturns400(t *testing.T) {
	s := newGenerateServer(t)

	w := postGenerate(s, strings.Repeat("k", 256))

	if w.Code != http.StatusBadRequest {
		t.Errorf("got status %d, want 400", w.Code)
	}
	if s.licenses.added != 0 {
		t.Errorf("added=%d, want 0", s.licenses.added)
	}
}

func TestGenerateLicenseWithSameKeyDoesNotNotifyLsdServer(t *testing.T) {
	s := newGenerateServer(t)
	notified := make(chan struct{}, 2)
	lsd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		notified <- struct{}{}
		w.WriteHeader(http.StatusCreated)
	}))
	defer lsd.Close()
	config.Config.LsdServer.PublicBaseUrl = lsd.URL
	config.Config.NotifyLsd = true
	t.Cleanup(func() {
		config.Config.LsdServer.PublicBaseUrl = ""
		config.Config.NotifyLsd = false
	})

	decodeLicense(t, postGenerate(s, "key-1"))
	select {
	case <-notified:
	case <-time.After(2 * time.Second):
		t.Fatal("first generation did not notify the lsd server")
	}

	decodeLicense(t, postGenerate(s, "key-1"))
	select {
	case <-notified:
		t.Fatal("reused license notified the lsd server")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestGenerateLicenseWithNotifyLsdOffDoesNotNotifyLsdServer(t *testing.T) {
	s := newGenerateServer(t)
	notified := make(chan struct{}, 1)
	lsd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		notified <- struct{}{}
		w.WriteHeader(http.StatusCreated)
	}))
	defer lsd.Close()
	config.Config.LsdServer.PublicBaseUrl = lsd.URL
	config.Config.NotifyLsd = false
	t.Cleanup(func() { config.Config.LsdServer.PublicBaseUrl = "" })

	decodeLicense(t, postGenerate(s, "key-1"))
	select {
	case <-notified:
		t.Fatal("generation notified the lsd server with notify_lsd off")
	case <-time.After(200 * time.Millisecond):
	}
}
