package apilcp

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/readium/readium-lcp-server/api"
	"github.com/readium/readium-lcp-server/dbutils"
	"github.com/readium/readium-lcp-server/index"
	"github.com/readium/readium-lcp-server/license"
	"github.com/readium/readium-lcp-server/logging"
	"github.com/readium/readium-lcp-server/problem"
)

const idempotencyKeyHeader = "Idempotency-Key"

const maxIdempotencyKeyLength = 255

// ErrIdempotencyKeyTooLong sets an error message returned to the caller
var ErrIdempotencyKeyTooLong = errors.New("Idempotency-Key header exceeds 255 characters")

// ErrIdempotencyKeyMismatch supplies the 422 response detail for an Idempotency-Key reused with different license parameters.
var ErrIdempotencyKeyMismatch = errors.New("Idempotency-Key was already used with different license parameters")

// generateLicenseIdempotent generates a license for a request carrying an Idempotency-Key header.
// licIn is the validated input body. A key already stored returns the license it was stored with,
// rebuilt with the user key from licIn; a new key stores the generated license under it.
func generateLicenseIdempotent(w http.ResponseWriter, r *http.Request, s Server, contentID string, licIn license.License, key string) {

	if len(key) > maxIdempotencyKeyLength {
		problem.Error(w, r, problem.Problem{Detail: ErrIdempotencyKeyTooLong.Error()}, http.StatusBadRequest)
		return
	}

	existing, err := s.Licenses().GetByIdempotencyKey(key)
	if err == nil {
		respondExistingLicense(w, r, s, existing, contentID, licIn, key)
		return
	}
	if err != license.ErrNotFound {
		problem.Error(w, r, problem.Problem{Detail: err.Error()}, http.StatusInternalServerError)
		return
	}

	// buildLicense clears the user key on the license it builds; licIn keeps it for the race path below.
	lic := licIn
	license.Initialize(contentID, &lic)

	logging.InfoContext(r.Context(), "license generated", "license_id", lic.ID, "content_id", contentID, "idempotency_key", key, logging.UserID(lic.User.ID))

	setRights(&lic)

	err = buildLicense(&lic, s, false)
	if err != nil {
		if errors.Is(err, index.ErrNotFound) {
			problem.Error(w, r, problem.Problem{Detail: err.Error()}, http.StatusNotFound)
			return
		}
		problem.Error(w, r, problem.Problem{Detail: err.Error()}, http.StatusInternalServerError)
		return
	}

	err = s.Licenses().AddWithIdempotencyKey(lic, key)
	if dbutils.IsUniqueViolation(err) {
		// A concurrent request with the same key inserted first.
		existing, err = s.Licenses().GetByIdempotencyKey(key)
		if err != nil {
			logging.ErrorContext(r.Context(), "license lookup after duplicate key failed", "idempotency_key", key, "error", err.Error())
			problem.Error(w, r, problem.Problem{Detail: err.Error()}, http.StatusInternalServerError)
			return
		}
		respondExistingLicense(w, r, s, existing, contentID, licIn, key)
		return
	}
	if err != nil {
		problem.Error(w, r, problem.Problem{Detail: err.Error()}, http.StatusInternalServerError)
		return
	}

	writeLicense(w, lic)

	// notify the lsd server of the creation of the license.
	// this is an asynchronous call.
	go notifyLsdServer(lic, s)
}

// respondExistingLicense returns 422 when licenseMatchesRequest detects a mismatch.
// For a match, it rebuilds licOut with the user key and user fields from licIn.
func respondExistingLicense(w http.ResponseWriter, r *http.Request, s Server, licOut license.License, contentID string, licIn license.License, key string) {

	if !licenseMatchesRequest(licOut, contentID, licIn) {
		logging.WarnContext(r.Context(), "idempotency key reused with different license parameters", "license_id", licOut.ID, "idempotency_key", key)
		problem.Error(w, r, problem.Problem{Detail: ErrIdempotencyKeyMismatch.Error()}, http.StatusUnprocessableEntity)
		return
	}

	logging.InfoContext(r.Context(), "license reused", "license_id", licOut.ID, "idempotency_key", key)

	copyInputToLicense(&licIn, &licOut)

	err := buildLicense(&licOut, s, true)
	if err != nil {
		if errors.Is(err, index.ErrNotFound) {
			problem.Error(w, r, problem.Problem{Detail: err.Error()}, http.StatusNotFound)
			return
		}
		problem.Error(w, r, problem.Problem{Detail: err.Error()}, http.StatusInternalServerError)
		return
	}

	writeLicense(w, licOut)
}

// licenseMatchesRequest compares stored with contentID, licIn.User.ID, licIn.Provider,
// and the rights that setRights normalises on a copy of licIn.Rights.
func licenseMatchesRequest(stored license.License, contentID string, licIn license.License) bool {

	var rights license.UserRights
	if licIn.Rights != nil {
		rights = *licIn.Rights
	}
	requested := license.License{Rights: &rights}
	setRights(&requested)

	return stored.ContentID == contentID &&
		stored.User.ID == licIn.User.ID &&
		stored.Provider == licIn.Provider &&
		int64PtrEqual(stored.Rights.Print, rights.Print) &&
		int64PtrEqual(stored.Rights.Copy, rights.Copy) &&
		timePtrEqual(stored.Rights.Start, rights.Start) &&
		timePtrEqual(stored.Rights.End, rights.End)
}

// int64PtrEqual treats two nil pointers or two equal int64 values as equal.
func int64PtrEqual(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// timePtrEqual treats two nil pointers as equal and compares time values by instant across time zones.
func timePtrEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

// writeLicense sends lic as a 201 Created lcpl response.
func writeLicense(w http.ResponseWriter, lic license.License) {

	w.Header().Add("Content-Type", api.ContentType_LCP_JSON)
	w.Header().Add("Content-Disposition", `attachment; filename="license.lcpl"`)
	w.WriteHeader(http.StatusCreated)
	// do not escape characters
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.Encode(lic)
}
