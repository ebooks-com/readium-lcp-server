package apilsd

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"

	"github.com/readium/readium-lcp-server/config"
	licensestatuses "github.com/readium/readium-lcp-server/license_statuses"
	"github.com/readium/readium-lcp-server/transactions"
)

type stubServer struct {
	statuses licensestatuses.LicenseStatuses
}

func (s stubServer) Transactions() transactions.Transactions           { return nil }
func (s stubServer) LicenseStatuses() licensestatuses.LicenseStatuses { return s.statuses }
func (s stubServer) GoofyMode() bool                                   { return false }

func TestCreateLicenseStatusDocumentTwiceKeepsOneRow(t *testing.T) {
	config.Config.LsdServer.Database = "sqlite3://:memory:"
	driver, cnxn := config.GetDatabase(config.Config.LsdServer.Database)
	db, err := sql.Open(driver, cnxn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	statuses, err := licensestatuses.Open(db)
	if err != nil {
		t.Fatal(err)
	}
	s := stubServer{statuses: statuses}

	const body = `{"id":"lic-1","issued":"2026-01-01T00:00:00Z","provider":"https://example.com","user":{"id":"u"},"encryption":{"user_key":{"text_hint":"h"}}}`
	for i := 1; i <= 2; i++ {
		r := httptest.NewRequest(http.MethodPut, "/licenses", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		CreateLicenseStatusDocument(w, r, s)
		if w.Code != http.StatusCreated {
			t.Fatalf("call %d: got status %d, want 201", i, w.Code)
		}
	}

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM license_status WHERE license_ref = 'lic-1'").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Errorf("got %d status rows, want 1", count)
	}
}
