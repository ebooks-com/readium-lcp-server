package license

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"

	"github.com/readium/readium-lcp-server/config"
	"github.com/readium/readium-lcp-server/dbutils"
)

func openTestStore(t *testing.T) Store {
	t.Helper()
	config.Config.LcpServer.Database = "sqlite3://:memory:"
	driver, cnxn := config.GetDatabase(config.Config.LcpServer.Database)
	db, err := sql.Open(driver, cnxn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })

	st, err := Open(db)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func newTestLicense(userID string) License {
	l := License{}
	Initialize("content-1", &l)
	l.User.ID = userID
	l.Provider = "my.org"
	l.Rights = new(UserRights)
	printCount := int64(10)
	l.Rights.Print = &printCount
	return l
}

func TestAddWithIdempotencyKeyThenGetByKey(t *testing.T) {
	st := openTestStore(t)
	l := newTestLicense("user-1")

	if err := st.AddWithIdempotencyKey(l, "key-1"); err != nil {
		t.Fatal(err)
	}

	got, err := st.GetByIdempotencyKey("key-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != l.ID || got.User.ID != "user-1" || got.ContentID != "content-1" || *got.Rights.Print != 10 {
		t.Errorf("stored license does not round-trip: %+v", got)
	}
}

func TestGetByIdempotencyKeyUnknownReturnsErrNotFound(t *testing.T) {
	st := openTestStore(t)

	_, err := st.GetByIdempotencyKey("missing")
	if err != ErrNotFound {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}

func TestAddWithIdempotencyKeyDuplicateIsUniqueViolation(t *testing.T) {
	st := openTestStore(t)

	if err := st.AddWithIdempotencyKey(newTestLicense("user-1"), "key-1"); err != nil {
		t.Fatal(err)
	}
	err := st.AddWithIdempotencyKey(newTestLicense("user-2"), "key-1")
	if !dbutils.IsUniqueViolation(err) {
		t.Errorf("got %v, want a unique violation", err)
	}
}

func TestAddWithoutKeyTwiceSucceeds(t *testing.T) {
	st := openTestStore(t)

	if err := st.Add(newTestLicense("user-1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Add(newTestLicense("user-2")); err != nil {
		t.Errorf("second keyless add failed: %v", err)
	}
}
