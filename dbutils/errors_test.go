package dbutils

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/lib/pq"
	_ "github.com/mattn/go-sqlite3"
	mssql "github.com/microsoft/go-mssqldb"
)

func TestIsUniqueViolationSqlite(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	if _, err = db.Exec("CREATE TABLE t (k varchar(10) UNIQUE); INSERT INTO t VALUES ('a')"); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec("INSERT INTO t VALUES ('a')")
	if !IsUniqueViolation(err) {
		t.Errorf("expected a unique violation, got %v", err)
	}
}

func TestIsUniqueViolationDriverErrors(t *testing.T) {
	cases := map[string]struct {
		err  error
		want bool
	}{
		"mysql duplicate": {&mysql.MySQLError{Number: 1062}, true},
		"mysql other":     {&mysql.MySQLError{Number: 1045}, false},
		"postgres unique": {&pq.Error{Code: "23505"}, true},
		"postgres other":  {&pq.Error{Code: "23503"}, false},
		"mssql 2601":      {mssql.Error{Number: 2601}, true},
		"mssql 2627":      {mssql.Error{Number: 2627}, true},
		"mssql other":     {mssql.Error{Number: 547}, false},
		"wrapped":         {fmt.Errorf("add: %w", &pq.Error{Code: "23505"}), true},
		"plain":           {errors.New("boom"), false},
		"nil":             {nil, false},
	}
	for name, c := range cases {
		if got := IsUniqueViolation(c.err); got != c.want {
			t.Errorf("%s: got %v, want %v", name, got, c.want)
		}
	}
}
