// Copyright 2017 European Digital Reading Lab. All rights reserved.
// Licensed to the Readium Foundation under one or more contributor license agreements.
// Use of this source code is governed by a BSD-style license
// that can be found in the LICENSE file exposed on Github (readium) in the project repository.

package license

import (
	"database/sql"
	"errors"
	"log"
	"time"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/readium/readium-lcp-server/config"
	"github.com/readium/readium-lcp-server/dbutils"
)

var ErrNotFound = errors.New("License not found")

type Store interface {
	ListAll(page int, pageNum int) func() (LicenseReport, error)
	ListByContentID(ContentID string, page int, pageNum int) func() (LicenseReport, error)
	UpdateRights(l License) error
	Update(l License) error
	UpdateLsdStatus(id string, status int32) error
	Add(l License) error
	Get(id string) (License, error)
	GetByIDs(ids []string) (map[string]License, error)
	TouchByContentID(ContentID string) error
	Count(from time.Time, to time.Time) (int, error)
	AddWithIdempotencyKey(l License, key string) error
	GetByIdempotencyKey(key string) (License, error)
}

type sqlStore struct {
	db                *sql.DB
	dbGetByID         *sql.Stmt
	dbList            *sql.Stmt
	dbListByContentID *sql.Stmt
}

// varcharParam binds an id as SQL Server varchar against the varchar license.id column,
// keeping the PK seek instead of a CONVERT-forced clustered-index scan. It delegates to
// the shared dbutils helper (also used by index.GetFromLicense) and is a no-op for every
// other driver. Verified against production (ebooks.License/ebooks.Content): only
// license.id is varchar; content.id and license.content_fk are nvarchar, so the
// content_fk lookups (ListByContentID/TouchByContentID) are correctly left unwrapped.
func varcharParam(v string) interface{} {
	return dbutils.VarcharParam(config.Config.LcpServer.Database, v)
}

// ListAll lists all licenses in ante-chronological order
// pageNum starts at 0
func (s *sqlStore) ListAll(pageSize int, pageNum int) func() (LicenseReport, error) {

	var rows *sql.Rows
	var err error
	driver, _ := config.GetDatabase(config.Config.LcpServer.Database)
	if driver == "mssql" {
		rows, err = s.dbList.Query(pageNum*pageSize, pageSize)
	} else {
		rows, err = s.dbList.Query(pageSize, pageNum*pageSize)
	}
	if err != nil {
		return func() (LicenseReport, error) { return LicenseReport{}, err }
	}
	return func() (LicenseReport, error) {
		var l LicenseReport
		var err error
		l.User = UserInfo{}
		l.Rights = new(UserRights)
		if rows.Next() {
			err = rows.Scan(&l.ID, &l.User.ID, &l.Provider, &l.Issued, &l.Updated,
				&l.Rights.Print, &l.Rights.Copy, &l.Rights.Start, &l.Rights.End, &l.ContentID)
		} else {
			rows.Close()
			err = ErrNotFound
		}
		return l, err
	}
}

// ListByContentID lists licenses for a given ContentID
// pageNum starting at 0
func (s *sqlStore) ListByContentID(contentID string, pageSize int, pageNum int) func() (LicenseReport, error) {

	var rows *sql.Rows
	var err error
	driver, _ := config.GetDatabase(config.Config.LcpServer.Database)
	if driver == "mssql" {
		rows, err = s.dbListByContentID.Query(contentID, pageNum*pageSize, pageSize)
	} else {
		rows, err = s.dbListByContentID.Query(contentID, pageSize, pageNum*pageSize)
	}
	if err != nil {
		return func() (LicenseReport, error) { return LicenseReport{}, err }
	}
	return func() (LicenseReport, error) {
		var l LicenseReport
		var err error
		l.User = UserInfo{}
		l.Rights = new(UserRights)
		if rows.Next() {
			err = rows.Scan(&l.ID, &l.User.ID, &l.Provider, &l.Issued, &l.Updated,
				&l.Rights.Print, &l.Rights.Copy, &l.Rights.Start, &l.Rights.End, &l.ContentID)
		} else {
			rows.Close()
			err = ErrNotFound
		}
		return l, err
	}
}

// UpdateRights
func (s *sqlStore) UpdateRights(l License) error {

	result, err := s.db.Exec(dbutils.GetParamQuery(config.Config.LcpServer.Database, "UPDATE license SET rights_print=?, rights_copy=?, rights_start=?, rights_end=?, updated=? WHERE id=?"),
		l.Rights.Print, l.Rights.Copy, l.Rights.Start, l.Rights.End, time.Now().UTC().Truncate(time.Second), varcharParam(l.ID))

	if err == nil {
		if r, _ := result.RowsAffected(); r == 0 {
			return ErrNotFound
		}
	}
	return err
}

// Add creates a new record in the license table
func (s *sqlStore) Add(l License) error {

	_, err := s.db.Exec(dbutils.GetParamQuery(config.Config.LcpServer.Database, `INSERT INTO license (id, user_id, provider, issued, updated,
	rights_print, rights_copy, rights_start, rights_end, content_fk) 
	VALUES (?, ?, ?, ?, ?, ?, ?, ?,  ?, ?)`),
		l.ID, l.User.ID, l.Provider, l.Issued, nil,
		l.Rights.Print, l.Rights.Copy, l.Rights.Start, l.Rights.End,
		l.ContentID)
	return err
}

// Update updates a record in the license table
func (s *sqlStore) Update(l License) error {

	_, err := s.db.Exec(dbutils.GetParamQuery(config.Config.LcpServer.Database, `UPDATE license SET user_id=?,provider=?,updated=?,
				rights_print=?,	rights_copy=?,	rights_start=?,	rights_end=?, content_fk =?
				WHERE id=?`),
		l.User.ID, l.Provider,
		time.Now().UTC().Truncate(time.Second),
		l.Rights.Print, l.Rights.Copy, l.Rights.Start, l.Rights.End,
		l.ContentID,
		varcharParam(l.ID))

	return err
}

// UpdateLsdStatus
func (s *sqlStore) UpdateLsdStatus(id string, status int32) error {

	_, err := s.db.Exec(dbutils.GetParamQuery(config.Config.LcpServer.Database, `UPDATE license SET lsd_status =? WHERE id=?`),
		status, varcharParam(id))

	return err
}

// Get a license from the db
func (s *sqlStore) Get(id string) (License, error) {

	row := s.dbGetByID.QueryRow(varcharParam(id))
	var l License
	l.Rights = new(UserRights)
	err := row.Scan(&l.ID, &l.User.ID, &l.Provider, &l.Issued, &l.Updated,
		&l.Rights.Print, &l.Rights.Copy, &l.Rights.Start, &l.Rights.End, &l.ContentID)
	if err == sql.ErrNoRows {
		err = ErrNotFound
	}
	return l, err
}

type licenseIDRow struct {
	ID string `mssql:"id"`
}

// GetByIDs retrieves multiple licenses by their IDs in a single query
func (s *sqlStore) GetByIDs(ids []string) (map[string]License, error) {
	if len(ids) == 0 {
		return make(map[string]License), nil
	}

	var query string
	var args []interface{}

	// Check if we're using SQL Server
	driver, _ := config.GetDatabase(config.Config.LcpServer.Database)
	isMssql := driver == "mssql"

	if isMssql {
		// Use Table Valued Parameter for SQL Server to avoid parameter limit
		query = `SELECT l.id, l.user_id, l.provider, l.issued, l.updated, l.rights_print, 
			l.rights_copy, l.rights_start, l.rights_end, l.content_fk
			FROM license l
			INNER JOIN ? t ON l.id = t.id`

		tvpRows := make([]licenseIDRow, len(ids))
		for i, id := range ids {
			tvpRows[i] = licenseIDRow{ID: id}
		}

		tvp := mssql.TVP{
			TypeName: "LicenseIDType",
			Value:    tvpRows,
		}
		args = []interface{}{tvp}
	} else {
		// Build the query with placeholders for other databases
		query = `SELECT id, user_id, provider, issued, updated, rights_print, rights_copy,
		rights_start, rights_end, content_fk
		FROM license WHERE id IN (`

		// Create placeholders and args
		args = make([]interface{}, len(ids))
		for i, id := range ids {
			if i > 0 {
				query += ", "
			}
			query += "?"
			args[i] = id
		}
		query += ")"

		// Convert placeholders for the specific database
		query = dbutils.GetParamQuery(config.Config.LcpServer.Database, query)
	}

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	results := make(map[string]License)
	for rows.Next() {
		var l License
		l.Rights = new(UserRights)
		err := rows.Scan(&l.ID, &l.User.ID, &l.Provider, &l.Issued, &l.Updated,
			&l.Rights.Print, &l.Rights.Copy, &l.Rights.Start, &l.Rights.End, &l.ContentID)
		if err != nil {
			return nil, err
		}
		results[l.ID] = l
	}

	if err = rows.Err(); err != nil {
		return nil, err
	}

	return results, nil
}

// TouchByContentID updates the updated field of all licenses for a given contentID
func (s *sqlStore) TouchByContentID(contentID string) error {

	_, err := s.db.Exec(dbutils.GetParamQuery(config.Config.LcpServer.Database, `UPDATE license SET updated=? WHERE content_fk=?`),
		time.Now().UTC().Truncate(time.Second), contentID)
	if err != nil {
		log.Println("Error touching licenses for contentID", contentID)
	}
	return err
}

// Count counts the number of licenses generated during a time period
func (s *sqlStore) Count(from, to time.Time) (int, error) {

	// note: I chose not to add an index on the issued field.
	// This is to avoid performance issues with high write loads, for a query only made once in a while.
	row := s.db.QueryRow(dbutils.GetParamQuery(config.Config.LcpServer.Database, `SELECT COUNT(*) FROM license WHERE issued BETWEEN ? AND ?`),
		from, to)
	var count int
	err := row.Scan(&count)

	return count, err
}

// Open
func Open(db *sql.DB) (store Store, err error) {

	driver, _ := config.GetDatabase(config.Config.LcpServer.Database)

	// if sqlite, create the license table if it does not exist
	if driver == "sqlite3" {
		_, err := db.Exec(tableDef)
		if err != nil {
			log.Println("Error creating sqlite license table")
			return nil, err
		}
	}

	var dbList *sql.Stmt
	if driver == "mssql" {
		dbList, err = db.Prepare(dbutils.GetParamQuery(config.Config.LcpServer.Database, `SELECT id, user_id, provider, issued, updated, rights_print, rights_copy, rights_start, rights_end, content_fk
	FROM license ORDER BY issued desc OFFSET ? ROWS FETCH NEXT ? ROWS ONLY`))
	} else {
		dbList, err = db.Prepare(dbutils.GetParamQuery(config.Config.LcpServer.Database, `SELECT id, user_id, provider, issued, updated, rights_print, rights_copy, rights_start, rights_end, content_fk
	FROM license ORDER BY issued desc LIMIT ? OFFSET ?`))
	}
	if err != nil {
		log.Println("Error preparing dbList")
		return
	}

	var dbListByContentID *sql.Stmt
	if driver == "mssql" {
		dbListByContentID, err = db.Prepare(dbutils.GetParamQuery(config.Config.LcpServer.Database, `SELECT id, user_id, provider, issued, updated, 
		rights_print, rights_copy, rights_start, rights_end, content_fk
		FROM license WHERE content_fk = ? ORDER BY issued desc OFFSET ? ROWS FETCH NEXT ? ROWS ONLY`))
	} else {
		dbListByContentID, err = db.Prepare(dbutils.GetParamQuery(config.Config.LcpServer.Database, `SELECT id, user_id, provider, issued, updated, 
		rights_print, rights_copy, rights_start, rights_end, content_fk
		FROM license WHERE content_fk = ?  ORDER BY issued desc LIMIT ? OFFSET ?`))

	}
	if err != nil {
		log.Println("Error preparing dbListByContentID")
		return
	}

	var dbGetByID *sql.Stmt
	dbGetByID, err = db.Prepare(dbutils.GetParamQuery(config.Config.LcpServer.Database, `SELECT id, user_id, provider, issued, updated, rights_print, rights_copy,
	rights_start, rights_end, content_fk 
	FROM license WHERE id = ?`))
	if err != nil {
		log.Println("Error preparing dbGetByID")
		return
	}

	store = &sqlStore{db, dbGetByID, dbList, dbListByContentID}
	return
}

const tableDef = "CREATE TABLE IF NOT EXISTS license (" +
	"id varchar(255) PRIMARY KEY," +
	"user_id varchar(255) NOT NULL," +
	"provider varchar(255) NOT NULL," +
	"issued datetime NOT NULL," +
	"updated datetime DEFAULT NULL," +
	"rights_print bigint DEFAULT NULL," +
	"rights_copy bigint DEFAULT NULL," +
	"rights_start datetime DEFAULT NULL," +
	"rights_end datetime DEFAULT NULL," +
	"content_fk varchar(255) NOT NULL," +
	"lsd_status integer default 0," +
	"idempotency_key varchar(255) DEFAULT NULL," +
	"FOREIGN KEY(content_fk) REFERENCES content(id));" +
	"CREATE UNIQUE INDEX IF NOT EXISTS license_idempotency_key ON license (idempotency_key) WHERE idempotency_key IS NOT NULL;"
