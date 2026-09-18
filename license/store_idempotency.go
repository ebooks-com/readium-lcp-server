package license

import (
	"database/sql"

	"github.com/readium/readium-lcp-server/config"
	"github.com/readium/readium-lcp-server/dbutils"
)

// AddWithIdempotencyKey creates a new record in the license table tagged with the caller's idempotency key.
func (s *sqlStore) AddWithIdempotencyKey(l License, key string) error {

	_, err := s.db.Exec(dbutils.GetParamQuery(config.Config.LcpServer.Database, `INSERT INTO license (id, user_id, provider, issued, updated,
	rights_print, rights_copy, rights_start, rights_end, content_fk, idempotency_key)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		l.ID, l.User.ID, l.Provider, l.Issued, nil,
		l.Rights.Print, l.Rights.Copy, l.Rights.Start, l.Rights.End,
		l.ContentID, key)
	return err
}

// GetByIdempotencyKey returns the license stored with the given idempotency key.
func (s *sqlStore) GetByIdempotencyKey(key string) (License, error) {

	row := s.db.QueryRow(dbutils.GetParamQuery(config.Config.LcpServer.Database, `SELECT id, user_id, provider, issued, updated, rights_print, rights_copy,
	rights_start, rights_end, content_fk
	FROM license WHERE idempotency_key = ?`), key)
	var l License
	l.Rights = new(UserRights)
	err := row.Scan(&l.ID, &l.User.ID, &l.Provider, &l.Issued, &l.Updated,
		&l.Rights.Print, &l.Rights.Copy, &l.Rights.Start, &l.Rights.End, &l.ContentID)
	if err == sql.ErrNoRows {
		err = ErrNotFound
	}
	return l, err
}
