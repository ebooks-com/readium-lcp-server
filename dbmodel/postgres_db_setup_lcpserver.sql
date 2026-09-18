
CREATE TABLE content (
    id varchar(255) PRIMARY KEY NOT NULL,
    encryption_key bytea NOT NULL,
    location text NOT NULL,
    length bigint,
    sha256 varchar(64),
    type varchar(255) NOT NULL DEFAULT 'application/epub+zip'
);

-- SQLINES LICENSE FOR EVALUATION USE ONLY
CREATE TABLE license (
    id varchar(255) PRIMARY KEY NOT NULL,
    user_id varchar(255) NOT NULL,
    provider varchar(255) NOT NULL,
    issued timestamp(0) NOT NULL,
    updated timestamp(0) DEFAULT NULL,
    rights_print bigint DEFAULT NULL,
    rights_copy bigint DEFAULT NULL,
    rights_start timestamp(0) DEFAULT NULL,
    rights_end timestamp(0) DEFAULT NULL,
    content_fk varchar(255) NOT NULL,
    lsd_status int default 0,
    idempotency_key varchar(255) DEFAULT NULL,
    FOREIGN KEY(content_fk) REFERENCES content(id)
);

CREATE UNIQUE INDEX license_idempotency_key ON license (idempotency_key) WHERE idempotency_key IS NOT NULL;