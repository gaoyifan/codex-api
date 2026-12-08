ALTER TABLE credentials RENAME TO legacy_credentials;

CREATE TABLE credentials (
    account_name TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    access_token TEXT NOT NULL,
    refresh_token TEXT NOT NULL,
    access_expires_at_ns INTEGER,
    last_refresh_ns INTEGER NOT NULL
) STRICT;

INSERT INTO credentials
    (account_name, account_id, access_token, refresh_token, access_expires_at_ns, last_refresh_ns)
SELECT 'default', account_id, access_token, refresh_token, access_expires_at_ns, last_refresh_ns
FROM legacy_credentials;

DROP TABLE legacy_credentials;

CREATE TABLE active_account (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    account_name TEXT NOT NULL
) STRICT;

INSERT INTO active_account (singleton, account_name) VALUES (1, 'default');
