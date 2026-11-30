-- Forward-only: historical Inbox rows remain explicitly unverifiable (NULL).
-- Never invent a digest for an ACK whose original protobuf was not retained.
ALTER TABLE crawler.dispatch_inbox
    ADD COLUMN message_sha256 text
    CHECK (message_sha256 IS NULL OR message_sha256 ~ '^[0-9a-f]{64}$');
