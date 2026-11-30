-- Forward-only migration: allow 24-hour (86400s) task execution timeouts in
-- crawler.task_template_catalog, paired with Gateway automatic lease renewal.
-- 0001-0043 stay byte-frozen.

ALTER TABLE crawler.task_template_catalog
    DROP CONSTRAINT IF EXISTS task_template_catalog_timeout_sec_check;

ALTER TABLE crawler.task_template_catalog
    ADD CONSTRAINT task_template_catalog_timeout_sec_check
    CHECK (timeout_sec BETWEEN 10 AND 86400);
