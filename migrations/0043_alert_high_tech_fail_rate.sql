-- Forward-only migration: allow RUN_HIGH_TECH_FAIL_RATE alert condition so
-- large crawlers can alert on real technical/protocol failure rates (%)
-- without false alarms from business no-nonstop routes or isolated 1-2 timeouts.
-- 0001-0042 stay byte-frozen.

ALTER TABLE crawler.alert_rules
    DROP CONSTRAINT IF EXISTS alert_rules_condition_kind_check;

ALTER TABLE crawler.alert_rules
    ADD CONSTRAINT alert_rules_condition_kind_check
    CHECK (condition_kind IN (
        'RUN_FAILED',
        'RUN_TIMED_OUT',
        'RUN_NO_DATA',
        'WORKER_OFFLINE',
        'LEASED_BACKLOG',
        'RUN_HIGH_TECH_FAIL_RATE'
    ));
