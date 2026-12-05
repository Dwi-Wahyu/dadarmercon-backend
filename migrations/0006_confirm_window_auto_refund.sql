ALTER TABLE store_config
    ADD COLUMN IF NOT EXISTS confirm_window_minutes INT NOT NULL DEFAULT 10
        CHECK (confirm_window_minutes BETWEEN 1 AND 60);
