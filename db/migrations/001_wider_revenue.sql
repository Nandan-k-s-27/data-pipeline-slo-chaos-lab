-- For databases created before 2026-12-26. db/init only runs on an empty data directory.
-- A day with a total of 10^12 or more did not fit, and the orders load failed. Safe to repeat.
ALTER TABLE data.daily_sales ALTER COLUMN revenue TYPE numeric(18,2);
