-- NULL is deliberately unknown, including admissions by pre-179 writers.
-- Only a new bare request source opts into pending -> accepted.
ALTER TABLE request_record_locators ADD COLUMN request_bound_receipt TEXT;
