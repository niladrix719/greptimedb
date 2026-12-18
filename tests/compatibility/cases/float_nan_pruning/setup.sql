CREATE TABLE legacy_nan (ts TIMESTAMP TIME INDEX, v DOUBLE);
INSERT INTO legacy_nan VALUES (1, 1.0), (2, 'NaN'::DOUBLE), (3, -1.0);
ADMIN FLUSH_TABLE('legacy_nan');
