SELECT ts FROM legacy_nan WHERE v > 2 ORDER BY ts;

SELECT ts FROM legacy_nan WHERE v = 'NaN'::DOUBLE ORDER BY ts;

SELECT ts FROM legacy_nan WHERE v != 1.0 ORDER BY ts;
