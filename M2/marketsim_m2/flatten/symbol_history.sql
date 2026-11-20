-- T5: symbol_history.csv, read in DuckDB. One row per change to a company's record (Dataset
-- Description §3.2), loaded as it is into the warehouse's symbol_history table (T8).
-- M1's rules (M1 T4), now in SQL; marketsim_m2/flatten runs it.
--
-- Every column's type is stated (decision M2-T5-3). old_value and new_value stay text: one column holds
-- tickers, sectors and share counts, so it cannot have one numeric type.

WITH history AS (
    SELECT
        trim(security_id)   AS security_id,
        trim(change_type)   AS change_type,
        trim(old_value)     AS old_value,
        trim(new_value)     AS new_value,
        effective_date
    FROM read_csv('{raw_dir}/symbol_history.csv', header = true, auto_detect = false, dateformat = '%Y-%m-%d',
                  columns = {'security_id': 'VARCHAR', 'change_type': 'VARCHAR', 'old_value': 'VARCHAR',
                             'new_value': 'VARCHAR', 'effective_date': 'DATE'})
),

-- M1's rules that stop the reading when broken: a known change type, each change once, and each
-- value valid for its change type.
guarded AS (
    SELECT *
    FROM history
    WHERE CASE
        WHEN change_type NOT IN ('ticker', 'sector', 'shares_outstanding')
            THEN error('unknown change type ' || coalesce(change_type, 'null'))
        WHEN (SELECT count(*) - count(DISTINCT (security_id, change_type, effective_date)) FROM history) > 0
            THEN error('a change appears twice')
        WHEN change_type = 'ticker' AND NOT (regexp_full_match(old_value, '[A-Z]+') AND regexp_full_match(new_value, '[A-Z]+'))
            THEN error('a ticker change of ' || security_id || ' is not in capital letters')
        WHEN change_type = 'sector' AND NOT (old_value IN ('Technology', 'Financials', 'Healthcare', 'Energy', 'Industrials', 'Consumer')
                                         AND new_value IN ('Technology', 'Financials', 'Healthcare', 'Energy', 'Industrials', 'Consumer'))
            THEN error('a sector change of ' || security_id || ' names an unknown sector')
        WHEN change_type = 'shares_outstanding' AND NOT (regexp_full_match(old_value, '[0-9]+') AND regexp_full_match(new_value, '[0-9]+')
                                                     AND old_value::BIGINT > 0 AND new_value::BIGINT > 0)
            THEN error('a share-count change of ' || security_id || ' is not a positive whole number')
        ELSE true
    END
)

SELECT security_id, change_type, old_value, new_value, effective_date
FROM guarded
ORDER BY security_id, effective_date
