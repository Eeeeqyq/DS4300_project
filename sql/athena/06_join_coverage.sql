-- Step 5 support: how many rows on each side of each join matched, and how (from gold.join_audit).
SELECT join_name, side, outcome, row_count, distinct_keys, example_keys
FROM join_audit
ORDER BY join_name, side, row_count DESC
