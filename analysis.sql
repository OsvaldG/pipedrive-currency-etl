-- Analytical query for the currency warehouse.
-- Run against warehouse.db to verify fact/dim join integrity.
-- Join fact_rates with dim_currency: rates with currency names.

SELECT
    f.rate_date,
    f.currency_code,
    d.name,
    d.symbol,
    f.rate_to_eur
FROM fact_rates f
JOIN dim_currency d ON d.code = f.currency_code
ORDER BY f.rate_date DESC, f.currency_code;

-- Query 2: aggregates by currency
SELECT
    f.currency_code,
    d.name,
    MIN(f.rate_to_eur) AS min_rate_to_eur,
    AVG(f.rate_to_eur) AS avg_rate_to_eur,
    MAX(f.rate_to_eur) AS max_rate_to_eur
FROM fact_rates f
LEFT JOIN dim_currency d ON d.code = f.currency_code
GROUP BY f.currency_code, d.name
ORDER BY f.currency_code;

-- Query 3: coverage by date
SELECT
    rate_date,
    COUNT(*) AS rates_count
FROM fact_rates
GROUP BY rate_date
ORDER BY rate_date DESC;
