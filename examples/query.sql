-- Query the hello-world service from SQL through the adbc_scanner extension.
--
--   export GRAINLIFT_DRIVER=/absolute/path/to/libadbc_driver_grainlift.dylib   # .so on Linux
--   uvx haybarn-cli < examples/query.sql      # Haybarn 2.0; DuckDB 2.0 also works
--
-- The service must be running (go run .). It accepts anonymous clients; for a
-- token-protected service add 'grainlift.auth.bearer_token' to EXTRA_OPTIONS.
-- In the DuckDB CLI, install the extension from the query_farm repository:
--   SET allow_extension_repositories = 'allowed';
--   INSTALL adbc_scanner FROM query_farm; LOAD adbc_scanner FROM query_farm;

INSTALL adbc_scanner FROM community;
LOAD adbc_scanner;

CREATE SECRET hello_client (
    TYPE adbc,
    DRIVER getenv('GRAINLIFT_DRIVER'),
    URI 'http://127.0.0.1:8080',
    EXTRA_OPTIONS MAP {'grainlift.target': 'hello'}
);
ATTACH '' AS hello (TYPE adbc, SECRET 'hello_client');

-- adbc_scan sends the quoted SQL to the service and returns Arrow batches to DuckDB.
SELECT * FROM adbc_scan('hello', 'SELECT ''Hello, world!'' AS message');

-- The results are ordinary DuckDB relations: aggregate, join or export them locally.
SELECT count(*) AS numbers, sum(number) AS total
FROM adbc_scan('hello', 'SELECT * FROM numbers(100000)');

SELECT *
FROM adbc_scan('hello', 'SELECT * FROM running_total(2500)')
ORDER BY number DESC
LIMIT 3;

DETACH hello;
