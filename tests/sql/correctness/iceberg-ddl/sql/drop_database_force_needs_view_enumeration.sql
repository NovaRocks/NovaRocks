-- REST CASCADE enumerates both views and tables in the target schema.
-- IF EXISTS allows the same command to succeed when the schema is absent.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA sql_tests_drop_force_views_${uuid0};
CREATE SCHEMA sql_tests_drop_force_absent_${uuid0};
DROP SCHEMA sql_tests_drop_force_absent_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE sql_tests_drop_force_views_${uuid0}.force_probe (id BIGINT);
INSERT INTO sql_tests_drop_force_views_${uuid0}.force_probe VALUES ROW(42);
CREATE VIEW sql_tests_drop_force_views_${uuid0}.force_view AS
SELECT id FROM sql_tests_drop_force_views_${uuid0}.force_probe;

-- query 3
-- @skip_result_check=true
DROP SCHEMA IF EXISTS sql_tests_drop_force_absent_${uuid0} CASCADE;

-- query 4
-- @skip_result_check=true
DROP SCHEMA sql_tests_drop_force_views_${uuid0} CASCADE;

-- query 5
SELECT count(*) AS remaining_schemas
FROM ice_rest.information_schema.schemata
WHERE schema_name IN ('sql_tests_drop_force_views_${uuid0}', 'sql_tests_drop_force_absent_${uuid0}');

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS sql_tests_drop_force_views_${uuid0} CASCADE;
DROP SCHEMA IF EXISTS sql_tests_drop_force_absent_${uuid0};
