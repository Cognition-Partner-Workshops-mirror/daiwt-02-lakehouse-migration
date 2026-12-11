from datetime import datetime
from pathlib import Path

import duckdb

from migration_ci.model import statements


def test_city_history_across_completed_loads():
    sql, = statements(Path(__file__).with_name("load.sql").read_text())
    load = sql.sql(dialect="duckdb")
    with duckdb.connect() as db:
        db.execute("""
            CREATE SCHEMA bronze;
            CREATE SCHEMA gold;
            CREATE TABLE gold.integration_lineage AS
            SELECT lineage_key, 'City' AS table_name, complete AS was_successful,
                   CASE WHEN complete THEN TIMESTAMP '2018-01-01' END AS data_load_completed,
                   CAST(cutoff AS TIMESTAMP) AS source_system_cutoff_time
            FROM (VALUES (1, true, '2016-06-06'), (20, true, '2018-01-01'),
                         (22, false, '2019-01-01')) AS runs(lineage_key, complete, cutoff);
            CREATE TABLE gold.integration_etl_cutoff AS
            SELECT 'City' AS table_name, TIMESTAMP '2016-06-06' AS cutoff_time;
            CREATE TABLE bronze.cities AS
            SELECT 5450 AS CityID, 'New city name' AS CityName, 4 AS StateProvinceID,
                   'POINT (1 2)' AS Location, 12 AS LatestRecordedPopulation,
                   TIMESTAMP '2018-01-01' AS ValidFrom, TIMESTAMP '9999-12-31 23:59:59.999999' AS ValidTo;
            CREATE TABLE bronze.cities_archive AS
            SELECT CityID, 'Old city name' AS CityName, StateProvinceID, Location,
                   CAST(NULL AS BIGINT) AS LatestRecordedPopulation,
                   TIMESTAMP '2013-01-01' AS ValidFrom, ValidFrom AS ValidTo
            FROM bronze.cities;
            CREATE TABLE bronze.stateprovinces_archive AS
            SELECT 4 AS StateProvinceID, 'State' AS StateProvinceName, 5 AS CountryID,
                   territory AS SalesTerritory, CAST(start_at AS TIMESTAMP) AS ValidFrom,
                   CAST(end_at AS TIMESTAMP) AS ValidTo
            FROM (VALUES ('Old territory', '2013-01-01', '2017-01-01'),
                         ('New territory', '2017-01-01', '2019-01-01'))
                AS versions(territory, start_at, end_at);
            CREATE TABLE bronze.stateprovinces AS
            SELECT StateProvinceID, StateProvinceName, CountryID, 'Pending territory' AS SalesTerritory,
                   ValidTo AS ValidFrom, TIMESTAMP '9999-12-31 23:59:59.999999' AS ValidTo
            FROM bronze.stateprovinces_archive WHERE ValidTo = TIMESTAMP '2019-01-01';
            CREATE TABLE bronze.countries AS
            SELECT 5 AS CountryID, 'New country name' AS CountryName, 'Continent' AS Continent,
                   'Region' AS Region, 'Subregion' AS Subregion,
                   TIMESTAMP '2017-02-01' AS ValidFrom, TIMESTAMP '9999-12-31 23:59:59.999999' AS ValidTo;
            CREATE TABLE bronze.countries_archive AS
            SELECT CountryID, 'Old country name' AS CountryName, Continent, Region, Subregion,
                   TIMESTAMP '2013-01-01' AS ValidFrom, ValidFrom AS ValidTo
            FROM bronze.countries;
        """)
        db.execute(load)
        assert db.execute(
            "SELECT city_key, valid_to FROM gold.dim_city WHERE wwi_city_id = 5450"
        ).fetchall() == [(1, datetime.max)]

        db.execute("UPDATE gold.integration_etl_cutoff SET cutoff_time = TIMESTAMP '2019-01-01'")
        db.execute(load)
        rows = db.execute("""
            SELECT city_key, city, sales_territory, country, latest_recorded_population,
                   valid_from, valid_to, lineage_key, location
            FROM gold.dim_city WHERE wwi_city_id = 5450 ORDER BY valid_from
        """).fetchall()
        assert [row[0] for row in rows] == sorted({row[0] for row in rows})
        assert rows[0][0] == 1
        assert [row[1:] for row in rows] == [
            ("Old city name", "Old territory", "Old country name", 0,
             datetime(2013, 1, 1), datetime(2017, 1, 1), 1, "POINT (1 2)"),
            ("Old city name", "New territory", "Old country name", 0,
             datetime(2017, 1, 1), datetime(2017, 2, 1), 20, "POINT (1 2)"),
            ("Old city name", "New territory", "New country name", 0,
             datetime(2017, 2, 1), datetime(2018, 1, 1), 20, "POINT (1 2)"),
            ("New city name", "New territory", "New country name", 12,
             datetime(2018, 1, 1), datetime.max, 20, "POINT (1 2)"),
        ]
        assert db.execute(
            "SELECT city_key, city, lineage_key FROM gold.dim_city WHERE wwi_city_id = 0"
        ).fetchall() == [(0, "Unknown", 0)]
