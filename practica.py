import duckdb

con = duckdb.connect()

con.sql("""
    CREATE VIEW trips AS
    SELECT * FROM read_parquet('data/raw/yellow_tripdata_2025-*.parquet')
""")

sql = """
    DESCRIBE trips
"""

sql1 = """
    WITH ingresos_mes_zona AS (
        SELECT PULocationID AS zona, DATE_TRUNC('month', tpep_pickup_datetime) AS fecha, ROUND(SUM(total_amount),2) AS total
        FROM trips
        WHERE tpep_pickup_datetime >= '2025-01-01' and tpep_pickup_datetime < '2026-01-01'
            AND total_amount > 0
        GROUP BY PULocationID, DATE_TRUNC('month', tpep_pickup_datetime)
    ), ranking_mes AS (
        SELECT *,
            RANK() OVER(PARTITION BY fecha ORDER BY total DESC) AS posicion
        FROM ingresos_mes_zona
    )

    SELECT *
    FROM ranking_mes
    WHERE posicion <= 3
    ORDER BY fecha, posicion
"""

con.sql(sql).show()
con.sql(sql1).show()
