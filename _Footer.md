display(spark.sql("""
    SELECT SETTLEMENTDATE, REGIONID, RRP, RAISE6SECROP, _source_file, _ingested_at_utc
    FROM bronze_dispatch_price
    ORDER BY SETTLEMENTDATE DESC, REGIONID
    LIMIT 15
"""))