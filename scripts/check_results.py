import duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("""
SET s3_endpoint='localhost:8333';
SET s3_access_key_id='admin';
SET s3_secret_access_key='admin12345';
SET s3_use_ssl=false;
SET s3_url_style='path';
""")

for name in ["listings", "neighbourhood_metrics", "segment_metrics", "distribution_values"]:
    n = con.execute(f"SELECT count(*) FROM 's3://mart/{name}.parquet'").fetchone()[0]
    print(name, n)

print(con.execute("SELECT * FROM 's3://mart/overall_metrics.parquet'").fetchdf().T)