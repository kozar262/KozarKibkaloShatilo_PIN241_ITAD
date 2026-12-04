"""Проверка чтения raw-файла из SeaweedFS через DuckDB (без создания таблиц и файлов)."""
import argparse
import os

import duckdb
from dotenv import load_dotenv

load_dotenv()

parser = argparse.ArgumentParser(description="Чтение raw-файла из SeaweedFS через DuckDB")
parser.add_argument("--path", required=True,
                    help="S3-путь, например s3://raw/inside_airbnb_barcelona/ingested_on=YYYY-MM-DD/listings.csv.gz")
args = parser.parse_args()

endpoint = os.getenv("S3_ENDPOINT", "localhost:8333").removeprefix("http://").removeprefix("https://")

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"SET s3_endpoint='{endpoint}'")
con.execute(f"SET s3_access_key_id='{os.environ['S3_ACCESS_KEY']}'")
con.execute(f"SET s3_secret_access_key='{os.environ['S3_SECRET_KEY']}'")
con.execute("SET s3_use_ssl=false")
con.execute("SET s3_url_style='path'")

df = con.execute(f"SELECT * FROM read_csv_auto('{args.path}') LIMIT 10").fetchdf()
print("Файл успешно прочитан из SeaweedFS:")
print(df)
