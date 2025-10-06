from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime, timedelta
import yfinance as yf
import pandas as pd

def return_snowflake_conn():
    hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
    return hook.get_conn().cursor()

@task
def extract():
    # Apple & Google, last 180 days
    symbols = ["AAPL", "GOOG"]
    history_days = 180
    period = f"{history_days}d"

    data = {}
    for sym in symbols:
        df = yf.download(sym, period=period, interval="1d", auto_adjust=False, progress=False).reset_index()
        if df.empty:
            data[sym] = []
            continue

        # Rename columns to use max_price and min_price
        df.rename(
            columns={
                "Date": "date",
                "Open": "open",
                "High": "max_price",
                "Low": "min_price",
                "Close": "close",
                "Volume": "volume",
            },
            inplace=True,
        )

        df["date"] = pd.to_datetime(df["date"]).dt.date
        for c in ["open", "max_price", "min_price", "close"]:
            df[c] = df[c].astype(float)
        df["volume"] = df["volume"].fillna(0).astype(int)
        df["symbol"] = sym

        latest = max(df["date"])
        start = latest - timedelta(days=history_days)
        df = df[df["date"] >= start].copy()

        data[sym] = df.to_dict(orient="records")

    # flatten
    all_records = [r for recs in data.values() for r in recs]
    return {"records": all_records}

@task
def transform(extracted):
    return {"records": extracted["records"]}

@task
def load(transformed, target_table):
    cur = return_snowflake_conn()
    records = transformed["records"]

    try:
        cur.execute("BEGIN;")
        # No need for quotes since max_price/min_price are safe identifiers
        cur.execute(f"""
          CREATE TABLE IF NOT EXISTS {target_table} (
            symbol STRING NOT NULL,
            date   DATE   NOT NULL,
            open   FLOAT,
            max_price FLOAT,
            min_price FLOAT,
            close  FLOAT,
            volume NUMBER,
            PRIMARY KEY (symbol, date)
          )
        """)
        cur.execute(f"DELETE FROM {target_table}")

        insert_sql = f"""
          INSERT INTO {target_table} (symbol, date, open, max_price, min_price, close, volume)
          VALUES (%s, %s, %s, %s, %s, %s, %s)
        """
        for r in records:
            cur.execute(
                insert_sql,
                (
                    r["symbol"],
                    r["date"],
                    r["open"],
                    r["max_price"],
                    r["min_price"],
                    r["close"],
                    r["volume"],
                ),
            )

        cur.execute("COMMIT;")
    except Exception:
        cur.execute("ROLLBACK;")
        raise

with DAG(
    dag_id="StockPrice_Prediction_YFinance_Snowflake",
    start_date=datetime.today(),   # today's date
    catchup=False,
    tags=["ETL"],
    schedule_interval="0 2 * * *",  # daily 02:00 UTC
) as dag:
    target_table = "raw.stock_data"   # database/schema come from snowflake_conn

    extract_task = extract()
    transform_task = transform(extract_task)
    load_task = load(transform_task, target_table)

    # Explicit dependency chain
    extract_task >> transform_task >> load_task
