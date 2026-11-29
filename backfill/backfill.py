import snowflake.connector
import requests
from datetime import timezone, datetime
import json
import time
from confluent_kafka import Producer
import os

conn = snowflake.connector.connect(
    account="LYWBJVP-OT51151",
    user="DBT_USER",
    private_key_file=os.getenv("SNOWFLAKE_KEY_PATH", "/home/ryank/data_pipeline/dbt_key.p8"),
    role="SYSADMIN",
    warehouse="BIT_OHLC",
    database="CRYPTO_DB",
    schema="ANALYTICS",
)


producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")})

def check_rows(view_name):
    cur = conn.cursor()
    cur.execute(f"SELECT expected_minute FROM {view_name} ORDER BY expected_minute")
    rows = cur.fetchall()
    return rows


def build_message(candle, topic):
    if topic == "btc_ohlc":
        symbol = "BTC/USD"
    else:
        symbol = "ETH/USD"

    message = {
    "symbol": symbol,
    "open": float(candle[1]),
    "high": float(candle[2]),
    "low": float(candle[3]),
    "close": float(candle[4]),
    "vwap": float(candle[5]),
    "volume": float(candle[6]),
    "trades": candle[7],
    "interval_begin": candle[0],
    "interval": 1,
    "timestamp": candle[0],
    }

    return message

    
if __name__ == "__main__":
    hourly_data_to_check = {"missing_btc_minutes": ("XXBTZUSD", "btc_ohlc"),"missing_eth_minutes":("XETHZUSD", "eth_ohlc")}
    for table_name, (ticker_name, topic) in hourly_data_to_check.items():

        rows = check_rows(table_name)

        if not rows:
            print("No Gaps")

        else:
            try:
                missing = {int(r[0].replace(tzinfo=timezone.utc).timestamp()) for r in rows}
                since = min(missing) - 60


                response = requests.get(
                    "https://api.kraken.com/0/public/OHLC",
                    params={"pair": ticker_name, "interval": 1, "since": since},
                )
                
                response.raise_for_status()
                data = response.json()

                if data["error"]:
                    print(data["error"])
                    continue

                candles = data["result"][ticker_name]

                for candle in candles:
                    if candle[0] not in missing:
                        continue
                    dt = datetime.fromtimestamp(candle[0], tz=timezone.utc)
                    candle[0] = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
                    message = build_message(candle,topic)
                    producer.produce(topic=topic, value=json.dumps(message))

            except requests.RequestException as e:
                print(e)

            finally:
                producer.flush()


        

        