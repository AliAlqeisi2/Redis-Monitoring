import streamlit as st
import redis
import clickhouse_connect
import pandas as pd
from datetime import datetime
import threading
import time
import os
import requests  # For alerting

# Environment variables
REDIS_HOST = os.getenv('REDIS_HOST', 'redis')
DB_HOST = os.getenv('DB_HOST', 'clickhouse-server')
DB_PORT = int(os.getenv('DB_PORT', '8123'))
ALERT_WEBHOOK_URL = os.getenv('SLACK_WEBHOOK_URL')
ALERT_THRESHOLD = int(os.getenv('ALERT_THRESHOLD', '5000'))
ALERT_COOLDOWN_MINUTES = int(os.getenv('ALERT_COOLDOWN_MINUTES', '30'))

last_alert_times = {}  # Keep track of last alert time per key

# Create a single global ClickHouse client instance
client = clickhouse_connect.get_client(
    host=DB_HOST,
    port=DB_PORT,
    username='default',
    password='pass'

)

# -----------------------------------
# Database initialization
# -----------------------------------
def init_db():
    # Use global client
    client.command("CREATE DATABASE IF NOT EXISTS monitor")

    client.command("""
        CREATE TABLE IF NOT EXISTS monitor.metrics (
            timestamp DateTime,
            `key` String,
            length UInt32
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMM(timestamp)
        ORDER BY (key, timestamp)
    """)
    print("ClickHouse database and table initialized", flush=True)


# -----------------------------------
# Send alert to Slack
# -----------------------------------
def send_alert(message):
    if ALERT_WEBHOOK_URL:
        try:
            requests.post(ALERT_WEBHOOK_URL, json={"text": message})
            print(f"Sent alert: {message}", flush=True)
        except Exception as e:
            print(f"Failed to send alert: {e}", flush=True)
    else:
        print(f"ALERT: {message}", flush=True)


# -----------------------------------
# Collector function
# -----------------------------------
def collector():
    print("Collector thread started", flush=True)
    init_db()

    first_run = True

    while True:
        try:
            print(f"Connecting to Redis at {REDIS_HOST}:6379...", flush=True)
            r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
            r.ping()
            print("Redis connected successfully", flush=True)

            all_keys = r.keys('*')
            print(f"Found {len(all_keys)} total keys in Redis", flush=True)

            list_keys = []
            for k in all_keys:
                try:
                    if r.type(k) == 'list':
                        list_keys.append(k)
                except Exception as e:
                    print(f"Error checking type for key {k}: {e}", flush=True)

            print(f"Found {len(list_keys)} list keys: {list_keys}", flush=True)

            if list_keys:
                timestamp = datetime.now()
                batch = []

                for key in list_keys:
                    try:
                        length = r.llen(key)
                        batch.append((timestamp, key, length))
                        print(f"Prepared for insert: {key} = {length} at {timestamp}", flush=True)

                        # Alerting logic
                        if length > ALERT_THRESHOLD:
                            last_time = last_alert_times.get(key)
                            now = datetime.now()
                            if (not last_time) or ((now - last_time).total_seconds() > ALERT_COOLDOWN_MINUTES * 60):
                                send_alert(f"🚨 Queue `{key}` length = {length} exceeded threshold {ALERT_THRESHOLD}")
                                last_alert_times[key] = now
                    except Exception as e:
                        print(f"Error preparing data for key {key}: {e}", flush=True)

                if batch:
                    client.insert('monitor.metrics', batch)
                    print(f"Inserted {len(batch)} records into ClickHouse", flush=True)
                else:
                    print("No data to insert", flush=True)
            else:
                print("No list keys found to insert", flush=True)

        except redis.ConnectionError as e:
            print(f"Redis connection error: {e}", flush=True)
        except Exception as e:
            print(f"Unexpected collector error: {e}", flush=True)
            import traceback
            traceback.print_exc()

        wait_time = 30 if first_run else 300
        first_run = False
        print(f"Waiting {wait_time} seconds before next collection...", flush=True)
        time.sleep(wait_time)


# -----------------------------------
# Start global collector thread (once)
# -----------------------------------
if "collector_thread" not in st.session_state:
    print("Starting collector thread...", flush=True)
    st.session_state.collector_thread = True
    thread = threading.Thread(target=collector, daemon=True)
    thread.start()
    print("Collector thread started", flush=True)


# -----------------------------------
# Helper: Get Redis list keys sorted by length (returns both key & length)
# -----------------------------------
def get_redis_lists_sorted_by_length(redis_host):
    r = redis.Redis(host=redis_host, port=6379, decode_responses=True)
    all_keys = r.keys('*')
    list_keys_with_length = []
    for k in all_keys:
        try:
            if r.type(k) == 'list':
                length = r.llen(k)
                list_keys_with_length.append((k, length))
        except Exception as e:
            print(f"Error getting length for key {k}: {e}", flush=True)
    list_keys_with_length.sort(key=lambda x: x[1], reverse=True)
    return list_keys_with_length


# -----------------------------------
# Fetch data from ClickHouse
# -----------------------------------
def fetch_data(selected, start_datetime, end_datetime):
    if not selected:
        return pd.DataFrame()

    placeholders = ','.join([f"'{k}'" for k in selected])  # Safe if keys are trusted

    query = f"""
        SELECT timestamp, `key`, length
        FROM monitor.metrics
        WHERE key IN ({placeholders})
          AND timestamp BETWEEN '{start_datetime.strftime('%Y-%m-%d %H:%M:%S')}'
                            AND '{end_datetime.strftime('%Y-%m-%d %H:%M:%S')}'
        ORDER BY timestamp
    """
    df = client.query_df(query)
    return df


# -----------------------------------
# Streamlit UI
# -----------------------------------
st.title("Redis Monitor")

try:
    keys_with_lengths = get_redis_lists_sorted_by_length(REDIS_HOST)
    keys = [k for k, _ in keys_with_lengths]
    display_labels = [f"{k} ({l:,})" for k, l in keys_with_lengths]
except Exception as e:
    st.error(f"Failed to get Redis keys: {e}")
    keys, display_labels = [], []

try:
    # test connection, already have client globally
    client.query("SELECT 1")
except Exception:
    st.error("Waiting for database...")
    time.sleep(2)
    st.experimental_rerun()

with st.sidebar:
    st.header("Settings")
    selected_labels = st.multiselect(
        "Select lists",
        options=display_labels,
        default=display_labels[:5] if len(display_labels) > 5 else display_labels
    )
    selected = [keys_with_lengths[display_labels.index(label)][0] for label in selected_labels]

# Get min/max timestamp from ClickHouse
result = client.query("SELECT min(timestamp), max(timestamp) FROM monitor.metrics").result_set
if result and result[0][0] is not None:
    min_date, max_date = result[0]
    col1, col2 = st.columns(2)
    with col1:
        start_date = st.date_input("Start Date", value=min_date.date())
        start_time = st.time_input("Start Time", value=min_date.time())
    with col2:
        end_date = st.date_input("End Date", value=max_date.date())
        end_time = st.time_input("End Time", value=max_date.time())
    start_datetime = datetime.combine(start_date, start_time)
    end_datetime = datetime.combine(end_date, end_time)
else:
    st.warning("No historical data yet")
    start_datetime = datetime.now()
    end_datetime = datetime.now()

if keys and selected:
    df = fetch_data(selected, start_datetime, end_datetime)
    if not df.empty:
        df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
        # Adjust timezone if needed (example: +3h)
        df['timestamp'] = df['timestamp'] + pd.Timedelta(hours=3)
        pivot = df.pivot_table(index='timestamp', columns='key', values='length', aggfunc='mean', fill_value=0)
        st.line_chart(pivot, height=500, x_label="time", y_label="queue length")
    else:
        st.warning("No data found. Collector runs every 5 minutes.")

elif not keys:
    st.info("No data yet.")
else:
    st.info("Select keys from the sidebar")
