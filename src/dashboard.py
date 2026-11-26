import pandas as pd
import streamlit as st

from src.db import get_connection

TIME_WINDOWS = {
    "Last 5 minutes": 5,
    "Last 15 minutes": 15,
    "Last hour": 60,
}
REFRESH_INTERVAL = "5s"


def run_query(query, params=None):
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(query, params)
            columns = [column.name for column in cursor.description]
            rows = cursor.fetchall()
    finally:
        connection.close()
    return pd.DataFrame(rows, columns=columns)


def load_customer_ids():
    data = run_query("SELECT DISTINCT customer_id FROM heartbeats ORDER BY customer_id")
    return data["customer_id"].tolist()


def load_readings(minutes, customer_id):
    return run_query(
        """
        SELECT customer_id, timestamp, heart_rate
        FROM heartbeats
        WHERE timestamp >= NOW() - make_interval(mins => %s)
          AND (%s IS NULL OR customer_id = %s)
        ORDER BY timestamp
        """,
        (minutes, customer_id, customer_id),
    )


@st.fragment(run_every=REFRESH_INTERVAL)
def render_dashboard(minutes, customer_id):
    readings = load_readings(minutes, customer_id)
    if readings.empty:
        st.info("No readings in this time window yet. Is the producer running?")
        return

    columns = st.columns(4)
    columns[0].metric("Readings", len(readings))
    columns[1].metric("Customers", readings["customer_id"].nunique())
    columns[2].metric("Average heart rate", f"{readings['heart_rate'].mean():.1f} bpm")
    columns[3].metric("Max heart rate", f"{readings['heart_rate'].max()} bpm")

    readings["customer"] = "Customer " + readings["customer_id"].astype(str)
    st.subheader("Heart rate over time")
    st.line_chart(readings, x="timestamp", y="heart_rate", color="customer")

    latest = readings.sort_values("timestamp").groupby("customer_id").tail(1)
    st.subheader("Latest reading per customer")
    st.dataframe(
        latest[["customer_id", "timestamp", "heart_rate"]],
        hide_index=True,
    )


st.set_page_config(page_title="Heart Beat Monitor", layout="wide")
st.title("Real-Time Customer Heart Beat Monitor")

window_label = st.sidebar.selectbox("Time window", list(TIME_WINDOWS))
customer_choice = st.sidebar.selectbox("Customer", ["All"] + load_customer_ids())
selected_customer = None if customer_choice == "All" else customer_choice

render_dashboard(TIME_WINDOWS[window_label], selected_customer)