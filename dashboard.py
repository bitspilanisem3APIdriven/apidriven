
import streamlit as st
import pandas as pd
import requests

from api_client import (
    get_flows,
    get_deployments,
    get_flow_runs,
    get_task_runs,
    get_logs
)

st.set_page_config(
    page_title="Solar Power Analytics",
    page_icon="☀️",
    layout="wide"
)

st.title("☀️ Solar Power Analytics")
st.caption("API-Driven Cloud Native Solutions | BITS Pilani")

st.sidebar.header("Pipeline Monitoring")
st.sidebar.success("Prefect Cloud API Integration")
st.sidebar.button("Refresh Dashboard")

apis = {
    "Flows": get_flows,
    "Deployments": get_deployments,
    "Flow Runs": get_flow_runs,
    "Task Runs": get_task_runs,
    "Logs": get_logs
}

results = {}
status_codes = {}

for name, function in apis.items():
    try:
        response = function()
        status_codes[name] = response.status_code

        response.raise_for_status()
        results[name] = response.json()

    except requests.RequestException as error:
        results[name] = []
        st.error(f"{name}: {error}")

flows = results["Flows"]
deployments = results["Deployments"]
flow_runs = results["Flow Runs"]
task_runs = results["Task Runs"]
logs = results["Logs"]

st.header("Pipeline Overview")

col1, col2, col3, col4, col5 = st.columns(5)

col1.metric("Retrieved Flows", len(flows))
col2.metric("Deployments", len(deployments))
col3.metric("Recent Flow Runs", len(flow_runs))
col4.metric("Recent Task Runs", len(task_runs))
col5.metric("Recent Logs", len(logs))

st.divider()

st.header("API Health Status")

status_df = pd.DataFrame([
    {
        "API": name,
        "HTTP Method": "POST",
        "Status Code": status_codes.get(name, "Unavailable"),
        "Result": (
            "Passed" if status_codes.get(name) == 200
            else "Failed"
        )
    }
    for name in apis
])

st.dataframe(
    status_df,
    use_container_width=True,
    hide_index=True
)

st.divider()

tabs = st.tabs([
    "Flows",
    "Deployments",
    "Flow Runs",
    "Task Runs",
    "Activity Logs"
])

display_config = [
    (
        "Flows",
        flows,
        ["id", "name", "created", "updated"]
    ),
    (
        "Deployments",
        deployments,
        ["id", "name", "flow_id", "schedules", "paused"]
    ),
    (
        "Flow Runs",
        flow_runs,
        [
            "id", "name", "state_type",
            "start_time", "end_time", "total_run_time"
        ]
    ),
    (
        "Task Runs",
        task_runs,
        [
            "id", "name", "state_type",
            "start_time", "end_time", "total_run_time"
        ]
    ),
    (
        "Activity Logs",
        logs,
        ["timestamp", "name", "level", "message"]
    )
]

for tab, config in zip(tabs, display_config):

    title, data, columns = config

    with tab:
        st.subheader(title)

        if data:
            df = pd.DataFrame(data)

            available_columns = [
                column for column in columns
                if column in df.columns
            ]

            st.dataframe(
                df[available_columns],
                use_container_width=True,
                hide_index=True
            )

            with st.expander("View Raw API Response"):
                st.json(data)

        else:
            st.info("No records available.")

st.divider()

st.caption(
    "Application details retrieved using Prefect Cloud REST APIs."
)
