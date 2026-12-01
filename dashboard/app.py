from pathlib import Path
import sqlite3
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent

MR2_FILE = ROOT / "hadoop" / "mr2" / "mr2-historical-profiles" / "mr2-profiles.tsv"
TRAIN_JAN = ROOT / "data" / "processed" / "train" / "january" / "yellow_tripdata_2025-01.csv"
TRAIN_FEB = ROOT / "data" / "processed" / "train" / "february" / "yellow_tripdata_2025-02.csv"
MARCH_FILE = ROOT / "data" / "processed" / "test" / "march" / "march_replay.csv"
STATE_DB = ROOT / "kafka" / "streaming" / "engine" / "test_runtime" / "consumer_runtime.db"

st.set_page_config(page_title="P04 | Big Data Monitoring", page_icon="🚕", layout="wide")

st.markdown("""
<style>
.block-container {padding-top:1.3rem;}
[data-testid="stMetric"] {
    background:rgba(128,128,128,.08);
    padding:14px;
    border-radius:12px;
}
h1,h2,h3 {font-weight:650;}
</style>
""", unsafe_allow_html=True)


# ============================================================
# DATA LOADERS
# ============================================================

@st.cache_data
def load_profiles():
    if not MR2_FILE.exists():
        return pd.DataFrame()

    df = pd.read_csv(MR2_FILE, sep="\t", header=None)

    profile_names = [
        "PULocationID",
        "DayOfWeek",
        "Hour",
        "TotalTrips",
        "CalendarOccurrences",
        "ExpectedDemand",
        "TotalDuration",
        "AverageDuration",
        "TotalDistance",
        "AverageDistance",
    ]

    df.columns = profile_names[:df.shape[1]]
    return df


@st.cache_data
def load_csv(path):
    if not path.exists():
        return pd.DataFrame()

    try:
        return pd.read_csv(path, low_memory=False)
    except Exception as exc:
        return pd.DataFrame()


def readonly_connection():
    if not STATE_DB.exists():
        return None

    uri = f"file:{STATE_DB.as_posix()}?mode=ro"
    return sqlite3.connect(uri, uri=True, timeout=5)


def table_exists(conn, table):
    result = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table,)
    ).fetchone()
    return result is not None


def get_columns(conn, table):
    if not table_exists(conn, table):
        return []
    return [row[1] for row in conn.execute(f'PRAGMA table_info("{table}")')]


@st.cache_data(ttl=10)
def load_runtime_alerts():
    """Read runtime alerts from SQLite in read-only mode."""
    conn = readonly_connection()

    if conn is None:
        return pd.DataFrame(), "Runtime database not found"

    try:
        if not table_exists(conn, "alerts"):
            return pd.DataFrame(), "Alerts table not found"

        alert_columns = get_columns(conn, "alerts")
        if not alert_columns:
            return pd.DataFrame(), "Alerts table has no columns"

        if table_exists(conn, "observations") and "observation_id" in alert_columns:
            obs_columns = get_columns(conn, "observations")

            context_columns = [
                "run_id", "pu_location_id", "window_date",
                "day_of_week", "window_hour", "window_start",
                "window_end", "count"
            ]

            available = [c for c in context_columns if c in obs_columns]

            selections = ", ".join(
                [f'o."{c}" AS "observation_{c}"' for c in available]
            )

            if available:
                query = (
                    "SELECT a.*, " + selections +
                    " FROM alerts a LEFT JOIN observations o "
                    "ON a.observation_id = o.observation_id"
                )
            else:
                query = "SELECT a.* FROM alerts a"
        else:
            query = "SELECT a.* FROM alerts a"

        df = pd.read_sql_query(query, conn)
        return df, "OK"

    except Exception as exc:
        return pd.DataFrame(), f"SQLite read error: {exc}"

    finally:
        conn.close()


@st.cache_data(ttl=10)
def load_runtime_summary():
    conn = readonly_connection()

    if conn is None:
        return {}, "Runtime database not found"

    result = {}

    try:
        table_names = [
            row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        ]

        for table in [
            "replay_metadata",
            "observations",
            "active_windows",
            "late_events",
            "alerts",
        ]:
            if table in table_names:
                result[table] = conn.execute(
                    f'SELECT COUNT(*) FROM "{table}"'
                ).fetchone()[0]

        if "replay_metadata" in table_names:
            result["runs"] = pd.read_sql_query(
                "SELECT * FROM replay_metadata ORDER BY rowid DESC LIMIT 50",
                conn
            )

        return result, "OK"

    except Exception as exc:
        return result, f"SQLite read error: {exc}"

    finally:
        conn.close()


# ============================================================
# LOAD DATA
# ============================================================

profiles = load_profiles()
jan = load_csv(TRAIN_JAN)
feb = load_csv(TRAIN_FEB)
march = load_csv(MARCH_FILE)

pages = [
    "Overview",
    "Historical Demand",
    "Streaming Monitoring",
    "Alert Monitoring",
    "Technical Pipeline",
]

page = st.sidebar.radio("Navigation", pages)

st.sidebar.markdown("---")
st.sidebar.caption("P04 • Lambda Architecture")
st.sidebar.caption("TRAIN: January + February 2025")
st.sidebar.caption("TEST/REPLAY: March 2025")
st.sidebar.caption("March is never used for historical profiles.")

st.title("🚕 P04 — Big Data Monitoring")
st.caption("NYC Yellow Taxi • Lambda Architecture • Historical + Streaming Analysis")


# ============================================================
# OVERVIEW
# ============================================================

if page == "Overview":

    st.subheader("Project Overview")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("MR2 Profiles", f"{len(profiles):,}")
    c2.metric("January TRAIN rows", f"{len(jan):,}")
    c3.metric("February TRAIN rows", f"{len(feb):,}")
    c4.metric("March TEST rows", f"{len(march):,}")

    st.markdown("### Architecture Status")

    components = [
        ("Historical Dataset — January", TRAIN_JAN.exists()),
        ("Historical Dataset — February", TRAIN_FEB.exists()),
        ("March Replay Dataset", MARCH_FILE.exists()),
        ("MR2 Historical Profiles", MR2_FILE.exists()),
        ("Kafka Producer Folder", (ROOT/"kafka"/"producer").exists()),
        ("Kafka Consumer Folder", (ROOT/"kafka"/"consumer").exists()),
        ("Streaming Engine", (ROOT/"kafka"/"streaming"/"engine").exists()),
        ("Alert Engine", (ROOT/"kafka"/"alert-engine").exists()),
        ("Runtime SQLite", STATE_DB.exists()),
    ]

    status_df = pd.DataFrame(components, columns=["Component", "Available"])
    status_df["Status"] = status_df["Available"].map({
        True: "AVAILABLE",
        False: "MISSING"
    })

    st.dataframe(
        status_df[["Component", "Status"]],
        use_container_width=True,
        hide_index=True
    )

    st.markdown("### Data Separation")

    col1, col2 = st.columns(2)

    with col1:
        st.success("TRAIN — January + February 2025")
        st.write("Used to build historical demand profiles (MR1/MR2).")

    with col2:
        st.warning("TEST / REPLAY — March 2025")
        st.write("Used for streaming replay and monitoring. Never included in historical training.")

    st.markdown("### Dataset Availability")

    st.bar_chart(pd.DataFrame({
        "Rows": [len(jan), len(feb), len(march)]
    }, index=["January TRAIN", "February TRAIN", "March TEST"]))


# ============================================================
# HISTORICAL DEMAND
# ============================================================

elif page == "Historical Demand":

    st.subheader("Historical Demand — MR2 Profiles")

    if profiles.empty:
        st.error("MR2 profile file not found or empty.")

    else:
        st.metric("Total historical profile records", f"{len(profiles):,}")

        view = profiles.copy()

        if "PULocationID" in view.columns:
            locations = sorted(
                view["PULocationID"].dropna().unique().tolist()
            )
            selected_locations = st.multiselect(
                "Pickup Location IDs",
                locations
            )

            if selected_locations:
                view = view[view["PULocationID"].isin(selected_locations)]

        if "Hour" in view.columns:
            hours = sorted(view["Hour"].dropna().unique().tolist())
            selected_hours = st.multiselect("Hours", hours)

            if selected_hours:
                view = view[view["Hour"].isin(selected_hours)]

        if "DayOfWeek" in view.columns:
            days = sorted(view["DayOfWeek"].dropna().unique().tolist())
            selected_days = st.multiselect("Day of week", days)

            if selected_days:
                view = view[view["DayOfWeek"].isin(selected_days)]

        st.markdown("#### Historical profile data")
        st.dataframe(view.head(5000), use_container_width=True, height=400)

        metric_columns = [
            c for c in view.select_dtypes(include="number").columns
            if c not in ["PULocationID", "DayOfWeek", "Hour"]
        ]

        if metric_columns:

            metric = st.selectbox(
                "Select historical metric",
                metric_columns
            )

            st.markdown(f"#### Hourly average — {metric}")

            if "Hour" in view.columns:
                hourly_profile = (
                    view.groupby("Hour")[metric]
                    .mean()
                    .sort_index()
                )
                st.line_chart(hourly_profile)

            if "PULocationID" in view.columns:
                st.markdown(f"#### Top pickup locations — {metric}")

                loc_summary = (
                    view.groupby("PULocationID")[metric]
                    .mean()
                    .sort_values(ascending=False)
                    .head(20)
                )

                st.bar_chart(loc_summary)

        st.download_button(
            "Download filtered profiles",
            data=view.to_csv(index=False, sep="\t"),
            file_name="mr2_profiles_filtered.tsv",
            mime="text/tab-separated-values"
        )


# ============================================================
# STREAMING MONITORING
# ============================================================

elif page == "Streaming Monitoring":

    st.subheader("Streaming Monitoring — March Replay / Runtime")

    runtime, runtime_status = load_runtime_summary()

    if runtime_status == "OK":

        k1, k2, k3, k4 = st.columns(4)

        k1.metric("Runtime Observations", f"{runtime.get('observations', 0):,}")
        k2.metric("Active Windows", f"{runtime.get('active_windows', 0):,}")
        k3.metric("Late Events", f"{runtime.get('late_events', 0):,}")
        k4.metric("Persisted Alerts", f"{runtime.get('alerts', 0):,}")

        st.markdown("### Runtime Database Status")
        st.success("Runtime database read successfully — READ ONLY mode.")

    else:
        st.warning(runtime_status)

    st.markdown("### March Replay Dataset")

    if march.empty:
        st.warning("March replay CSV not found.")

    else:
        st.metric("March replay records available", f"{len(march):,}")

        st.write("Dataset preview")
        st.dataframe(march.head(100), use_container_width=True)

        numeric_cols = march.select_dtypes(include="number").columns.tolist()

        if numeric_cols:
            selected_metric = st.selectbox(
                "Numeric metric",
                numeric_cols
            )

            st.markdown("#### Metric distribution")
            distribution = march[selected_metric].value_counts().sort_index().head(50)
            st.bar_chart(distribution)

        date_candidates = [
            c for c in march.columns
            if any(x in c.lower() for x in ["date", "time", "pickup"])
        ]

        if date_candidates:
            date_col = st.selectbox("Potential time column", date_candidates)

            parsed = pd.to_datetime(march[date_col], errors="coerce")
            valid = parsed.dropna()

            if len(valid):
                st.markdown("#### Time range")
                st.write(f"Valid datetime values: {len(valid):,}")
                st.write(f"Minimum: {valid.min()}")
                st.write(f"Maximum: {valid.max()}")

        st.markdown("#### Replay file")
        st.caption(str(MARCH_FILE))

    if runtime.get("runs") is not None:
        st.markdown("### Recent Runtime Runs")
        st.dataframe(runtime["runs"], use_container_width=True, hide_index=True)


# ============================================================
# ALERT MONITORING — SQLITE
# ============================================================

elif page == "Alert Monitoring":

    st.subheader("Alert Monitoring — SQLite Runtime")

    alerts, alert_status = load_runtime_alerts()
    runtime, runtime_status = load_runtime_summary()

    if alert_status != "OK":
        st.error(alert_status)

    elif alerts.empty:
        st.info(
            "No alerts are currently persisted in the runtime database. "
            "The Alert Engine has been validated in an isolated test, "
            "but no runtime alert records are available yet."
        )

        a, b, c = st.columns(3)
        a.metric("NORMAL", 0)
        b.metric("HIGH DEMAND", 0)
        c.metric("INSUFFICIENT REFERENCE", 0)

    else:

        # Normalize status text
        if "status" in alerts.columns:
            alerts["status"] = alerts["status"].astype(str)

        status_counts = alerts["status"].value_counts()

        normal_count = int(status_counts.get("NORMAL", 0))
        high_count = int(status_counts.get("HIGH DEMAND", 0))
        insufficient_count = int(status_counts.get("INSUFFICIENT REFERENCE", 0))

        total_alerts = len(alerts)

        c1, c2, c3, c4 = st.columns(4)

        c1.metric("Total Alerts", f"{total_alerts:,}")
        c2.metric("HIGH DEMAND", f"{high_count:,}")
        c3.metric("NORMAL", f"{normal_count:,}")
        c4.metric("INSUFFICIENT REFERENCE", f"{insufficient_count:,}")

        st.markdown("### Alert Status Distribution")
        st.bar_chart(status_counts)

        # Filters
        filtered = alerts.copy()

        st.markdown("### Alert Filters")

        if "status" in filtered.columns:
            statuses = sorted(filtered["status"].dropna().unique().tolist())

            selected_status = st.selectbox(
                "Status filter",
                ["ALL"] + statuses
            )

            if selected_status != "ALL":
                filtered = filtered[filtered["status"] == selected_status]

        run_column = "observation_run_id"

        if run_column in filtered.columns:
            runs = sorted(filtered[run_column].dropna().unique().tolist())

            selected_run = st.selectbox(
                "Run filter",
                ["ALL"] + runs
            )

            if selected_run != "ALL":
                filtered = filtered[filtered[run_column] == selected_run]

        st.markdown("### Persisted Alert Records")
        st.caption(f"Displaying {len(filtered):,} records")

        st.dataframe(
            filtered,
            use_container_width=True,
            height=500,
            hide_index=True
        )

        st.download_button(
            "Download alerts as CSV",
            data=filtered.to_csv(index=False),
            file_name="p04_runtime_alerts.csv",
            mime="text/csv"
        )

    st.markdown("### Alert Categories")
    st.write("- **NORMAL** — Observed demand within the historical reference threshold.")
    st.write("- **HIGH DEMAND** — Observed demand exceeds the configured threshold.")
    st.write("- **INSUFFICIENT REFERENCE** — No usable historical baseline is available.")


# ============================================================
# TECHNICAL PIPELINE
# ============================================================

elif page == "Technical Pipeline":

    st.subheader("Technical Pipeline Monitoring")

    paths = {
        "Data — Raw": ROOT/"data"/"raw",
        "Data — Processed": ROOT/"data"/"processed",
        "MR1": ROOT/"hadoop"/"mr1",
        "MR2": ROOT/"hadoop"/"mr2",
        "Kafka Producer": ROOT/"kafka"/"producer",
        "Kafka Consumer": ROOT/"kafka"/"consumer",
        "Streaming Engine": ROOT/"kafka"/"streaming",
        "Alert Engine": ROOT/"kafka"/"alert-engine",
        "Logs": ROOT/"logs",
    }

    rows = []

    for name, path in paths.items():
        exists = path.exists()
        count = len(list(path.rglob("*"))) if exists and path.is_dir() else 0

        rows.append({
            "Pipeline Component": name,
            "Exists": exists,
            "Files/Entries": count,
            "Path": str(path)
        })

    st.dataframe(
        pd.DataFrame(rows),
        use_container_width=True,
        hide_index=True
    )

    st.markdown("### Data Files")

    data_roots = [ROOT/"data", ROOT/"hadoop"]
    files = []

    for base in data_roots:
        if base.exists():
            for f in base.rglob("*"):
                if f.is_file():
                    files.append({
                        "File": str(f.relative_to(ROOT)),
                        "Size (MB)": round(f.stat().st_size/(1024*1024), 3)
                    })

    if files:
        st.dataframe(
            pd.DataFrame(files),
            use_container_width=True,
            height=400,
            hide_index=True
        )

    st.markdown("### Runtime Database — Read-only Status")

    if STATE_DB.exists():

        st.success("Runtime database detected. Dashboard access is READ ONLY.")

        runtime, runtime_status = load_runtime_summary()

        if runtime_status == "OK":

            d1, d2, d3, d4 = st.columns(4)

            d1.metric("Runs", f"{runtime.get('replay_metadata', 0):,}")
            d2.metric("Observations", f"{runtime.get('observations', 0):,}")
            d3.metric("Late Events", f"{runtime.get('late_events', 0):,}")
            d4.metric("Alerts", f"{runtime.get('alerts', 0):,}")

            if runtime.get("runs") is not None:
                st.markdown("#### Replay Run History")
                st.dataframe(
                    runtime["runs"],
                    use_container_width=True,
                    hide_index=True
                )

    else:
        st.info("Runtime database not found at expected path.")


# ============================================================
# FOOTER
# ============================================================

st.markdown("---")
st.caption(
    "P04 Big Data Project • Historical TRAIN is isolated from March TEST/REPLAY."
)
