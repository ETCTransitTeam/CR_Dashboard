
import os
import re
import sys
import datetime
import html
import traceback
from pathlib import Path
from urllib.parse import quote_plus
import numpy as np
import pandas as pd
import streamlit as st
import snowflake.connector
import tempfile
from automated_refresh_flow_new import (
    fetch_and_process_data,
    PROJECTS,
    get_frontend_time_period_columns,
    refresh_projects,
    ensure_project_configs_elvis_project_name_column,
    ensure_project_configs_rail_station_goals_column,
    cats_rail_partner,
    embedded_rail_enabled,
    rail_station_goals_enabled,
    rail_cr_sheet_status,
    REQUIRED_RAIL_CR_SHEETS,
    CATS_RAIL_TABLE_PREFIX,
    ensure_project_configs_sat_sun_goals_column,
    sat_sun_goals_enabled,
    weekend_day_split_status,
    SAT_SUN_TABLE_PREFIXES,
)
from automated_sync_flow_utils import (
    check_all_characters_present,
    clean_string,
    get_period_field_names,
    row_diff_value,
    sum_diff_column,
)
from utils import (
    create_csv,
    download_csv,
    render_styled_dataframe,
    apply_blank_pct_styling,
    format_refusal_blanks_dataframe,
    validate_filename,
    validate_kingelvis_sheet,
    validate_cr_sheets,
    validate_details_sheets,
    upload_file_to_s3,
    list_s3_files,
    read_data_dictionary_from_s3,
    load_demographic_setup_from_s3,
    save_demographic_setup_to_s3,
    fetch_table_columns,
    build_group_option_column_maps,
    demographic_display_key_for_group_name,
)
from authentication.auth import get_projects,get_frontend_projects,filter_frontend_projects,clear_projects_cache,clear_landing_stats_cache,warm_landing_stats,enforce_client_project_session,register_page,login,logout,is_authenticated,forgot_password,reset_password,activate_account,change_password,send_change_password_email,change_password_form,create_new_user_page,staff_signup_page,is_super_admin,can_use_client_view_switch,is_client_view,can_access_survey_assignment_manager,accounts_management_page,create_accounts_page,password_update_page,client_signup_page,app_public_url,client_project_select_page,admin_portal_select_page,portal_select_page,od_project_select_page,allowed_portals,od_role_to_rcd_role,PORTAL_REVIEW_CYCLE
from authentication.sync_history_page import sync_history_page
from cs_survey_pages import (
    CS_REVIEW_MENU_LABEL,
    CS_SETUP_MENU_LABEL,
    get_cs_config_cached,
    project_has_cs_review,
    render_cs_review_page,
    render_cs_setup_page,
)
from dotenv import load_dotenv
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
import plotly.express as px


def cols_with_cr_sort(df, wanted_cols):
    """Keep display columns plus CR SORT (used for order, hidden in the grid).

    Station id and name stay on the direction table when the project has them,
    so rail rows can be paired with the station total.
    """
    cols = [c for c in wanted_cols if c in getattr(df, "columns", [])]
    if not hasattr(df, "columns"):
        return cols
    for extra in ("STATION_ID", "STATION_NAME"):
        if extra not in getattr(df, "columns", []) or extra in cols:
            continue
        if extra == "STATION_NAME" and "STATION_ID" in cols:
            cols.insert(cols.index("STATION_ID") + 1, extra)
        elif "ROUTE_SURVEYED" in cols:
            cols.insert(cols.index("ROUTE_SURVEYED") + 1, extra)
        else:
            cols.append(extra)
    if "SORT" in df.columns and "SORT" not in cols:
        cols.append("SORT")
    return cols


_DIRECTION_EXPORT_ID_COLUMNS = (
    "ROUTE_SURVEYEDCode",
    "ROUTE_SURVEYED",
    "STATION_ID",
    "STATION_NAME",
    "Day",
    "DAY",
)
_DIRECTION_EXPORT_METRICS = ("Goal", "Collect", "Remain")
_DIRECTION_EXPORT_PERIOD = re.compile(r"^\((\d+)\) (Goal|Collect|Remain)$")


def direction_comparison_export_frame(df):
    """Reorder a direction or station comparison for the CR download.

    Identity columns stay first. Time periods are then grouped as Goal, Collected,
    Remaining. SORT sets the row order and is left out of the file. The on-screen
    table order is unchanged.
    """
    if not isinstance(df, pd.DataFrame):
        return pd.DataFrame()
    work = df.copy()
    if "SORT" in work.columns:
        work["SORT"] = pd.to_numeric(work["SORT"], errors="coerce")
        work = work.sort_values(["SORT"], kind="mergesort", na_position="last")
        work = work.drop(columns=["SORT"])
    id_cols = [c for c in _DIRECTION_EXPORT_ID_COLUMNS if c in work.columns]
    grouped = {metric: [] for metric in _DIRECTION_EXPORT_METRICS}
    for col in work.columns:
        match = _DIRECTION_EXPORT_PERIOD.match(str(col))
        if match:
            grouped[match.group(2)].append((int(match.group(1)), col))
    metric_cols = []
    for metric in _DIRECTION_EXPORT_METRICS:
        metric_cols.extend(col for _, col in sorted(grouped[metric], key=lambda item: item[0]))
    ordered = id_cols + metric_cols
    if not ordered:
        ordered = list(work.columns)
    return work.loc[:, ordered].reset_index(drop=True)


_CR_PERIOD_COLUMN = re.compile(r"^\((\d+)\) (Goal|Collect|Remain)$")
_CR_DIRECTION_CODE_SUFFIXES = {"00", "01", "02", "03"}
_CR_DIRECTION_LABEL = re.compile(
    r"\s*[-–]\s*(INBOUND|OUTBOUND|EAST|WEST|NORTH|SOUTH|CLOCKWISE|COUNTERCLOCKWISE)\s*$",
    re.IGNORECASE,
)
_CR_TOTAL_COLUMNS = ("(Total) Goal", "(Total) Collected", "(Total) Remaining")
_CR_IDENTITY_COLUMNS = (
    "ROUTE_SURVEYEDCode",
    "ROUTE_SURVEYED",
    "STATION_ID",
    "STATION_NAME",
    "Day",
    "DAY",
)


def _cr_base_route_code(code):
    """Drop a directional suffix so inbound and outbound share one route total."""
    text = "" if pd.isna(code) else str(code).strip()
    parts = text.split("_")
    if len(parts) > 1 and parts[-1] in _CR_DIRECTION_CODE_SUFFIXES:
        return "_".join(parts[:-1])
    return text


def _cr_label_key(value):
    return re.sub(r"[^a-z0-9]+", "", "" if pd.isna(value) else str(value).lower())


def _cr_route_name_without_direction(name):
    return _CR_DIRECTION_LABEL.sub("", "" if pd.isna(name) else str(name)).strip()


def _cr_split_station_label(label):
    """Split 'Route Name: Station Name' into the route and the station."""
    text = "" if pd.isna(label) else str(label).strip()
    if ":" in text:
        route_name, station_name = text.rsplit(":", 1)
        return route_name.strip(), station_name.strip()
    return "", text


def _cr_day_column(df):
    if not isinstance(df, pd.DataFrame):
        return None
    for name in ("Day", "DAY"):
        if name in df.columns:
            return name
    return None


def _cr_period_numbers(columns):
    numbers = set()
    for column in columns:
        match = _CR_PERIOD_COLUMN.match(str(column))
        if match:
            numbers.add(int(match.group(1)))
    return sorted(numbers)


def _order_combined_cr_columns(df, total_identity):
    id_cols = [column for column in _CR_IDENTITY_COLUMNS if column in df.columns]
    extra = [
        column
        for column in df.columns
        if column not in id_cols
        and column not in total_identity
        and column not in _CR_TOTAL_COLUMNS
        and not _CR_PERIOD_COLUMN.match(str(column))
        and column != "SORT"
    ]
    metric_cols = []
    for metric in ("Goal", "Collect", "Remain"):
        for number in _cr_period_numbers(df.columns):
            name = f"({number}) {metric}"
            if name in df.columns:
                metric_cols.append(name)
    totals = [column for column in list(total_identity) + list(_CR_TOTAL_COLUMNS) if column in df.columns]
    ordered = id_cols + extra + metric_cols + totals
    leftover = [column for column in df.columns if column not in ordered and column != "SORT"]
    return df.loc[:, ordered + leftover]


def _route_total_frame(route_df):
    """Rename the existing route-level totals. Do not recompute them."""
    if not isinstance(route_df, pd.DataFrame) or route_df.empty:
        return pd.DataFrame()
    work = route_df.copy()
    if "SORT" in work.columns:
        work = work.drop(columns=["SORT"])
    rename = {
        "ROUTE_SURVEYEDCode": "SINGLE_ROUTE_SURVEYEDCode",
        "ROUTE_SURVEYED": "_route_level_name",
        "Route Level Goal": "(Total) Goal",
        "Station Level Goal": "(Total) Goal",
        "# of Surveys": "(Total) Collected",
        "Remaining": "(Total) Remaining",
    }
    work = work.rename(columns={old: new for old, new in rename.items() if old in work.columns})
    if "SINGLE_ROUTE_SURVEYEDCode" in work.columns:
        work["_join_code"] = work["SINGLE_ROUTE_SURVEYEDCode"].map(_cr_base_route_code)
    else:
        work["_join_code"] = ""
    day_col = _cr_day_column(work)
    if day_col:
        work["_join_day"] = work[day_col].map(lambda value: "" if pd.isna(value) else str(value).strip())
    else:
        work["_join_day"] = ""
    keep = [
        column
        for column in (
            "_join_code",
            "_join_day",
            "_route_level_name",
            "SINGLE_ROUTE_SURVEYEDCode",
            "(Total) Goal",
            "(Total) Collected",
            "(Total) Remaining",
        )
        if column in work.columns
    ]
    return work.loc[:, keep].reset_index(drop=True)


def _station_total_records(route_df):
    frame = _route_total_frame(route_df)
    records = []
    for row in frame.to_dict(orient="records"):
        route_name, station_name = _cr_split_station_label(row.get("_route_level_name", ""))
        row["_station_key"] = _cr_label_key(station_name)
        row["_whole_key"] = _cr_label_key(row.get("_route_level_name", ""))
        row["_route_key"] = _cr_label_key(route_name)
        records.append(row)
    return records


def _use_station_level_totals(direction_df, route_df):
    """Rail totals are one row per station. Bus totals are one row per route."""
    if not isinstance(direction_df, pd.DataFrame) or "STATION_NAME" not in direction_df.columns:
        return False
    records = _station_total_records(route_df)
    station_keys = {
        _cr_label_key(value)
        for value in direction_df["STATION_NAME"].tolist()
        if _cr_label_key(value)
    }
    if not records or not station_keys:
        return False
    for record in records:
        target = record["_station_key"] or record["_whole_key"]
        if target in station_keys:
            return True
    return False


def _match_station_record(direction_row, records):
    station_key = _cr_label_key(direction_row.get("STATION_NAME"))
    route_key = _cr_label_key(_cr_route_name_without_direction(direction_row.get("ROUTE_SURVEYED")))
    day = direction_row.get("_join_day", "")
    if not station_key:
        return None

    def station_ok(record):
        record_day = record.get("_join_day", "")
        if record_day and day and record_day != day:
            return False
        target = record["_station_key"] or record["_whole_key"]
        return bool(target) and station_key == target

    candidates = [record for record in records if station_ok(record)]
    if not candidates:
        return None
    if route_key:
        routed = [
            record
            for record in candidates
            if not record["_route_key"] or record["_route_key"] == route_key
        ]
        if routed:
            candidates = routed
    if len(candidates) == 1:
        return candidates[0]
    exact = [record for record in candidates if record["_route_key"] == route_key]
    if len(exact) == 1:
        return exact[0]
    return None


def combine_direction_and_route_level(direction_df, route_df):
    """Place route or station totals on each direction row.

    The totals are the numbers already stored on the route-level table. They are
    repeated on inbound and outbound so the pair can be read together. They are
    not a sum of the period columns.
    """
    if not isinstance(direction_df, pd.DataFrame):
        return pd.DataFrame()
    work = direction_df.copy()
    if "SORT" in work.columns:
        work["SORT"] = pd.to_numeric(work["SORT"], errors="coerce")
        work = work.sort_values(["SORT"], kind="mergesort", na_position="last")
        work = work.drop(columns=["SORT"])
    work = work.reset_index(drop=True)
    day_col = _cr_day_column(work)
    route_has_day = _cr_day_column(route_df) is not None
    if day_col and route_has_day:
        work["_join_day"] = work[day_col].map(lambda value: "" if pd.isna(value) else str(value).strip())
    else:
        work["_join_day"] = ""

    if _use_station_level_totals(work, route_df):
        records = _station_total_records(route_df)
        matched = []
        for row in work.to_dict(orient="records"):
            record = _match_station_record(row, records) or {}
            matched.append(
                {
                    "SINGLE_ROUTE_STATION": record.get("_route_level_name", pd.NA),
                    "(Total) Goal": record.get("(Total) Goal", pd.NA),
                    "(Total) Collected": record.get("(Total) Collected", pd.NA),
                    "(Total) Remaining": record.get("(Total) Remaining", pd.NA),
                }
            )
        combined = pd.concat([work, pd.DataFrame(matched)], axis=1)
        total_identity = ("SINGLE_ROUTE_STATION",)
    else:
        lookup = _route_total_frame(route_df)
        work["_join_code"] = (
            work["ROUTE_SURVEYEDCode"].map(_cr_base_route_code)
            if "ROUTE_SURVEYEDCode" in work.columns
            else ""
        )
        if not route_has_day:
            lookup = lookup.copy()
            if "_join_day" in lookup.columns:
                lookup["_join_day"] = ""
        if lookup.empty:
            for column in ("SINGLE_ROUTE_SURVEYEDCode", "SINGLE_ROUTE_SURVEYED", *_CR_TOTAL_COLUMNS):
                work[column] = pd.NA
            combined = work
        else:
            lookup = lookup.drop_duplicates(subset=["_join_code", "_join_day"], keep="first")
            lookup = lookup.rename(columns={"_route_level_name": "SINGLE_ROUTE_SURVEYED"})
            combined = work.merge(lookup, on=["_join_code", "_join_day"], how="left")
        total_identity = ("SINGLE_ROUTE_SURVEYEDCode", "SINGLE_ROUTE_SURVEYED")

    drop_cols = [column for column in ("_join_code", "_join_day") if column in combined.columns]
    if drop_cols:
        combined = combined.drop(columns=drop_cols)
    return _order_combined_cr_columns(combined, total_identity).reset_index(drop=True)


import plotly.graph_objects as go
import time
from utils import apply_lacmta_agency_filter
import boto3
from io import BytesIO, StringIO
from public_survey_tracker import render_public_survey_tracker_page, survey_tracker_setup_page
from sam.page import render_field_assignments_page

_RCD_ROOT = Path(__file__).resolve().parent / "REVIEW_CYCLE_DASHBOARD"
if str(_RCD_ROOT) not in sys.path:
    sys.path.insert(0, str(_RCD_ROOT))
from embed import render_review_cycle
from od_sync_lock import (
    release_sync_lock,
    sync_lock_busy,
    sync_lock_holder,
    try_acquire_sync_lock,
)

load_dotenv()
st.set_page_config(page_title="Completion REPORT DashBoard", layout='wide')
APP_CONFIG_SCHEMA = os.getenv("APP_CONFIG_SCHEMA", "APP_CONFIG").strip() or "APP_CONFIG"
# Unquoted Snowflake identifiers used in DDL (CREATE SCHEMA, etc.): letter or _, then letters/digits/_/$.
_SNOWFLAKE_UNQUOTED_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
# Single path segment for elvisheremap URLs, e.g. ac-transit25
_ELVIS_PROJECT_NAME_SLUG = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def _normalize_name_without_csv(value: str) -> str:
    text = (value or "").strip()
    if text.lower().endswith(".csv"):
        return text[:-4].strip()
    return text


def _normalize_required_xlsx(value: str) -> str:
    text = (value or "").strip()
    if not text:
        return ""

    lowered = text.lower()
    if lowered.endswith(".xlsx"):
        base = text[:-5].strip()
    elif lowered.endswith(".xls"):
        base = text[:-4].strip()
    elif lowered.endswith(".csv"):
        base = text[:-4].strip()
    else:
        base = text
    return f"{base}.xlsx" if base else ""


@st.cache_data(ttl=300, show_spinner=False)
def _cached_rail_cr_status(bucket, cr_key):
    """Cached S3 check for the rail goal sheets (avoids re-downloading the CR each rerun)."""
    return rail_cr_sheet_status(bucket, cr_key)


def _render_rail_cr_check(cr_key, ready_hint):
    """
    Show the Rail Station Goals CR check result. Never syncs.
    Returns True when all rail goal sheets are present.
    """
    with st.spinner("Checking the CR on S3 for rail goal sheets..."):
        status = _cached_rail_cr_status(os.getenv("bucket_name"), cr_key)
    if not status["file_found"]:
        st.error(
            f"Could not open the CR file `{cr_key or '(none)'}` on S3. "
            "Check the CR file name or upload it in File Management."
        )
        return False
    if status["missing"]:
        found = [s for s in REQUIRED_RAIL_CR_SHEETS if s not in status["missing"]]
        st.error(
            f"`{cr_key}` is missing rail goal sheet(s): **{', '.join(status['missing'])}**"
            + (f"  \nFound: {', '.join(found)}" if found else "")
            + "  \nAdd them to the CR, upload it, then click **Re-check CR**."
        )
        return False
    st.success(
        f"🎉 All set! `{cr_key}` has all 4 rail goal sheets "
        f"({', '.join(REQUIRED_RAIL_CR_SHEETS)}). {ready_hint}"
    )
    return True


@st.cache_data(ttl=300, show_spinner=False)
def _cached_sat_sun_status(bucket, cr_key):
    """Cached S3 check for the CR DAY column (SAT / SUN) on WkEND-Overall."""
    return weekend_day_split_status(bucket, cr_key)


def _render_sat_sun_cr_check(cr_key, ready_hint):
    """Show the Saturday / Sunday CR check result. Never syncs. True when ready."""
    with st.spinner("Checking the CR on S3 for Saturday / Sunday goals..."):
        status = _cached_sat_sun_status(os.getenv("bucket_name"), cr_key)
    if not status["file_found"]:
        st.error(
            f"Could not open the CR file `{cr_key or '(none)'}` on S3. "
            "Check the CR file name or upload it in File Management."
        )
        return False
    if not status["has_day_column"]:
        st.error(
            f"`{cr_key}` has no **DAY** column on the **WkEND-Overall** sheet. "
            "Add a DAY column with SAT / SUN on each weekend row, upload the CR, "
            "then click **Re-check CR**."
        )
        return False
    if not status["sat_rows"] and not status["sun_rows"]:
        st.error(f"`{cr_key}` has a DAY column, but no rows are marked SAT or SUN.")
        return False
    st.success(
        f"🎉 All set! `{cr_key}` has Saturday goals on {status['sat_rows']} row(s) and "
        f"Sunday goals on {status['sun_rows']} row(s). {ready_hint}"
    )
    return True


def _default_to_current_project(widget_key, options):
    """
    Make a project dropdown open on the project the user is working in.

    Pre-selects the dashboard's current project the first time the page is shown, and
    again whenever the user switches project in the sidebar. A different project picked
    on the page itself is kept until then. Call before creating the selectbox (key=widget_key).
    """
    current = st.session_state.get("selected_project")
    marker = f"_{widget_key}_follows"
    if current in list(options or []) and st.session_state.get(marker) != current:
        st.session_state[widget_key] = current
        st.session_state[marker] = current


def _display_xlsx_name_only(value: str) -> str:
    text = (value or "").strip()
    if text.lower().endswith(".xlsx"):
        return text[:-5]
    return text


_DEFAULT_DAY_ASSIGNMENTS = {
    "Monday": "Weekday",
    "Tuesday": "Weekday",
    "Wednesday": "Weekday",
    "Thursday": "Weekday",
    "Friday": "Weekday",
    "Saturday": "Weekend",
    "Sunday": "Weekend",
}

_CR_NAME_TO_PERIOD_LABEL = {
    "CR_Early_AM": "EARLY AM",
    "CR_AM_Peak": "AM PEAK",
    "CR_Midday": "MIDDAY",
    "CR_PM_Peak": "PM PEAK",
    "CR_Evening": "EVENING",
}


def _example_time_period_config_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "TIME_ON[Code]": [
                "AM1", "AM2", "AM3", "AM4", "AM5", "AM6",
                "MID1", "MID2", "MID3", "MID4", "MID5", "MID6",
                "PM1", "PM2", "PM3", "EV1", "EV2", "EV3", "EV4",
            ],
            "TIME_ON": [
                "Before 5:00 am", "5:00 am - 6:00 am", "6:00 am - 7:00 am",
                "7:00 am - 8:00 am", "8:00 am - 9:00 am", "9:00 am - 10:00 am",
                "10:00 am - 11:00 am", "11:00 am - 12:00 pm", "12:00 pm - 1:00 pm",
                "1:00 pm - 2:00 pm", "2:00 pm - 3:00 pm", "3:00 pm - 4:00 pm",
                "4:00 pm - 5:00 pm", "5:00 pm - 6:00 pm", "6:00 pm - 7:00 pm",
                "7:00 pm - 8:00 pm", "8:00 pm - 9:00 pm", "9:00 pm - 10:00 pm",
                "After 10:00 pm",
            ],
            "TIME_PERIOD[Code]": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3, 3, 3, 4, 4, 4, 4],
            "TIME_PERIOD": [
                "AM PEAK", "AM PEAK", "AM PEAK", "AM PEAK", "AM PEAK", "AM PEAK",
                "MIDDAY", "MIDDAY", "MIDDAY", "MIDDAY", "MIDDAY", "MIDDAY",
                "PM PEAK", "PM PEAK", "PM PEAK",
                "EVENING", "EVENING", "EVENING", "EVENING",
            ],
        }
    )


def _period_label_from_cr_name(cr_name: str) -> str:
    name = str(cr_name or "").strip()
    if name in _CR_NAME_TO_PERIOD_LABEL:
        return _CR_NAME_TO_PERIOD_LABEL[name]
    return name.replace("CR_", "").replace("_", " ").strip() or name


def _parse_time_period_table_text(text: str):
    """Parse pasted TSV/CSV into a DataFrame. Returns (df, error_message)."""
    raw = (text or "").strip()
    if not raw:
        return None, None
    try:
        if "\t" in raw:
            df = pd.read_csv(StringIO(raw), sep="\t")
        else:
            df = pd.read_csv(StringIO(raw), sep=",")
        df.columns = [str(c).strip() for c in df.columns]
        return df, None
    except Exception as e:
        return None, str(e)


def _load_project_time_config_table(project_name: str):
    """Rebuild Create-page time table from APP_CONFIG for Edit Project Configs."""
    conn = None
    cur = None
    try:
        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            private_key=private_key_bytes,
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            authenticator="SNOWFLAKE_JWT",
            role=os.getenv("SNOWFLAKE_ROLE"),
            network_timeout=120,
        )
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT PERIOD_ORDER, CR_NAME, CODES
            FROM {APP_CONFIG_SCHEMA}.PROJECT_TIME_PERIODS
            WHERE PROJECT_NAME = %s
            ORDER BY PERIOD_ORDER
            """,
            (project_name,),
        )
        period_rows = cur.fetchall()
        cur.execute(
            f"""
            SELECT CODE, DISPLAY_LABEL
            FROM {APP_CONFIG_SCHEMA}.PROJECT_TIME_MAPPING
            WHERE PROJECT_NAME = %s
            """,
            (project_name,),
        )
        label_by_code = {str(c).strip(): str(l).strip() for c, l in cur.fetchall()}
    except Exception:
        return None
    finally:
        try:
            if cur:
                cur.close()
        except Exception:
            pass
        try:
            if conn:
                conn.close()
        except Exception:
            pass

    if not period_rows:
        return None

    rows = []
    for order, cr_name, codes_str in period_rows:
        period_label = _period_label_from_cr_name(cr_name)
        codes = [c.strip() for c in str(codes_str or "").split(",") if c.strip()]
        for code in codes:
            rows.append(
                {
                    "TIME_ON[Code]": code,
                    "TIME_ON": label_by_code.get(code, code),
                    "TIME_PERIOD[Code]": int(order),
                    "TIME_PERIOD": period_label,
                }
            )
    return pd.DataFrame(rows) if rows else None


def _load_project_day_assignments(project_name: str) -> dict:
    """Load weekday/weekend mapping; fall back to defaults if missing."""
    out = dict(_DEFAULT_DAY_ASSIGNMENTS)
    conn = None
    cur = None
    try:
        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            private_key=private_key_bytes,
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            authenticator="SNOWFLAKE_JWT",
            role=os.getenv("SNOWFLAKE_ROLE"),
            network_timeout=120,
        )
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT DAY_NAME, DAY_TYPE
            FROM {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS
            WHERE PROJECT_NAME = %s
            """,
            (project_name,),
        )
        for day_name, day_type in cur.fetchall():
            day = str(day_name or "").strip()
            dtype = str(day_type or "").strip()
            if day in out and dtype in ("Weekday", "Weekend"):
                out[day] = dtype
    except Exception:
        pass
    finally:
        try:
            if cur:
                cur.close()
        except Exception:
            pass
        try:
            if conn:
                conn.close()
        except Exception:
            pass
    return out


def _save_project_time_period_config(cur, project_name: str, schema_name: str, time_period_df: pd.DataFrame):
    """Replace APP_CONFIG + project-schema time tables from a Create-style time config DataFrame."""
    required_columns = ["TIME_ON[Code]", "TIME_ON", "TIME_PERIOD[Code]", "TIME_PERIOD"]
    df_columns = [str(col).strip() for col in time_period_df.columns]
    missing_cols = [c for c in required_columns if c not in df_columns]
    if missing_cols:
        raise ValueError(
            f"Missing required columns: {', '.join(missing_cols)}. Found: {', '.join(df_columns)}"
        )

    tod_df = time_period_df[required_columns].copy()
    if "OPPO_TIME[CODE]" in df_columns:
        pass  # ignored by selection above
    tod_df = tod_df.rename(
        columns={
            "TIME_ON[Code]": "TIME_ON_CODE",
            "TIME_ON": "TIME_ON_LABEL",
            "TIME_PERIOD[Code]": "TIME_PERIOD_CODE",
            "TIME_PERIOD": "TIME_PERIOD_NAME",
        }
    )

    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_TIME_PERIODS (
            PROJECT_NAME    VARCHAR NOT NULL,
            PERIOD_ORDER    INTEGER NOT NULL,
            CR_NAME         VARCHAR NOT NULL,
            DB_NAME         VARCHAR NOT NULL,
            DIFF_NAME       VARCHAR NOT NULL,
            CR_COL          VARCHAR NOT NULL,
            CODES           VARCHAR NOT NULL,
            PRIMARY KEY (PROJECT_NAME, PERIOD_ORDER)
        )
        """
    )
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_TIME_MAPPING (
            PROJECT_NAME    VARCHAR NOT NULL,
            CODE            VARCHAR NOT NULL,
            DISPLAY_LABEL   VARCHAR NOT NULL,
            PRIMARY KEY (PROJECT_NAME, CODE)
        )
        """
    )
    cur.execute(
        f"DELETE FROM {APP_CONFIG_SCHEMA}.PROJECT_TIME_PERIODS WHERE PROJECT_NAME = %s",
        (project_name,),
    )
    cur.execute(
        f"DELETE FROM {APP_CONFIG_SCHEMA}.PROJECT_TIME_MAPPING WHERE PROJECT_NAME = %s",
        (project_name,),
    )

    periods_by_code = (
        tod_df.groupby(["TIME_PERIOD_CODE", "TIME_PERIOD_NAME"])
        .agg({"TIME_ON_CODE": lambda x: list(x)})
        .reset_index()
    )
    # executemany sends each table's rows as one multi-row INSERT (one round trip).
    period_rows = []
    for _, row in periods_by_code.iterrows():
        period_code = int(row["TIME_PERIOD_CODE"])
        period_name = str(row["TIME_PERIOD_NAME"]).strip()
        codes_list = row["TIME_ON_CODE"]
        period_config = get_period_field_names(period_name)
        codes_str = ",".join(str(c).strip() for c in codes_list if str(c).strip())
        period_rows.append(
            (
                project_name,
                period_code,
                period_config["cr_name"],
                period_config["db_name"],
                period_config["diff_name"],
                str(period_code),
                codes_str,
            )
        )
    if period_rows:
        cur.executemany(
            f"""
            INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_TIME_PERIODS
            (PROJECT_NAME, PERIOD_ORDER, CR_NAME, DB_NAME, DIFF_NAME, CR_COL, CODES)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            period_rows,
        )

    mapping_rows = []
    for _, row in tod_df.iterrows():
        code = str(row["TIME_ON_CODE"]).strip()
        label = str(row["TIME_ON_LABEL"]).strip()
        if code:
            mapping_rows.append((project_name, code, label))
    if mapping_rows:
        cur.executemany(
            f"""
            INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_TIME_MAPPING
            (PROJECT_NAME, CODE, DISPLAY_LABEL)
            VALUES (%s, %s, %s)
            """,
            mapping_rows,
        )

    # Keep project schema TOD tables in sync when schema is usable.
    schema = (schema_name or "").strip()
    if schema:
        used = False
        for candidate in (f'"{schema}"', schema, schema.upper()):
            try:
                cur.execute(f"USE SCHEMA {candidate}")
                used = True
                break
            except Exception:
                continue
        if used:
            cur.execute("DROP TABLE IF EXISTS TOD")
            cur.execute(
                """
                CREATE TABLE TOD (
                    "TIME_ON_CODE" VARCHAR NOT NULL,
                    "TIME_ON_LABEL" VARCHAR NOT NULL,
                    "TIME_PERIOD_CODE" INTEGER NOT NULL,
                    "TIME_PERIOD_NAME" VARCHAR NOT NULL
                )
                """
            )
            tod_rows = [
                (
                    str(row["TIME_ON_CODE"]).strip(),
                    str(row["TIME_ON_LABEL"]).strip(),
                    int(row["TIME_PERIOD_CODE"]),
                    str(row["TIME_PERIOD_NAME"]).strip(),
                )
                for _, row in tod_df.iterrows()
            ]
            if tod_rows:
                cur.executemany(
                    """
                    INSERT INTO TOD
                    ("TIME_ON_CODE", "TIME_ON_LABEL", "TIME_PERIOD_CODE", "TIME_PERIOD_NAME")
                    VALUES (%s, %s, %s, %s)
                    """,
                    tod_rows,
                )

            period_groups_df = (
                tod_df[["TIME_PERIOD_CODE", "TIME_PERIOD_NAME"]]
                .drop_duplicates()
                .sort_values("TIME_PERIOD_CODE")
            )
            cur.execute("DROP TABLE IF EXISTS PERIOD_GROUPS")
            cur.execute(
                """
                CREATE TABLE PERIOD_GROUPS (
                    "PERIOD_CODE" INTEGER NOT NULL,
                    "PERIOD_NAME" VARCHAR NOT NULL
                )
                """
            )
            group_rows = [
                (int(row["TIME_PERIOD_CODE"]), str(row["TIME_PERIOD_NAME"]).strip())
                for _, row in period_groups_df.iterrows()
            ]
            if group_rows:
                cur.executemany(
                    'INSERT INTO PERIOD_GROUPS ("PERIOD_CODE", "PERIOD_NAME") VALUES (%s, %s)',
                    group_rows,
                )

            cur.execute("DROP TABLE IF EXISTS PROJECT_PERIOD_MAPPING")
            cur.execute(
                """
                CREATE TABLE PROJECT_PERIOD_MAPPING (
                    "PROJECT_NAME" VARCHAR NOT NULL,
                    "TIME_ON_CODE" VARCHAR NOT NULL,
                    "TIME_ON_LABEL" VARCHAR NOT NULL,
                    "PERIOD_CODE" INTEGER NOT NULL,
                    "PERIOD_NAME" VARCHAR NOT NULL
                )
                """
            )
            ppm_rows = [
                (
                    project_name,
                    str(row["TIME_ON_CODE"]).strip(),
                    str(row["TIME_ON_LABEL"]).strip(),
                    int(row["TIME_PERIOD_CODE"]),
                    str(row["TIME_PERIOD_NAME"]).strip(),
                )
                for _, row in tod_df.iterrows()
            ]
            if ppm_rows:
                cur.executemany(
                    """
                    INSERT INTO PROJECT_PERIOD_MAPPING
                    ("PROJECT_NAME", "TIME_ON_CODE", "TIME_ON_LABEL", "PERIOD_CODE", "PERIOD_NAME")
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    ppm_rows,
                )


def _save_project_day_assignments(cur, project_name: str, day_assignment: dict):
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS (
            PROJECT_NAME VARCHAR NOT NULL,
            DAY_NAME VARCHAR NOT NULL,
            DAY_TYPE VARCHAR NOT NULL,
            PRIMARY KEY (PROJECT_NAME, DAY_NAME)
        )
        """
    )
    cur.execute(
        f"DELETE FROM {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS WHERE PROJECT_NAME = %s",
        (project_name,),
    )
    day_rows = [
        (project_name, str(day_name).strip(), str(day_type).strip())
        for day_name, day_type in day_assignment.items()
    ]
    if day_rows:
        cur.executemany(
            f"""
            INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS
            (PROJECT_NAME, DAY_NAME, DAY_TYPE)
            VALUES (%s, %s, %s)
            """,
            day_rows,
        )


def _load_project_route_prefix_map(project_name: str) -> pd.DataFrame:
    """Load survey-code -> replace-code rows for Edit Project Configs."""
    empty = pd.DataFrame(columns=["SURVEY_CODE", "REPLACE_CODE"])
    conn = None
    cur = None
    try:
        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            private_key=private_key_bytes,
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            authenticator="SNOWFLAKE_JWT",
            role=os.getenv("SNOWFLAKE_ROLE"),
            network_timeout=120,
        )
        cur = conn.cursor()
        from route_prefix_remap import ensure_route_prefix_map_table

        ensure_route_prefix_map_table(cur, APP_CONFIG_SCHEMA)
        cur.execute(
            f"""
            SELECT FROM_PREFIX, TO_PREFIX
            FROM {APP_CONFIG_SCHEMA}.PROJECT_ROUTE_PREFIX_MAP
            WHERE UPPER(PROJECT_NAME) = UPPER(%s)
            ORDER BY SORT_ORDER, FROM_PREFIX
            """,
            (project_name,),
        )
        rows = cur.fetchall() or []
        if not rows:
            return empty
        return pd.DataFrame(
            [{"SURVEY_CODE": r[0], "REPLACE_CODE": r[1]} for r in rows]
        )
    except Exception:
        return empty
    finally:
        try:
            if cur:
                cur.close()
        except Exception:
            pass
        try:
            if conn:
                conn.close()
        except Exception:
            pass


def _save_project_route_prefix_map(cur, project_name: str, mapping_df: pd.DataFrame | None):
    """Replace convert rows for a project. Empty/None clears the map."""
    from route_prefix_remap import ensure_route_prefix_map_table, normalize_prefix_pairs

    ensure_route_prefix_map_table(cur, APP_CONFIG_SCHEMA)
    cur.execute(
        f"DELETE FROM {APP_CONFIG_SCHEMA}.PROJECT_ROUTE_PREFIX_MAP WHERE PROJECT_NAME = %s",
        (project_name,),
    )
    if mapping_df is None or mapping_df.empty:
        return
    cols = {str(c).strip().upper(): c for c in mapping_df.columns}
    from_col = cols.get("SURVEY_CODE") or cols.get("FROM_PREFIX")
    to_col = cols.get("REPLACE_CODE") or cols.get("TO_PREFIX")
    if not from_col or not to_col:
        raise ValueError(
            "Route convert table needs SURVEY_CODE and REPLACE_CODE columns "
            f"(found: {list(mapping_df.columns)})"
        )
    pairs = normalize_prefix_pairs(
        (row[from_col], row[to_col]) for _, row in mapping_df.iterrows()
    )
    route_rows = [(project_name, frm, to, order) for order, (frm, to) in enumerate(pairs)]
    if route_rows:
        cur.executemany(
            f"""
            INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_ROUTE_PREFIX_MAP
            (PROJECT_NAME, FROM_PREFIX, TO_PREFIX, SORT_ORDER)
            VALUES (%s, %s, %s, %s)
            """,
            route_rows,
        )


def _parse_route_prefix_map_text(text: str) -> tuple[pd.DataFrame | None, str | None]:
    """Parse pasted SURVEY_CODE / REPLACE_CODE table (tab or comma)."""
    raw = (text or "").strip()
    if not raw:
        return pd.DataFrame(columns=["SURVEY_CODE", "REPLACE_CODE"]), None
    try:
        sep = "\t" if "\t" in raw.splitlines()[0] else ","
        df = pd.read_csv(StringIO(raw), sep=sep)
        df.columns = [str(c).strip() for c in df.columns]
        upper = {c.upper(): c for c in df.columns}
        if "SURVEY_CODE" not in upper and "FROM_PREFIX" in upper:
            df = df.rename(columns={upper["FROM_PREFIX"]: "SURVEY_CODE"})
            upper = {c.upper(): c for c in df.columns}
        if "REPLACE_CODE" not in upper and "TO_PREFIX" in upper:
            df = df.rename(columns={upper["TO_PREFIX"]: "REPLACE_CODE"})
            upper = {c.upper(): c for c in df.columns}
        if "SURVEY_CODE" not in {c.upper() for c in df.columns} or "REPLACE_CODE" not in {
            c.upper() for c in df.columns
        }:
            return None, "Need columns SURVEY_CODE and REPLACE_CODE"
        out = df.rename(
            columns={
                next(c for c in df.columns if c.upper() == "SURVEY_CODE"): "SURVEY_CODE",
                next(c for c in df.columns if c.upper() == "REPLACE_CODE"): "REPLACE_CODE",
            }
        )[["SURVEY_CODE", "REPLACE_CODE"]].copy()
        out["SURVEY_CODE"] = out["SURVEY_CODE"].astype(str).str.strip()
        out["REPLACE_CODE"] = out["REPLACE_CODE"].astype(str).str.strip()
        out = out[(out["SURVEY_CODE"] != "") & (out["REPLACE_CODE"] != "")]
        return out.reset_index(drop=True), None
    except Exception as exc:
        return None, str(exc)


def _route_prefix_editor_df(mapping_df: pd.DataFrame | None) -> pd.DataFrame:
    """Build a 3-column editor table: Survey code | → | Replace with."""
    rows = []
    if mapping_df is not None and not mapping_df.empty:
        for _, row in mapping_df.iterrows():
            survey = str(row.get("SURVEY_CODE", "") or "").strip()
            replace = str(row.get("REPLACE_CODE", "") or "").strip()
            if not survey and not replace:
                continue
            rows.append(
                {
                    "Survey code": survey,
                    "→": "replace with",
                    "Replace with": replace,
                }
            )
    # Keep a few blank rows so new rules are easy to add.
    while len(rows) < 3:
        rows.append({"Survey code": "", "→": "replace with", "Replace with": ""})
    return pd.DataFrame(rows)


def _route_prefix_map_from_editor(edited_df: pd.DataFrame | None) -> pd.DataFrame:
    """Normalize data_editor output back to SURVEY_CODE / REPLACE_CODE."""
    empty = pd.DataFrame(columns=["SURVEY_CODE", "REPLACE_CODE"])
    if edited_df is None or edited_df.empty:
        return empty
    df = edited_df.copy()
    cols = {str(c).strip().lower(): c for c in df.columns}
    survey_col = cols.get("survey code") or cols.get("survey_code")
    replace_col = cols.get("replace with") or cols.get("replace_code")
    if not survey_col or not replace_col:
        return empty
    out = pd.DataFrame(
        {
            "SURVEY_CODE": df[survey_col].astype(str).str.strip(),
            "REPLACE_CODE": df[replace_col].astype(str).str.strip(),
        }
    )
    out = out.replace({"nan": "", "None": "", "<na>": ""})
    out = out[(out["SURVEY_CODE"] != "") & (out["REPLACE_CODE"] != "")]
    return out.reset_index(drop=True)


def _route_prefix_pairs(mapping_df: pd.DataFrame | None) -> list:
    """Comparable form of a SURVEY_CODE / REPLACE_CODE map (same rules the save uses)."""
    from route_prefix_remap import normalize_prefix_pairs

    if mapping_df is None or mapping_df.empty:
        return []
    return normalize_prefix_pairs(
        (row.get("SURVEY_CODE"), row.get("REPLACE_CODE")) for _, row in mapping_df.iterrows()
    )


def _normalize_config_text(text) -> str:
    """Compare pasted config text ignoring line endings and trailing spaces."""
    lines = str(text or "").replace("\r\n", "\n").replace("\r", "\n").split("\n")
    return "\n".join(line.rstrip() for line in lines).strip()


with open("path/to/key.p8", "rb") as key:
    private_key = serialization.load_pem_private_key(
        key.read(),
        password=os.environ["SNOWFLAKE_PASSPHRASE"].encode(),
        backend=default_backend(),
    )

# Serialize the private key to DER format
private_key_bytes = private_key.private_bytes(
    encoding=serialization.Encoding.DER,
    format=serialization.PrivateFormat.PKCS8,
    encryption_algorithm=serialization.NoEncryption(),
)

# Public survey tracker for surveyors (no login): ?page=tracker&project_code=CODE
def _tracker_project_code_param():
    v = st.query_params.get("project_code")
    if v is None:
        return ""
    if isinstance(v, (list, tuple)):
        return str(v[0]).strip() if v else ""
    return str(v).strip()


if str(st.query_params.get("page") or "").lower() == "tracker":
    render_public_survey_tracker_page(private_key_bytes, _tracker_project_code_param())
    st.stop()

schema_value = get_frontend_projects()

# Helper function to read Excel from S3
def read_excel_from_s3(bucket_name, file_key, sheet_name):
    """Read Excel file from S3"""
    try:
        s3_client = boto3.client(
            's3',
            aws_access_key_id=os.getenv('aws_access_key_id'),
            aws_secret_access_key=os.getenv('aws_secret_access_key')
        )
        response = s3_client.get_object(Bucket=bucket_name, Key=file_key)
        excel_data = response['Body'].read()
        return pd.read_excel(BytesIO(excel_data), sheet_name=sheet_name)
    except Exception as e:
        print(f"Error reading Excel from S3: {e}")
        return pd.DataFrame()

# Ensure session state exists
if "logged_in" not in st.session_state:
    st.session_state["logged_in"] = False

# Get existing query parameters
query_params = st.query_params


def _norm_project_name(value):
    """Compare project names whether they use spaces or underscores."""
    return re.sub(r"[\s_]+", " ", str(value or "")).strip().upper()


def paired_rail_project(project_name, projects):
    """Bus project -> (rail project name, rail schema), when a sibling exists.

    CATS_CHARLOTTE_NC matches CATS_CHARLOTTE_NC RAIL. The rail project itself
    has no pair, so opening it from the project list stays unchanged.
    """
    bus_norm = _norm_project_name(project_name)
    if not bus_norm or bus_norm.endswith(" RAIL") or not projects:
        return None
    target = f"{bus_norm} RAIL"
    for candidate, schema in projects.items():
        if schema and _norm_project_name(candidate) == target:
            return str(candidate), str(schema)
    return None


def _survey_total(df):
    """Sum the route-level '# of Surveys' column. None when that table is missing."""
    if not isinstance(df, pd.DataFrame) or "# of Surveys" not in getattr(df, "columns", []):
        return None
    total = pd.to_numeric(df["# of Surveys"], errors="coerce").sum()
    if pd.isna(total):
        return None
    return int(total)


RAIL_MENU_ITEMS = (
    "🚆  RAIL WEEKDAY",
    "🚆  RAIL WEEKEND",
    "◉  RAIL WEEKDAY Stations",
    "⦾  RAIL WEEKEND Stations",
)
RAIL_PAGE_KEYS = (
    "rail_weekday",
    "rail_weekend",
    "rail_weekday_station",
    "rail_weekend_station",
)
# Separate Saturday / Sunday goals (Edit Project Configs setting; e.g. TULSA).
SAT_SUN_MENU_ITEMS = (
    "☀︎   SATURDAY-OVERALL",
    "☀︎   SUNDAY-OVERALL",
)
SAT_SUN_PAGE_KEYS = {"saturday": "SAT", "sunday": "SUN"}


def _current_page_from_query():
    """Stable page key: Streamlit may return a list; normalize so auth links always match."""
    p = st.query_params.get("page", "login")
    if isinstance(p, (list, tuple)):
        p = p[0] if p else "login"
    return str(p).strip().lower() if p else "login"


current_page = _current_page_from_query()

# Always honor auth magic-link pages, even when an existing session is logged in.
# This prevents "token expired/session" confusion when users open activation/reset links.
if current_page == "activate":
    activate_account()
    st.stop()
elif current_page == "reset_password":
    reset_password()
    st.stop()
elif current_page == "change_password":
    change_password_form()
    st.stop()
elif current_page == "client_project_select":
    client_project_select_page()
    st.stop()

# button_style = """
# <style>
# div.stButton > button, div.stDownloadButton > button{
#     width: 200px;  /* Makes buttons full width of their container */
#     padding: 0.5rem 1rem;  /* Consistent padding */
#     font-size: 16px;  /* Consistent font size */
# }
# </style>
# """
# st.markdown(button_style, unsafe_allow_html=True)

# Initialize project switching states
if "show_switch_success" not in st.session_state:
    st.session_state.show_switch_success = False
if "success_project_name" not in st.session_state:
    st.session_state.success_project_name = None

if not st.session_state["logged_in"]:
    if current_page == "signup":
        register_page()  # Show the register page if the query parameter is set to "register"
    elif current_page == "client_signup":
        client_signup_page()
    elif current_page == "client_login":
        login(client_mode=True)
    elif current_page == "login":
        login()  # Show the login page by default
    elif current_page in ("field_assignments", "expansion"):
        login()
    elif current_page == "forgot_password":
        forgot_password()
    elif current_page=='create_user':
        create_new_user_page()
    elif current_page == "staff_signup":
        staff_signup_page()
    else:
        # accounts_management requires login. Old Activate HTML links reloaded the page,
        # dropped session, and landed here — send users to login instead of a dead-end error.
        if current_page == "accounts_management":
            st.warning("Please log in as a super admin to manage accounts.")
            st.markdown(
                '<meta http-equiv="refresh" content="0;url=/?page=login">',
                unsafe_allow_html=True,
            )
        else:
            st.write(
                "This link is not valid here (missing or unknown **page** in the URL), "
                "or your session timed out. Use **Login** below."
            )
            if st.button("Login"):
                # st.experimental_set_query_params(page="login")
                # st.rerun()
                st.markdown(f'<meta http-equiv="refresh" content="0;url=/?page=login">', unsafe_allow_html=True)
    st.stop()
else:
    if not is_authenticated():
        st.error("Your Token Expired.You need to log in first.")
        # Role-aware redirect target (client portal vs admin/user portal)
        redirect_page = st.session_state.get("login_redirect_page", "login")
        st.markdown(
            f'<meta http-equiv="refresh" content="0;url=/?page={redirect_page}">',
            unsafe_allow_html=True
        )
        st.stop()
    else:
        enforce_client_project_session()
        if current_page in ("admin_portal_select", "portal_select"):
            portal_select_page()
            st.stop()
        if current_page == "od_project_select":
            od_project_select_page()
            st.stop()
        if current_page == "review_cycle":
            _rc_user = st.session_state.get("user", {})
            _rc_email = str(_rc_user.get("email", ""))
            _rc_role = str(_rc_user.get("role", "")).upper()
            if PORTAL_REVIEW_CYCLE not in allowed_portals(_rc_email, _rc_role):
                st.error("You do not have access to Review Cycle Dashboard. Contact an administrator.")
                if st.button("Back to portal selection"):
                    st.query_params["page"] = "portal_select"
                    st.rerun()
                st.stop()
            try:
                _rcd_role = od_role_to_rcd_role(_rc_email, _rc_role)
            except ValueError as exc:
                st.error(str(exc))
                st.stop()
            render_review_cycle(_rc_user, _rcd_role)
            st.stop()
        if current_page == "field_assignments":
            _fa_user = st.session_state.get("user", {})
            if is_client_view(_fa_user):
                st.query_params["page"] = "main"
                st.rerun()
            if not can_access_survey_assignment_manager(
                _fa_user.get("email", ""),
                _fa_user.get("role"),
            ):
                st.error("You do not have access to Survey Assignment Manager. Contact an administrator.")
                if st.button("Back to OD Dashboard"):
                    st.query_params["page"] = "main"
                    st.rerun()
                st.stop()
            render_field_assignments_page()
            st.stop()
        if current_page == "expansion":
            _ex_user = st.session_state.get("user", {})
            if not is_super_admin(_ex_user.get("email", "")):
                st.error("You do not have access to Survey Expansion. This portal is limited to super admins.")
                if st.button("Back to portal selection", key="expansion_denied_back"):
                    st.query_params["page"] = "portal_select"
                    st.rerun()
                st.stop()
            from expansion.page import render_survey_expansion_page

            render_survey_expansion_page()
            st.stop()

        _gate_user = st.session_state.get("user", {})
        _gate_email = str(_gate_user.get("email", ""))
        _gate_role = str(_gate_user.get("role", "")).upper()
        if _gate_role in ("CLEANING", "USER"):
            st.query_params["page"] = "review_cycle"
            st.rerun()

        selected_schema = st.session_state.get("schema") or ""
        selected_project = str(st.session_state.get("selected_project", "") or "").lower()
        schema_key = str(selected_schema).lower()
        hide_weekend = selected_project == "wtp_regional_triangle_nc"
        WEEKEND_MENU_LABELS = (
            "☀︎   WEEKEND-OVERALL",
            "⦾  WEEKEND StationWise Comparison",
        )
        WEEKEND_PAGE_KEYS = ("weekend", "weekend_station")
        def create_snowflake_connection(schema_override=None):
            # Get selected project and agency
            selected_agency = st.session_state.get("selected_agency", None)
            selected_project = st.session_state.get("selected_project", "")
            print("Selected Agency:", selected_agency)

            # Determine which schema to use. An override reads another project's
            # schema (rail sibling) without changing the project the user picked.
            if schema_override:
                schema_to_use = schema_override
            else:
                schema_to_use = selected_schema  # Default to current schema

                if selected_project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":
                    # Use agency-specific schema: LACMTA_FEEDER_<AGENCY_NAME>
                    schema_to_use = f"LACMTA_FEEDER_{selected_agency}"
                    print(f"Using agency schema: {schema_to_use}")

            # Unquoted connector schema= uppercases identifiers. Mixed-case schemas
            # (e.g. historically "Oahu_Honolulu_Rail") only resolve via quoted USE SCHEMA.
            conn_kwargs = dict(
                user=os.getenv('SNOWFLAKE_USER'),
                private_key=private_key_bytes,
                account=os.getenv('SNOWFLAKE_ACCOUNT'),
                warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
                database=os.getenv('SNOWFLAKE_DATABASE'),
                authenticator="SNOWFLAKE_JWT",
                role=os.getenv('SNOWFLAKE_ROLE'),
                network_timeout=120,
            )
            if schema_to_use and schema_to_use == schema_to_use.upper() and _SNOWFLAKE_UNQUOTED_IDENTIFIER.match(schema_to_use):
                conn_kwargs["schema"] = schema_to_use

            conn = snowflake.connector.connect(**conn_kwargs)

            if schema_to_use:
                cur = conn.cursor()
                try:
                    for candidate in (schema_to_use, str(schema_to_use).upper()):
                        try:
                            cur.execute(f'USE SCHEMA "{candidate}"')
                            break
                        except Exception:
                            try:
                                cur.execute(f"USE SCHEMA {candidate}")
                                break
                            except Exception:
                                continue
                finally:
                    cur.close()
            return conn

        _PAGE_CONN_KEY = "_sf_page_conn"
        _PAGE_CONN_MAX_IDLE_SECONDS = 20 * 60

        def _page_query_schema(schema_override=None):
            """Same schema choice as create_snowflake_connection (override / agency / selected)."""
            if schema_override:
                return schema_override
            _agency = st.session_state.get("selected_agency", None)
            _project = st.session_state.get("selected_project", "")
            if _project == "LACMTA_FEEDER" and _agency and _agency != "All":
                return f"LACMTA_FEEDER_{_agency}"
            return selected_schema

        def _use_schema_strict(conn, schema_name):
            """USE SCHEMA with the same quoted/unquoted fallbacks; True only if one worked."""
            cur = conn.cursor()
            try:
                for candidate in (schema_name, str(schema_name).upper()):
                    for stmt in (f'USE SCHEMA "{candidate}"', f"USE SCHEMA {candidate}"):
                        try:
                            cur.execute(stmt)
                            return True
                        except Exception:
                            continue
                return False
            finally:
                cur.close()

        def _drop_page_connection():
            holder = st.session_state.pop(_PAGE_CONN_KEY, None)
            if holder and holder.get("conn") is not None:
                try:
                    holder["conn"].close()
                except Exception:
                    pass

        def _page_connection(schema_override=None):
            """
            Connection for dashboard page reads, reused across clicks in this browser session.

            Opening a Snowflake connection takes ~2s; dashboard pages used to open one per
            click (plus more for checks). Every read still runs USE SCHEMA first, so the
            schema is always set explicitly. If that fails (expired session, missing schema)
            we fall back to the old behaviour: a brand-new private connection.

            Returns (conn, owned). owned=True means the caller must close it.
            """
            schema_name = _page_query_schema(schema_override)
            if not schema_name:
                # No schema: keep the old behaviour exactly (never reuse another schema).
                return create_snowflake_connection(schema_override=schema_override), True
            holder = st.session_state.get(_PAGE_CONN_KEY)
            conn = holder.get("conn") if isinstance(holder, dict) else None
            stale = (
                conn is None
                or conn.is_closed()
                or time.time() - holder.get("used", 0) > _PAGE_CONN_MAX_IDLE_SECONDS
            )
            if stale:
                _drop_page_connection()
                try:
                    conn = snowflake.connector.connect(
                        user=os.getenv('SNOWFLAKE_USER'),
                        private_key=private_key_bytes,
                        account=os.getenv('SNOWFLAKE_ACCOUNT'),
                        warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
                        database=os.getenv('SNOWFLAKE_DATABASE'),
                        authenticator="SNOWFLAKE_JWT",
                        role=os.getenv('SNOWFLAKE_ROLE'),
                        network_timeout=120,
                    )
                except Exception as e:
                    print(f"Shared page connection failed, using a private one: {e}")
                    return create_snowflake_connection(schema_override=schema_override), True
                st.session_state[_PAGE_CONN_KEY] = {"conn": conn, "used": time.time()}
            if not _use_schema_strict(conn, schema_name):
                # Never read with the previous schema still active.
                _drop_page_connection()
                return create_snowflake_connection(schema_override=schema_override), True
            st.session_state[_PAGE_CONN_KEY]["used"] = time.time()
            return conn, False

        def table_exists(schema_name, table_name):
            """
            Returns True if the specific table exists in the schema.
            """
            conn = create_snowflake_connection()
            cur = conn.cursor()

            try:
                # Match both unquoted UPPERCASE schemas and quoted mixed-case ones.
                query = """
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.TABLES
                WHERE UPPER(TABLE_SCHEMA) = %s
                AND UPPER(TABLE_NAME) = %s
                """
                cur.execute(query, (str(schema_name).upper(), str(table_name).upper()))
                result = cur.fetchone()[0]

                return result > 0

            except Exception as e:
                print(f"Error checking table {table_name} in schema {schema_name}: {e}")
                return False

            finally:
                cur.close()
                conn.close()

        def get_agency_names(project):
            """Fetch unique agency names from details file for LACMTA_FEEDER project"""
            if project != "lacmta_feeder":
                return []
            
            try:
                from automated_refresh_flow_new import PROJECTS
                project = project.upper()
                project_config = PROJECTS[project]
                bucket_name = os.getenv('bucket_name')
                details_file = project_config["files"]["details"]
                # Read details file from S3
                s3_client = boto3.client(
                    's3',
                    aws_access_key_id=os.getenv('aws_access_key_id'),
                    aws_secret_access_key=os.getenv('aws_secret_access_key')
                )
                
                # Read STOPS sheet from details file
                response = s3_client.get_object(Bucket=bucket_name, Key=details_file)
                excel_data = response['Body'].read()
                details_df = pd.read_excel(BytesIO(excel_data), sheet_name='STOPS')
                
                # Get unique agency names
                if 'agency' in details_df.columns:
                    agencies = sorted(details_df['agency'].dropna().unique())
                    return agencies
                else:
                    print("Warning: agency column not found in details file")
                    return []
                    
            except Exception as e:
                print(f"Error fetching agency names: {e}")
                return []

        def get_database_records_metrics():
            """
            Calculate and return metrics for Elvis, BabyElvis/Main, and KingElvis databases
            following dashboard logic and client-approved breakdown.
            """
            from automated_refresh_flow_new import PROJECTS, fetch_data
            from automated_sync_flow_constants_maps import KCATA_HEADER_MAPPING

            metrics = {
                "project": None,

                # Raw DB totals
                "elvis_total": 0,
                "babyelvis_db_total": 0,

                # Used after DB filters
                "elvis_used": 0,
                "babyelvis_db_used": 0,

                # Aggregated DB metrics
                "db_total_records": 0,
                "db_used_records": 0,

                # Removal metrics (NEW)
                "removed_by_status_delete": 0,   # elvisstatuscode = 4
                "removed_by_review": 0,          # KingElvis Final_Usage

                # KingElvis
                "kingelvis_db_total": 0,
                "kingelvis_db_used": 0,

                # Final pipeline numbers
                "merged_records": 0,
                "filtered_records": 0,

                "timestamp": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }

            try:
                project = st.session_state.get("selected_project")
                if not project:
                    return metrics

                metrics["project"] = project
                project_config = PROJECTS[project]

                # ------------------------
                # Fetch Elvis DB
                # ------------------------
                elvis_df = None
                if "elvis" in project_config["databases"]:
                    elvis_conf = project_config["databases"]["elvis"]
                    csv_buffer = fetch_data(elvis_conf["database"], elvis_conf["table"])
                    if csv_buffer:
                        elvis_df = pd.read_csv(csv_buffer, low_memory=False)
                        elvis_df.columns = elvis_df.columns.str.strip()
                        elvis_df = elvis_df.rename(columns=KCATA_HEADER_MAPPING)
                        metrics["elvis_total"] = len(elvis_df)

                        have5_col = check_all_characters_present(elvis_df, ["have5minforsurvecode"])
                        status_col = check_all_characters_present(elvis_df, ["elvisstatuscode"])

                        have5_col = have5_col[0] if have5_col else None
                        status_col = status_col[0] if status_col else None

                        if have5_col:
                            elvis_df = elvis_df[elvis_df[have5_col].astype(str) == "1"]

                        if "INTERV_INIT" in elvis_df.columns:
                            elvis_df = elvis_df[elvis_df["INTERV_INIT"].astype(str) != "999"]

                        if status_col:
                            status_4_mask = elvis_df[status_col].astype(str).str.lower() == "4"
                            metrics["removed_by_status_delete"] += status_4_mask.sum()
                            elvis_df = elvis_df[~status_4_mask]

                        if "id" in elvis_df.columns:
                            elvis_df = elvis_df.drop_duplicates(subset=["id"])
                        
                        # Apply LACMTA agency filter on Elvis
                        selected_agency = st.session_state.get("selected_agency")

                        if project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":
                            elvis_df, _ = apply_lacmta_agency_filter(
                                df=elvis_df,
                                project=project,
                                agency=selected_agency,
                                bucket_name=os.getenv("bucket_name"),
                                project_config=project_config
                            )

                        metrics["elvis_used"] = len(elvis_df)

                # ------------------------
                # Fetch BabyElvis / Main DB
                # ------------------------
                baby_df = None
                db_key = "baby_elvis" if "baby_elvis" in project_config["databases"] else "main"

                if db_key in project_config["databases"]:
                    conf = project_config["databases"][db_key]
                    csv_buffer = fetch_data(conf["database"], conf["table"])
                    if csv_buffer:
                        baby_df = pd.read_csv(csv_buffer, low_memory=False)

                if baby_df is not None:
                    baby_df.columns = baby_df.columns.str.strip()
                    baby_df = baby_df.rename(columns=KCATA_HEADER_MAPPING)
                    metrics["babyelvis_db_total"] = len(baby_df)

                    have5_col = check_all_characters_present(baby_df, ["have5minforsurvecode"])
                    status_col = check_all_characters_present(baby_df, ["elvisstatuscode"])

                    have5_col = have5_col[0] if have5_col else None
                    status_col = status_col[0] if status_col else None

                    if have5_col:
                        baby_df = baby_df[baby_df[have5_col].astype(str) == "1"]

                    if "INTERV_INIT" in baby_df.columns:
                        baby_df = baby_df[baby_df["INTERV_INIT"].astype(str) != "999"]

                    if status_col:
                        status_4_mask = baby_df[status_col].astype(str).str.lower() == "4"
                        metrics["removed_by_status_delete"] += status_4_mask.sum()
                        baby_df = baby_df[~status_4_mask]

                    if "id" in baby_df.columns:
                        baby_df = baby_df.drop_duplicates(subset=["id"])

                    # Apply LACMTA agency filter on BabyElvis
                    if project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":
                        _, baby_df = apply_lacmta_agency_filter(
                            df=None,
                            baby_elvis_df=baby_df,
                            project=project,
                            agency=selected_agency,
                            bucket_name=os.getenv("bucket_name"),
                            project_config=project_config
                        )

                    metrics["babyelvis_db_used"] = len(baby_df)


                # ------------------------
                # Aggregate DB metrics
                # ------------------------
                metrics["db_total_records"] = (
                    metrics["elvis_total"] + metrics["babyelvis_db_total"]
                )
                metrics["db_used_records"] = (
                    metrics["elvis_used"] + metrics["babyelvis_db_used"]
                )

                # ------------------------
                # Fetch KingElvis Sheet
                # ------------------------
                ke_df = None
                bucket_name = os.getenv("bucket_name")
                try:
                    ke_df = read_excel_from_s3(bucket_name, project_config["files"]["kingelvis"], "Elvis_Review")
                except Exception:
                    try:
                        ke_df = read_excel_from_s3(bucket_name, project_config["files"]["kingelvis"], "Sheet1")
                    except Exception:
                        ke_df = None

                if ke_df is not None:
                    metrics["kingelvis_db_total"] = len(ke_df)

                    if "Final_Usage" in ke_df.columns:
                        fu = ke_df["Final_Usage"].astype(str).str.strip().str.lower()
                        removed_mask = fu.isin(["remove", "no data"])
                        metrics["removed_by_review"] = removed_mask.sum()
                        metrics["kingelvis_db_used"] = len(ke_df[~removed_mask])
                    else:
                        metrics["kingelvis_db_used"] = metrics["kingelvis_db_total"]
                
                # ------------------------
                # Apply LACMTA Agency Filter (UI-level)
                # ------------------------
                selected_agency = st.session_state.get("selected_agency")
                project = st.session_state.get("selected_project")

                if project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":

                    project_config = PROJECTS[project]
                    bucket_name = os.getenv("bucket_name")

                    elvis_df, baby_df = apply_lacmta_agency_filter(
                        df=elvis_df,
                        baby_elvis_df=baby_df,
                        project=project,
                        agency=selected_agency,
                        bucket_name=bucket_name,
                        project_config=project_config
                    )


                # ------------------------
                # Merge Elvis + BabyElvis
                # ------------------------
                merged_df = None
                if elvis_df is not None and baby_df is not None:
                    missing_ids = set(baby_df["id"]) - set(elvis_df["id"])
                    baby_new = baby_df[baby_df["id"].isin(missing_ids)]
                    merged_df = (
                        pd.concat([elvis_df, baby_new], ignore_index=True)
                        .drop_duplicates(subset=["id"])
                        .reset_index(drop=True)
                    )
                elif elvis_df is not None:
                    merged_df = elvis_df.copy()
                elif baby_df is not None:
                    merged_df = baby_df.copy()

                metrics["merged_records"] = len(merged_df) if merged_df is not None else 0

                # ------------------------
                # Apply KingElvis filtering (FINAL DASHBOARD NUMBER)
                # ------------------------
                filtered_df = merged_df.copy() if merged_df is not None else None

                if filtered_df is not None and ke_df is not None and "Final_Usage" in ke_df.columns:

                    exclude_mask = ke_df["Final_Usage"].astype(str).str.strip().str.lower().isin(
                        ["remove", "no data"]
                    )

                    exclude_ids_df = ke_df[exclude_mask]

                    id_col = "elvis_id" if "elvis_id" in ke_df.columns else "id"
                    exclude_ids = exclude_ids_df[id_col].dropna().unique()

                    # ---- AUDIT COUNTS ----
                    total_before = len(filtered_df)
                    excluded_count = filtered_df["id"].isin(exclude_ids).sum()
                    included_count = total_before - excluded_count

                    print(f"[KingElvis Filter] Total before filter : {total_before}")
                    print(f"[KingElvis Filter] Excluded IDs       : {excluded_count}")
                    print(f"[KingElvis Filter] Included IDs       : {included_count}")

                    # ---- APPLY FILTER ----
                    filtered_df = filtered_df[~filtered_df["id"].isin(exclude_ids)]

                metrics["filtered_records"] = (
                    len(filtered_df) if filtered_df is not None else metrics["merged_records"]
                )

                return metrics

            except Exception as e:
                import traceback
                traceback.print_exc()
                print(f"Error calculating metrics: {e}")
                return metrics

        def show_database_metrics_popup():
            """
            Display database metrics with summary cards and expandable detailed table
            (client-approved minimal cards + detailed expander)
            """
            metrics = get_database_records_metrics()

            if not metrics:
                st.error("Unable to calculate database metrics")
                return

            # ---------- CSS ----------
            st.markdown("""
            <style>
            .metric-card {
                background: #f9fafb;
                border-radius: 10px;
                padding: 16px;
                margin-bottom: 10px;
                border-left: 4px solid #4f46e5;
                height: 100%;
            }

            .metric-title {
                font-size: 0.9rem;
                font-weight: 600;
                color: #374151;
                margin-bottom: 6px;
            }

            .metric-value {
                font-size: 1.6rem;
                font-weight: 700;
                color: #111827;
                line-height: 1.2;
            }

            .section-title {
                font-size: 1rem;
                font-weight: 600;
                margin: 18px 0 10px 0;
                color: #111827;
            }
            </style>
            """, unsafe_allow_html=True)

            # ---------- TOP SUMMARY CARDS (NUMBERS ONLY) ----------
            col1, col2, col3 = st.columns(3)

            with col1:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">All DB Records</div>
                    <div class="metric-value">{metrics['db_total_records']:,}</div>
                </div>
                """, unsafe_allow_html=True)

            with col2:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-title">Complete / Used Surveys</div>
                    <div class="metric-value">{metrics['db_used_records']:,}</div>
                </div>
                """, unsafe_allow_html=True)

            with col3:
                st.markdown(f"""
                <div class="metric-card" style="border-left-color:#dc2626;">
                    <div class="metric-title">Final Dashboard Records</div>
                    <div class="metric-value">{metrics['filtered_records']:,}</div>
                </div>
                """, unsafe_allow_html=True)

            # ---------- DETAILED METRICS EXPANDER ----------
            with st.expander("Detailed Metrics Breakdown", expanded=True):

                detailed_rows = [
                    {
                        "Category": "All Total Records",
                        "Count": metrics["db_total_records"],
                        "Details": "Raw combined records from Elvis DB and BabyElvis/Main DB before applying any filters."
                    },
                    {
                        "Category": "Complete / Used Surveys",
                        "Count": metrics["db_used_records"],
                        "Details": (
                            "Records remaining after DB-level filters: "
                            "time availability, INTERV_INIT != 999, "
                            "status != Delete (4), and deduplication."
                        )
                    },
                    {
                        "Category": "Removed by Status = Delete",
                        "Count": metrics["removed_by_status_delete"],
                        "Details": "Records removed from DBs where elvisstatuscode = 4."
                    },
                    {
                        "Category": "Removed by Review",
                        "Count": metrics["removed_by_review"],
                        "Details": (
                            "Records removed based on ReviewTeam sheet "
                            "(Final_Usage = remove / no data)."
                        )
                    },
                    {
                        "Category": "Merged Records",
                        "Count": metrics["merged_records"],
                        "Details": "Union of Elvis and BabyElvis records after DB filters and deduplication."
                    },
                    {
                        "Category": "Final Dashboard Records",
                        "Count": metrics["filtered_records"],
                        "Details": (
                            "Final authoritative dataset used by the dashboard "
                            "after applying ReviewTeam exclusions."
                        )
                    },
                ]

                detailed_df = pd.DataFrame(detailed_rows)
                st.dataframe(detailed_df, use_container_width=True)

            # ---------- FOOTER ----------
            st.markdown(f"""
            <div style="text-align:center; font-size:0.75rem; color:#6b7280; margin-top:14px;">
                Last updated: {metrics['timestamp']}
            </div>
            """, unsafe_allow_html=True)

        def export_elvis_data():
            """
            Connect to the database and download Elvis table as CSV directly
            """
            try:
                from automated_refresh_flow_new import PROJECTS, fetch_data
                
                project_config = PROJECTS[st.session_state["selected_project"]]
                elvis_config = project_config['databases']["elvis"]
                table_name = elvis_config['table']
                database_name = elvis_config["database"]
                
                with st.spinner("🔄 Downloading Elvis data..."):
                    csv_buffer = fetch_data(database_name, table_name)
                    
                    if csv_buffer:
                        # Create filename
                        project_name = st.session_state["selected_project"].lower().replace(" ", "_")
                        file_name = f"{project_name}_elvis_db.csv"
                        
                        # Use the existing CSV buffer directly - no conversion needed
                        st.download_button(
                            label="✅ Download Complete - Click to Save",
                            data=csv_buffer.getvalue(),
                            file_name=file_name,
                            mime="text/csv",
                            key="elvis_download"
                        )
                        
                    else:
                        st.error("❌ Failed to fetch data from Elvis table")
                        
            except Exception as e:
                st.error(f"❌ Error exporting Elvis data: {str(e)}")

        pinned_column='ROUTE_SURVEYEDCode'

        def _query_last_completed(cur):
            """
            Newest completed-survey time in the current schema's raw tables.

            Same rule the header used on the full raw DataFrames: per table, use
            LocalTime if present, else DATE_SUBMITTED (column names matched
            case-insensitively). Returns a datetime or None.
            """
            try:
                cur.execute(
                    """
                    SELECT TABLE_NAME, COLUMN_NAME
                    FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE TABLE_SCHEMA = CURRENT_SCHEMA()
                      AND UPPER(TABLE_NAME) IN ('WKDAY_RAW', 'WKEND_RAW')
                      AND LOWER(COLUMN_NAME) IN ('localtime', 'date_submitted')
                    """
                )
                by_table = {}
                for tbl, col in cur.fetchall() or []:
                    by_table.setdefault(tbl, {})[str(col).lower()] = col
                parts = []
                for tbl, cols in by_table.items():
                    col = cols.get("localtime") or cols.get("date_submitted")
                    if not col:
                        continue
                    tbl_q = '"' + str(tbl).replace('"', '""') + '"'
                    col_q = '"' + str(col).replace('"', '""') + '"'
                    parts.append(
                        f"SELECT MAX(TRY_TO_TIMESTAMP(TO_VARCHAR({col_q}))) AS TS FROM {tbl_q}"
                    )
                if not parts:
                    return None
                cur.execute(f"SELECT MAX(TS) FROM ({' UNION ALL '.join(parts)})")
                row = cur.fetchone()
                return row[0] if row and row[0] is not None else None
            except Exception as e:
                print(f"Last completed date not available: {e}")
                return None

        def _frame_loaded(frames, df_name):
            """True when that table was read (it exists), even if it has no rows.
            A failed/missing table comes back as pd.DataFrame() with no columns."""
            df = (frames or {}).get(df_name)
            return isinstance(df, pd.DataFrame) and len(df.columns) > 0

        # @st.cache(allow_output_mutation=True)  # Use st.cache in Streamlit 1.6.0
        def fetch_dataframes_from_snowflake(
            cache_key,
            schema_override=None,
            only_tables=None,
            table_prefix=None,
            include_raw=False,
            with_last_completed=False,
        ):
            """
            Fetches data from Snowflake tables and returns them as a dictionary of DataFrames.
            If a table is missing or an error occurs, it returns an empty DataFrame.

            schema_override reads that schema instead of the project currently selected.
            only_tables limits the fetch to those Snowflake table names.
            include_raw: wkday_raw / wkend_raw are skipped unless True. They are the
                biggest tables and pages only need them for the raw-data download.
            with_last_completed: also store the newest completed-survey timestamp under
                "_last_completed" (one MAX query instead of loading the raw tables).

            Returns:
                dict: A dictionary where keys are DataFrame names and values are DataFrames.
            """
            # Snowflake connection details
            schema_in_use = schema_override or st.session_state.get("schema", None)
            print("Connecting Snowflake using this schema", schema_in_use)
            conn, conn_owned = _page_connection(schema_override=schema_override)
            cur = conn.cursor()

            # Table-to-DataFrame mapping
            table_to_df_mapping = {
                'wkday_stationwise_comparison': 'wkday_stationwise_df',
                'wkend_stationwise_comparison': 'wkend_stationwise_df',
                'wkday_comparison': 'wkday_df',
                'wkday_dir_comparison': 'wkday_dir_df',
                'wkend_comparison': 'wkend_df',
                'wkend_dir_comparison': 'wkend_dir_df',
                'wkend_time_data': 'wkend_time_df',
                'wkday_time_data': 'wkday_time_df',
                'wkend_raw': 'wkend_raw_df',
                'wkday_raw': 'wkday_raw_df',
                'TOD': 'detail_df',
                'by_interv_totals': 'by_interv_totals_df',
                'by_route_totals': 'by_route_totals_df',
                'survey_detail_totals': 'survey_detail_totals_df',
                'surveyor_report_trends': 'surveyor_report_trends_df',
                'route_report_trends': 'route_report_trends_df',
                'surveyor_report_date_trends': 'surveyor_report_date_trends_df',
                'route_report_date_trends': 'route_report_date_trends_df',
                'route_comparison': 'route_comparison_df',
                'reverse_routes': 'reverse_routes_df',
                'reverse_routes_difference': 'reverse_routes_difference_df',
                'low_response_questions': 'low_response_questions_df',
                'refusal_analysis_report': 'refusal_analysis_df',
                'refusal_race_report': 'refusal_race_df',
                'demographic_review': 'demographic_review_df',
                'refusal_blanks_totals': 'refusal_blanks_totals_df',
                'refusal_blanks_daily': 'refusal_blanks_daily_df',
                'last_survey_date': 'last_survey_date_df',
            }

            if only_tables:
                wanted = {str(name).lower() for name in only_tables}
                table_to_df_mapping = {
                    table_name: df_name
                    for table_name, df_name in table_to_df_mapping.items()
                    if table_name.lower() in wanted
                }
            if not include_raw:
                table_to_df_mapping.pop('wkday_raw', None)
                table_to_df_mapping.pop('wkend_raw', None)

            # Initialize an empty dictionary to hold DataFrames
            dataframes = {}

            try:
                # Loop through each table, fetch its data, and store it in the corresponding DataFrame
                for table_name, df_name in table_to_df_mapping.items():
                    try:
                        # Query to fetch data
                        query_table = f"{table_prefix}{table_name}" if table_prefix else table_name
                        query = f"SELECT * FROM {query_table}"
                        
                        # Execute query and fetch data
                        cur.execute(query)
                        data = cur.fetchall()

                        # Get column names from the cursor description
                        columns = [desc[0] for desc in cur.description] if cur.description else []

                        # Convert data to DataFrame
                        df = pd.DataFrame(data, columns=columns) if data else pd.DataFrame(columns=columns)
                        dataframes[df_name] = df

                        print(f"Data fetched and stored in DataFrame: {df_name}")

                    except Exception as e:
                        # Handle cases where the table doesn't exist or another error occurs
                        print(f"Error fetching data from {table_name}: {e}")
                        dataframes[df_name] = pd.DataFrame()  # Return an empty DataFrame instead of None

                if with_last_completed:
                    dataframes["_last_completed"] = _query_last_completed(cur)

            finally:
                # Close the cursor; the shared page connection stays open for the next click.
                cur.close()
                if conn_owned:
                    conn.close()

            return dataframes

        @st.cache_data(ttl=600, show_spinner=False)
        def fetch_cs_review_from_snowflake(cache_key, schema_name):
            conn = create_snowflake_connection()
            cur = conn.cursor()
            try:
                cur.execute("SELECT * FROM demographic_review_cs")
                data = cur.fetchall()
                columns = [desc[0] for desc in cur.description] if cur.description else []
                return pd.DataFrame(data, columns=columns) if data else pd.DataFrame(columns=columns)
            except Exception as e:
                print(f"[CS survey] demographic_review_cs not available: {e}")
                return pd.DataFrame()
            finally:
                cur.close()
                conn.close()

        # Fetch dataframes from Snowflake
        if "cache_key" not in st.session_state:
            st.session_state["cache_key"] = 0
        # Load only the tables the requested page reads (each table is a separate query).
        # Built from what each page function references. A page not listed here loads
        # every table, exactly like before.
        # Every dashboard page: header counts (wkday/wkend comparison), last refresh
        # (last_survey_date) and the "has data" check + Home CR export (wkday_dir).
        _BASE_PAGE_TABLES = (
            "wkday_comparison", "wkend_comparison", "wkday_dir_comparison", "last_survey_date",
        )
        _PAGE_EXTRA_TABLES = {
            "main": ("wkday_time_data",),
            "weekday": ("wkday_time_data",),
            "weekend": ("wkend_dir_comparison", "wkend_time_data"),
            "timedetails": ("TOD",),
            "dailytotals": ("by_interv_totals", "by_route_totals", "survey_detail_totals"),
            "low_response_questions_tab": ("low_response_questions",),
            "refusal": (
                "refusal_analysis_report", "refusal_race_report",
                "refusal_blanks_totals", "refusal_blanks_daily",
            ),
            "surveyreport": (
                "surveyor_report_trends", "route_report_trends",
                "surveyor_report_date_trends", "route_report_date_trends",
            ),
            "route_comparison": ("route_comparison",),
            "reverse_routes": ("reverse_routes", "reverse_routes_difference", "route_comparison"),
            "demographic": ("demographic_review",),
            "weekday_station": ("wkday_stationwise_comparison",),
            "weekend_station": ("wkend_stationwise_comparison",),
            # Saturday / Sunday pages read their own sat_ / sun_ tables (loaded below).
            "saturday": (), "sunday": (),
            # Rail pages read rail_frames; these pages read no dashboard tables.
            "rail_weekday": (), "rail_weekend": (),
            "rail_weekday_station": (), "rail_weekend_station": (),
            "location_maps": (), "cs_demographic": (),
            "accounts_management": (), "projects_configuration": (), "create_accounts": (),
            "password_update": (), "file_management": (), "view_s3_files": (),
            "demographic_setup": (), "cs_demographic_setup": (), "survey_tracker_setup": (),
            "edit_project_configs": (), "sync_history": (),
        }
        _page_extra = _PAGE_EXTRA_TABLES.get(current_page)
        _page_tables = None if _page_extra is None else _BASE_PAGE_TABLES + tuple(_page_extra)
        dataframes = fetch_dataframes_from_snowflake(
            st.session_state["cache_key"],
            only_tables=_page_tables,
            with_last_completed=True,
        )

        # Separate Saturday / Sunday goals: only projects with the setting ON, and only
        # on the pages that show them (Saturday, Sunday, and the counts on Weekend).
        sat_sun_active = sat_sun_goals_enabled(st.session_state.get("selected_project"))
        sat_sun_frames = {}
        if sat_sun_active and current_page in ("saturday", "sunday", "weekend"):
            if current_page == "weekend":
                _sat_sun_days, _sat_sun_tables = ("SAT", "SUN"), ("wkend_comparison",)
            else:
                _sat_sun_days = (SAT_SUN_PAGE_KEYS[current_page],)
                _sat_sun_tables = ("wkend_comparison", "wkend_dir_comparison", "wkend_time_data")
            for _ss_day in _sat_sun_days:
                sat_sun_frames[_ss_day] = fetch_dataframes_from_snowflake(
                    st.session_state["cache_key"],
                    only_tables=_sat_sun_tables,
                    table_prefix=SAT_SUN_TABLE_PREFIXES[_ss_day],
                )

        # Rail pages:
        # - Oahu-style: sibling "{bus} RAIL" schema, separate Sync Rail
        # - Embedded (CATS + Rail Station Goals toggle): rail_ tables in bus schema, one Sync
        rail_project_name = None
        rail_schema_name = None
        rail_frames = {}
        rail_weekday_records = None
        rail_weekend_records = None
        rail_has_data = False
        cats_combined = False
        rail_goals_warning = None
        rail_goals_ready = False  # CR rail sheets OK, rail not synced yet
        _selected_proj =st.session_state.get("selected_project")
        _rail_pair = paired_rail_project(_selected_proj, schema_value)
        _cats_partner = cats_rail_partner(_selected_proj)
        _embedded_rail = embedded_rail_enabled(_selected_proj)
        if _rail_pair:
            rail_project_name, rail_schema_name = _rail_pair
            cats_combined = bool(_cats_partner) or rail_station_goals_enabled(_selected_proj)
        elif _embedded_rail and rail_station_goals_enabled(_selected_proj):
            # No sibling project: same bus project hosts rail pages via rail_ tables.
            rail_project_name = str(_selected_proj)
            rail_schema_name = selected_schema
            cats_combined = True
        if rail_project_name:
            _rail_tables = None
            if cats_combined:
                _rail_tables = (
                    "wkday_comparison",
                    "wkend_comparison",
                    "wkday_dir_comparison",
                    "wkend_dir_comparison",
                    "wkday_time_data",
                    "wkend_time_data",
                    "wkday_stationwise_comparison",
                    "wkend_stationwise_comparison",
                )
            elif current_page not in RAIL_PAGE_KEYS:
                # wkday_dir_comparison is read only to know whether rail data exists.
                _rail_tables = ("wkday_comparison", "wkend_comparison", "wkday_dir_comparison")
            _rail_prefix = CATS_RAIL_TABLE_PREFIX if cats_combined else None
            try:
                rail_frames = fetch_dataframes_from_snowflake(
                    st.session_state["cache_key"],
                    schema_override=None if cats_combined else rail_schema_name,
                    only_tables=_rail_tables,
                    table_prefix=_rail_prefix,
                )
                # Same check as before (wkday_dir_comparison / rail_wkday_dir_comparison
                # exists), read from this fetch instead of a second connection.
                rail_has_data = _frame_loaded(rail_frames, "wkday_dir_df")
                rail_weekday_records = _survey_total(rail_frames.get("wkday_df"))
                rail_weekend_records = _survey_total(rail_frames.get("wkend_df"))
            except Exception as rail_load_error:
                print(f"Rail sibling load skipped for {rail_project_name}: {rail_load_error}")
                rail_frames = {}
            if rail_station_goals_enabled(_selected_proj) and not rail_has_data:
                try:
                    # Live dict: the imported PROJECTS name goes stale after refresh_projects().
                    import automated_refresh_flow_new as _arf
                    _cr_key = (_arf.PROJECTS.get(_selected_proj) or {}).get("files", {}).get("cr")
                    _status = _cached_rail_cr_status(os.getenv("bucket_name"), _cr_key)
                    if not _status["file_found"]:
                        rail_goals_warning = (
                            f"Rail Station Goals is ON, but the CR file `{_cr_key}` could not be "
                            "opened on S3. Check the CR file name in Edit Project Configs."
                        )
                    elif _status["missing"]:
                        rail_goals_warning = (
                            "Rail Station Goals is ON, but the CR is missing rail goal sheet(s): "
                            f"{', '.join(_status['missing'])}. Add them to the CR, then run Sync."
                        )
                    else:
                        rail_goals_ready = True
                except Exception as _rail_warn_err:
                    print(f"Rail goals warning skipped: {_rail_warn_err}")
                    rail_goals_warning = (
                        "Rail Station Goals is ON, but rail page data is not available yet. "
                        "Confirm the CR has rail sheets, then run Sync."
                    )

        # WKDAY_DIR_COMPARISON exists? Read from the fetch above (no extra connection).
        has_project_data = _frame_loaded(dataframes, "wkday_dir_df")
        print(f"Dataframes fetched. Any data present? {has_project_data}")

        # Access DataFrames from the fetched dataframes dictionary
        wkday_df = dataframes.get('wkday_df', pd.DataFrame())
        wkday_dir_df = dataframes.get('wkday_dir_df', pd.DataFrame())
        wkend_df = dataframes.get('wkend_df', pd.DataFrame())
        wkend_dir_df = dataframes.get('wkend_dir_df', pd.DataFrame())
        wkend_time_df = dataframes.get('wkend_time_df', pd.DataFrame())
        wkday_time_df = dataframes.get('wkday_time_df', pd.DataFrame())
        wkend_raw_df = dataframes.get('wkend_raw_df', pd.DataFrame())
        wkday_raw_df = dataframes.get('wkday_raw_df', pd.DataFrame())
        detail_df = dataframes.get('detail_df', pd.DataFrame())
        surveyor_report_trends_df = dataframes.get('surveyor_report_trends_df', pd.DataFrame())
        route_report_trends_df = dataframes.get('route_report_trends_df', pd.DataFrame())
        surveyor_report_date_trends_df = dataframes.get('surveyor_report_date_trends_df', pd.DataFrame())
        route_report_date_trends_df = dataframes.get('route_report_date_trends_df', pd.DataFrame())

        wkday_stationwise_df = dataframes.get('wkday_stationwise_df', pd.DataFrame())
        wkend_stationwise_df = dataframes.get('wkend_stationwise_df', pd.DataFrame())

        by_interv_totals_df = dataframes.get('by_interv_totals_df', pd.DataFrame())
        by_route_totals_df = dataframes.get('by_route_totals_df', pd.DataFrame())
        survey_detail_totals_df = dataframes.get('survey_detail_totals_df', pd.DataFrame())

        route_comparison_df = dataframes.get('route_comparison_df', pd.DataFrame())
        reverse_routes_df = dataframes.get('reverse_routes_df', pd.DataFrame())
        reverse_routes_difference_df = dataframes.get('reverse_routes_difference_df', pd.DataFrame())
        low_response_questions_df = dataframes.get('low_response_questions_df', pd.DataFrame())

        refusal_analysis_df = dataframes.get('refusal_analysis_df', pd.DataFrame())
        refusal_race_df = dataframes.get('refusal_race_df', pd.DataFrame())
        refusal_blanks_totals_df = dataframes.get('refusal_blanks_totals_df', pd.DataFrame())
        refusal_blanks_daily_df = dataframes.get('refusal_blanks_daily_df', pd.DataFrame())
        demographic_review_df = dataframes.get('demographic_review_df', pd.DataFrame())
        last_survey_date_df = dataframes.get('last_survey_date_df', pd.DataFrame())

        ####################################################################################################

        # Page mapping (shared for forward and reverse lookup)
        PAGE_MAPPING = {
            "🏠︎   Home": "main",
            "🗓︎   WEEKDAY-OVERALL": "weekday",
            "☀︎   WEEKEND-OVERALL": "weekend",
            "☀︎   SATURDAY-OVERALL": "saturday",
            "☀︎   SUNDAY-OVERALL": "sunday",
            "🕒  Time Of Day Details": "timedetails",
            "🗺️  Location Maps": "location_maps",
            "⤓    LOW RESPONSE QUESTIONS": "low_response_questions_tab",
            "↺   All Possible Records": "reverse_routes",
            "⌗  DAILY TOTALS": "dailytotals",
            "∆   Surveyor/Route/Trend Reports": "surveyreport",
            "◉  WEEKDAY StationWise Comparison": "weekday_station",
            "⦾  WEEKEND StationWise Comparison": "weekend_station",
            "🚆  RAIL WEEKDAY": "rail_weekday",
            "🚆  RAIL WEEKEND": "rail_weekend",
            "◉  RAIL WEEKDAY Stations": "rail_weekday_station",
            "⦾  RAIL WEEKEND Stations": "rail_weekend_station",
            "🚫  Refusal Analysis": "refusal",
            "👥  Demographic Review": "demographic",
            "📊  Demographic Setup": "demographic_setup",
            CS_REVIEW_MENU_LABEL: "cs_demographic",
            "⚙️  Accounts Management": "accounts_management",
            "⚙️  Projects Configuration": "projects_configuration",
            "➕  Create Accounts": "create_accounts",
            "🔐  Password Update": "password_update",
        }
        
        # Reverse mapping (page key -> menu item)
        REVERSE_PAGE_MAPPING = {v: k for k, v in PAGE_MAPPING.items()}
        
        def get_page_key(selected_page):
            return PAGE_MAPPING.get(selected_page, "main")
        

        user = st.session_state.get("user")
        if not isinstance(user, dict) or not user:
            # Recover from a rare case where JWT is still valid but user dict was dropped.
            from authentication.auth import decode_jwt

            decoded = decode_jwt(st.session_state.get("token")) if st.session_state.get("token") else None
            if decoded:
                user = {
                    "email": decoded.get("email", ""),
                    "username": decoded.get("username", ""),
                    "role": decoded.get("role", ""),
                }
                st.session_state["user"] = user
            else:
                st.error("Session incomplete. Please log in again.")
                st.session_state["logged_in"] = False
                st.markdown(
                    '<meta http-equiv="refresh" content="0;url=/?page=login">',
                    unsafe_allow_html=True,
                )
                st.stop()
        username = user["username"]
        email = user["email"]
        role = user["role"]
        client_view_active = is_client_view(user)

        if str(role).upper() != "CLIENT":
            # Keep the project-picker cards warm so switching projects shows stats at once.
            try:
                warm_landing_stats(tuple(schema_value.items()))
            except Exception:
                pass

        

        # Sidebar Styling
        st.markdown("""
<style>
    /* === SIDEBAR CONTAINER === */
    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, 
            color-mix(in srgb, var(--secondary-background-color) 95%, var(--background-color)) 0%, 
            var(--background-color) 100%) !important;
        color: var(--text-color);
        box-shadow: 2px 0 15px rgba(0,0,0,0.12);
        border-right: 1px solid rgba(128,128,128,0.15);
        padding-top: 1rem !important;
        animation: slideIn 0.5s cubic-bezier(0.4, 0, 0.2, 1);
        backdrop-filter: blur(10px);
    }

    .od-client-view-chip {
        margin: 8px 0 4px 0;
        padding: 6px 10px;
        border-radius: 8px;
        background: #e0f2fe;
        color: #0c4a6e;
        font-size: 12px;
        font-weight: 600;
        border: 1px solid #7dd3fc;
        text-align: center;
    }

    .od-view-why {
        font-size: 11px;
        color: #4b5563;
        line-height: 1.35;
        margin: 6px 0 2px 0;
    }

    /* === ANIMATIONS === */
    @keyframes slideIn {
        from { transform: translateX(-30px); opacity: 0; }
        to { transform: translateX(0); opacity: 1; }
    }

    @keyframes fadeIn {
        from { opacity: 0; transform: translateY(10px); }
        to { opacity: 1; transform: translateY(0); }
    }

    @keyframes pulse {
        0%, 100% { transform: scale(1); }
        50% { transform: scale(1.05); }
    }

    /* === PROFILE CARD === */
    .profile-card {
        background: radial-gradient(circle at top right, rgb(255 255 255), #ffffff 70%) !important;
        margin: -12px 16px 20px;
        border-radius: 16px;
        padding: 18px;
        text-align: center;
        transition: all 0.4s cubic-bezier(0.4, 0, 0.2, 1);
        border: 1px solid rgba(66, 133, 244, 0.15);
        box-shadow: 0 4px 15px rgba(0,0,0,0.08);
        max-width: calc(100% - 32px);
        box-sizing: border-box;
        animation: fadeIn 0.6s ease-out;
        position: relative;
        overflow: hidden;
    }

    .profile-card::before {
        content: '';
        position: absolute;
        top: 0;
        left: -100%;
        width: 100%;
        height: 100%;
        background: linear-gradient(90deg, 
            transparent, 
            rgba(255,255,255,0.1), 
            transparent);
        transition: left 0.5s;
    }

    .profile-card:hover::before {
        left: 100%;
    }

    .profile-card:hover {
        transform: translateY(-4px) scale(1.02);
        box-shadow: 0 8px 25px rgba(66,133,244,0.3);
        border-color: var(--primary-color);
    }

    /* === PROFILE INITIAL === */
    .profile-initial {
        width: 60px;
        height: 60px;
        border-radius: 50%;
        background: rgb(0 104 148) !important;
        color: white !important;
        display: flex;
        align-items: center;
        justify-content: center;
        font-weight: 700;
        font-size: 1.5rem;
        margin: 0 auto 12px;
        transition: all 0.4s cubic-bezier(0.4, 0, 0.2, 1);
        border: 3px solid rgba(255,255,255,0.4);
        box-shadow: 0 4px 15px rgba(66, 133, 244, 0.4);
        position: relative;
    }

    .profile-initial::after {
        content: '';
        position: absolute;
        width: 100%;
        height: 100%;
        border-radius: 50%;
        border: 2px solid var(--primary-color);
        opacity: 0;
        animation: pulse 2s infinite;
    }

    .profile-card:hover .profile-initial {
        transform: rotate(360deg) scale(1.1);
        box-shadow: 0 6px 20px rgba(66, 133, 244, 0.6);
    }

    /* === PROJECT BADGE === */
    .profile-card > div:last-child {
        border: 1px solid rgba(66, 133, 244, 0.3);
        backdrop-filter: blur(5px);
        transition: all 0.3s ease;
    }

    .profile-card > div:last-child:hover {
        transform: scale(1.05);
        box-shadow: 0 2px 8px rgba(66, 133, 244, 0.3);
    }

    /* === SECTION LABELS === */
    .section-label {
        text-transform: uppercase;
        font-size: 15px;
        font-weight: 600;
        opacity: 0.7;
        margin-top: 16px;
        transition: all 0.3s ease;
        position: relative;
    }

    .section-label::before {
        content: '';
        position: absolute;
        left: 0;
        top: 50%;
        transform: translateY(-50%);
        width: 3px;
        height: 12px;
        background: var(--primary-color);
        border-radius: 2px;
    }

    /* === INPUTS === */
    input[type="text"] {
        background-color: color-mix(in srgb, var(--secondary-background-color) 95%, var(--background-color)) !important;
        color: var(--text-color) !important;
        border: 1px solid rgba(128,128,128,0.25) !important;
        border-radius: 8px !important;
        transition: all 0.3s ease !important;
    }

    input[type="text"]:focus {
        border-color: var(--primary-color) !important;
        box-shadow: 0 0 0 3px rgba(66, 133, 244, 0.1) !important;
        transform: translateY(-1px);
    }

    /* === DROPDOWN === */
    div[data-baseweb="select"] {
        background: color-mix(in srgb, var(--secondary-background-color) 92%, var(--background-color));
        border-radius: 10px;
        transition: all 0.3s ease;
        border: 1px solid rgba(128,128,128,0.2);
    }

    div[data-baseweb="select"]:hover {
        border-color: var(--primary-color);
        box-shadow: 0 2px 8px rgba(66, 133, 244, 0.15);
    }

    /* === COLUMNS === */
    .stColumn {
        flex: 1 !important;
    }

    /* === BUTTONS === */
    .stButton > button, .stDownloadButton > button {
        width: 100% !important;
        color: var(--text-color);
        border-radius: 10px;
        border: 1px solid rgba(128,128,128,0.25) !important;
        font-weight: 500;
        transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
        background: color-mix(in srgb, var(--secondary-background-color) 96%, var(--background-color)) !important;
        position: relative;
        overflow: hidden;
    }

    .stButton > button::before, .stDownloadButton > button::before {
        content: '';
        position: absolute;
        top: 50%;
        left: 50%;
        width: 0;
        height: 0;
        border-radius: 50%;
        background: rgba(255,255,255,0.3);
        transform: translate(-50%, -50%);
        transition: width 0.6s, height 0.6s;
    }

    .stButton > button:hover::before, .stDownloadButton > button:hover::before {
        width: 300px;
        height: 300px;
    }

    .stButton > button:hover, .stDownloadButton > button:hover {
        background-color: var(--primary-color) !important;
        color: #fff !important;
        transform: translateY(-2px);
        box-shadow: 0 6px 15px rgba(66,133,244,0.4);
        border-color: var(--primary-color) !important;
    }

    /* === ACTIVE BUTTON === */
    .active-button > button {
        border-left: 4px solid var(--primary-color);
        background: linear-gradient(90deg, 
            color-mix(in srgb, var(--primary-color) 15%, var(--background-color)) 0%,
            color-mix(in srgb, var(--primary-color) 5%, var(--background-color)) 100%) !important;
        font-weight: 600;
        box-shadow: inset 0 0 10px rgba(66, 133, 244, 0.1);
    }

    /* === BOTTOM BUTTONS === */
    .bottom-buttons {
        position: fixed;
        bottom: 20px;
        left: 0;
        width: 15.5rem;
        padding: 16px;
        background: linear-gradient(180deg,
            transparent 0%,
            color-mix(in srgb, var(--secondary-background-color) 97%, var(--background-color)) 20%);
        z-index: 999;
        transition: all 0.3s ease;
    }

    /* === SPECIAL BUTTONS === */
    #ChangePasswordButton {
        background: linear-gradient(135deg, #2ecc71 0%, #27ae60 100%) !important;
        color: white !important;
        border: none !important;
    }

    #ChangePasswordButton:hover {
        background: linear-gradient(135deg, #27ae60 0%, #229954 100%) !important;
        box-shadow: 0 6px 15px rgba(46, 204, 113, 0.4) !important;
    }

    #LogoutButton {
        background: linear-gradient(135deg, #e63946 0%, #c62828 100%) !important;
        color: white !important;
        border: none !important;
    }

    #LogoutButton:hover {
        background: linear-gradient(135deg, #c62828 0%, #b71c1c 100%) !important;
        box-shadow: 0 6px 15px rgba(230, 57, 70, 0.4) !important;
    }

    /* === SCROLLBAR === */
    [data-testid="stSidebar"]::-webkit-scrollbar {
        width: 8px;
    }

    [data-testid="stSidebar"]::-webkit-scrollbar-thumb {
        background: var(--primary-color);
        border-radius: 10px;
        transition: background 0.3
        }

        /* --- Logout and Change Password Buttons --- */
        #ChangePasswordButton {
            background-color: #2ecc71 !important;
            color: white !important;
        }
        #ChangePasswordButton:hover {
            background-color: #27ae60 !important;
        }

        #LogoutButton {
            background-color: #e63946 !important;
            color: white !important;
        }
        #LogoutButton:hover {
            background-color: #c62828 !important;
        }

        /* --- Ensure text doesn't overflow in collapsed state --- */
        [data-testid="stSidebar"][aria-expanded="false"] * {
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        /* Allow profile card text to wrap properly */
        [data-testid="stSidebar"][aria-expanded="false"] .profile-card * {
            white-space: normal !important;
            word-break: break-word !important;
        }

        </style>
        """, unsafe_allow_html=True)

        st.markdown("""
        <style>
        /* 🌐 GLOBAL BUTTON DESIGN — works for all buttons (sidebar + main page) */
        .stButton > button {
            width: 100%;
            border: none !important;
            padding: 0.6rem 1rem !important;
            border-radius: 10px !important;
            font-weight: 500 !important;
            transition: all 0.25s ease !important;
            cursor: pointer !important;
            font-size: 0.95rem !important;
        }

        /* 🌞 LIGHT THEME STYLE */
        @media (prefers-color-scheme: light) {
            .stButton > button {
                background: #f5f6f7 !important;          /* clean soft gray */
                color: #222 !important;                  /* dark text */
                border: 1px solid #dcdcdc !important;
                box-shadow: 0 2px 5px rgba(0,0,0,0.05);
            }
            .stButton > button:hover {
                background: linear-gradient(90deg, #4285f4, #6fa8ff) !important; /* blue gradient */
                color: #fff !important;                  /* white text on hover */
                border: none !important;
                box-shadow: 0 6px 18px rgba(66,133,244,0.25);
                transform: translateY(-2px);
            }
        }

        /* 🌙 DARK THEME STYLE */
        @media (prefers-color-scheme: dark) {
            .stButton > button {
                background: #2b2f3a !important;           /* deep gray */
                color: #f4f4f4 !important;                /* bright text */
                border: 1px solid rgba(255,255,255,0.08);
                box-shadow: 0 2px 5px rgba(0,0,0,0.25);
            }
            .stButton > button:hover {
                background: linear-gradient(90deg, #4285f4, #6fa8ff) !important; /* blue gradient */
                color: #fff !important;
                box-shadow: 0 6px 18px rgba(66,133,244,0.35);
                transform: translateY(-2px);
            }
        }

        /* 💫 Active button effect (when pressed) */
        .stButton > button:active {
            transform: scale(0.98);
            box-shadow: 0 2px 6px rgba(0,0,0,0.1);
        }

        /* 🔘 Rounded focus ring */
        .stButton > button:focus {
            outline: 2px solid rgba(66,133,244,0.5);
            outline-offset: 2px;
        }

        /* 🔻Bottom fixed buttons section (sidebar only) */
        [data-testid="stSidebar"] .bottom-buttons {
            position: fixed !important;
            bottom: 20px !important;
            left: 12px !important;
            right: 12px !important;
            padding-top: 10px !important;
        }

        /* 🟢 Change Password button */
        #ChangePasswordButton button {
            background-color: #2ecc71 !important;
            color: white !important;
        }
        #ChangePasswordButton button:hover {
            background-color: #27ae60 !important;
        }

        /* 🔴 Logout button */
        #LogoutButton button {
            background-color: #e63946 !important;
            color: white !important;
        }
        #LogoutButton button:hover {
            background-color: #c62828 !important;
        }
        </style>
        """, unsafe_allow_html=True)


        st.markdown("""
        <style>
        /* Sidebar background & theme-aware text */
        [data-testid="stSidebar"] {
            background-color: var(--background-color);
            color: var(--text-color);
        }

        /* Profile Card - theme aware */
        .sidebar-profile {
            background: radial-gradient(circle at top right, rgb(0 98 132), #1988af 70%);
            border: 1px solid rgba(255, 255, 255, 0.1);
            border-radius: 20px;
            padding: 1.2rem;
            text-align: center;
            margin: 1rem 0;
            box-shadow: 0 0 15px rgba(0, 0, 0, 0.1);
        }
        body[data-theme="light"] .sidebar-profile {
            background-color: rgba(240, 248, 255, 0.6);
            border: 1px solid rgba(0, 123, 255, 0.15);
        }
        .sidebar-profile:hover {
            box-shadow: 0 0 20px rgba(0, 123, 255, 0.2);
        }

        /* Text inside profile */
        .sidebar-profile h3 {
            color: var(--text-color);
            font-weight: 600;
            margin-bottom: 0.4rem;
        }
        .sidebar-profile small {
            color: var(--secondary-text-color);
            font-size: 0.8rem;
        }

        /* Search box */
        [data-testid="stTextInput"] input {
            border-radius: 10px;
            border: 1px solid rgba(0, 123, 255, 0.4);
        }

        /* Buttons */
        div[data-testid="stButton"] > button {
            width: 100%;
            border-radius: 12px;
            background-color: #007BFF;
            color: white;
            font-weight: 500;
            transition: all 0.2s ease;
        }
        div[data-testid="stButton"] > button:hover {
            background-color: #fff;
        }

        /* Section labels */
        .sidebar-section-label {
            color: var(--text-color);
            font-size: 0.8rem;
            opacity: 0.7;
            text-transform: uppercase;
            margin-top: 1rem;
        }
        .stButton > button, .stDownloadButton > button {
            background: #006894 !important;
            color: #ffffff !important;
            border: 1px solid #dcdcdc !important;
            border-radius: 12px !important;
            padding: 0.6rem 1.5rem !important;
            font-weight: 500 !important;
            font-size: 0.95rem !important;
            transition: all 0.25s ease !important;
            height: 2.6rem !important;
            white-space: nowrap !important; /* keeps text in one line */
            text-align: center !important;
        }

        .stButton > button:hover, .stDownloadButton > button:hover {
            background: #007aa1 !important;
            color: white !important;
            border: none !important;
            box-shadow: 0 6px 18px rgba(66,133,244,0.25);
            transform: translateY(-2px);
        }
        </style>
        """, unsafe_allow_html=True)

        st.markdown("""
        <style>
        /* Project switcher styles */
        .project-switcher-card {
            background: rgba(255,255,255,0.05);
            border-radius: 10px;
            padding: 12px;
            margin: 8px 0;
            border: 1px solid rgba(255,255,255,0.1);
        }

        .current-project-badge {
            background: linear-gradient(135deg, #667eea, #764ba2);
            color: white;
            padding: 6px 12px;
            border-radius: 20px;
            font-size: 0.8rem;
            font-weight: 600;
            display: inline-block;
            margin: 4px 0;
        }

        [data-testid="stSidebar"][aria-expanded="false"] .project-switcher-card {
            padding: 8px !important;
            margin: 4px 0 !important;
        }
        </style>
        """, unsafe_allow_html=True)
                



        # --- Sidebar Layout ---
        with st.sidebar:
            # --- Profile Section ---
            profile_role_label = str(role)
            if can_use_client_view_switch(email) and client_view_active:
                profile_role_label = (
                    "Super Admin (Client view)"
                    if is_super_admin(email)
                    else f"{str(role).upper()} (Client view)"
                )
            st.markdown(f"""
            <div class="profile-card">
                <div class="profile-initial">{username[0].upper()}</div>
                <div><strong>{username}</strong></div>
                <div style="font-size:12px;color:black;">{email}</div>
                <div style="font-size:12px;color:black;">Role: {profile_role_label}</div>
                <div style="font-size: 11px;color: rgb(255, 255, 255);margin-top: 8px;padding: 4px 8px;background: rgb(0 104 148);border-radius: 6px; !important;">
                    Project: <strong>{st.session_state.get("selected_project", "None")}</strong>
                </div>
            </div>
            """, unsafe_allow_html=True)

            # PM / Super Admin: Client vs Admin dashboard preview (session-only)
            if can_use_client_view_switch(email):
                st.markdown("<div class='section-label'>Dashboard view</div>", unsafe_allow_html=True)
                if "od_view_mode" not in st.session_state:
                    st.session_state.od_view_mode = "admin"
                _view_options = ["Admin view", "Client view"]
                _view_default = (
                    "Client view"
                    if str(st.session_state.get("od_view_mode", "admin")).lower() == "client"
                    else "Admin view"
                )
                if "od_dashboard_view_seg" not in st.session_state:
                    st.session_state.od_dashboard_view_seg = _view_default
                _selected_view = st.segmented_control(
                    "Dashboard view",
                    options=_view_options,
                    key="od_dashboard_view_seg",
                    label_visibility="collapsed",
                    help=(
                        "Use Client view on client calls so the screen matches what they see "
                        "(fewer pages, no Sync or Validation). Use Admin view for your own weekly review."
                    ),
                )
                if _selected_view is None:
                    _selected_view = _view_default
                _new_mode = (
                    "client"
                    if _selected_view == "Client view"
                    else "admin"
                )
                if _new_mode != str(st.session_state.get("od_view_mode", "admin")).lower():
                    st.session_state.od_view_mode = _new_mode
                    st.rerun()
                st.markdown(
                    '<p class="od-view-why">Use <strong>Client view</strong> on client calls so the '
                    "screen matches what they see (fewer pages, no Sync or Validation). "
                    "Use <strong>Admin view</strong> for your own weekly review.</p>",
                    unsafe_allow_html=True,
                )
                client_view_active = is_client_view(user)
                if client_view_active:
                    st.markdown(
                        '<div class="od-client-view-chip">You are seeing the client dashboard</div>',
                        unsafe_allow_html=True,
                    )

            st.markdown('<hr style="border: 0.2px solid black; margin-top: 24px; margin-bottom: 0;">', unsafe_allow_html=True)
            st.markdown("<div class='section-label'>Filters</div>", unsafe_allow_html=True)
            search_query = st.text_input("Search", placeholder="Search here...", label_visibility="collapsed")

            # === ENHANCED PROJECT SWITCHER WITH MODAL ===
            if not client_view_active:
                st.markdown("---")
                st.markdown("<div class='section-label'>Admin Controls</div>", unsafe_allow_html=True)
                
                current_project = st.session_state.get("selected_project", "")
                available_projects = list(schema_value.keys())
                
                # Display current project
                # st.info(f"**Current:** {current_project}")
                
                # Project selection dropdown
                selected_new_project = st.selectbox(
                    "Switch to Project",
                    available_projects,
                    index=available_projects.index(current_project) if current_project in available_projects else 0,
                    key="project_selector",
                    help="Select a project to switch to",
                    label_visibility="collapsed"
                )
                
                #  Direct switch button (no confirmation)
                if selected_new_project != current_project:
                    if st.button("🔄 Switch Project", use_container_width=True, key="switch_project_direct"):
                        # Perform the switch immediately
                        st.session_state["selected_project"] = selected_new_project
                        st.session_state["schema"] = schema_value[selected_new_project]
                        
                        # Clear cached data
                        keys_to_clear = ['wkday_raw_df', 'wkend_raw_df', 'filtered_wkday_df', 'filtered_wkend_df']
                        for key in keys_to_clear:
                            if key in st.session_state:
                                del st.session_state[key]
                        
                        # Show success message
                        st.session_state["show_switch_success"] = True
                        st.session_state["success_project_name"] = selected_new_project
                        st.rerun()
                
                # === AGENCY DROPDOWN FOR LACMTA_FEEDER ===
                if selected_project == "lacmta_feeder":
                    st.markdown("<div class='section-label'>Agency Filter</div>", unsafe_allow_html=True)
                    
                    # Fetch agency names from details file
                    agency_names = get_agency_names("lacmta_feeder")

                    if not agency_names:
                        st.info("No agencies found in details file.")
                    else:
                        # Add "All" option at the beginning
                        agency_options = ["All"] + agency_names
                        
                        # Initialize selected agency in session state
                        if "selected_agency" not in st.session_state:
                            st.session_state.selected_agency = "All"
                        
                        # Agency dropdown
                        selected_agency = st.selectbox(
                            "Select Agency",
                            agency_options,
                            index=agency_options.index(st.session_state.selected_agency) if st.session_state.selected_agency in agency_options else 0,
                            key="agency_selector",
                            help="Filter data by agency",
                            label_visibility="collapsed"
                        )
                        
                        # Update session state if agency changed
                        if selected_agency != st.session_state.get("selected_agency"):
                            st.session_state.selected_agency = selected_agency
                            st.rerun()
                        
                        # Show current selection
                        if st.session_state.selected_agency != "All":
                            st.info(f"**Filtering by:** {st.session_state.selected_agency}")

            

            st.markdown("<div class='section-label'>Dashboard Pages</div>", unsafe_allow_html=True)

            # --- Menu Items ---
            if client_view_active:
                # Client role, or staff previewing Client view
                menu_items = [
                    "🏠︎   Home",
                    "🗓︎   WEEKDAY-OVERALL", 
                    "☀︎   WEEKEND-OVERALL",
                    "🕒  Time Of Day Details",
                    "🗺️  Location Maps",
                    "👥  Demographic Review",
                    # Refusal Analysis is staff-only (removed from Client View per Jason).
                ]
            else:
                menu_items = [
                    "🏠︎   Home",
                    "🗓︎   WEEKDAY-OVERALL",
                    "☀︎   WEEKEND-OVERALL",
                    "🕒  Time Of Day Details"
                ]

                if 'actransit' in selected_project or 'salem' in selected_project or 'lacmta_feeder' in selected_project:
                    menu_items.extend(["🚫  Refusal Analysis",
                    "🗺️  Location Maps","👥  Demographic Review"])

                if 'kcata' in selected_project or ('actransit' in selected_project or 'salem' in selected_project or 'lacmta_feeder' in selected_project and 'rail' not in schema_key):
                    menu_items.append("↺   All Possible Records")

                if any(p in selected_project for p in ['lacmta_feeder', 'kcata', 'actransit', 'salem']):
                    menu_items.extend(["⌗  DAILY TOTALS", "∆   Surveyor/Route/Trend Reports"])

                if 'rail' in schema_key:
                    menu_items.extend(["◉  WEEKDAY StationWise Comparison", "⦾  WEEKEND StationWise Comparison"])

                # New/unknown projects (e.g. LACMTA_TEST_4): show full dashboard menu when nothing above matched
                if len(menu_items) == 4 and selected_project:
                    menu_items.extend(["🚫  Refusal Analysis",
                        "🗺️  Location Maps", "👥  Demographic Review"])
                    if 'rail' not in schema_key:
                        menu_items.append("↺   All Possible Records")
                    menu_items.extend(["⌗  DAILY TOTALS", "∆   Surveyor/Route/Trend Reports"])
                    if 'rail' in schema_key:
                        menu_items.extend(["◉  WEEKDAY StationWise Comparison", "⦾  WEEKEND StationWise Comparison"])

            if hide_weekend:
                menu_items = [item for item in menu_items if item not in WEEKEND_MENU_LABELS]

            if sat_sun_active and "☀︎   WEEKEND-OVERALL" in menu_items:
                _we_at = menu_items.index("☀︎   WEEKEND-OVERALL") + 1
                menu_items[_we_at:_we_at] = [m for m in SAT_SUN_MENU_ITEMS if m not in menu_items]

            if rail_project_name:
                for rail_item in RAIL_MENU_ITEMS:
                    if rail_item not in menu_items:
                        menu_items.append(rail_item)

            cs_review_available = project_has_cs_review(st.session_state.get("selected_project"))
            if cs_review_available and CS_REVIEW_MENU_LABEL not in menu_items:
                if "👥  Demographic Review" in menu_items:
                    menu_items.insert(menu_items.index("👥  Demographic Review") + 1, CS_REVIEW_MENU_LABEL)
                else:
                    menu_items.append(CS_REVIEW_MENU_LABEL)

            # --- Session State ---
            if "selected_page" not in st.session_state:
                st.session_state.selected_page = "🏠︎   Home"

            if hide_weekend and (
                current_page in WEEKEND_PAGE_KEYS
                or st.session_state.get("selected_page") in WEEKEND_MENU_LABELS
                or st.session_state.get("sidebar_menu") in WEEKEND_MENU_LABELS
            ):
                st.session_state.selected_page = "🏠︎   Home"
                st.session_state.sidebar_menu = "🏠︎   Home"
                st.query_params["page"] = "main"
                st.rerun()

            if not rail_project_name and (
                current_page in RAIL_PAGE_KEYS
                or st.session_state.get("selected_page") in RAIL_MENU_ITEMS
                or st.session_state.get("sidebar_menu") in RAIL_MENU_ITEMS
            ):
                st.session_state.selected_page = "🏠︎   Home"
                st.session_state.sidebar_menu = "🏠︎   Home"
                st.query_params["page"] = "main"
                st.rerun()

            if not sat_sun_active and (
                current_page in SAT_SUN_PAGE_KEYS
                or st.session_state.get("selected_page") in SAT_SUN_MENU_ITEMS
                or st.session_state.get("sidebar_menu") in SAT_SUN_MENU_ITEMS
            ):
                st.session_state.selected_page = "🏠︎   Home"
                st.session_state.sidebar_menu = "🏠︎   Home"
                st.query_params["page"] = "main"
                st.rerun()

            if not cs_review_available and (
                current_page == "cs_demographic"
                or st.session_state.get("selected_page") == CS_REVIEW_MENU_LABEL
                or st.session_state.get("sidebar_menu") == CS_REVIEW_MENU_LABEL
            ):
                st.session_state.selected_page = "🏠︎   Home"
                st.session_state.sidebar_menu = "🏠︎   Home"
                st.query_params["page"] = "main"
                st.rerun()
            
            # Check if current page is a management page
            management_page_keys = [
                "accounts_management",
                "create_accounts",
                "password_update",
                "file_management",
                "view_s3_files",
                "demographic_setup",
                "cs_demographic_setup",
                "survey_tracker_setup",
                "edit_project_configs",
                "sync_history",
            ]
            is_management_page = current_page in management_page_keys
            
            # Management page mapping
            management_mapping = {
                "accounts_management": "⚙️  Accounts Management",
                "projects_configuration": "⚙️  Projects Configuration",
                "edit_project_configs": "✏️  Edit Project Configs",
                "create_accounts": "➕  Create Accounts",
                "password_update": "🔐  Password Update",
                "file_management": "📁  File Management",
                "view_s3_files": "📦  View S3 Files",
                "demographic_setup": "📊  Demographic Setup",
                "cs_demographic_setup": CS_SETUP_MENU_LABEL,
                "survey_tracker_setup": "📋  Survey Tracker Setup",
                "sync_history": "🔄  Sync History",
            }
            
            # --- Sync state from URL/current_page BEFORE rendering widgets ---
            if not is_management_page:
                # dashboard page
                if current_page in REVERSE_PAGE_MAPPING:
                    st.session_state.selected_page = REVERSE_PAGE_MAPPING[current_page]
                if "selected_management_page" in st.session_state:
                    del st.session_state.selected_management_page
            else:
                # management page
                st.session_state.selected_page = "🏠︎   Home"
                if current_page in management_mapping:
                    st.session_state.selected_management_page = management_mapping[current_page]

            # Ensure widget keys exist and are consistent
            if "sidebar_menu" not in st.session_state:
                st.session_state.sidebar_menu = st.session_state.selected_page

            if "page_history" not in st.session_state:
                st.session_state.page_history = []
            if st.session_state.pop("page_history_back", False):
                st.session_state.page_history_current = current_page
            else:
                previous_page = st.session_state.get("page_history_current")
                if previous_page and previous_page != current_page:
                    history = st.session_state.page_history
                    if not history or history[-1] != previous_page:
                        history.append(previous_page)
                    st.session_state.page_history = history[-20:]
                st.session_state.page_history_current = current_page

            def _go_back():
                history = list(st.session_state.get("page_history") or [])
                dest = history.pop() if history else "main"
                st.session_state.page_history = history
                st.session_state.page_history_back = True
                st.query_params["page"] = dest
                if "back" in st.query_params:
                    del st.query_params["back"]
                st.rerun()

            def on_dashboard_change():
                # Called when dashboard dropdown changes. Navigate whenever the chosen page
                # is not the page being shown (e.g. Home picked while on Edit Project Configs).
                new_val = st.session_state.sidebar_menu
                if not new_val:
                    return
                if new_val != st.session_state.selected_page or get_page_key(new_val) != current_page:
                    st.session_state.selected_page = new_val
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = get_page_key(new_val)

            # --- Dashboard dropdown (NO dynamic index) ---
            if not has_project_data and not rail_has_data:
                st.warning("No data available for the selected project yet. Please check back later or run sync.")
            else:
                # On a dashboard page the dropdown shows that page. On admin pages (Edit Project
                # Configs, File Management, ...) it shows a placeholder instead of "Home", so
                # choosing Home is a real change and actually goes Home.
                _on_menu_page = (
                    not is_management_page
                    and st.session_state.selected_page in menu_items
                    and get_page_key(st.session_state.selected_page) == current_page
                )
                st.session_state.sidebar_menu = st.session_state.selected_page if _on_menu_page else None
                st.selectbox(
                    "Dashboard page selector",
                    menu_items,
                    key="sidebar_menu",
                    label_visibility="collapsed",
                    placeholder="Go to a dashboard page…",
                    on_change=on_dashboard_change,
                )

            # --- Survey Assignment Manager (hidden in Client view) ---
            current_user_email = st.session_state.get("user", {}).get("email", "")
            current_user_role = st.session_state.get("user", {}).get("role", "")
            user_portals = allowed_portals(current_user_email, current_user_role)
            if (
                not client_view_active
                and can_access_survey_assignment_manager(current_user_email, current_user_role)
            ):
                st.markdown(
                    '<hr style="border: 0.2px solid black; margin-top: 24px; margin-bottom: 12px;">',
                    unsafe_allow_html=True,
                )
                if st.button("Survey Assignment Manager", use_container_width=True, type="primary"):
                    st.query_params["page"] = "field_assignments"
                    st.rerun()

            # --- Management section for super admins (hidden in Client view) ---
            if is_super_admin(current_user_email) and not client_view_active:
                st.markdown(
                    '<hr style="border: 0.2px solid black; margin-top: 24px; margin-bottom: 12px;">',
                    unsafe_allow_html=True,
                )
                st.markdown("<div class='section-label'>Management</div>", unsafe_allow_html=True)

            if len(user_portals) > 1 and not client_view_active:
                if st.button("Switch Portal", use_container_width=True):
                    st.query_params["page"] = "portal_select"
                    st.rerun()

            if is_super_admin(current_user_email) and not client_view_active:
                if st.button("Accounts Management", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "accounts_management"
                    st.rerun()
                if st.button("Sync History", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "sync_history"
                    st.rerun()
                if st.button("Projects Configuration", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "projects_configuration"
                    st.rerun()

                if st.button("Edit Project Configs", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "edit_project_configs"
                    st.rerun()
                
                # File Management button
                if st.button("File Management", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "file_management"
                    st.rerun()
                
                # View S3 Files button
                if st.button("View S3 Files", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "view_s3_files"
                    st.rerun()

                # Demographic Setup button
                if st.button("Demographic Setup", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "demographic_setup"
                    st.rerun()

                if st.button("CS Demographic Setup", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "cs_demographic_setup"
                    st.rerun()

                if st.button("Survey Tracker Setup", use_container_width=True, type="primary"):
                    st.session_state.selected_page = "🏠︎   Home"
                    if "selected_management_page" in st.session_state:
                        del st.session_state.selected_management_page
                    st.query_params["page"] = "survey_tracker_setup"
                    st.rerun()

            # --- Bottom Buttons ---
            st.markdown('<hr style="border: 0.2px solid black; margin-top: 24px; margin-bottom: 0;">', unsafe_allow_html=True)
            st.markdown('<div class="bottom-buttons">', unsafe_allow_html=True)
            if st.button('Change Password', key='ChangePasswordButton'):
                send_change_password_email(st.session_state['user']['email'])
            if st.button("Logout", key='LogoutButton'):
                logout()
            st.markdown('</div>', unsafe_allow_html=True) 


        # === ADD PROFESSIONAL HEADER HERE - REPLACE YOUR CURRENT HEADER ===
        def create_professional_header():
            from zoneinfo import ZoneInfo
            # Safe defaults for newly created schemas with no tables/data yet
            weekday_records = 0
            weekend_records = 0
            total_records = 0
            formatted_date = "Awaiting Data"
            most_recent_completed_date = None
            if not has_project_data:
                pass
            else:
                # =====================================================
                # GET LAST SYNC DATE FROM SNOWFLAKE
                # =====================================================
                # Try to get Last_Sync_Date from last_survey_date_df
                if not last_survey_date_df.empty and 'Last_Sync_Date' in last_survey_date_df.columns:
                    last_sync_value = last_survey_date_df['Last_Sync_Date'].iloc[0]
                    if pd.notna(last_sync_value):
                        try:
                            # Convert to datetime - handle both string and datetime objects
                            last_sync_datetime = pd.to_datetime(last_sync_value, errors='coerce')
                            
                            if pd.notna(last_sync_datetime):
                                # If it's a pandas Timestamp, convert to datetime
                                if isinstance(last_sync_datetime, pd.Timestamp):
                                    last_sync_datetime = last_sync_datetime.to_pydatetime()
                                
                                # Convert to America/Chicago timezone if needed
                                if last_sync_datetime.tzinfo is None:
                                    last_sync_datetime = last_sync_datetime.replace(tzinfo=ZoneInfo("America/Chicago"))
                                else:
                                    last_sync_datetime = last_sync_datetime.astimezone(ZoneInfo("America/Chicago"))
                                
                                formatted_date = last_sync_datetime.strftime("%Y-%m-%d %H:%M:%S %Z")
                            else:
                                # Fallback to current time if parsing fails
                                last_refresh_utc = datetime.datetime.now(ZoneInfo("America/Chicago"))
                                formatted_date = last_refresh_utc.strftime("%Y-%m-%d %H:%M:%S %Z")
                        except Exception as e:
                            # Fallback to current time if any error occurs
                            print(f"Error parsing Last_Sync_Date: {e}")
                            last_refresh_utc = datetime.datetime.now(ZoneInfo("America/Chicago"))
                            formatted_date = last_refresh_utc.strftime("%Y-%m-%d %H:%M:%S %Z")
                    else:
                        # Fallback to current time if value is NaN
                        last_refresh_utc = datetime.datetime.now(ZoneInfo("America/Chicago"))
                        formatted_date = last_refresh_utc.strftime("%Y-%m-%d %H:%M:%S %Z")
                else:
                    # Fallback to current time if dataframe is empty or column doesn't exist
                    last_refresh_utc = datetime.datetime.now(ZoneInfo("America/Chicago"))
                    formatted_date = last_refresh_utc.strftime("%Y-%m-%d %H:%M:%S %Z")

                # === DATE SETUP ===
                current_date = datetime.datetime.now()

                # Most recent "Completed" date: one MAX query on the raw tables
                # (LocalTime, else DATE_SUBMITTED) instead of downloading them on every click.
                most_recent_completed_date = dataframes.get("_last_completed")
                if most_recent_completed_date is not None and pd.isna(most_recent_completed_date):
                    most_recent_completed_date = None

                if has_project_data:
                    try:
                        weekday_records = int(wkday_df["# of Surveys"].sum())
                    except:
                        weekday_records = 0

                    try:
                        weekend_records = int(wkend_df["# of Surveys"].sum())
                    except:
                        weekend_records = 0

                total_records = weekday_records + weekend_records

            # === STYLING ===
            st.markdown("""
            <style>
            .professional-header {
                background: linear-gradient(135deg, #356AE6 0%, #7AB8FF 100%);
                border-radius: 18px;
                padding: 2rem 2.5rem;
                margin-bottom: 2.2rem;
                color: #fff;
                position: relative;
                box-shadow: 0 6px 20px rgba(0, 0, 0, 0.08);
                border: 1px solid rgba(170, 200, 255, 0.6);
                overflow: hidden;
                margin-top: -80px;
            }
           
            .professional-header::before {
                content: '';
                position: absolute;
                inset: 0;
                background: rgb(0, 104, 148);
                z-index: 0;
            }

            .header-content {
                display: flex;
                justify-content: space-between;
                align-items: center; /* ✅ vertically center everything */
                position: relative;
                z-index: 1;
                gap: 1rem;
            }

            .header-left {
                display: flex;
                flex-direction: column;
                justify-content: center;
                align-self: center;
                flex: 0 0 340px;
                min-width: 320px;
                gap: 0.25rem;
            }

            .header-titles {
                display: flex;
                flex-direction: column;
                gap: 0.25rem;
            }

            .header-left h1 {
                margin: 0;
                padding: 0;
                font-size: 2.05rem;
                font-weight: 700;
                line-height: 1.15;
                color: #fff;
            }

            .header-left p {
                font-size: 0.9rem;
                font-weight: 400;
                opacity: 0.85;
                margin: 0;
                line-height: 1.3;
                color: #fff;
                white-space: nowrap;
            }

            .metric-group {
                display: flex;
                gap: 0.6rem;
                flex-wrap: wrap;
                justify-content: flex-end;
            }

            .metric-card {
                background: rgba(255,255,255,0.6);
                backdrop-filter: blur(12px);
                border-radius: 10px;
                border: 1px solid rgba(180, 200, 255, 0.5);
                padding: 0.75rem 1rem;
                text-align: center;
                min-width: 130px;
                transition: all 0.25s ease;
                box-shadow: 0 2px 6px rgba(0,0,0,0.05);
        }

        .metric-card:hover {
            transform: translateY(-2px);
            box-shadow: 0 4px 12px rgba(0,0,0,0.08);
            background: rgba(255,255,255,0.7);
        }

        .metric-label {
            font-size: 0.8rem;
            font-weight: 500;
            color: #123f72;
            margin-bottom: 4px;
        }

        .metric-value {
            font-size: 1.05rem;
            font-weight: 600;
            color: #1e3a5f;
            background: #ffffff;
            padding: 4px 10px;
            border-radius: 6px;
            display: inline-block;
            font-family: 'Roboto Mono', 'Menlo', monospace;
            letter-spacing: -0.3px;
        }

        @media (max-width: 1200px) {
            .header-content {
                flex-direction: column;
                align-items: flex-start;
                gap: 1.2rem;
            }
            .metric-group {
                flex-wrap: wrap;
            }
            .header-left h1 {
                font-size: 1.9rem;
            }
        }
        </style>
        """, unsafe_allow_html=True)

            weekend_metric_html = ""
            if not hide_weekend:
                weekend_metric_html = f"""
                        <div class="metric-card">
                            <p class="metric-label">Weekend Records</p>
                            <p class="metric-value">{weekend_records:,}</p>
                        </div>"""

            rail_metric_html = ""
            if rail_project_name:
                rail_weekday_label = (
                    f"{rail_weekday_records:,}" if rail_weekday_records is not None else "Awaiting Data"
                )
                rail_weekend_label = (
                    f"{rail_weekend_records:,}" if rail_weekend_records is not None else "Awaiting Data"
                )
                rail_metric_html = f"""
                        <div class="metric-card">
                            <p class="metric-label">Rail Weekday Records</p>
                            <p class="metric-value">{rail_weekday_label}</p>
                        </div>
                        <div class="metric-card">
                            <p class="metric-label">Rail Weekend Records</p>
                            <p class="metric-value">{rail_weekend_label}</p>
                        </div>"""

            # === HEADER CONTENT ===
            st.html(
                '<div class="professional-header">'
                '<div class="header-content">'
                '<div class="header-left">'
                '<div class="header-titles">'
                "<h1>Completion Report</h1>"
                "<p>Comprehensive Route Performance Overview</p>"
                "</div>"
                "</div>"
                '<div class="metric-group">'
                '<div class="metric-card">'
                '<p class="metric-label">Weekday Records</p>'
                f'<p class="metric-value">{weekday_records:,}</p>'
                "</div>"
                f"{weekend_metric_html}{rail_metric_html}"
                '<div class="metric-card">'
                '<p class="metric-label">⏱ Last Refresh</p>'
                f'<p class="metric-value">{formatted_date}</p>'
                "</div>"
                '<div class="metric-card">'
                '<p class="metric-label">Last Completed</p>'
                "<p class=\"metric-value\">"
                f"{most_recent_completed_date.strftime('%Y-%m-%d %H:%M:%S') if most_recent_completed_date else 'Awaiting Data'}"
                "</p>"
                "</div>"
                "</div>"
                "</div>"
                "</div>"
            )

        # Call the function right after your sidebar
        _back_history = st.session_state.get("page_history") or []
        _back_target = _back_history[-1] if _back_history else None
        if not _back_target and current_page not in ("main", "", None):
            _back_target = "main"
        if _back_target and _back_target != current_page:
            st.markdown(
                """
                <style>
                div[class*="st-key-dashboard_back"] {
                    position: relative;
                    z-index: 8;
                    width: fit-content;
                    height: 0;
                    margin: 0 0 0 0.15rem;
                    overflow: visible;
                }
                div[class*="st-key-dashboard_back"] button {
                    position: relative;
                    top: -2.45rem;
                    width: auto;
                    min-height: 1.75rem;
                    background: rgba(255, 255, 255, 0.16);
                    color: #fff;
                    border: 1px solid rgba(255, 255, 255, 0.75);
                    border-radius: 999px;
                    padding: 0.05rem 0.75rem;
                    font-size: 0.85rem;
                    font-weight: 600;
                }
                div[class*="st-key-dashboard_back"] button:hover {
                    background: rgba(255, 255, 255, 0.3);
                    color: #fff;
                    border-color: #fff;
                }
                .professional-header { padding-top: 3.15rem !important; }
                </style>
                """,
                unsafe_allow_html=True,
            )
            if st.button("← Back", key="dashboard_back"):
                _go_back()
        create_professional_header()
        # === END PROFESSIONAL HEADER ===

        if client_view_active and can_use_client_view_switch(email):
            st.info(
                "Client view is on — this matches what the client sees. "
                "Switch back to **Admin view** in the sidebar when you are done."
            )

        # === SUCCESS MESSAGE (Auto-disappearing) ===
        if st.session_state.get("show_switch_success", False):
            success_project = st.session_state.get("success_project_name", "")
            
            # Success message that auto-disappears
            success_placeholder = st.empty()
            with success_placeholder.container():
                st.success(f"✅ Successfully switched to **{success_project}**! Loading new data...")
            
            # Auto-remove after 2 seconds
            time.sleep(2)
            success_placeholder.empty()
            
            # Clear the success state
            del st.session_state["show_switch_success"]
            del st.session_state["success_project_name"]
####################################################################################################



        def filter_dataframe(df, query):
            if query:
                df = df[df.apply(lambda row: row.astype(str).str.contains(query, case=False).any(), axis=1)]

            return df

        def time_details(details_df):
            if 'kcata' in selected_project:
                # Check if columns exist before renaming
                column_mapping = {
                    'OPPO_TIME[CODE]': 'Time Period Code',
                    'TIME_ON[Code]': 'Time Code',
                    'TIME_ON': 'Time Description',
                    'TIME_PERIOD[Code]': 'Period Code',
                    'TIME_PERIOD': 'Period Description',
                    'START_TIME': 'Start Time',
                    'AGENCY': 'Agency',
                    'WKEND_TIME_PERIOD[Code]': 'Weekend Period Code',
                    'WKEND_TIME_PERIOD': 'Weekend Period Description'
                }
                details_df = details_df.rename(columns=column_mapping)
            
            st.dataframe(details_df, height=670, use_container_width=True)
            
            if st.button("Home Page"):
                st.query_params["page"] = "main"
                st.rerun()


        
        def check_all_characters_present(df, columns_to_check):
            # Function to clean a string by removing underscores and square brackets and converting to lowercase
            def clean_string(s):
                return s.replace('_', '').replace('[', '').replace(']', '').replace(' ','').replace('#','').lower()

            # Clean and convert all column names in df to lowercase for case-insensitive comparison
            df_columns_lower = [clean_string(column) for column in df.columns]

            # Clean and convert the columns_to_check list to lowercase for case-insensitive comparison
            columns_to_check_lower = [clean_string(column) for column in columns_to_check]

            # Use a list comprehension to filter columns
            matching_columns = [column for column in df.columns if clean_string(column) in columns_to_check_lower]

            return matching_columns

        def get_dynamic_direction_columns(dir_df):
            """For new projects: derive direction-level columns from dataframe. Preserves order: base, optional day/station, (n) Collect/Remain, (n) Goal."""
            base = [c for c in ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED'] if c in dir_df.columns]
            for opt in ['STATION_ID', 'STATION_NAME', 'Day', 'DAY']:
                if opt in dir_df.columns and opt not in base:
                    base.append(opt)
            period_pattern = re.compile(r'^\((\d+)\) (Collect|Remain|Goal)$')
            matches = [(c, period_pattern.match(c)) for c in dir_df.columns if period_pattern.match(c)]
            if not matches:
                return base
            periods = sorted(set(int(m.group(1)) for _, m in matches))
            ordered = []
            for n in periods:
                for suffix in ['Collect', 'Remain', 'Goal']:
                    col = f'({n}) {suffix}'
                    if col in dir_df.columns:
                        ordered.append(col)
            return base + ordered

        def get_dynamic_time_columns(time_df):
            """For new projects: derive time columns from time dataframe."""
            fixed = ['Display_Text', 'Original Text', 'Time Range']
            cols = [c for c in fixed if c in time_df.columns]
            numeric_cols = [c for c in time_df.columns if str(c).strip().isdigit()]
            numeric_cols.sort(key=lambda x: int(x))
            return cols + numeric_cols

        def get_dynamic_route_level_columns(route_df):
            """For new projects: derive route-level columns (ROUTE_SURVEYEDCode, ROUTE_SURVEYED, optional day, Goal, # of Surveys, Remaining)."""
            base = [c for c in ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED'] if c in route_df.columns]
            for opt in ['Day', 'DAY']:
                if opt in route_df.columns:
                    base.append(opt)
                    break
            for c in ['Route Level Goal', '# of Surveys', 'Remaining']:
                if c in route_df.columns:
                    base.append(c)
            return base

        def get_dynamic_station_columns(station_df):
            """For new projects: derive station-wise columns from dataframe."""
            base = [c for c in ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'STATION_ID', 'STATION_NAME'] if c in station_df.columns]
            period_pattern = re.compile(r'^\((\d+)\) (Collect|Remain|Goal)$')
            matches = [(c, period_pattern.match(c)) for c in station_df.columns if period_pattern.match(c)]
            if not matches:
                return base
            periods = sorted(set(int(m.group(1)) for _, m in matches))
            ordered = []
            for n in periods:
                for suffix in ['Collect', 'Remain', 'Goal']:
                    col = f'({n}) {suffix}'
                    if col in station_df.columns:
                        ordered.append(col)
            return base + ordered

        def main_page(data1, data2, data3, route_level_title="Route Level Comparison", route_goal_label=None):
            """Main page display with dynamic data"""
            # -------------------------------
            # Overall Dashboard Description with full table
            # -------------------------------
            if selected_project == "lacmta_feeder":
                with st.expander(" Overview of Time Periods and Column Definitions", expanded=False):
                    st.markdown("**This table explains how each time period (1–4) maps to actual survey codes and times:**")

                    # Full table as Jason wanted
                    time_table = pd.DataFrame([
                        [1, 'AM PEAK', 'AM1', 'Before 5:00 am'],
                        [1, 'AM PEAK', 'AM2', '5:00 am - 6:00 am'],
                        [1, 'AM PEAK', 'AM3', '6:00 am - 7:00 am'],
                        [1, 'AM PEAK', 'MID1', '7:00 am - 8:00 am'],
                        [1, 'AM PEAK', 'MID2', '8:00 am - 9:00 am'],
                        [2, 'MIDDAY', 'MID7', '9:00 am - 10:00 am'],
                        [2, 'MIDDAY', 'MID3', '10:00 am - 11:00 am'],
                        [2, 'MIDDAY', 'MID4', '11:00 am - 12:00 pm'],
                        [2, 'MIDDAY', 'MID5', '12:00 pm - 1:00 pm'],
                        [2, 'MIDDAY', 'MID6', '1:00 pm - 2:00 pm'],
                        [3, 'PM PEAK', 'PM1', '2:00 pm - 3:00 pm'],
                        [3, 'PM PEAK', 'PM2', '3:00 pm - 4:00 pm'],
                        [3, 'PM PEAK', 'PM3', '4:00 pm - 5:00 pm'],
                        [3, 'PM PEAK', 'PM4', '5:00 pm - 6:00 pm'],
                        [3, 'PM PEAK', 'PM5', '6:00 pm - 7:00 pm'],
                        [4, 'EVENING', 'PM6', '7:00 pm - 8:00 pm'],
                        [4, 'EVENING', 'PM7', '8:00 pm - 9:00 pm'],
                        [4, 'EVENING', 'PM8', '9:00 pm - 10:00 pm'],
                        [4, 'EVENING', 'PM9', 'After 10:00 pm'],
                    ], columns=["TIME_PERIOD[Code]", "TIME_PERIOD", "TIME_ON[Code]", "TIME_ON"])

                    st.dataframe(time_table, use_container_width=True, hide_index=True)

                    # Description of Goal / Collect / Remain
                    st.markdown("""
                    **Column Definitions (applies to all tables below):**  
                    - **Goal** → Planned number of surveys for this time period  
                    - **Collect** → Surveys actually completed  
                    - **Remain** → Surveys still needed to meet the goal (Goal - Collect, minimum 0)  
                    """)

            tab_cr, tab_time = st.tabs(["CR", "Time of Day Details"])

            with tab_cr:
                combined = combine_direction_and_route_level(data1, data3)
                if "SINGLE_ROUTE_STATION" in combined.columns:
                    st.caption(
                        "Inbound and outbound stay side by side. "
                        "The station total is repeated on both directions."
                    )
                else:
                    st.caption(
                        "Inbound and outbound stay side by side. "
                        "The route total is repeated on both directions."
                    )
                filtered_combined = filter_dataframe(combined, search_query)
                render_styled_dataframe(filtered_combined, height=720, key="grid_cr")

            with tab_time:
                time_goals = data1.copy() if isinstance(data1, pd.DataFrame) else pd.DataFrame()
                time_collected = data2.copy() if isinstance(data2, pd.DataFrame) else pd.DataFrame()
                col_time, col_overall = st.columns([1.4, 1])

                with col_time:
                    st.subheader("Time Range Data")
                    filtered_df2 = filter_dataframe(time_collected, search_query)
                    render_styled_dataframe(filtered_df2, height=500, key="grid2")

                with col_overall:
                    st.subheader("Time Period OverAll Data")
                    expected_cols = [
                        col for col in time_goals.columns if _CR_PERIOD_COLUMN.match(str(col)) and str(col).endswith("Goal")
                    ]
                    collected_cols = [col for col in time_collected.columns if str(col).isdigit()]
                    expected_cols = sorted(
                        expected_cols,
                        key=lambda x: int(_CR_PERIOD_COLUMN.match(str(x)).group(1)),
                    )
                    collected_cols = sorted(collected_cols, key=lambda x: int(x))

                    if expected_cols:
                        time_goals[expected_cols] = time_goals[expected_cols].apply(pd.to_numeric, errors="coerce").fillna(0)
                    if collected_cols:
                        time_collected[collected_cols] = time_collected[collected_cols].apply(
                            pd.to_numeric, errors="coerce"
                        ).fillna(0)

                    period_count = max(len(expected_cols), len(collected_cols))
                    expected_values = (
                        time_goals[expected_cols].sum().values if expected_cols else np.zeros(period_count)
                    )
                    collected_values = (
                        time_collected[collected_cols].sum().values if collected_cols else np.zeros(period_count)
                    )
                    if len(expected_values) != len(collected_values):
                        width = max(len(expected_values), len(collected_values))
                        expected_values = np.pad(expected_values, (0, width - len(expected_values)))
                        collected_values = np.pad(collected_values, (0, width - len(collected_values)))
                    difference = np.maximum(expected_values - collected_values, 0)
                    result_df = pd.DataFrame(
                        {
                            "Time Period": [str(i + 1) for i in range(len(difference))],
                            "Collected Totals": collected_values.astype(int),
                            "Expected Totals": expected_values.astype(int),
                            "Remaining": difference.astype(int),
                        }
                    )
                    filtered_df4 = filter_dataframe(result_df, search_query)
                    render_styled_dataframe(filtered_df4, height=400, key="grid4")


        def weekday_page():
            st.title("Weekday OverAll Data")
            if 'uta' in selected_project:
                wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','STATION_ID',  '(0) Collect', '(0) Remain','(1) Collect', '(1) Remain',
                                        '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain','(5) Collect', '(5) Remain',
                                        '(0) Goal','(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal','(5) Goal']
                wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4','5']
                wkday_df_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']
            elif 'tucson' in selected_project:
                wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                        '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                        '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                wkday_df_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']
            elif 'lacmta_feeder' in selected_project:
                wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                        '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                        '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                wkday_df_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']
            elif 'kcata' in selected_project or 'actransit' in selected_project or 'salem' in selected_project:
                wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                        '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                        '(5) Collect', '(5) Remain',
                                        '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal', '(5) Goal']
                wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4','5']
                wkday_df_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']
            else:
                # New/unknown projects: derive columns from data dynamically
                wkday_dir_columns = get_dynamic_direction_columns(wkday_dir_df)
                wkday_time_columns = get_dynamic_time_columns(wkday_time_df)
                wkday_df_columns = get_dynamic_route_level_columns(wkday_df)
                if not wkday_dir_columns or not wkday_time_columns:
                    st.warning("Could not detect direction or time columns for this project. Showing available columns.")
                    wkday_dir_columns = wkday_dir_columns or list(wkday_dir_df.columns)
                    wkday_time_columns = wkday_time_columns or list(wkday_time_df.columns)
                if not wkday_df_columns:
                    wkday_df_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']
                
            # day_column_present = check_all_characters_present(wkday_dir_df, ["day"])
            # if day_column_present:
            #     wkday_dir_columns.insert(2,day_column_present[0])
            main_page(
                wkday_dir_df[cols_with_cr_sort(wkday_dir_df, wkday_dir_columns)],
                wkday_time_df[[c for c in wkday_time_columns if c in wkday_time_df.columns]],
                wkday_df[cols_with_cr_sort(wkday_df, wkday_df_columns)],
            )
            if st.button("Home Page"):
                st.query_params["page"] = "main"
                st.rerun()

        def _render_weekend_overall(wkend_dir_df, wkend_time_df, wkend_df, title="Weekend OverAll Data", day_counts=None):
            """Weekend page layout. Also used by the Saturday / Sunday pages with their own tables."""
            st.title(title)
            if day_counts:
                for _col, (_label, _n) in zip(st.columns(len(day_counts)), day_counts.items()):
                    _col.metric(f"{_label} Records", f"{_n:,}" if _n is not None else "Awaiting Data")
            day_column_present = check_all_characters_present(wkend_dir_df, ["day"])
            route_level_day_column_present = check_all_characters_present(wkend_df, ["day"])
            if 'uta' in selected_project:

                # day_column_present = check_all_characters_present(wkend_dir_df, ["day"])
                print(day_column_present)
                if day_column_present:
                    # print(wkend_dir_columns)
                    print("Inside If Condition")
                    wkend_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED',day_column_present[0],'STATION_ID',  '(0) Collect', '(0) Remain','(1) Collect', '(1) Remain',
                        '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain','(5) Collect', '(5) Remain',
                        '(0) Goal','(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal','(5) Goal']
                else:
                    wkend_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','STATION_ID',  '(0) Collect', '(0) Remain','(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain','(5) Collect', '(5) Remain',
                                            '(0) Goal','(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal','(5) Goal']
                wkend_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4','5']
                if route_level_day_column_present:
                    wkend_df_columns=['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED',route_level_day_column_present[0],'Route Level Goal', '# of Surveys', 'Remaining']
                else:
                    wkend_df_columns=['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','Route Level Goal', '# of Surveys', 'Remaining']
            elif 'tucson' in selected_project:
                if day_column_present:
                    wkend_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', day_column_present[0],'(1) Collect', '(1) Remain',
                                        '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                        '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                else:
                    wkend_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                            '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                wkend_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                if route_level_day_column_present:
                    wkend_df_columns=['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED',route_level_day_column_present[0],'Route Level Goal', '# of Surveys', 'Remaining']
                else: 
                    wkend_df_columns=['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','Route Level Goal', '# of Surveys', 'Remaining']
                # wkend_df_columns=['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','Day' ,'Route Level Goal', '# of Surveys', 'Remaining']
            elif 'lacmta_feeder' in selected_project:
                wkend_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                        '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                        '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                wkend_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                wkend_df_columns=['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','Route Level Goal', '# of Surveys', 'Remaining']
            elif 'kcata' in selected_project or 'actransit' in selected_project or 'salem' in selected_project:
                for col in ['(5) Collect', '(5) Remain', '(5) Goal']:
                    if col not in wkend_dir_df.columns:
                        wkend_dir_df[col] = 0

                wkend_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                        '(2) Collect', '(2) Remain', 
                                        '(3) Collect', '(3) Remain', 
                                        '(4) Collect', '(4) Remain',
                                        '(5) Collect', '(5) Remain',
                                        '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal', '(5) Goal']
                wkend_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4','5']
                wkend_df_columns=['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','Route Level Goal', '# of Surveys', 'Remaining']
            else:
                # New/unknown projects: derive columns from data dynamically
                wkend_dir_columns = get_dynamic_direction_columns(wkend_dir_df)
                wkend_time_columns = get_dynamic_time_columns(wkend_time_df)
                wkend_df_columns = get_dynamic_route_level_columns(wkend_df)
                if not wkend_dir_columns:
                    wkend_dir_columns = list(wkend_dir_df.columns)
                if not wkend_time_columns:
                    wkend_time_columns = list(wkend_time_df.columns)
                if not wkend_df_columns:
                    wkend_df_columns = list(wkend_df.columns)

            main_page(
                wkend_dir_df[cols_with_cr_sort(wkend_dir_df, wkend_dir_columns)],
                wkend_time_df[[c for c in wkend_time_columns if c in wkend_time_df.columns]],
                wkend_df[cols_with_cr_sort(wkend_df, wkend_df_columns)],
            )

            if st.button("Home Page"):
                st.query_params["page"] = "main"
                st.rerun()

        def weekend_page():
            # Projects with separate Saturday / Sunday goals also show both counts here.
            _day_counts = None
            if sat_sun_active:
                _day_counts = {
                    "Saturday": _survey_total((sat_sun_frames.get("SAT") or {}).get("wkend_df")),
                    "Sunday": _survey_total((sat_sun_frames.get("SUN") or {}).get("wkend_df")),
                }
            _render_weekend_overall(
                wkend_dir_df, wkend_time_df, wkend_df, "Weekend OverAll Data", day_counts=_day_counts
            )

        def sat_sun_page(day_code):
            """Saturday or Sunday page: the Weekend layout with that day's own goals and surveys."""
            label = "Saturday" if day_code == "SAT" else "Sunday"
            frames = sat_sun_frames.get(day_code) or {}
            if not _frame_loaded(frames, "wkend_dir_df"):
                st.title(f"{label} OverAll Data")
                st.info(f"No {label} data yet. Run **Sync** to load the {label} goals and surveys.")
                return
            _render_weekend_overall(
                frames["wkend_dir_df"],
                frames.get("wkend_time_df", pd.DataFrame()),
                frames.get("wkend_df", pd.DataFrame()),
                f"{label} OverAll Data",
            )

        # if "page_type" not in st.session_state:
        #     st.session_state["page_type"] = "weekday"  # Default page
        def weekday_station_page():
            st.subheader('Route StationWise Comparison(WeekDAY)')
            if 'tucson' in selected_project:
                wkday_stationwise_columns=[ 'ROUTE_SURVEYEDCode','ROUTE_SURVEYED','STATION_ID','STATION_NAME','(1) Collect', '(1) Remain',
                                    '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain', 
                                     '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
            elif 'kcata rail' in selected_project:    
                wkday_stationwise_columns=[ 'ROUTE_SURVEYEDCode','ROUTE_SURVEYED','STATION_ID','STATION_NAME','(1) Collect', '(1) Remain',
                                    '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain', '(5) Collect', '(5) Remain',
                                     '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal', '(5) Goal']
            else:
                # New/unknown projects: derive station columns from data dynamically
                wkday_stationwise_columns = get_dynamic_station_columns(wkday_stationwise_df)
                if not wkday_stationwise_columns:
                    wkday_stationwise_columns = list(wkday_stationwise_df.columns)
            filtered_df = filter_dataframe(wkday_stationwise_df[[c for c in wkday_stationwise_columns if c in wkday_stationwise_df.columns]], search_query)

            # render_aggrid(filtered_df,500,'ROUTE_SURVEYEDCode',1)
            st.dataframe(filtered_df, use_container_width=True, hide_index=True)

            if st.button("Home Page"):
                st.query_params()
                st.rerun()

        def weekend_station_page():
            st.subheader('Route StationWise Comparison(WeekEND)')
            if 'tucson' in selected_project or 'kcata_rail' in selected_project:
                wkend_stationwise_columns=[ 'ROUTE_SURVEYEDCode','ROUTE_SURVEYED','STATION_ID','STATION_NAME','(1) Collect', '(1) Remain',
                                    '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain', 
                                     '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
            elif 'kcata rail' in selected_project:    
                wkend_stationwise_columns=[ 'ROUTE_SURVEYEDCode','ROUTE_SURVEYED','STATION_ID','STATION_NAME','(1) Collect', '(1) Remain',
                                    '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain', '(5) Collect', '(5) Remain',
                                     '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal', '(5) Goal']
            else:
                # New/unknown projects: derive station columns from data dynamically
                wkend_stationwise_columns = get_dynamic_station_columns(wkend_stationwise_df)
                if not wkend_stationwise_columns:
                    wkend_stationwise_columns = list(wkend_stationwise_df.columns)

            filtered_df = filter_dataframe(wkend_stationwise_df[[c for c in wkend_stationwise_columns if c in wkend_stationwise_df.columns]], search_query)

            # render_aggrid(filtered_df,500,'ROUTE_SURVEYEDCode',1)
            st.dataframe(filtered_df, use_container_width=True, hide_index=True)
            if st.button("Home Page"):
                st.query_params()
                st.rerun()

        def _rail_frame(name):
            frame = rail_frames.get(name, pd.DataFrame())
            return frame if isinstance(frame, pd.DataFrame) else pd.DataFrame()

        def _with_day_column(frame, columns):
            columns = list(columns)
            day_col = _cr_day_column(frame)
            if day_col and day_col not in columns and "ROUTE_SURVEYED" in columns:
                columns.insert(columns.index("ROUTE_SURVEYED") + 1, day_col)
            return columns

        def rail_overall_page(day):
            """Rail completion report, read from the rail schema while the bus project stays selected."""
            is_weekday = day == "weekday"
            st.title("Rail Weekday" if is_weekday else "Rail Weekend")
            if cats_combined:
                st.caption(f"{rail_project_name} tables are in this project's schema.")
            else:
                st.caption(f"{rail_project_name}. Bus and rail stay in their own schemas.")
            if not rail_has_data:
                st.info("No rail data yet. Use **Sync** on this page to load it." if cats_combined else "No rail data yet. Use **Sync Rail** on this page to load it.")
                return
            if is_weekday:
                dir_df = _rail_frame("wkday_dir_df")
                time_df = _rail_frame("wkday_time_df")
                route_df = _rail_frame("wkday_df")
            else:
                dir_df = _rail_frame("wkend_dir_df")
                time_df = _rail_frame("wkend_time_df")
                route_df = _rail_frame("wkend_df")
            if dir_df.empty and route_df.empty:
                st.info("No rail rows for this day yet. Run Sync to refresh them." if cats_combined else "No rail rows for this day yet. Use **Sync Rail** to refresh them.")
                return
            frontend_cols = get_frontend_time_period_columns(rail_project_name)
            if frontend_cols:
                dir_columns, time_columns = frontend_cols
                route_columns = [
                    "ROUTE_SURVEYEDCode",
                    "ROUTE_SURVEYED",
                    "Route Level Goal",
                    "# of Surveys",
                    "Remaining",
                ]
            else:
                dir_columns = get_dynamic_direction_columns(dir_df) or list(dir_df.columns)
                time_columns = get_dynamic_time_columns(time_df) or list(time_df.columns)
                route_columns = get_dynamic_route_level_columns(route_df) or list(route_df.columns)
            dir_columns = _with_day_column(dir_df, dir_columns)
            route_columns = _with_day_column(route_df, route_columns)
            main_page(
                dir_df[cols_with_cr_sort(dir_df, dir_columns)],
                time_df[[c for c in time_columns if c in time_df.columns]],
                route_df[cols_with_cr_sort(route_df, route_columns)],
                route_level_title="Station Level Comparison",
                route_goal_label="Station Level Goal",
            )

        def rail_station_page(day):
            is_weekday = day == "weekday"
            st.subheader(
                "Rail StationWise Comparison (Weekday)"
                if is_weekday
                else "Rail StationWise Comparison (Weekend)"
            )
            if cats_combined:
                st.caption(f"{rail_project_name} tables are in this project's schema.")
            else:
                st.caption(f"{rail_project_name}. Bus and rail stay in their own schemas.")
            frame_name = "wkday_stationwise_df" if is_weekday else "wkend_stationwise_df"
            station_df = _rail_frame(frame_name)
            if not rail_has_data or station_df.empty:
                st.info("No rail station data yet. Use **Sync** on this page to load it." if cats_combined else "No rail station data yet. Use **Sync Rail** on this page to load it.")
                return
            station_columns = get_dynamic_station_columns(station_df) or list(station_df.columns)
            station_columns = _with_day_column(station_df, station_columns)
            visible = station_df[[c for c in station_columns if c in station_df.columns]]
            st.dataframe(
                filter_dataframe(visible, search_query),
                use_container_width=True,
                hide_index=True,
            )

        def low_response_questions_page():
            st.title("📋 LOW RESPONSE QUESTIONS")
            # Load the low response questions dataframe
            low_response_questions_df = dataframes['low_response_questions_df']
            
            # Check if the dataframe exists and is not empty
            if low_response_questions_df is not None and not low_response_questions_df.empty:
                # st.subheader("📋 LOW RESPONSE QUESTIONS")
                st.dataframe(low_response_questions_df, use_container_width=True, hide_index=True)
            else:
                st.warning("No low response questions data available.")

            # Navigation
            if st.button("🔙 Home Page"):
                st.query_params["page"] = "main"
                st.rerun()

        def daily_totals_page():
            if not dataframes.get('survey_detail_totals_df', pd.DataFrame()).empty:
                st.title("Daily Totals - Interviewer and Route Level")
                
                # Create tabs
                tab1, tab2 = st.tabs(["Daily Totals Summary", "Interviewer Records"])
                
                with tab1:
                    # Load Snowflake-extracted DataFrames
                    by_interv_totals_df = dataframes['by_interv_totals_df']
                    by_route_totals_df = dataframes['by_route_totals_df']
                    survey_detail_totals_df = dataframes['survey_detail_totals_df']

                    # Standardize column names to uppercase for consistent access
                    survey_detail_totals_df.columns = survey_detail_totals_df.columns.astype(str).str.strip().str.upper()

                    # Ensure DATE column exists
                    if 'DATE' not in survey_detail_totals_df.columns:
                        st.error("❌ 'DATE' column not found in survey_detail_totals_df.")
                        st.stop()

                    # Convert DATE column to datetime.date and handle errors
                    survey_detail_totals_df['DATE'] = pd.to_datetime(survey_detail_totals_df['DATE'], errors='coerce').dt.date

                    # Extract unique values for filters
                    all_dates = sorted(survey_detail_totals_df['DATE'].dropna().astype(str).unique())
                    all_intervs = sorted(survey_detail_totals_df['INTERV_INIT'].dropna().unique())

                    # Summary cards
                    total_surveys = survey_detail_totals_df['COUNT'].sum()
                    unique_interviewers = survey_detail_totals_df['INTERV_INIT'].nunique()
                    active_routes = survey_detail_totals_df['ROUTE'].nunique()

                    col1, col2, col3 = st.columns(3)
                    with col1:
                        st.metric("Total Surveys", f"{total_surveys:,}")
                    with col2:
                        st.metric("Unique Interviewers", unique_interviewers)
                    with col3:
                        st.metric("Active Routes", active_routes)

                    # Create filter controls in a single row at the top - Interviewer first, then Date
                    filter_col1, filter_col2 = st.columns(2)
                    with filter_col1:
                        selected_interv = st.selectbox(
                            "Filter by Interviewer:",
                            options=[None] + list(all_intervs),
                            format_func=lambda x: x if x else "— All Interviewers —"
                        )
                    with filter_col2:
                        selected_date = st.selectbox(
                            "Filter by Date:",
                            options=[None] + list(all_dates),
                            format_func=lambda x: x if x else "— All Dates —"
                        )

                    # Function to add total row
                    def add_total_row(df, index_col):
                        if not df.empty:
                            total_row = df.select_dtypes(include=['number']).sum()
                            total_row[index_col] = 'Total'
                            return pd.concat([df, total_row.to_frame().T], ignore_index=True)
                        return df

                    # Function to filter columns while keeping all rows
                    def filter_date_columns(df, date_col, selected_date_str):
                        if selected_date_str is None:
                            return df
                        
                        # Keep index column, selected date column (if exists), and Total column
                        cols_to_keep = [df.columns[0]]  # First column (index)
                        
                        # Find the matching date column
                        date_cols = [col for col in df.columns if str(col).split()[0] == selected_date_str]
                        if date_cols:
                            cols_to_keep.append(date_cols[0])
                        
                        # Keep Total column if it exists
                        if 'Total' in df.columns:
                            cols_to_keep.append('Total')
                        
                        return df[cols_to_keep]

                    # Function to format date columns
                    def format_date_columns(df):
                        # Format date columns (those that can be parsed as dates)
                        for col in df.columns:
                            try:
                                # Try to parse the column name as a date
                                pd.to_datetime(col)
                                # If successful, format it
                                df = df.rename(columns={col: str(col).split()[0]})
                            except:
                                continue
                        return df

                    # Process data based on filters
                    if selected_date or selected_interv:
                        # Filter the detail data based on selections
                        filtered_detail = survey_detail_totals_df.copy()
                        
                        if selected_date:
                            filtered_detail = filtered_detail[filtered_detail['DATE'].astype(str) == selected_date]
                        
                        if selected_interv:
                            filtered_detail = filtered_detail[filtered_detail['INTERV_INIT'] == selected_interv]

                        # Process interviewer data
                        if not filtered_detail.empty:
                            # Pivot interviewer data
                            interv_filtered = filtered_detail.pivot_table(
                                index='INTERV_INIT',
                                columns='DATE',
                                values='COUNT',
                                aggfunc='sum',
                                fill_value=0
                            ).reset_index()
                            
                            # Add Total column
                            interv_filtered['Total'] = interv_filtered.select_dtypes(include=['number']).sum(axis=1)
                            
                            # Format date columns
                            interv_filtered = format_date_columns(interv_filtered)
                            
                            # Add Total row
                            interv_filtered_with_total = add_total_row(interv_filtered, 'INTERV_INIT')
                            
                            # Filter columns if date is selected
                            if selected_date:
                                interv_filtered_with_total = filter_date_columns(interv_filtered_with_total, 'DATE', selected_date)
                        else:
                            # Create empty DataFrame with correct structure
                            columns = ['INTERV_INIT'] + ([selected_date] if selected_date else []) + ['Total']
                            interv_filtered_with_total = pd.DataFrame(columns=columns)

                        # Process route data
                        if not filtered_detail.empty:
                            # Pivot route data
                            route_filtered = filtered_detail.pivot_table(
                                index='ROUTE',
                                columns='DATE',
                                values='COUNT',
                                aggfunc='sum',
                                fill_value=0
                            ).reset_index()
                            
                            # Add Total column
                            route_filtered['Total'] = route_filtered.select_dtypes(include=['number']).sum(axis=1)
                            
                            # Format date columns
                            route_filtered = format_date_columns(route_filtered)
                            
                            # Add Total row
                            route_filtered_with_total = add_total_row(route_filtered, 'ROUTE')
                            
                            # Filter columns if date is selected
                            if selected_date:
                                route_filtered_with_total = filter_date_columns(route_filtered_with_total, 'DATE', selected_date)
                        else:
                            # Create empty DataFrame with correct structure
                            columns = ['ROUTE'] + ([selected_date] if selected_date else []) + ['Total']
                            route_filtered_with_total = pd.DataFrame(columns=columns)
                    else:
                        
                        # Format date columns in the original dataframes if needed
                        interv_filtered_with_total = format_date_columns(by_interv_totals_df)
                        route_filtered_with_total = format_date_columns(by_route_totals_df)
                        

                    # Main content layout
                    col1, col2 = st.columns([1.3, 2])
                    
                    with col1:
                        st.subheader("👤 Interviewer Totals")
                        st.dataframe(interv_filtered_with_total, use_container_width=True, hide_index=True)

                    with col2:
                        st.subheader("🛣️ Route Totals")
                        st.dataframe(route_filtered_with_total, use_container_width=True, hide_index=True)

                    # Navigation
                    if st.button("🔙 Home Page", key="daily_totals_home"):
                        st.query_params["page"] = "main"
                        st.rerun()
                
                with tab2:
                    st.subheader("Interviewer Records - Field Supervisor View")
                    st.markdown("**View all records created by an interviewer for a specific day**")
                    
                    try:
                        # Fetch the dataset from elvis database
                        from automated_refresh_flow_new import PROJECTS, fetch_data
                        from automated_sync_flow_constants_maps import KCATA_HEADER_MAPPING
                        
                        project_config = PROJECTS[st.session_state["selected_project"]]
                        
                        # Use elvis database
                        if "elvis" in project_config["databases"]:
                            conf = project_config["databases"]["elvis"]
                            csv_buffer = fetch_data(conf["database"], conf["table"])
                            
                            if csv_buffer:
                                with st.spinner("🔄 Loading interviewer records data..."):
                                    csv_buffer.seek(0)
                                    interviewer_records_df = pd.read_csv(csv_buffer, low_memory=False)
                                    interviewer_records_df = interviewer_records_df.drop(index=0).reset_index(drop=True)
                                    
                                    # Apply header mapping if needed
                                    if selected_project in ["KCATA", "KCATA RAIL", "ACTRANSIT", "SALEM", "LACMTA_FEEDER"]:
                                        interviewer_records_df.columns = interviewer_records_df.columns.str.strip()
                                        interviewer_records_df = interviewer_records_df.rename(columns=KCATA_HEADER_MAPPING)
                                        # Remove first row if it's a header row
                                        if not interviewer_records_df.empty and interviewer_records_df.iloc[0].isnull().all():
                                            interviewer_records_df = interviewer_records_df.drop(index=0)
                                    
                                    interviewer_records_df = interviewer_records_df.reset_index(drop=True)
                                    
                                    # Apply LACMTA agency filter if needed
                                    selected_agency = st.session_state.get("selected_agency")
                                    if selected_project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":
                                        interviewer_records_df, _ = apply_lacmta_agency_filter(
                                            df=interviewer_records_df,
                                            project=selected_project,
                                            agency=selected_agency,
                                            bucket_name=os.getenv("bucket_name"),
                                            project_config=project_config
                                        )
                                    
                                    st.success(f"✅ Loaded {len(interviewer_records_df):,} records")
                            else:
                                st.error("❌ Failed to fetch data from database")
                                interviewer_records_df = pd.DataFrame()
                        else:
                            st.error("❌ Database configuration not found")
                            interviewer_records_df = pd.DataFrame()
                        
                        if not interviewer_records_df.empty:
                            # Get column names using check_all_characters_present
                            id_col = check_all_characters_present(interviewer_records_df, ['id'])
                            id_col = id_col[0] if id_col else None
                            
                            interv_init_col = check_all_characters_present(interviewer_records_df, ['intervinit'])
                            interv_init_col = interv_init_col[0] if interv_init_col else None
                            
                            localtime_col = check_all_characters_present(interviewer_records_df, ['localtime'])
                            localtime_col = localtime_col[0] if localtime_col else None
                            
                            route_code_col = check_all_characters_present(interviewer_records_df, ['routesurveyedcode'])
                            route_code_col = route_code_col[0] if route_code_col else None
                            
                            route_name_col = check_all_characters_present(interviewer_records_df, ['routesurveyed'])
                            route_name_col = route_name_col[0] if route_name_col else None
                            
                            have5min_code_col = check_all_characters_present(interviewer_records_df, ['have5minforsurvecode'])
                            have5min_code_col = have5min_code_col[0] if have5min_code_col else None
                            
                            have5min_col = check_all_characters_present(interviewer_records_df, ['have5minforsurve'])
                            have5min_col = have5min_col[0] if have5min_col else None
                            
                            timeon_code_col = check_all_characters_present(interviewer_records_df, ['timeoncode'])
                            timeon_code_col = timeon_code_col[0] if timeon_code_col else None
                            
                            timeon_col = check_all_characters_present(interviewer_records_df, ['timeon'])
                            timeon_col = timeon_col[0] if timeon_col else None
                            
                            register_win_code_col = check_all_characters_present(interviewer_records_df, ['registertowinyncode'])
                            register_win_code_col = register_win_code_col[0] if register_win_code_col else None
                            
                            register_win_col = check_all_characters_present(interviewer_records_df, ['registertowinyn'])
                            register_win_col = register_win_col[0] if register_win_col else None
                            
                            survey_lang_code_col = check_all_characters_present(interviewer_records_df, ['surveylanguagecode'])
                            survey_lang_code_col = survey_lang_code_col[0] if survey_lang_code_col else None
                            
                            survey_lang_col = check_all_characters_present(interviewer_records_df, ['surveylanguage'])
                            survey_lang_col = survey_lang_col[0] if survey_lang_col else None
                            
                            lat_col = check_all_characters_present(interviewer_records_df, ['elvisuserloc1lat'])
                            lat_col = lat_col[0] if lat_col else None
                            
                            lon_col = check_all_characters_present(interviewer_records_df, ['elvisuserloc1long'])
                            lon_col = lon_col[0] if lon_col else None
                            
                            # Check if required columns exist
                            required_cols = [id_col, interv_init_col, localtime_col]
                            missing_cols = [col for col in required_cols if col is None]
                            
                            if missing_cols:
                                st.error(f"❌ Missing required columns: {missing_cols}")
                                st.write("Available columns:", interviewer_records_df.columns.tolist()[:20])
                            else:
                                # Prepare the dataframe with standardized column names
                                display_df = interviewer_records_df.copy()
                                
                                # Convert LocalTime to datetime for filtering
                                if localtime_col:
                                    display_df['LocalTime'] = pd.to_datetime(display_df[localtime_col], errors='coerce')
                                    display_df['Date'] = display_df['LocalTime'].dt.date
                                
                                # Get unique dates and interviewers
                                if 'Date' in display_df.columns:
                                    all_dates = sorted(display_df['Date'].dropna().astype(str).unique())
                                else:
                                    all_dates = []
                                
                                if interv_init_col:
                                    all_intervs = sorted(display_df[interv_init_col].dropna().unique())
                                else:
                                    all_intervs = []
                                
                                # Filters
                                filter_col1, filter_col2 = st.columns(2)
                                with filter_col1:
                                    selected_date = st.selectbox(
                                        "Select Date:",
                                        options=[None] + list(all_dates),
                                        format_func=lambda x: x if x else "— Select Date —",
                                        key="interviewer_records_date"
                                    )
                                
                                with filter_col2:
                                    selected_interv = st.selectbox(
                                        "Select Interviewer (Initial):",
                                        options=[None] + list(all_intervs),
                                        format_func=lambda x: x if x else "— Select Interviewer —",
                                        key="interviewer_records_interv"
                                    )
                                
                                # Filter data
                                filtered_display_df = display_df.copy()
                                
                                if selected_date:
                                    filtered_display_df = filtered_display_df[filtered_display_df['Date'].astype(str) == selected_date]
                                
                                if selected_interv and interv_init_col:
                                    filtered_display_df = filtered_display_df[filtered_display_df[interv_init_col] == selected_interv]
                                
                                # Show record count
                                total_records = len(filtered_display_df)
                                st.info(f"📊 Showing {total_records:,} records")
                                
                                # Summary table for Have5MinForSurve breakdown
                                if not filtered_display_df.empty and have5min_col:
                                    st.markdown("---")
                                    
                                    # Get value counts for Have5MinForSurve
                                    participation_counts = filtered_display_df[have5min_col].value_counts()
                                    
                                    # Create summary data
                                    summary_data = []
                                    for value, count in participation_counts.items():
                                        if pd.notna(value) and str(value).strip() != '':
                                            percentage = (count / total_records * 100) if total_records > 0 else 0
                                            summary_data.append({
                                                'Response': str(value).strip(),
                                                'Count': int(count),
                                                'Percentage': f"{percentage:.1f}%"
                                            })
                                    
                                    if summary_data:
                                        summary_df = pd.DataFrame(summary_data)
                                        summary_df = summary_df.sort_values('Count', ascending=False)
                                        
                                        # Calculate participation rate (Yes responses)
                                        yes_responses = summary_df[
                                            summary_df['Response'].str.contains('Yes|yes|participate|1', case=False, na=False)
                                        ]['Count'].sum()
                                        participation_rate = (yes_responses / total_records * 100) if total_records > 0 else 0
                                        
                                        refusals = total_records - yes_responses
                                        refusal_rate = (refusals / total_records * 100) if total_records > 0 else 0
                                        
                                        # ============================================
                                        # QUICK SNAPSHOT - Always Visible
                                        # ============================================
                                        st.subheader("📋 Quick Snapshot - Participation Summary")
                                        
                                        # Top metrics row
                                        metric_col1, metric_col2, metric_col3 = st.columns(3)
                                        
                                        with metric_col1:
                                            st.metric("Total Records", f"{total_records:,}")
                                        
                                        with metric_col2:
                                            st.metric("Participations", f"{yes_responses:,}", f"{participation_rate:.1f}%")
                                        
                                        with metric_col3:
                                            st.metric("Refusals", f"{refusals:,}", f"{refusal_rate:.1f}%")
                                        
                                        # Prepare display dataframe (outside expanders for reuse)
                                        display_summary_df = summary_df.copy()
                                        display_summary_df.columns = ['Response Type', 'Count', 'Percentage']
                                        
                                        # Add category for color coding
                                        def get_category(response):
                                            response_lower = str(response).lower()
                                            if 'yes' in response_lower or 'participate' in response_lower or (response_lower.startswith('1') and len(response_lower) == 1):
                                                return 'yes'
                                            elif 'no' in response_lower or 'refused' in response_lower or 'refusal' in response_lower:
                                                return 'no'
                                            else:
                                                return 'other'
                                        
                                        display_summary_df['Category'] = display_summary_df['Response Type'].apply(get_category)
                                        
                                        # ============================================
                                        # DETAILED BREAKDOWN - In Expander
                                        # ============================================
                                        with st.expander("📊 Detailed Breakdown (Visual Cards)", expanded=False):
                                            # Display as cards in columns for better visual appeal
                                            num_rows = len(display_summary_df)
                                            cols_per_row = 2
                                            
                                            for i in range(0, num_rows, cols_per_row):
                                                row_cols = st.columns(cols_per_row)
                                                for j, col in enumerate(row_cols):
                                                    if i + j < num_rows:
                                                        row = display_summary_df.iloc[i + j]
                                                        category = row['Category']
                                                        
                                                        with col:
                                                            # Determine colors based on category
                                                            if category == 'yes':
                                                                bg_color = "#d1fae5"
                                                                text_color = "#065f46"
                                                                border_color = "#10b981"
                                                            elif category == 'no':
                                                                bg_color = "#fee2e2"
                                                                text_color = "#991b1b"
                                                                border_color = "#ef4444"
                                                            else:
                                                                bg_color = "#f3f4f6"
                                                                text_color = "#374151"
                                                                border_color = "#6b7280"
                                                            
                                                            st.markdown(f"""
                                                            <div style="
                                                                background-color: {bg_color};
                                                                border-left: 4px solid {border_color};
                                                                padding: 1rem;
                                                                border-radius: 8px;
                                                                margin-bottom: 1rem;
                                                                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
                                                            ">
                                                                <div style="font-size: 0.85rem; color: {text_color}; font-weight: 600; margin-bottom: 0.5rem;">
                                                                    {row['Response Type']}
                                                                </div>
                                                                <div style="display: flex; justify-content: space-between; align-items: center;">
                                                                    <span style="font-size: 1.5rem; font-weight: 700; color: #1e3a5f;">
                                                                        {row['Count']:,}
                                                                    </span>
                                                                    <span style="font-size: 1rem; color: #6b7280; font-weight: 500;">
                                                                        {row['Percentage']}
                                                                    </span>
                                                                </div>
                                                            </div>
                                                            """, unsafe_allow_html=True)
                                        
                                        # ============================================
                                        # SUMMARY TABLE - In Expander
                                        # ============================================
                                        with st.expander("📋 Summary Table", expanded=False):
                                            # Remove category column before display
                                            table_df = display_summary_df[['Response Type', 'Count', 'Percentage']].copy()
                                            st.dataframe(
                                                table_df,
                                                use_container_width=True,
                                                hide_index=True,
                                                height=min(400, len(table_df) * 50 + 50)
                                            )
                                
                                if not filtered_display_df.empty:
                                    # Prepare columns for display
                                    display_columns = []
                                    column_mapping = {}
                                    
                                    if id_col:
                                        display_columns.append(id_col)
                                        column_mapping[id_col] = 'id'
                                    if interv_init_col:
                                        display_columns.append(interv_init_col)
                                        column_mapping[interv_init_col] = 'IntervInit'
                                    if localtime_col:
                                        display_columns.append(localtime_col)
                                        column_mapping[localtime_col] = 'LocalTime'
                                    if route_code_col:
                                        display_columns.append(route_code_col)
                                        column_mapping[route_code_col] = 'RouteSurveyedCode'
                                    if route_name_col:
                                        display_columns.append(route_name_col)
                                        column_mapping[route_name_col] = 'RouteSurveyed'
                                    if have5min_code_col:
                                        display_columns.append(have5min_code_col)
                                        column_mapping[have5min_code_col] = 'Have5MinForSurveCode'
                                    if have5min_col:
                                        display_columns.append(have5min_col)
                                        column_mapping[have5min_col] = 'Have5MinForSurve'
                                    if timeon_code_col:
                                        display_columns.append(timeon_code_col)
                                        column_mapping[timeon_code_col] = 'TimeOnCode'
                                    if timeon_col:
                                        display_columns.append(timeon_col)
                                        column_mapping[timeon_col] = 'TimeOn'
                                    if register_win_code_col:
                                        display_columns.append(register_win_code_col)
                                        column_mapping[register_win_code_col] = 'RegisterToWinYNCode'
                                    if register_win_col:
                                        display_columns.append(register_win_col)
                                        column_mapping[register_win_col] = 'RegisterToWinYN'
                                    if survey_lang_code_col:
                                        display_columns.append(survey_lang_code_col)
                                        column_mapping[survey_lang_code_col] = 'SurveyLanguageCode'
                                    if survey_lang_col:
                                        display_columns.append(survey_lang_col)
                                        column_mapping[survey_lang_col] = 'SurveyLanguage'
                                    
                                    # Create display dataframe with renamed columns
                                    display_data = filtered_display_df[display_columns].copy()
                                    display_data = display_data.rename(columns=column_mapping)
                                    
                                    # Display table
                                    st.subheader("📋 Records Table")
                                    st.dataframe(display_data, use_container_width=True, height=400)
                                    
                                    # Map section
                                    if lat_col and lon_col:
                                        st.subheader("🗺️ Interviewer Location Map")
                                        
                                        # Prepare map data
                                        map_data = filtered_display_df[[lat_col, lon_col, id_col if id_col else interv_init_col, localtime_col if localtime_col else interv_init_col]].copy()
                                        
                                        # Rename columns for map
                                        map_data.columns = ['latitude', 'longitude', 'id', 'localtime']
                                        
                                        # Convert to numeric
                                        map_data['latitude'] = pd.to_numeric(map_data['latitude'], errors='coerce')
                                        map_data['longitude'] = pd.to_numeric(map_data['longitude'], errors='coerce')
                                        
                                        # Drop rows with invalid coordinates
                                        map_data = map_data.dropna(subset=['latitude', 'longitude'])
                                        
                                        if not map_data.empty:
                                            # Format LocalTime for tooltip
                                            if 'localtime' in map_data.columns:
                                                map_data['localtime'] = pd.to_datetime(map_data['localtime'], errors='coerce')
                                                map_data['localtime_str'] = map_data['localtime'].dt.strftime('%Y-%m-%d %H:%M:%S')
                                            else:
                                                map_data['localtime_str'] = ''
                                            
                                            # Create hover text with ID and LocalTime
                                            map_data['hover_text'] = map_data.apply(
                                                lambda row: f"ID: {row['id']}<br>Time: {row['localtime_str']}" if pd.notna(row['id']) else f"Time: {row['localtime_str']}",
                                                axis=1
                                            )
                                            
                                            # Create interactive map with Plotly
                                            try:
                                                # Prepare customdata with proper formatting
                                                map_data['id_str'] = map_data['id'].astype(str).replace('nan', 'N/A')
                                                map_data['time_str'] = map_data['localtime_str'].fillna('N/A')
                                                
                                                fig = px.scatter_mapbox(
                                                    map_data,
                                                    lat='latitude',
                                                    lon='longitude',
                                                    zoom=10,
                                                    height=500,
                                                    mapbox_style='open-street-map'
                                                )
                                                
                                                # Update hover template to show ID and LocalTime
                                                fig.update_traces(
                                                    hovertemplate='<b>ID:</b> %{customdata[0]}<br><b>LocalTime:</b> %{customdata[1]}<extra></extra>',
                                                    customdata=map_data[['id_str', 'time_str']].values,
                                                    marker=dict(
                                                        size=10,
                                                        color='red',
                                                        opacity=0.7
                                                    )
                                                )
                                                
                                                # Update layout
                                                fig.update_layout(
                                                    margin=dict(l=0, r=0, t=0, b=0),
                                                    mapbox=dict(
                                                        center=dict(
                                                            lat=map_data['latitude'].mean(),
                                                            lon=map_data['longitude'].mean()
                                                        ),
                                                        zoom=10
                                                    )
                                                )
                                                
                                                st.plotly_chart(fig, use_container_width=True)
                                                
                                            except Exception as e:
                                                # Fallback to Streamlit map if Plotly fails
                                                st.warning(f"Interactive map unavailable, using basic map: {str(e)}")
                                                st.map(
                                                    map_data,
                                                    latitude='latitude',
                                                    longitude='longitude',
                                                    size=100,
                                                    use_container_width=True
                                                )
                                            
                                            st.caption(f"📍 Showing {len(map_data)} location points on map. Hover over points to see ID and LocalTime.")
                                        else:
                                            st.info("📍 No valid location data available for the selected filters")
                                    else:
                                        st.info("📍 Location columns (ElvisUserLoc1_LAT/LONG) not found in dataset")
                                    
                                    # Download button
                                    csv_data = display_data.to_csv(index=False)
                                    st.download_button(
                                        label="📥 Download Records as CSV",
                                        data=csv_data,
                                        file_name=f"interviewer_records_{selected_date}_{selected_interv}.csv" if selected_date and selected_interv else "interviewer_records.csv",
                                        mime="text/csv",
                                        key="download_interviewer_records"
                                    )
                                else:
                                    st.warning("⚠️ No records found for the selected filters")
                        else:
                            st.warning("⚠️ No data available")
                    
                    except Exception as e:
                        st.error(f"❌ Error loading interviewer records: {str(e)}")
                        import traceback
                        with st.expander("🔧 Technical Details"):
                            st.code(traceback.format_exc())
                    
                    # Navigation
                    if st.button("🔙 Home Page", key="interviewer_records_home"):
                        st.query_params["page"] = "main"
                        st.rerun()

        # Function to extract date and clean a column
        # This function extracts the date from a column and creates a new column with the cleaned data
        def extract_date_and_clean_column(df, column_name, new_column_name, split_char='_'):
            df = df.copy()
            df['date'] = df[column_name].str.split(split_char).str[0]
            df[new_column_name] = df[column_name].str.split(split_char).str[1]
            return df


        def convert_percentage_columns(df: pd.DataFrame) -> pd.DataFrame:
            df = df.copy()

            percent_cols = [col for col in df.columns if '%' in col]

            for col in percent_cols:
                df[col] = (
                    df[col]
                    .astype(str)
                    .str.replace('%', '', regex=False)
                    .replace('', None)
                )

                # Convert safely (invalid values → NaN, not crash)
                df[col] = pd.to_numeric(df[col], errors='coerce')

            return df

        # ===============================
        # THRESHOLD CONFIG
        # ===============================
        PERCENT_THRESHOLD_RULES = {
            "% of Female": {"low": 40, "high": 60},
            "% of Male": {"low": 40, "high": 60},
            "% of White": {"low": 30, "high": 80},
            "% of Black": {"low": 5, "high": 30},
            "% of Hispanic": {"low": 10, "high": 40},
            "% of LowIncome": {"low": 20, "high": 60},
            "% of Income Refused": {"low": 5, "high": 25},
            "% of Refused": {"low": 5, "high": 25},
            "% of No Income": {"low": 5, "high": 25},  # legacy column name if present
            "% of Follow-Up Survey": {"low": 5, "high": 20},
            "% of Contest - Yes": {"low": 0, "high": 100},
            "% of Contest - (Yes & Good Info)/Overall # of Records": {"low": 0, "high": 100}
        }

        TIME_THRESHOLD_RULES = {
            "SurveyTime (All)": {"warn": 6, "critical": 8},
            "SurveyTime (TripLogic)": {"warn": 5, "critical": 7},
            "SurveyTime (DemoLogic)": {"warn": 4, "critical": 6},
        }


        # ===============================
        # HELPERS
        # ===============================
        def convert_percentage_columns(df):
            percent_cols = [col for col in df.columns if '%' in col]

            for col in percent_cols:
                df[col] = pd.to_numeric(
                    df[col].astype(str).str.replace('%',''),
                    errors='coerce'
                )

            return df


        def time_to_minutes(time_str):
            try:
                h, m, s = map(int, time_str.split(":"))
                return h * 60 + m + s / 60
            except:
                return None


        def style_percentage(val, col, threshold_rules=None):
            if pd.isna(val):
                return ""

            # Use dynamic thresholds if provided, otherwise fall back to static rules
            rule = threshold_rules.get(col) if threshold_rules else PERCENT_THRESHOLD_RULES.get(col)
            if not rule:
                return ""

            try:
                val_num = pd.to_numeric(val, errors="coerce")
            except Exception:
                return ""

            if pd.isna(val_num):
                return ""

            if val_num < rule["low"]:
                return "background-color:#e6f0ff"
            elif val_num > rule["high"]:
                return "background-color:#4d79ff;color:white"
            return ""



        def style_time(val, col, threshold_rules=None):
            # Use dynamic thresholds if provided, otherwise fall back to static rules
            rule = threshold_rules.get(col) if threshold_rules else TIME_THRESHOLD_RULES.get(col)
            if not rule or not isinstance(val, str):
                return ""
            minutes = time_to_minutes(val)
            if minutes is None:
                return ""
            if minutes >= rule["critical"]:
                return "background-color:#ff4d4d;color:white"
            if minutes >= rule["warn"]:
                return "background-color:#ffe6e6"
            return ""


        # FIXED: Added counter to ensure unique keys for sorting
        _sort_counter = 0

        def apply_column_sorting(df, section_title):
            global _sort_counter
            sort_options = ["None"]

            # Build SORT_RULES dynamically based on available columns
            SORT_RULES = {
                "percent": {
                    "columns": [col for col in PERCENT_THRESHOLD_RULES.keys() if col in df.columns],
                    "ascending": False
                },
                "time": {
                    "columns": [col for col in TIME_THRESHOLD_RULES.keys() if col in df.columns],
                    "ascending": False
                },
                "count": {
                    "columns": [
                        col for col in [
                            "# of Records",
                            "# of Records Reviewed",
                            "# of Records Not Reviewed",
                            "# of Supervisor Delete",
                            "# of Errors",
                            "# of Issues"
                        ] if col in df.columns
                    ],
                    "ascending": False
                }
            }

            for group, cfg in SORT_RULES.items():
                for col in cfg["columns"]:
                    if col in df.columns:
                        sort_options.append(col)

            # Use a unique key by combining section_title with a counter
            _sort_counter += 1
            unique_key = f"{section_title}_sort_{_sort_counter}"
            
            selected_sort = st.selectbox(
                "Sort by",
                sort_options,
                key=unique_key
            )

            if selected_sort != "None":
                if selected_sort in TIME_THRESHOLD_RULES and selected_sort in df.columns:
                    df = df.copy()
                    df["_sort_time"] = df[selected_sort].apply(time_to_minutes)
                    df = df.sort_values("_sort_time", ascending=False).drop(columns="_sort_time")
                elif selected_sort in df.columns:
                    df = df.sort_values(selected_sort, ascending=False)

            return df


        def render_metrics(row: dict, title: str):
            st.markdown(f"### {title}")

            excluded_columns = [
                "INTERV_INIT", "Route",
                "# of Records", "# of Supervisor Delete",
                "# of Records Remove", "# of Records Reviewed",
                "# of Records Not Reviewed",
                "% of LowIncome",
                "% of Follow-Up Survey",
                "% of Contest - (Yes & Good Info)/Overall # of Records",
                "Date", "Date_Surveyor", "Date_Route"  # Exclude date columns from metrics display
            ]
            # Note: "% of Contest - Yes" is now included in metrics display (shows average contest entry)
            
            # Create a copy of row to avoid modifying the original
            display_row = row.copy()
            # Clarify income refused label for surveyors
            if "% of Income Refused" in display_row:
                display_row["Income: % of Refused"] = display_row.pop("% of Income Refused")
            elif "% of Refused" in display_row:
                display_row["Income: % of Refused"] = display_row.pop("% of Refused")
            # Rename "% of Contest - Yes" to "Average Contest Entry" for better display
            if "% of Contest - Yes" in display_row:
                display_row["Average Contest Entry"] = display_row.pop("% of Contest - Yes")

            filtered_items = [(k, v) for k, v in display_row.items() if k not in excluded_columns]

            for i in range(0, len(filtered_items), 4):
                cols = st.columns(min(4, len(filtered_items) - i))
                for col, (field, value) in zip(cols, filtered_items[i:i + 4]):
                    with col:
                        st.markdown(
                            f"""
                            <div style="padding:2px 0; margin-bottom:4px;">
                                <span style="font-size:0.65rem; font-weight:600; color:#000;">{field}</span><br>
                                <span style="font-size:0.8rem; color:#000;">{value}</span>
                            </div>
                            """,
                            unsafe_allow_html=True
                        )

        # FIXED: Added unique key generator for date selectboxes
        _date_counter = 0

        def display_filtered_or_unfiltered_report(
            unfiltered_df: pd.DataFrame,
            filtered_df: pd.DataFrame,
            filter_column_name: str,
            display_column_name: str,
            section_title: str,
            date_label: str
        ):
            global _date_counter
            st.subheader(section_title)

            # IMPORTANT: Don't convert percentage columns yet - we'll do it later after filtering
            # This prevents data loss during filtering operations
            unfiltered_df_orig = unfiltered_df.copy()
            filtered_df_orig = filtered_df.copy()
            
            # Ensure Date column exists in unfiltered_df if it has the filter_column_name
            if 'Date' not in unfiltered_df_orig.columns and filter_column_name in unfiltered_df_orig.columns:
                # Extract date from Date_Surveyor or Date_Route
                unfiltered_df_orig['Date'] = unfiltered_df_orig[filter_column_name].astype(str).str.split('_').str[0]
                unfiltered_df_orig['Date'] = pd.to_datetime(unfiltered_df_orig['Date'], errors='coerce').dt.date

            # Ensure Date column exists in filtered_df_orig as well
            if 'Date' not in filtered_df_orig.columns:
                if filter_column_name in filtered_df_orig.columns:
                    # Extract date from Date_Surveyor or Date_Route
                    filtered_df_orig['Date'] = filtered_df_orig[filter_column_name].astype(str).str.split('_').str[0]
                    filtered_df_orig['Date'] = pd.to_datetime(filtered_df_orig['Date'], errors='coerce').dt.date
                else:
                    st.error(f"Date column not found for {section_title}. Available columns: {list(filtered_df_orig.columns)[:10]}")
                    return

            # Create a working copy that preserves ALL original columns
            # Since data comes from Snowflake pre-calculated, we just need to filter rows correctly
            temp_df = filtered_df_orig.copy(deep=True)
            
            # Exclude Total row first to avoid filtering issues
            first_col = temp_df.columns[0] if len(temp_df.columns) > 0 else None
            if first_col:
                temp_df = temp_df[temp_df[first_col].astype(str) != 'Total'].copy()
            
            # Create date_for_filter column for filtering - use Date column if available
            # The Date column from Snowflake should already be in a consistent format
            if 'Date' in temp_df.columns:
                # Date column exists - handle different formats (date object, string, datetime)
                # Convert to datetime first, then format as string for consistent comparison
                date_series = pd.to_datetime(temp_df['Date'], errors='coerce')
                temp_df['date_for_filter'] = date_series.dt.strftime('%Y-%m-%d')
                # Only keep rows where date conversion succeeded (exclude NaT and None)
                temp_df = temp_df[temp_df['date_for_filter'].notna() & (temp_df['date_for_filter'] != 'NaT') & (temp_df['date_for_filter'] != '')].copy()
            elif filter_column_name in temp_df.columns:
                # Try to extract date from Date_Surveyor or Date_Route (format: "YYYY-MM-DD_XXX")
                # Split by underscore and take first part
                date_str = temp_df[filter_column_name].astype(str).str.split('_').str[0]
                date_series = pd.to_datetime(date_str, errors='coerce')
                temp_df['date_for_filter'] = date_series.dt.strftime('%Y-%m-%d')
                # Exclude invalid dates
                temp_df = temp_df[temp_df['date_for_filter'].notna() & (temp_df['date_for_filter'] != 'NaT') & (temp_df['date_for_filter'] != '')].copy()
            else:
                st.error(f"Date column not found for {section_title}. Available columns: {list(filtered_df_orig.columns)[:10]}")
                return

            if len(temp_df) == 0:
                st.warning(f"No valid date data found for {section_title}")
                df_to_show = pd.DataFrame()
                return

            # Get unique dates for the selectbox
            unique_dates = sorted([d for d in temp_df['date_for_filter'].dropna().unique() if d and d != 'NaT'])
            
            # Create a unique key for the date selectbox
            _date_counter += 1
            date_key = f"{section_title}_date_{_date_counter}"
            
            selected_date = st.selectbox(
                f"{date_label} Date",
                ["All"] + unique_dates,
                key=date_key
            )

            if selected_date == "All":
                # Convert percentage columns for unfiltered view
                df_to_show = convert_percentage_columns(unfiltered_df_orig.copy())
                # Ensure Date column is visible even in unfiltered view
                if 'Date' not in df_to_show.columns and filter_column_name in df_to_show.columns:
                    # Extract date from Date_Surveyor or Date_Route
                    df_to_show['Date'] = df_to_show[filter_column_name].astype(str).str.split('_').str[0]
                    df_to_show['Date'] = pd.to_datetime(df_to_show['Date'], errors='coerce').dt.date
                
                # Reorder columns to put Date first
                if 'Date' in df_to_show.columns:
                    first_cols = ['Date']
                    if display_column_name in df_to_show.columns:
                        first_cols.append(display_column_name)
                    elif display_column_name.upper() in df_to_show.columns:
                        first_cols.append(display_column_name.upper())
                    remaining_cols = [c for c in df_to_show.columns if c not in first_cols]
                    df_to_show = df_to_show[first_cols + remaining_cols]
            else:
                # Filter by the formatted date string using date_for_filter column
                # Since data is pre-calculated from Snowflake, just filter rows - all columns should be preserved
                # Use date_for_filter column directly for accurate matching (it's already in YYYY-MM-DD format)
                selected_date_clean = str(selected_date).strip()
                
                # Primary filtering method: use date_for_filter column for exact match
                if 'date_for_filter' in temp_df.columns:
                    mask = temp_df['date_for_filter'].astype(str).str.strip() == selected_date_clean
                    filtered_temp = temp_df.loc[mask].copy()
                else:
                    # Fallback: try using filter_column_name with startswith
                    if filter_column_name in temp_df.columns:
                        filtered_temp = temp_df[
                            temp_df[filter_column_name].astype(str).str.startswith(selected_date)
                        ].copy()
                    else:
                        st.warning("Neither date_for_filter nor filter column found")
                        filtered_temp = pd.DataFrame()
                
                if filtered_temp.empty:
                    # Try alternative matching in case of format issues
                    # Check if selected_date matches any date_for_filter values (case-insensitive, whitespace handling)
                    if 'date_for_filter' in temp_df.columns:
                        # Try case-insensitive matching
                        mask_alt = temp_df['date_for_filter'].astype(str).str.strip().str.lower() == selected_date_clean.lower()
                        filtered_temp = temp_df.loc[mask_alt].copy()
                    
                    if filtered_temp.empty:
                        st.warning(f"No data found for {date_label} Date: {selected_date}")
                        df_to_show = pd.DataFrame()  # Return empty dataframe
                    else:
                        # Found data with alternative matching
                        df_to_show = filtered_temp.reset_index(drop=True).copy()
                else:
                    # IMPORTANT: filtered_temp has ALL columns from temp_df with pre-calculated values from Snowflake
                    # Reset index to ensure clean indexing
                    df_to_show = filtered_temp.reset_index(drop=True).copy()
                
                if not df_to_show.empty:
                    # IMPORTANT: The data from Snowflake should already have all calculated values
                    # We just need to ensure we're preserving all columns and values correctly
                    
                    # Store original columns and data types before any modifications
                    original_cols = list(df_to_show.columns)
                    original_dtypes = df_to_show.dtypes.to_dict()
                    
                    # Ensure Date column exists and is properly formatted for display
                    if 'Date' not in df_to_show.columns:
                        # Create Date column from date_for_filter if it doesn't exist
                        if 'date_for_filter' in df_to_show.columns:
                            df_to_show['Date'] = pd.to_datetime(df_to_show['date_for_filter'], errors='coerce').dt.date
                        elif filter_column_name in df_to_show.columns:
                            df_to_show['Date'] = df_to_show[filter_column_name].astype(str).str.split('_').str[0]
                            df_to_show['Date'] = pd.to_datetime(df_to_show['Date'], errors='coerce').dt.date
                    else:
                        # Date column exists - ensure it's a date object for display
                        # Convert to datetime first, then to date (preserve existing values)
                        df_to_show['Date'] = pd.to_datetime(df_to_show['Date'], errors='coerce').dt.date
                    
                    # Drop the temporary date_for_filter column now that we have Date
                    if 'date_for_filter' in df_to_show.columns:
                        df_to_show = df_to_show.drop(columns=['date_for_filter'])
                    
                    # Verify all important columns are still present
                    # Check for SurveyTime columns and percentage columns
                    survey_time_cols = [col for col in df_to_show.columns if 'SurveyTime' in col]
                    percent_cols = [col for col in df_to_show.columns if '%' in col]
                    
                    # Check if SurveyTime columns have data (not all zeros/empty)
                    for col in survey_time_cols:
                        if col in df_to_show.columns:
                            # Check if all values are empty/zero
                            col_values = df_to_show[col].astype(str)
                            non_empty = col_values[col_values.notna() & (col_values != '') & (col_values != '0') & (col_values != '0.0') & (col_values != '00:00:00')]
                            if len(non_empty) == 0 and len(df_to_show) > 0:
                                # All values are empty/zero - this might indicate a data issue
                                # But don't show warning as it might be legitimate (no surveys on that date)
                                pass
                    
                    # IMPORTANT: Convert percentage columns AFTER filtering
                    # This converts string percentages like "45.5%" to numeric 45.5 for display
                    # SurveyTime columns should remain as strings (time format like "00:05:30")
                    # Make a copy before conversion to preserve original data types
                    df_before_convert = df_to_show.copy()
                    df_to_show = convert_percentage_columns(df_to_show)
                    
                    # CRITICAL: Verify SurveyTime columns are still strings (not converted to numeric)
                    # SurveyTime columns from Snowflake should be time strings like "00:05:30"
                    survey_time_cols = [col for col in df_to_show.columns if 'SurveyTime' in col]
                    for col in survey_time_cols:
                        if col in df_to_show.columns:
                            # If SurveyTime column was accidentally converted to numeric, restore from original
                            if df_to_show[col].dtype in ['float64', 'int64', 'float32', 'int32']:
                                # Restore original string values from before conversion
                                if col in df_before_convert.columns:
                                    df_to_show[col] = df_before_convert[col]
                            # Also check if values are all zeros/empty - might indicate data loss during filtering
                            elif df_to_show[col].dtype == 'object':
                                # Check if all values are empty/zero strings
                                col_str = df_to_show[col].astype(str).str.strip()
                                non_empty = col_str[col_str.notna() & (col_str != '') & (col_str != '0') & 
                                                   (col_str != '0.0') & (col_str != '00:00:00') & (col_str != 'nan')]
                                # If we have rows but all SurveyTime values are empty/zero, try to restore from original filtered data
                                if len(non_empty) == 0 and len(df_to_show) > 0 and col in df_before_convert.columns:
                                    # Check if original had non-zero values
                                    orig_col_str = df_before_convert[col].astype(str).str.strip()
                                    orig_non_empty = orig_col_str[orig_col_str.notna() & (orig_col_str != '') & 
                                                                 (orig_col_str != '0') & (orig_col_str != '0.0') & 
                                                                 (orig_col_str != '00:00:00') & (orig_col_str != 'nan')]
                                    if len(orig_non_empty) > 0:
                                        # Original had data, restore it
                                        df_to_show[col] = df_before_convert[col]
                    
                    # Rename display column if needed
                    if display_column_name in df_to_show.columns:
                        df_to_show = df_to_show.rename(columns={display_column_name: display_column_name.upper()})
                    
                    # Reorder columns - Date should be first, but preserve ALL other columns
                    if 'Date' in df_to_show.columns:
                        first_cols = ['Date']
                        if display_column_name.upper() in df_to_show.columns:
                            first_cols.append(display_column_name.upper())
                        # Get all remaining columns (preserve order as much as possible)
                        remaining_cols = [c for c in df_to_show.columns if c not in first_cols]
                        # Optionally keep filter_column_name if it's different from Date
                        if filter_column_name in df_to_show.columns and filter_column_name != 'Date' and filter_column_name not in first_cols:
                            # Move filter_column_name to a better position if needed
                            if filter_column_name in remaining_cols:
                                remaining_cols.remove(filter_column_name)
                                remaining_cols.insert(0, filter_column_name)
                        df_to_show = df_to_show[first_cols + remaining_cols]

            # Apply sorting (only if dataframe is not empty)
            if df_to_show.empty:
                st.info(f"No data available for the selected {date_label} Date.")
                return  # Exit early if no data to show
            
            df_to_show = apply_column_sorting(df_to_show, section_title)

            # Calculate dynamic thresholds based on column averages (±10%)
            dynamic_percent_thresholds = {}
            dynamic_time_thresholds = {}
            
            # Convert percentage columns to numeric for calculation
            df_for_calc = convert_percentage_columns(df_to_show.copy())
            
            # Calculate thresholds for percentage columns
            for col in df_to_show.columns:
                if "%" in col and col in df_for_calc.columns:
                    # Get numeric values (excluding Total row if present)
                    numeric_values = df_for_calc[col].copy()
                    # Exclude last row if it contains 'Total' in any column
                    if len(df_to_show) > 0:
                        # Check if last row has 'Total' in the first column (usually Date or INTERV_INIT)
                        first_col = df_to_show.columns[0]
                        last_row_first_val = str(df_to_show.iloc[-1][first_col]) if first_col in df_to_show.columns else ""
                        if 'Total' in last_row_first_val:
                            numeric_values = numeric_values.iloc[:-1]
                    
                    # Calculate average (excluding NaN values)
                    numeric_values = numeric_values.dropna()
                    if len(numeric_values) > 0:
                        avg = numeric_values.mean()
                        if not pd.isna(avg) and avg > 0:
                            # Calculate ±10% thresholds
                            low = max(0, avg * 0.9)  # 10% below average, minimum 0
                            high = min(100, avg * 1.1)  # 10% above average, maximum 100
                            dynamic_percent_thresholds[col] = {"low": low, "high": high}
            
            # Calculate thresholds for time columns
            for col in df_to_show.columns:
                if col in TIME_THRESHOLD_RULES:
                    # Convert time strings to minutes
                    time_values = []
                    # Check if last row is a Total row
                    is_total_row = False
                    if len(df_to_show) > 0:
                        first_col = df_to_show.columns[0]
                        last_row_first_val = str(df_to_show.iloc[-1][first_col]) if first_col in df_to_show.columns else ""
                        is_total_row = 'Total' in last_row_first_val
                    
                    for idx, val in enumerate(df_to_show[col]):
                        # Skip Total row
                        if is_total_row and idx == len(df_to_show) - 1:
                            continue
                        if isinstance(val, str):
                            minutes = time_to_minutes(val)
                            if minutes is not None:
                                time_values.append(minutes)
                    
                    if len(time_values) > 0:
                        avg_minutes = sum(time_values) / len(time_values)
                        if avg_minutes > 0:
                            # Calculate ±10% thresholds
                            warn = max(0, avg_minutes * 0.9)  # 10% below average
                            critical = avg_minutes * 1.1  # 10% above average
                            dynamic_time_thresholds[col] = {"warn": warn, "critical": critical}

            # Build style matrix - FIXED: Ensure all values are properly styled
            styles = pd.DataFrame("", index=df_to_show.index, columns=df_to_show.columns)

            for col in df_to_show.columns:
                if "%" in col:
                    # Apply styling to all rows for percentage columns with dynamic thresholds
                    threshold_rules = dynamic_percent_thresholds if col in dynamic_percent_thresholds else None
                    styles[col] = df_to_show[col].apply(lambda v, c=col, tr=threshold_rules: style_percentage(v, c, tr))
                elif col in TIME_THRESHOLD_RULES:
                    # Apply styling to all rows for time columns with dynamic thresholds
                    threshold_rules = dynamic_time_thresholds if col in dynamic_time_thresholds else None
                    styles[col] = df_to_show[col].apply(lambda v, c=col, tr=threshold_rules: style_time(v, c, tr))

            # Format only numeric columns (exclude SurveyTime and other string columns)
            # SurveyTime columns should remain as time strings (e.g., "00:05:30")
            numeric_cols = [col for col in df_to_show.select_dtypes(include="number").columns 
                           if 'SurveyTime' not in col]  # Explicitly exclude SurveyTime columns
            
            format_dict = {col: "{:.2f}" for col in numeric_cols}
            styled_df = df_to_show.style.format(format_dict)
            
            # Remove index from display
            # df_to_show = df_to_show.reset_index(drop=True)

            pinned_config = {}

            # Dynamically find actual display column name present in df
            pin_col = None
            for col in df_to_show.columns:
                if col.lower() == display_column_name.lower():
                    pin_col = col
                    break

            if pin_col:
                pinned_config[pin_col] = st.column_config.Column(
                    pin_col,
                    pinned=True
                )

            st.dataframe(
                styled_df.apply(lambda _: styles, axis=None),
                use_container_width=True,
                column_config=pinned_config,
                hide_index=True
            )



        def route_comparison_page():
            st.title("Route Comparison")
            
            # Use the pre-fetched dataframe
            if not route_comparison_df.empty:
                # Display the dataframe
                st.dataframe(route_comparison_df, use_container_width=True, height=600)
                
                # Download button
                csv_data, file_name = create_csv(route_comparison_df, "route_comparison.csv")
                download_csv(csv_data, file_name, "Download Route Comparison Data")
            else:
                st.warning("No route comparison data available")
            
            if st.button("Home Page"):
                st.query_params["page"] = "main"
                st.rerun()

        def reverse_routes_page():
            st.title("Reverse Routes Comparison")
            
            # Create tabs for different views
            tab1, tab2, tab3 = st.tabs(["Reverse Routes", "Route Shortages", "Clonable IDs by Route"])
            
            with tab1:
                # Use the pre-fetched dataframes
                if not reverse_routes_df.empty or not reverse_routes_difference_df.empty:
                    
                    # Create a merged view of both dataframes
                    if not reverse_routes_df.empty and not reverse_routes_difference_df.empty:
                        merged_df = pd.concat([reverse_routes_df, reverse_routes_difference_df], ignore_index=True)
                        
                        # Remove exact duplicates (keeping first occurrence)
                        merged_df = merged_df.drop_duplicates(keep='first')
                        
                        # Sort by ID for better organization
                        if 'id' in merged_df.columns:
                            merged_df = merged_df.sort_values('id')
                        
                    elif not reverse_routes_df.empty:
                        merged_df = reverse_routes_df.copy()
                    elif not reverse_routes_difference_df.empty:
                        merged_df = reverse_routes_difference_df.copy()
                    
                    # Function to extract main route name (before any dash)
                    def get_main_route_name(route_string):
                        if pd.isna(route_string):
                            return None
                        
                        route_str = str(route_string).strip()
                        
                        # Get the part before the first dash
                        if ' - ' in route_str:
                            return route_str.split(' - ')[0]
                        else:
                            return route_str
                    
                    # ------------------------------------------
                    # SIMPLIFIED DIRECTION EXTRACTION USING FINAL_DIRECTION_NAME
                    # ------------------------------------------
                    direction_code_mapping = {}

                    if 'FINAL_DIRECTION_CODE' in merged_df.columns:
                        # First, try to use FINAL_DIRECTION_NAME if available
                        if 'FINAL_DIRECTION_NAME' in merged_df.columns:
                            for idx, row in merged_df.iterrows():
                                direction_code = row.get('FINAL_DIRECTION_CODE')
                                direction_name = row.get('FINAL_DIRECTION_NAME')
                                
                                if pd.notna(direction_code) and pd.notna(direction_name):
                                    code_str = str(direction_code)
                                    direction_code_mapping[code_str] = str(direction_name)
                        
                        # If FINAL_DIRECTION_NAME is not available or not fully populated,
                        # fall back to extracting from ROUTE_SURVEYED
                        if not direction_code_mapping and 'ROUTE_SURVEYED' in merged_df.columns:
                            from collections import defaultdict, Counter
                            import re

                            code_to_directions = defaultdict(Counter)

                            for idx, row in merged_df.iterrows():
                                route = row.get('ROUTE_SURVEYED')
                                direction_code = row.get('FINAL_DIRECTION_CODE')

                                if pd.isna(direction_code):
                                    continue

                                code_str = str(direction_code)

                                if pd.notna(route):
                                    route_str = str(route).strip()

                                    direction_text = None

                                    # 1️⃣ Check for square brackets [] first
                                    brackets = re.findall(r'\[([^\]]+)\]', route_str)
                                    if brackets:
                                        direction_text = brackets[-1].strip()  # take last occurrence
                                    # 2️⃣ If no brackets, fallback to last part after dash
                                    elif ' - ' in route_str:
                                        parts = route_str.split(' - ')
                                        if len(parts) >= 2:
                                            direction_text = parts[-1].strip()
                                    
                                    if direction_text:
                                        code_to_directions[code_str][direction_text] += 1

                            # Assign most common extracted text per direction code
                            for code_str, counter in code_to_directions.items():
                                if len(counter) > 0:
                                    direction_code_mapping[code_str] = counter.most_common(1)[0][0]
                    # ------------------------------------------
                    # END SIMPLIFIED DIRECTION EXTRACTION
                    # ------------------------------------------


                    # ------------------------------------------
                    # DEFAULT MAPPING — UNCHANGED AS YOU REQUESTED
                    # ------------------------------------------
                    if not direction_code_mapping and 'FINAL_DIRECTION_CODE' in merged_df.columns:
                        default_mapping = {
                            '_00': 'Outbound',
                            '_01': 'Inbound',
                            '_02': 'Loop',
                            '_03': 'Clockwise',
                            '_04': 'Counterclockwise',
                            '0': 'Outbound',
                            '1': 'Inbound',
                            '2': 'Loop',
                            '3': 'Clockwise',
                            '4': 'Counterclockwise',
                        }
                        
                        for code in merged_df['FINAL_DIRECTION_CODE'].dropna().unique():
                            code_str = str(code)
                            if code_str in default_mapping:
                                direction_code_mapping[code_str] = default_mapping[code_str]
                            elif '_00' in code_str:
                                direction_code_mapping[code_str] = 'Outbound'
                            elif '_01' in code_str:
                                direction_code_mapping[code_str] = 'Inbound'
                            elif '_02' in code_str:
                                direction_code_mapping[code_str] = 'Loop'
                            else:
                                direction_code_mapping[code_str] = code_str
                    # ------------------------------------------
                    # END DEFAULT MAPPING
                    # ------------------------------------------

                    # Create mapping for main route names
                    main_routes = set()
                    if 'ROUTE_SURVEYED' in merged_df.columns:
                        for route in merged_df['ROUTE_SURVEYED'].dropna().unique():
                            main_route = get_main_route_name(route)
                            if main_route:
                                main_routes.add(main_route)
                    
                    # Reset index to show row numbers
                    merged_df = merged_df.reset_index(drop=True)
                    merged_df.index = merged_df.index + 1
                    
                    # Display the merged table
                    st.subheader("Reverse Routes View")
                    
                    # Time period is already stored: reverse uses opposite-direction time,
                    # next/previous uses the original time on.
                    if 'TIME_PERIOD' in merged_df.columns:
                        merged_df['TIME_PERIOD'] = (
                            merged_df['TIME_PERIOD']
                            .astype(str)
                            .str.strip()
                            .str.replace(r'\.0$', '', regex=True)
                            .replace({'nan': '', 'None': '', 'NaT': ''})
                        )

                    col1, col2, col3, col4 = st.columns(4)
                    
                    with col1:
                        type_options = ['All'] + sorted(merged_df['Type'].dropna().unique().tolist())
                        selected_type = st.selectbox("Filter by Type:", type_options)
                    
                    with col2:
                        # Filter by Final Route Code (FINAL_DIRECTION_CODE)
                        if 'FINAL_DIRECTION_CODE' in merged_df.columns:
                            route_code_options = ['All'] + sorted(merged_df['FINAL_DIRECTION_CODE'].dropna().unique().tolist())
                            selected_route_code = st.selectbox("Filter by Final Route Code:", route_code_options)
                        else:
                            selected_route_code = 'All'
                    
                    with col3:
                        # Filter by Final Direction Route Name (FINAL_DIRECTION_NAME)
                        if 'FINAL_DIRECTION_NAME' in merged_df.columns:
                            # Get unique route names from FINAL_DIRECTION_NAME
                            route_names = merged_df['FINAL_DIRECTION_NAME'].dropna().unique()
                            route_names = [str(r) for r in route_names if str(r).strip() != '']
                            if route_names:
                                route_name_options = ['All'] + sorted(route_names)
                                selected_route_name = st.selectbox("Filter by Final Direction Route Name:", route_name_options)
                            else:
                                selected_route_name = 'All'
                        else:
                            selected_route_name = 'All'

                    with col4:
                        if 'TIME_PERIOD' in merged_df.columns:
                            period_values = sorted(
                                {p for p in merged_df['TIME_PERIOD'].tolist() if p},
                                key=lambda p: (not str(p).isdigit(), int(p) if str(p).isdigit() else str(p)),
                            )
                            period_options = ['All'] + period_values
                            selected_time_period = st.selectbox("Filter by Time Period:", period_options)
                        else:
                            selected_time_period = 'All'

                    # Apply route, type, and time first so the station list matches that selection.
                    filtered_df = merged_df.copy()
                    
                    if selected_type != 'All':
                        filtered_df = filtered_df[filtered_df['Type'] == selected_type]
                    
                    # Filter by Final Route Code (FINAL_DIRECTION_CODE)
                    if selected_route_code != 'All' and 'FINAL_DIRECTION_CODE' in filtered_df.columns:
                        filtered_df = filtered_df[filtered_df['FINAL_DIRECTION_CODE'].astype(str) == str(selected_route_code)]
                    
                    # Filter by Final Direction Route Name (FINAL_DIRECTION_NAME)
                    if selected_route_name != 'All' and 'FINAL_DIRECTION_NAME' in filtered_df.columns:
                        filtered_df = filtered_df[filtered_df['FINAL_DIRECTION_NAME'].astype(str) == selected_route_name]

                    if selected_time_period != 'All' and 'TIME_PERIOD' in filtered_df.columns:
                        filtered_df = filtered_df[filtered_df['TIME_PERIOD'] == selected_time_period]

                    selected_station = 'All'
                    station_filter_col = None
                    for station_col in ('BOARDING_STATION', 'BOARDING_STATION_ID'):
                        if station_col not in filtered_df.columns:
                            continue
                        filled = {
                            str(v).strip() for v in filtered_df[station_col].tolist()
                            if str(v).strip() and str(v).strip().lower() not in ('nan', 'none')
                        }
                        if filled:
                            station_filter_col = station_col
                            break
                    station_search = ''
                    if station_filter_col:
                        station_options = ['All'] + sorted(filled)
                        if st.session_state.get('reverse_station_filter') not in station_options:
                            st.session_state['reverse_station_filter'] = 'All'
                        station_col1, station_col2 = st.columns([2, 1])
                        selected_station = station_col1.selectbox(
                            "Filter by Boarding Station:",
                            station_options,
                            key='reverse_station_filter',
                            help="For a reverse record this is the original alighting station, which becomes the new boarding.",
                        )
                        station_search = station_col2.text_input("Search station:", placeholder="Type a station name")

                    if selected_station != 'All' and station_filter_col in filtered_df.columns:
                        filtered_df = filtered_df[filtered_df[station_filter_col].astype(str) == selected_station]
                    if station_search and station_filter_col in filtered_df.columns:
                        filtered_df = filtered_df[
                            filtered_df[station_filter_col].astype(str).str.contains(station_search, case=False, na=False)
                        ]

                    if 'DIRECTION_CHECK' in merged_df.columns:
                        check_values = {
                            str(v).strip() for v in merged_df['DIRECTION_CHECK'].tolist()
                            if str(v).strip() and str(v).strip().lower() not in ('nan', 'none')
                        }
                        if check_values:
                            selected_check = st.selectbox(
                                "Direction check:",
                                ['All', 'Needs a check'],
                                help="These records board after they alight, so the stops may be on the wrong side of the road.",
                            )
                            if selected_check == 'Needs a check':
                                filtered_df = filtered_df[filtered_df['DIRECTION_CHECK'].astype(str).str.strip().ne('')]
                    
                    # Additional search filter
                    search_term = st.text_input("Search across all columns:", "")
                    if search_term:
                        mask = pd.Series(False, index=filtered_df.index)
                        for col in filtered_df.columns:
                            if filtered_df[col].dtype == 'object':
                                mask = mask | filtered_df[col].astype(str).str.contains(search_term, case=False, na=False)
                        filtered_df = filtered_df[mask]
                    
                    # Reset index for display and drop unwanted columns
                    display_df = filtered_df.reset_index(drop=True)
                    display_df.index = display_df.index + 1
                    
                    # Drop columns that should not be displayed
                    columns_to_hide = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'DAY_TYPE', 'REVERSE_TRIPS_STATUS']
                    # Also hide the index column name if it exists
                    if display_df.index.name:
                        display_df.index.name = None
                    
                    # Drop the unwanted columns if they exist
                    for col in columns_to_hide:
                        if col in display_df.columns:
                            display_df = display_df.drop(columns=[col])
                    if 'TIME_PERIOD' in display_df.columns:
                        display_df = display_df.rename(columns={'TIME_PERIOD': 'Time Period'})
                    if 'DIRECTION_CHECK' in display_df.columns:
                        check_filled = merged_df['DIRECTION_CHECK'].fillna('').astype(str).str.strip()
                        if not check_filled.ne('').any():
                            display_df = display_df.drop(columns=['DIRECTION_CHECK'])
                    display_df = display_df.rename(columns={
                        'BOARDING_STATION': 'Boarding Station',
                        'BOARDING_STATION_ID': 'Boarding Station ID',
                        'DIRECTION_CHECK': 'Direction check',
                    })
                    preferred_columns = [
                        'id', 'Time Period', 'FINAL_DIRECTION_CODE', 'FINAL_DIRECTION_NAME',
                        'Boarding Station', 'Boarding Station ID', 'Type', 'Direction check',
                        'COMPLETED By', 'URL',
                    ]
                    ordered_columns = [col for col in preferred_columns if col in display_df.columns]
                    ordered_columns += [col for col in display_df.columns if col not in ordered_columns]
                    display_df = display_df[ordered_columns]
                    
                    st.dataframe(display_df, use_container_width=True, height=400)
                    
                    # Statistics - updated to remove TIME_PERIOD and DAY_TYPE references
                    st.subheader("Statistics")
                    col1, col2, col3, col4 = st.columns(4)
                    
                    with col1:
                        st.metric("Total Records", len(filtered_df))
                    
                    with col2:
                        if 'Type' in filtered_df.columns and len(filtered_df) > 0:
                            type_counts = filtered_df['Type'].value_counts()
                            if len(type_counts) > 0:
                                st.metric("Most Common Type", type_counts.index[0])
                    
                    with col3:
                        # Show Final Route Code (FINAL_DIRECTION_CODE) if available
                        if selected_route_code != 'All':
                            st.metric("Selected Final Route Code", str(selected_route_code))
                        elif 'FINAL_DIRECTION_CODE' in filtered_df.columns and len(filtered_df) > 0:
                            route_code_counts = filtered_df['FINAL_DIRECTION_CODE'].value_counts()
                            if len(route_code_counts) > 0:
                                st.metric("Most Common Final Route Code", str(route_code_counts.index[0]))
                    
                    with col4:
                        # Show Final Direction Route Name (FINAL_DIRECTION_NAME) if available
                        if selected_route_name != 'All':
                            st.metric("Selected Final Direction Route Name", selected_route_name)
                        elif 'FINAL_DIRECTION_NAME' in filtered_df.columns and len(filtered_df) > 0:
                            route_name_counts = filtered_df['FINAL_DIRECTION_NAME'].value_counts()
                            if len(route_name_counts) > 0:
                                st.metric("Most Common Final Direction Route Name", route_name_counts.index[0])
                    
                    # Download buttons
                    st.subheader("Download Data")
                    
                    col1, col2, col3 = st.columns(3)
                    
                    with col1:
                        if not reverse_routes_df.empty:
                            csv1, file1 = create_csv(reverse_routes_df, "reverse_routes.csv")
                            download_csv(csv1, file1, "Download Reverse Routes")
                    
                    with col2:
                        if not reverse_routes_difference_df.empty:
                            csv2, file2 = create_csv(reverse_routes_difference_df, "reverse_routes_difference.csv")
                            download_csv(csv2, file2, "Download Reverse Routes Difference")
                    
                    with col3:
                        csv3, file3 = create_csv(filtered_df, "merged_reverse_routes.csv")
                        download_csv(csv3, file3, "Download Filtered View")
                
                else:
                    st.warning("No reverse routes data available")
            
            with tab2:
                st.header("Route Shortages Summary")
                st.markdown("**Simple view of what needs to be cloned**")
                
                # Check if we have the route_comparison_df (which contains the shortages info)
                if not route_comparison_df.empty:
                    # Filter to routes that need clones (Total_DIFFERENCE > 0)
                    shortages_df = route_comparison_df[route_comparison_df['Total_DIFFERENCE'] > 0].copy()
                    
                    if not shortages_df.empty:
                        # Simplify the data for Mansi's team
                        simple_data = []
                        
                        # Get route names if available (you might need to adjust this based on your data structure)
                        route_names = {}
                        # If you have a mapping of route codes to names, use it here
                        # For now, assuming route_comparison_df has ROUTE_SURVEYEDCode column
                        
                        for _, row in shortages_df.iterrows():
                            route_code = row.get('ROUTE_SURVEYEDCode', 'Unknown')
                            
                            # Build the "What's Needed" description
                            needs = []
                            
                            early_am_diff = row_diff_value(row, 'Early_AM_DIFFERENCE', 'EARLY_AM_DIFFERENCE')
                            am_diff = row_diff_value(row, 'AM_DIFFERENCE', 'AM_PEAK_DIFFERENCE')
                            midday_diff = row_diff_value(row, 'Midday_DIFFERENCE')
                            pm_diff = row_diff_value(row, 'PM_DIFFERENCE', 'PM_PEAK_DIFFERENCE')
                            evening_diff = row_diff_value(row, 'Evening_DIFFERENCE')

                            if early_am_diff > 0:
                                needs.append(f"{early_am_diff} Early AM")
                            if am_diff > 0:
                                needs.append(f"{am_diff} AM")
                            if midday_diff > 0:
                                needs.append(f"{midday_diff} Midday")
                            if pm_diff > 0:
                                needs.append(f"{pm_diff} PM")
                            if evening_diff > 0:
                                needs.append(f"{evening_diff} Evening")
                            
                            if needs:
                                needs_text = ", ".join(needs) + " record"
                                if row.get('Total_DIFFERENCE', 0) > 1:
                                    needs_text += "s"
                                
                                simple_data.append({
                                    'Route Code': route_code,
                                    'What\'s Needed': needs_text,
                                    'Total Needed': int(row.get('Total_DIFFERENCE', 0))
                                })
                        
                        # Create the simple dataframe
                        if simple_data:
                            simple_df = pd.DataFrame(simple_data)
                            
                            # Sort by total needed (descending) and then by route name
                            simple_df = simple_df.sort_values(['Total Needed', 'Route Code'], ascending=[False, True])
                            
                            # Display in a clean format
                            st.dataframe(
                                simple_df[['Route Code', 'What\'s Needed']],
                                use_container_width=True,
                                height=400,
                                hide_index=True
                            )
                            
                            # Summary statistics
                            st.subheader("Summary")
                            col1, col2, col3 = st.columns(3)
                            
                            with col1:
                                st.metric("Routes with Shortages", len(simple_df))
                            
                            with col2:
                                total_needed = simple_df['Total Needed'].sum()
                                st.metric("Total Records Needed", total_needed)
                            
                            with col3:
                                if not simple_df.empty:
                                    max_route = simple_df.iloc[0]  # First row has highest need
                                    st.metric("Highest Need Route", f"{max_route['Route Code']} ({max_route['Total Needed']})")
                            
                            # Download button
                            csv_data = simple_df.to_csv(index=False)
                            st.download_button(
                                label="Download Route Shortages",
                                data=csv_data,
                                file_name="route_shortages_mansi_team.csv",
                                mime="text/csv",
                                help="Download the simplified route shortages list"
                            )
                            
                            # Visual breakdown
                            st.subheader("Breakdown by Time Period")
                            
                            # Calculate totals by time period
                            time_period_totals = {
                                'Early AM': sum_diff_column(shortages_df, 'Early_AM_DIFFERENCE', 'EARLY_AM_DIFFERENCE'),
                                'AM': sum_diff_column(shortages_df, 'AM_DIFFERENCE', 'AM_PEAK_DIFFERENCE'),
                                'Midday': sum_diff_column(shortages_df, 'Midday_DIFFERENCE'),
                                'PM': sum_diff_column(shortages_df, 'PM_DIFFERENCE', 'PM_PEAK_DIFFERENCE'),
                                'Evening': sum_diff_column(shortages_df, 'Evening_DIFFERENCE')
                            }
                            
                            # Display as metrics
                            cols = st.columns(5)
                            time_periods = ['Early AM', 'AM', 'Midday', 'PM', 'Evening']
                            
                            for i, period in enumerate(time_periods):
                                with cols[i]:
                                    st.metric(period, int(time_period_totals[period]))
                            
                            # Show top 5 routes with highest needs
                            st.subheader("Top 5 Routes with Highest Needs")
                            top_5_df = simple_df.head(5).copy()
                            # Keep ranking index aligned with available rows (can be < 5)
                            top_5_df.index = range(1, len(top_5_df) + 1)
                            
                            st.dataframe(
                                top_5_df[['Route Code', 'What\'s Needed', 'Total Needed']],
                                use_container_width=True,
                                height=200
                            )
                        else:
                            st.success("✅ All route targets have been met! No shortages.")
                    else:
                        st.success("✅ All route targets have been met! No shortages.")
                else:
                    st.warning("Route comparison data not available. Please check if the data has been processed.")
                
                # Help/Instructions section
                with st.expander("📋 How to use this information"):
                    st.markdown("""
                    **Quick Guide:**
                    
                    1. **Route Code**: Technical identifier for reference
                    2. **What's Needed**: Specific time periods and quantities required
                    
                    **Example:** If it says "6 Early AM, 3 AM, 15 Midday records":
                    - Route 9 needs 6 records during Early AM time period
                    - Route 9 needs 3 records during AM time period  
                    - Route 9 needs 15 records during Midday time period
                    
                    **Action Steps:**
                    - Focus on routes with highest "Total Needed" first
                    - Use the time period breakdown to plan your surveyors' schedules
                    - Check the "Reverse Routes" tab for specific records that can be cloned
                    """)
            
            with tab3:
                st.header("Clonable IDs by Route")
                st.markdown("**List of IDs that can be cloned, grouped by route**")
                
                try:
                    # Import the fetch_data function if not already imported
                    from automated_refresh_flow_new import PROJECTS, fetch_data
                    
                    project_config = PROJECTS[st.session_state["selected_project"]]
                    elvis_config = project_config['databases']["elvis"]
                    table_name = elvis_config['table']
                    database_name = elvis_config["database"]
                    
                    with st.spinner("🔄 Loading survey data for clonable IDs analysis..."):
                        # Load data directly from the database
                        csv_buffer = fetch_data(database_name, table_name)
                        
                        if not csv_buffer:
                            st.error("❌ Failed to fetch data from Elvis table")
                            return
                        
                        # Read the data
                        csv_buffer.seek(0)
                        survey_df = pd.read_csv(csv_buffer, low_memory=False)
                        
                        # Safely drop junk header row if present
                        if not survey_df.empty and survey_df.iloc[0].isnull().all():
                            survey_df = survey_df.drop(index=0)
                        
                        survey_df = survey_df.reset_index(drop=True)
                        
                        st.success(f"✅ Loaded {len(survey_df)} records for analysis")
                        # ------------------------
                        # Apply LACMTA Agency Filter (INITIAL FILTER)
                        # ------------------------
                        if 'RouteSurveyedCode' in survey_df.columns:
                            survey_df = survey_df.rename(columns={'RouteSurveyedCode': 'ROUTE_SURVEYEDCode'})
                        selected_project = st.session_state.get("selected_project")
                        selected_agency = st.session_state.get("selected_agency")

                        if selected_project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":

                            survey_df, _ = apply_lacmta_agency_filter(
                                df=survey_df,
                                project=selected_project,
                                agency=selected_agency,
                                bucket_name=os.getenv("bucket_name"),
                                project_config=project_config
                            )

                            st.info(f"🎯 Agency filter applied: {selected_agency}")
                    
                    # Now use survey_df instead of baby_elvis_df_merged
                    # Get the column names using your existing function
                    trip_oppo_dir_column = check_all_characters_present(survey_df, ['tripinoppodircode'])
                    elvis_status_code_column = check_all_characters_present(survey_df, ['elvisstatuscode'])
                    reverse_trips_column = check_all_characters_present(survey_df, ['reversetrips'])
                    route_survey_column = check_all_characters_present(survey_df, ['routesurveyedcode'])
                    route_survey_name_column = check_all_characters_present(survey_df, ['routesurveyed'])
                    
                    # NEW: Get additional column names for the new filters
                    interv_init_column = check_all_characters_present(survey_df, ['intervinit', 'interv_init', 'interviewer'])
                    have_5_min_column = check_all_characters_present(survey_df, ['have5minforsurvecode', 'have_5_min_for_survecode', 'participationcode'])
                    
                    # Debug: Show available columns (optional)
                    # st.write("Available columns:", survey_df.columns.tolist()[:20])
                    
                    # Ensure all required columns exist
                    required_columns = []
                    column_info = []
                    
                    if trip_oppo_dir_column:
                        required_columns.append(trip_oppo_dir_column[0])
                        column_info.append(f"✅ Using column '{trip_oppo_dir_column[0]}' for TripInOppoDir")
                    
                    if elvis_status_code_column:
                        required_columns.append(elvis_status_code_column[0])
                        column_info.append(f"✅ Using column '{elvis_status_code_column[0]}' for ElvisStatus")
                    
                    if reverse_trips_column:
                        required_columns.append(reverse_trips_column[0])
                        column_info.append(f"✅ Using column '{reverse_trips_column[0]}' for ReverseTrips")
                    
                    if route_survey_column:
                        required_columns.append(route_survey_column[0])
                        column_info.append(f"✅ Using column '{route_survey_column[0]}' for Route Surveyed Code")
                    
                    if interv_init_column:
                        column_info.append(f"✅ Using column '{interv_init_column[0]}' for Interviewer")
                    else:
                        column_info.append("⚠️ Interviewer column not found - skipping interviewer filter")
                    
                    if have_5_min_column:
                        column_info.append(f"✅ Using column '{have_5_min_column[0]}' for Participation")
                    else:
                        column_info.append("⚠️ Participation column not found - skipping participation filter")
                    
                    if 'id' not in survey_df.columns:
                        # Try to find ID column with different names
                        id_columns = check_all_characters_present(survey_df, ['id', 'recordid', 'record_id', 'respondent_id'])
                        if id_columns:
                            column_info.append(f"✅ Using column '{id_columns[0]}' for ID")
                            survey_df = survey_df.rename(columns={id_columns[0]: 'id'})
                            required_columns.append('id')
                        else:
                            st.error("❌ ID column not found. Please check your data.")
                            return
                    else:
                        required_columns.append('id')
                        column_info.append("✅ Using column 'id' for Record ID")
                    
                    # Show column mapping info
                    with st.expander("📋 Column Mapping Information"):
                        for info in column_info:
                            st.write(info)
                    
                    missing_cols = [col for col in required_columns if col not in survey_df.columns]
                    if missing_cols:
                        st.error(f"❌ Missing required columns: {missing_cols}")
                        st.write("Available columns:")
                        st.write(survey_df.columns.tolist())
                        return
                    
                    # Display sample of the data
                    with st.expander("🔍 View sample data (first 5 records)"):
                        sample_cols = ['id']
                        if trip_oppo_dir_column:
                            sample_cols.append(trip_oppo_dir_column[0])
                        if elvis_status_code_column:
                            sample_cols.append(elvis_status_code_column[0])
                        if reverse_trips_column:
                            sample_cols.append(reverse_trips_column[0])
                        if route_survey_column:
                            sample_cols.append(route_survey_column[0])
                        if interv_init_column:
                            sample_cols.append(interv_init_column[0])
                        if have_5_min_column:
                            sample_cols.append(have_5_min_column[0])
                        
                        st.dataframe(survey_df[sample_cols].head(), use_container_width=True)
                    
                    # Apply the filtering logic
                    st.subheader("Filtering Criteria")
                    st.markdown("""
                    **Filters applied:**
                    1. ✅ **TripInOppoDirCode** = 1 or 'Yes' (participant willing for reverse direction)
                    2. ✅ **ElvisStatusCode** ≠ 4 (not rejected/closed)
                    3. ✅ **If ElvisStatusCode** = 6 → **ReverseTrips** must be empty (not already cloned)
                    4. ✅ **Interviewer** ≠ 999 (not system/test records)
                    5. ✅ **Have5MinForSurveCode** = 1 (participant agreed to survey)
                    """)
                    
                    # Start with all records as eligible
                    total_records = len(survey_df)
                    st.info(f"Total records loaded: {total_records:,}")
                    
                    # Apply filters step by step
                    current_mask = pd.Series(True, index=survey_df.index)
                    
                    # NEW FILTER 1: Interviewer not equal to 999
                    if interv_init_column:
                        interviewer_mask = (
                            survey_df[interv_init_column[0]].astype(str) != '999'
                        )
                        current_mask = current_mask & interviewer_mask
                        excluded_interv = (~interviewer_mask).sum()
                    else:
                        st.warning("⚠️ Interviewer column not found - skipping interviewer filter")
                    
                    # NEW FILTER 2: Have5MinForSurveCode = 1 (participant agreed to survey)
                    if have_5_min_column:
                        participation_mask = (
                            survey_df[have_5_min_column[0]].astype(str) == '1'
                        )
                        current_mask = current_mask & participation_mask
                        excluded_participation = (~participation_mask).sum()
                    else:
                        st.warning("⚠️ Participation column not found - skipping participation filter")
                    
                    # Condition 1: TripInOppoDirCode = 1 or 'yes' or 'Yes'
                    if trip_oppo_dir_column:
                        oppo_dir_mask = (
                            survey_df[trip_oppo_dir_column[0]].astype(str).str.lower().isin(['1', 'yes'])
                        )
                        current_mask = current_mask & oppo_dir_mask
                        excluded_oppo_dir = (~oppo_dir_mask).sum()
                    else:
                        st.warning("⚠️ TripInOppoDir column not found - skipping this condition")
                    
                    # Condition 2: ElvisStatusCode != 4
                    if elvis_status_code_column:
                        status_mask = (
                            survey_df[elvis_status_code_column[0]].astype(str) != '4'
                        )
                        current_mask = current_mask & status_mask
                        excluded_status = (~status_mask).sum()
                    else:
                        st.warning("⚠️ ElvisStatusCode column not found - skipping this condition")
                    
                    # Condition 3: If ElvisStatusCode == 6, then ReverseTrips must be empty
                    if elvis_status_code_column and reverse_trips_column:
                        status_6_mask = (
                            (survey_df[elvis_status_code_column[0]].astype(str) != '6') |
                            (
                                (survey_df[elvis_status_code_column[0]].astype(str) == '6') &
                                (
                                    survey_df[reverse_trips_column[0]].isna() |
                                    (survey_df[reverse_trips_column[0]].astype(str).str.strip() == '')
                                )
                            )
                        )
                        current_mask = current_mask & status_6_mask
                        excluded_status_6 = (~status_6_mask).sum()
                    else:
                        if not elvis_status_code_column:
                            st.warning("⚠️ ElvisStatusCode column not found - skipping ReverseTrips condition")
                        elif not reverse_trips_column:
                            st.warning("⚠️ ReverseTrips column not found - skipping ReverseTrips condition")
                    
                    # Get clonable records
                    clonable_df = survey_df[current_mask].copy()
                    
                    # Show filtering summary
                    st.subheader("📊 Filtering Summary")
                    col1, col2, col3 = st.columns(3)
                    
                    with col1:
                        st.metric("Total Records", f"{total_records:,}")
                    
                    with col2:
                        excluded = total_records - len(clonable_df)
                        st.metric("Records Excluded", f"{excluded:,}")
                    
                    with col3:
                        st.metric("Clonable Records", f"{len(clonable_df):,}")
                    
                    # Show breakdown of exclusions
                    with st.expander("📈 Detailed Exclusion Breakdown"):
                        if 'excluded_interv' in locals():
                            st.write(f"• Interviewer = 999: {excluded_interv:,} records")
                        if 'excluded_participation' in locals():
                            st.write(f"• Non-participating (code ≠ 1): {excluded_participation:,} records")
                        if 'excluded_oppo_dir' in locals():
                            st.write(f"• Not willing for reverse direction: {excluded_oppo_dir:,} records")
                        if 'excluded_status' in locals():
                            st.write(f"• Elvis status = 4: {excluded_status:,} records")
                        if 'excluded_status_6' in locals():
                            st.write(f"• Already cloned (status 6 with ReverseTrips): {excluded_status_6:,} records")
                        
                        # Show remaining after each filter (if available)
                        st.write("---")
                        st.write("**Remaining after each filter:**")
                        remaining_counts = {}
                        
                        # Calculate step-by-step remaining counts
                        temp_mask = pd.Series(True, index=survey_df.index)
                        
                        if interv_init_column:
                            temp_mask = temp_mask & (survey_df[interv_init_column[0]].astype(str) != '999')
                            remaining_counts["After Interviewer filter"] = temp_mask.sum()
                        
                        if have_5_min_column:
                            temp_mask = temp_mask & (survey_df[have_5_min_column[0]].astype(str) == '1')
                            remaining_counts["After Participation filter"] = temp_mask.sum()
                        
                        if trip_oppo_dir_column:
                            temp_mask = temp_mask & survey_df[trip_oppo_dir_column[0]].astype(str).str.lower().isin(['1', 'yes'])
                            remaining_counts["After Reverse Willing filter"] = temp_mask.sum()
                        
                        if elvis_status_code_column:
                            temp_mask = temp_mask & (survey_df[elvis_status_code_column[0]].astype(str) != '4')
                            remaining_counts["After Status ≠ 4 filter"] = temp_mask.sum()
                        
                        if elvis_status_code_column and reverse_trips_column:
                            status_6_mask_temp = (
                                (survey_df[elvis_status_code_column[0]].astype(str) != '6') |
                                (
                                    (survey_df[elvis_status_code_column[0]].astype(str) == '6') &
                                    (
                                        survey_df[reverse_trips_column[0]].isna() |
                                        (survey_df[reverse_trips_column[0]].astype(str).str.strip() == '')
                                    )
                                )
                            )
                            temp_mask = temp_mask & status_6_mask_temp
                            remaining_counts["After Already Cloned filter"] = temp_mask.sum()
                        
                        for step, count in remaining_counts.items():
                            st.write(f"• {step}: {count:,} records")
                    
                    if not clonable_df.empty:
                        # Bus stays grouped by route. Rail records also split by boarding station
                        # so a large CR remain at one station can be matched to those IDs.
                        boarding_cols = check_all_characters_present(clonable_df, ['stoponclntid'])
                        boarding_col = boarding_cols[0] if boarding_cols else None

                        def boarding_station_label(row):
                            if not boarding_col:
                                return ''
                            text = str(row.get(boarding_col, '')).strip()
                            if text.lower() in ('', 'nan', 'none'):
                                return ''
                            if text.endswith('.0') and text[:-2].lstrip('-').isdigit():
                                return text[:-2]
                            return text

                        def clone_by_station(route_code, route_name):
                            return 'RAIL' in f"{route_code} {route_name}".upper()

                        route_groups = {}
                        
                        for idx, row in clonable_df.iterrows():
                            route_code = row.get(route_survey_column[0], 'Unknown') if route_survey_column else 'Unknown'
                            route_name = row.get(route_survey_name_column[0], 'Unknown') if route_survey_name_column else 'Unknown'
                            record_id = row.get('id', '')
                            
                            if pd.notna(route_code) and pd.notna(record_id):
                                route_key = str(route_code)
                                station = boarding_station_label(row) if clone_by_station(route_code, route_name) else ''
                                group_key = f"{route_key}||{station}" if station else route_key
                                if group_key not in route_groups:
                                    route_groups[group_key] = {
                                        'route_code': route_code,
                                        'route_name': route_name if pd.notna(route_name) else route_code,
                                        'station': station,
                                        'ids': []
                                    }
                                route_groups[group_key]['ids'].append(str(record_id))
                        
                        # Convert to DataFrame
                        clonable_list = []
                        for route_data in route_groups.values():
                            # Sort IDs for better readability
                            try:
                                sorted_ids = sorted(route_data['ids'], key=lambda x: int(x) if x.isdigit() else x)
                            except:
                                sorted_ids = sorted(route_data['ids'])
                            
                            # Join IDs with comma separator
                            ids_string = ', '.join(sorted_ids)
                            
                            clonable_list.append({
                                'Route Code': route_data['route_code'],
                                'Route Name': route_data['route_name'],
                                'Boarding Station': route_data.get('station', ''),
                                'Clonable IDs': ids_string,
                                'Count': len(route_data['ids'])
                            })
                        
                        # Create the final dataframe
                        if clonable_list:
                            clonable_summary_df = pd.DataFrame(clonable_list)
                            
                            # Sort by route code
                            def sort_route_key(route):
                                if pd.isna(route):
                                    return (2, '')
                                route_str = str(route)
                                # Try to extract numeric part for sorting
                                import re
                                numbers = re.findall(r'\d+', route_str)
                                if numbers:
                                    return (0, int(numbers[0]), route_str)
                                else:
                                    return (1, route_str)
                            
                            clonable_summary_df['sort_key'] = clonable_summary_df['Route Code'].apply(sort_route_key)
                            clonable_summary_df = clonable_summary_df.sort_values('sort_key').drop(columns=['sort_key'])
                            
                            # Reset index
                            clonable_summary_df = clonable_summary_df.reset_index(drop=True)
                            clonable_summary_df.index = clonable_summary_df.index + 1
                            
                            # Display statistics
                            st.subheader("📈 Clonable IDs Summary")
                            col1, col2, col3, col4 = st.columns(4)
                            
                            with col1:
                                st.metric("Routes with Clonable IDs", len(clonable_summary_df))
                            
                            with col2:
                                total_ids = clonable_summary_df['Count'].sum()
                                st.metric("Total Clonable IDs", total_ids)
                            
                            with col3:
                                avg_per_route = total_ids / len(clonable_summary_df) if len(clonable_summary_df) > 0 else 0
                                st.metric("Avg IDs per Route", f"{avg_per_route:.1f}")
                            
                            with col4:
                                max_ids = clonable_summary_df['Count'].max() if not clonable_summary_df.empty else 0
                                st.metric("Max IDs in a Route", max_ids)
                            
                            # Show top routes with most clonable IDs
                            if not clonable_summary_df.empty:
                                top_routes = clonable_summary_df.nlargest(5, 'Count')
                                st.write("**Top 5 Routes with Most Clonable IDs:**")
                                for i, (_, row) in enumerate(top_routes.iterrows(), 1):
                                    station = str(row['Boarding Station']).strip() if 'Boarding Station' in row and str(row['Boarding Station']).strip() else ''
                                    station_text = f" / {station}" if station else ''
                                    st.write(f"{i}. **{row['Route Code']}**{station_text} - {row['Count']} IDs")
                            
                            # Search and filter
                            st.subheader("🔍 Search and Filter Results")
                            
                            # Add search functionality
                            search_term = st.text_input("Search Routes:", "", key="clonable_search")
                            
                            show_station = (
                                'Boarding Station' in clonable_summary_df.columns
                                and clonable_summary_df['Boarding Station'].astype(str).str.strip().ne('').any()
                            )
                            if not show_station and 'Boarding Station' in clonable_summary_df.columns:
                                clonable_summary_df = clonable_summary_df.drop(columns=['Boarding Station'])
                            if search_term:
                                station_match = False
                                if show_station:
                                    station_match = clonable_summary_df['Boarding Station'].astype(str).str.contains(search_term, case=False, na=False)
                                filtered_df = clonable_summary_df[
                                    clonable_summary_df['Route Code'].astype(str).str.contains(search_term, case=False, na=False) |
                                    clonable_summary_df['Route Name'].astype(str).str.contains(search_term, case=False, na=False) |
                                    clonable_summary_df['Clonable IDs'].astype(str).str.contains(search_term, case=False, na=False) |
                                    station_match
                                ]
                            else:
                                filtered_df = clonable_summary_df.copy()

                            clonable_columns = ['Route Code', 'Route Name', 'Clonable IDs', 'Count']
                            if show_station:
                                clonable_columns = ['Route Code', 'Route Name', 'Boarding Station', 'Clonable IDs', 'Count']
                            
                            # Display the table
                            st.dataframe(
                                filtered_df[clonable_columns],
                                use_container_width=True,
                                height=600,
                                column_config={
                                    "Clonable IDs": st.column_config.Column(
                                        width="large",
                                        help="IDs that can be cloned for this route"
                                    ),
                                    "Count": st.column_config.NumberColumn(
                                        format="%d",
                                        help="Number of clonable IDs"
                                    )
                                }
                            )
                            
                            # Download button
                            csv_data = clonable_summary_df.to_csv(index=False)
                            st.download_button(
                                label="📥 Download Clonable IDs",
                                data=csv_data,
                                file_name=f"{st.session_state['selected_project'].lower()}_clonable_ids_by_route.csv",
                                mime="text/csv",
                                help="Download the list of clonable IDs grouped by route"
                            )
                            
                            # Additional analysis
                            with st.expander("📊 Additional Analysis"):
                                import matplotlib.pyplot as plt
                                # Show distribution of clonable IDs by route
                                if len(clonable_summary_df) > 1:
                                    st.write("**Distribution of Clonable IDs per Route:**")
                                    fig, ax = plt.subplots(figsize=(10, 4))
                                    ax.hist(clonable_summary_df['Count'], bins=20, edgecolor='black')
                                    ax.set_xlabel('Number of Clonable IDs')
                                    ax.set_ylabel('Number of Routes')
                                    ax.set_title('Distribution of Clonable IDs per Route')
                                    st.pyplot(fig)
                                
                                # Show sample of clonable records
                                st.write("**Sample of Clonable Records (10 records):**")
                                sample_cols = ['id']
                                if route_survey_column:
                                    sample_cols.append(route_survey_column[0])
                                if route_survey_name_column:
                                    sample_cols.append(route_survey_name_column[0])
                                if interv_init_column:
                                    sample_cols.append(interv_init_column[0])
                                if have_5_min_column:
                                    sample_cols.append(have_5_min_column[0])
                                
                                st.dataframe(clonable_df[sample_cols].head(10), use_container_width=True)
                        else:
                            st.info("No clonable IDs found based on the criteria.")
                    else:
                        st.info("No records meet the clonable criteria.")
                        
                except Exception as e:
                    st.error(f"❌ Error loading or processing clonable IDs: {str(e)}")
                    import traceback
                    st.code(traceback.format_exc())
                    
                    # Fallback: Try using existing dataframes if direct fetch fails
                    st.info("⚠️ Trying fallback to existing dataframes...")
                    
                    # You can add fallback logic here if needed

            # Home button at the bottom
            if st.button("Home Page"):
                st.query_params["page"] = "main"
                st.rerun()


        def _render_refusal_blanks_table(df, title, default_sort_col="TOTAL_PCT", is_daily=False):
            st.subheader(title)
            if df is None or df.empty:
                st.info(
                    "No Refusal/No Answer (Blanks) data yet. Configure fields on **Demographic Setup**, "
                    "then run **Sync Data** from the Home page."
                )
                return
            work = df.copy()
            pct_cols = [c for c in work.columns if str(c).endswith("_PCT") or c == "TOTAL_PCT"]
            sort_col = default_sort_col if default_sort_col in work.columns else None
            if sort_col:
                work = work.sort_values(sort_col, ascending=False, na_position="last")
            styled = apply_blank_pct_styling(work, pct_cols)
            st.dataframe(styled, use_container_width=True, hide_index=True, height=520 if is_daily else 420)
            export_df = format_refusal_blanks_dataframe(work)
            csv_data, file_name = create_csv(export_df, "refusal_blanks_daily" if is_daily else "refusal_blanks_totals")
            download_csv(csv_data, file_name, "Download CSV")

        def show_refusal_analysis(
            refusal_analysis_df,
            refusal_race_df,
            refusal_blanks_totals_df=None,
            refusal_blanks_daily_df=None,
        ):
            """
            Display comprehensive refusal analysis statistics using the master tables
            """
            if refusal_blanks_totals_df is None:
                refusal_blanks_totals_df = pd.DataFrame()
            if refusal_blanks_daily_df is None:
                refusal_blanks_daily_df = pd.DataFrame()

            st.title("📊 Refusal Analysis Dashboard")
            is_client = client_view_active
            refusal_work = refusal_analysis_df.copy() if refusal_analysis_df is not None else pd.DataFrame()
            if not refusal_work.empty and "INTERV_INIT" in refusal_work.columns:
                refusal_work["INTERV_INIT"] = refusal_work["INTERV_INIT"].astype(str)
                refusal_work = refusal_work[refusal_work["INTERV_INIT"] != "999"]
            if len(refusal_work) > 1:
                refusal_work = refusal_work.iloc[1:].copy()

            if refusal_work.empty:
                # The tabs below read totals derived from this table, so stop before building them.
                st.warning("No refusal data available. Please sync data first.")
                if st.button("Sync Data", key="refusal_sync_empty"):
                    st.query_params["page"] = "main"
                    st.rerun()
                return

            if is_client:
                tab_overview, tab_route, tab_demo = st.tabs([
                    "📋 Refusal Overview",
                    "🛣️ Route Refusals",
                    "🧑‍🤝‍🧑 Demographics",
                ])
            else:
                tab_overview, tab_interv, tab_route, tab_demo, tab_blanks, tab_blanks_day = st.tabs([
                    "📋 Refusal Overview",
                    "👥 Interviewer Refusals",
                    "🛣️ Route Refusals",
                    "🧑‍🤝‍🧑 Demographics",
                    "📊 Blanks % Totals",
                    "📅 Blanks % By Day",
                ])

            with tab_overview:
                if refusal_work.empty:
                    st.warning("No refusal data available. Please sync data first.")
                    if st.button("Sync Data", key="refusal_sync_tab1"):
                        st.query_params["page"] = "main"
                        st.rerun()
                else:
                    refusal_df = refusal_work[
                        refusal_work["HAVE_5_MIN_FOR_SURVECode"].astype(str) != "1"
                    ].copy() if "HAVE_5_MIN_FOR_SURVECode" in refusal_work.columns else pd.DataFrame()
                    total_refusals = len(refusal_df)
                    total_approaches = len(refusal_work)
                    refusal_rate = (total_refusals / total_approaches * 100) if total_approaches > 0 else 0
                    response_rate = (100.0 - refusal_rate) if total_approaches > 0 else 0
                
                col1, col2, col3, col4 = st.columns(4)
                with col1:
                    st.metric("Total Refusals", f"{total_refusals:,}")
                with col2:
                    st.metric("Total Approaches", f"{total_approaches:,}")
                with col3:
                    st.metric("Overall Refusal Rate", f"{refusal_rate:.1f}%")
                with col4:
                    st.metric("Overall Response Rate", f"{response_rate:.1f}%")
                
                # Refusal reasons breakdown
                st.subheader("Refusal Reasons Breakdown")
                
                if 'HAVE_5_MIN_LABEL' in refusal_df.columns:
                    refusal_reasons = refusal_df['HAVE_5_MIN_LABEL'].value_counts().reset_index()
                    refusal_reasons.columns = ['Reason', 'Count']
                    refusal_reasons['Percentage'] = (refusal_reasons['Count'] / refusal_reasons['Count'].sum() * 100).round(2)
                    
                    col1, col2 = st.columns([1, 2])
                    
                    with col1:
                        st.dataframe(refusal_reasons, use_container_width=True, hide_index=True)
                    
                    with col2:
                        if not refusal_reasons.empty:
                            fig_reasons = px.pie(refusal_reasons, values='Count', names='Reason',
                                            title="Refusal Reasons Distribution")
                            st.plotly_chart(fig_reasons, use_container_width=True)
                else:
                    st.warning("Refusal reason data not available.")
                
                # --- Daily refusal trend (FULLY FIXED) ---
                st.subheader("Daily Refusal Trend")

                # Ensure DATE_SUBMITTED is converted to datetime safely
                if 'DATE_SUBMITTED' in refusal_df.columns:
                    refusal_df['DATE_SUBMITTED'] = pd.to_datetime(refusal_df['DATE_SUBMITTED'], errors='coerce')

                if 'DATE_SUBMITTED' in refusal_df.columns and not refusal_df['DATE_SUBMITTED'].isna().all():
                    # Remove rows with invalid or missing DATE_SUBMITTED
                    valid_dates_df = refusal_df.dropna(subset=['DATE_SUBMITTED'])

                    if not valid_dates_df.empty:
                        # Group by calendar date
                        daily_refusals = (
                            valid_dates_df
                            .groupby(valid_dates_df['DATE_SUBMITTED'].dt.date)
                            .size()
                            .reset_index(name="Refusals")
                        )

                        daily_refusals.columns = ['Date', 'Refusals']

                        if not daily_refusals.empty:
                            fig_trend = px.line(
                                daily_refusals,
                                x='Date',
                                y='Refusals',
                                title="Daily Refusal Count Trend"
                            )
                            st.plotly_chart(fig_trend, use_container_width=True)
                        else:
                            st.info("No valid date data available for trend analysis.")
                    else:
                        st.info("No valid dates found in the data.")
                else:
                    st.info("Date data not available for trend analysis.")
            
            if not is_client:
                with tab_interv:
                    st.subheader("Interviewer Refusal Analysis")
                    
                    # FIX: Check if required columns exist
                    if 'INTERV_INIT' not in refusal_analysis_df.columns:
                        st.warning("Interviewer data not available.")
                    else:
                        # Get ALL interviewers from the full dataset (including those with 0 refusals)
                        all_interviewers = refusal_analysis_df['INTERV_INIT'].unique()
                        
                        # Interviewer-level refusal statistics - include ALL interviewers
                        interviewer_refusals = refusal_df.groupby('INTERV_INIT').size().reset_index(name='Total Refusals')
                        
                        # Calculate success rates for comparison - for ALL interviewers
                        interviewer_success = refusal_analysis_df.groupby('INTERV_INIT').agg({
                            'HAVE_5_MIN_LABEL': lambda x: (x == 'Yes I can participate in the survey (have 5 min+)').sum() if 'HAVE_5_MIN_LABEL' in refusal_analysis_df.columns else 0,
                            'HAVE_5_MIN_FOR_SURVECode': 'count'
                        }).reset_index()
                        
                        interviewer_success.columns = ['INTERV_INIT', 'Successful Surveys', 'Total Approaches']
                        interviewer_success['Success Rate %'] = (interviewer_success['Successful Surveys'] / interviewer_success['Total Approaches'] * 100).round(2)
                        
                        # FIX: Use outer merge to include ALL interviewers, even those with 0 refusals
                        interviewer_stats = pd.merge(interviewer_success, interviewer_refusals, on='INTERV_INIT', how='left')
                        
                        # Fill NaN values for interviewers with 0 refusals
                        interviewer_stats['Total Refusals'] = interviewer_stats['Total Refusals'].fillna(0)
                        interviewer_stats['Refusal Rate %'] = (interviewer_stats['Total Refusals'] / interviewer_stats['Total Approaches'] * 100).round(2)
                        
                        # Rename for display
                        interviewer_stats_display = interviewer_stats.rename(columns={'INTERV_INIT': 'Interviewer'})
                        
                        # FIX: Show ALL interviewers, not just top 10
                        st.write(f"**All Interviewers Refusal Statistics ({len(interviewer_stats_display)} total)**")
                        
                        # Add search and filter functionality for large tables
                        search_interviewer = st.text_input("Search Interviewers:", "")
                        
                        if search_interviewer:
                            filtered_interviewers = interviewer_stats_display[
                                interviewer_stats_display['Interviewer'].str.contains(search_interviewer, case=False, na=False)
                            ]
                        else:
                            filtered_interviewers = interviewer_stats_display
                        
                        # Display all interviewers with pagination or scroll
                        st.dataframe(
                            filtered_interviewers[['Interviewer', 'Total Approaches', 'Successful Surveys', 'Success Rate %', 'Total Refusals', 'Refusal Rate %']],
                            use_container_width=True,
                            hide_index=True,
                            height=400
                        )
                        
                        # Chart: Interviewers with highest refusal rates (still show top for visualization)
                        if not interviewer_stats_display.empty:
                            st.subheader("Top Interviewers by Refusal Rate")
                            # Filter out interviewers with 0 approaches to avoid division errors
                            valid_interviewers = interviewer_stats_display[interviewer_stats_display['Total Approaches'] > 0]
                            if not valid_interviewers.empty:
                                top_refusal_interviewers = valid_interviewers.nlargest(min(10, len(valid_interviewers)), 'Refusal Rate %')
                                
                                if not top_refusal_interviewers.empty:
                                    fig_interv = px.bar(top_refusal_interviewers, 
                                                    x='Interviewer', y='Refusal Rate %',
                                                    title=f"Top {len(top_refusal_interviewers)} Interviewers by Refusal Rate",
                                                    hover_data=['Total Refusals', 'Total Approaches'])
                                    fig_interv.update_layout(xaxis_tickangle=-45)
                                    st.plotly_chart(fig_interv, use_container_width=True)

            with tab_route:
                st.subheader("Route Refusal Analysis")
                
                # FIX: Check if required columns exist
                if 'ROUTE_MAIN' not in refusal_df.columns:
                    st.warning("Route data not available.")
                else:
                    # Get ALL routes from the full dataset (including those with 0 refusals)
                    all_routes = refusal_analysis_df['ROUTE_MAIN'].unique()
                    
                    # Route-level refusal statistics
                    route_refusals = refusal_df.groupby('ROUTE_MAIN').size().reset_index(name='Total Refusals')
                    
                    # Calculate success rates for comparison - for ALL routes
                    route_success = refusal_analysis_df.groupby('ROUTE_MAIN').agg({
                        'HAVE_5_MIN_LABEL': lambda x: (x == 'Yes I can participate in the survey (have 5 min+)').sum() if 'HAVE_5_MIN_LABEL' in refusal_analysis_df.columns else 0,
                        'HAVE_5_MIN_FOR_SURVECode': 'count'
                    }).reset_index()
                    
                    route_success.columns = ['ROUTE_MAIN', 'Successful Surveys', 'Total Approaches']
                    route_success['Success Rate %'] = (route_success['Successful Surveys'] / route_success['Total Approaches'] * 100).round(2)
                    
                    # FIX: Use outer merge to include ALL routes, even those with 0 refusals
                    route_stats = pd.merge(route_success, route_refusals, on='ROUTE_MAIN', how='left')
                    
                    # Fill NaN values for routes with 0 refusals
                    route_stats['Total Refusals'] = route_stats['Total Refusals'].fillna(0)
                    route_stats['Refusal Rate %'] = (route_stats['Total Refusals'] / route_stats['Total Approaches'] * 100).round(2)
                    
                    # Rename for display
                    route_stats_display = route_stats.rename(columns={'ROUTE_MAIN': 'Route'})
                    
                    # FIX: Show ALL routes, not just top 10
                    st.write(f"**All Routes Refusal Statistics ({len(route_stats_display)} total)**")
                    
                    # Add search and filter functionality for large tables
                    search_route = st.text_input("Search Routes:", "")
                    
                    if search_route:
                        filtered_routes = route_stats_display[
                            route_stats_display['Route'].astype(str).str.contains(search_route, case=False, na=False)
                        ]
                    else:
                        filtered_routes = route_stats_display
                    
                    # Display all routes with pagination or scroll
                    st.dataframe(
                        filtered_routes[['Route', 'Total Approaches', 'Successful Surveys', 'Success Rate %', 'Total Refusals', 'Refusal Rate %']],
                        use_container_width=True,
                        hide_index=True,
                        height=400
                    )
                    
                    # Chart: Routes with highest refusal rates (still show top for visualization)
                    if not route_stats_display.empty:
                        st.subheader("Top Routes by Refusal Rate")
                        # Filter out routes with 0 approaches to avoid division errors
                        valid_routes = route_stats_display[route_stats_display['Total Approaches'] > 0]
                        if not valid_routes.empty:
                            top_refusal_routes = valid_routes.nlargest(min(10, len(valid_routes)), 'Refusal Rate %')
                            
                            if not top_refusal_routes.empty:
                                fig_routes = px.bar(top_refusal_routes, 
                                                x='Route', y='Refusal Rate %',
                                                title=f"Top {len(top_refusal_routes)} Routes by Refusal Rate",
                                                hover_data=['Total Refusals', 'Total Approaches'])
                                fig_routes.update_layout(xaxis_tickangle=-45)
                                st.plotly_chart(fig_routes, use_container_width=True) 

            with tab_demo:
                st.subheader("Demographic Analysis of Refusals")
                
                col1, col2 = st.columns(2)
                
                with col1:
                    # Age distribution of refusals - UPDATED to show total vs refusals
                    st.write("**Age Distribution Analysis**")
                    if 'AGE_GROUP_LABEL' in refusal_analysis_df.columns:
                        # Calculate total counts from full dataset
                        age_totals = refusal_analysis_df['AGE_GROUP_LABEL'].value_counts().reset_index()
                        age_totals.columns = ['Age Group', 'Total Count']
                        
                        # Calculate refusal counts
                        age_refusals = refusal_df['AGE_GROUP_LABEL'].value_counts().reset_index()
                        age_refusals.columns = ['Age Group', 'Refusal Count']
                        
                        # Merge total and refusal counts
                        age_analysis = pd.merge(age_totals, age_refusals, on='Age Group', how='left')
                        age_analysis['Refusal Count'] = age_analysis['Refusal Count'].fillna(0)
                        age_analysis['Refusal Rate %'] = (age_analysis['Refusal Count'] / age_analysis['Total Count'] * 100).round(2)
                        age_analysis['Participation Count'] = age_analysis['Total Count'] - age_analysis['Refusal Count']
                        age_analysis['Participation Rate %'] = (age_analysis['Participation Count'] / age_analysis['Total Count'] * 100).round(2)
                        
                        # Display the comprehensive analysis
                        st.dataframe(
                            age_analysis[['Age Group', 'Total Count', 'Participation Count', 'Participation Rate %', 'Refusal Count', 'Refusal Rate %']],
                            use_container_width=True,
                            hide_index=True,
                            height=300
                        )
                        
                        # Chart: Refusal rate by age group
                        if not age_analysis.empty:
                            fig_age = px.bar(age_analysis, x='Age Group', y='Refusal Rate %',
                                        title="Refusal Rate by Age Group",
                                        hover_data=['Total Count', 'Refusal Count'])
                            st.plotly_chart(fig_age, use_container_width=True)
                    else:
                        st.info("Age data not available.")
                
                with col2:
                    # Gender distribution of refusals - UPDATED to show total vs refusals
                    st.write("**Gender Distribution Analysis**")
                    
                    if 'YOUR_GENDERCode' in refusal_analysis_df.columns:
                        # Calculate total counts from full dataset
                        gender_totals = refusal_analysis_df['YOUR_GENDERCode'].value_counts().reset_index()
                        gender_totals.columns = ['Gender Code', 'Total Count']
                        
                        # Calculate refusal counts
                        gender_refusals_counts = refusal_df['YOUR_GENDERCode'].value_counts().reset_index()
                        gender_refusals_counts.columns = ['Gender Code', 'Refusal Count']
                        
                        # Map codes to labels
                        gender_mapping = {
                            '1': 'Male',
                            '2': 'Female', 
                            '3': 'Other'
                        }
                        
                        # Merge total and refusal counts
                        gender_analysis = pd.merge(gender_totals, gender_refusals_counts, on='Gender Code', how='left')
                        gender_analysis['Refusal Count'] = gender_analysis['Refusal Count'].fillna(0)
                        gender_analysis['Gender'] = gender_analysis['Gender Code'].map(gender_mapping)
                        gender_analysis['Gender'] = gender_analysis['Gender'].fillna('Not Specified')
                        gender_analysis['Refusal Rate %'] = (gender_analysis['Refusal Count'] / gender_analysis['Total Count'] * 100).round(2)
                        gender_analysis['Participation Count'] = gender_analysis['Total Count'] - gender_analysis['Refusal Count']
                        gender_analysis['Participation Rate %'] = (gender_analysis['Participation Count'] / gender_analysis['Total Count'] * 100).round(2)
                        
                        # Display the comprehensive analysis
                        st.dataframe(
                            gender_analysis[['Gender', 'Total Count', 'Participation Count', 'Participation Rate %', 'Refusal Count', 'Refusal Rate %']],
                            use_container_width=True,
                            hide_index=True,
                            height=300
                        )
                        
                        # Chart: Refusal rate by gender
                        if not gender_analysis.empty:
                            fig_gender = px.bar(gender_analysis, x='Gender', y='Refusal Rate %',
                                            title="Refusal Rate by Gender",
                                            hover_data=['Total Count', 'Refusal Count'])
                            st.plotly_chart(fig_gender, use_container_width=True)
                    
                    else:
                        st.info("Gender data not available.")
                
                # Language distribution of refusals - UPDATED to show total vs refusals
                st.write("**Language Distribution Analysis**")
                if 'LANGUAGE_LABEL' in refusal_analysis_df.columns:
                    # Calculate total counts from full dataset
                    language_totals = refusal_analysis_df['LANGUAGE_LABEL'].value_counts().reset_index()
                    language_totals.columns = ['Language', 'Total Count']
                    
                    # Calculate refusal counts
                    language_refusals_counts = refusal_df['LANGUAGE_LABEL'].value_counts().reset_index()
                    language_refusals_counts.columns = ['Language', 'Refusal Count']
                    
                    # Merge total and refusal counts
                    language_analysis = pd.merge(language_totals, language_refusals_counts, on='Language', how='left')
                    language_analysis['Refusal Count'] = language_analysis['Refusal Count'].fillna(0)
                    language_analysis['Refusal Rate %'] = (language_analysis['Refusal Count'] / language_analysis['Total Count'] * 100).round(2)
                    language_analysis['Participation Count'] = language_analysis['Total Count'] - language_analysis['Refusal Count']
                    language_analysis['Participation Rate %'] = (language_analysis['Participation Count'] / language_analysis['Total Count'] * 100).round(2)
                    
                    # Display top languages (show all if less than 10, otherwise top 10)
                    display_languages = language_analysis.nlargest(10, 'Total Count') if len(language_analysis) > 10 else language_analysis
                    
                    st.dataframe(
                        display_languages[['Language', 'Total Count', 'Participation Count', 'Participation Rate %', 'Refusal Count', 'Refusal Rate %']],
                        use_container_width=True,
                        hide_index=True,
                        height=300
                    )
                    
                    # Chart: Refusal rate by language (top 10)
                    if not display_languages.empty:
                        fig_language = px.bar(display_languages, x='Language', y='Refusal Rate %',
                                        title="Refusal Rate by Language (Top 10)",
                                        hover_data=['Total Count', 'Refusal Count'])
                        fig_language.update_layout(xaxis_tickangle=-45)
                        st.plotly_chart(fig_language, use_container_width=True)
                else:
                    st.info("Language data not available.")
                
                # Race distribution of refusals - UPDATED to show total vs refusals
                st.write("**Race/Ethnicity Distribution Analysis**")
                if not refusal_race_df.empty and 'RACE_CATEGORY' in refusal_race_df.columns:
                    # For race data, we need to handle it differently since it's in a separate table
                    # Count total race records (assuming refusal_race_df contains all race data)
                    race_totals = refusal_race_df['RACE_CATEGORY'].value_counts().reset_index()
                    race_totals.columns = ['Race/Ethnicity', 'Total Count']
                    
                    # For refusal counts, we need to merge with refusal data
                    if 'RESPONDENT_ID' in refusal_race_df.columns and 'RESPONDENT_ID' in refusal_df.columns:
                        refusal_race_merged = refusal_race_df[refusal_race_df['RESPONDENT_ID'].isin(refusal_df['RESPONDENT_ID'])]
                        race_refusals_counts = refusal_race_merged['RACE_CATEGORY'].value_counts().reset_index()
                        race_refusals_counts.columns = ['Race/Ethnicity', 'Refusal Count']
                        
                        # Merge total and refusal counts
                        race_analysis = pd.merge(race_totals, race_refusals_counts, on='Race/Ethnicity', how='left')
                        race_analysis['Refusal Count'] = race_analysis['Refusal Count'].fillna(0)
                        race_analysis['Refusal Rate %'] = (race_analysis['Refusal Count'] / race_analysis['Total Count'] * 100).round(2)
                        race_analysis['Participation Count'] = race_analysis['Total Count'] - race_analysis['Refusal Count']
                        race_analysis['Participation Rate %'] = (race_analysis['Participation Count'] / race_analysis['Total Count'] * 100).round(2)
                        
                        # Display top races (show all if less than 10, otherwise top 10)
                        display_races = race_analysis.nlargest(10, 'Total Count') if len(race_analysis) > 10 else race_analysis
                        
                        st.dataframe(
                            display_races[['Race/Ethnicity', 'Total Count', 'Participation Count', 'Participation Rate %', 'Refusal Count', 'Refusal Rate %']],
                            use_container_width=True,
                            hide_index=True,
                            height=300
                        )
                        
                        # Chart: Refusal rate by race (top 10)
                        if not display_races.empty:
                            fig_race = px.bar(display_races, x='Race/Ethnicity', y='Refusal Rate %',
                                        title="Refusal Rate by Race/Ethnicity (Top 10)",
                                        hover_data=['Total Count', 'Refusal Count'])
                            fig_race.update_layout(xaxis_tickangle=-45)
                            st.plotly_chart(fig_race, use_container_width=True)
                    else:
                        st.info("Cannot link race data with refusal data - RESPONDENT_ID missing.")
                else:
                    st.info("Race/ethnicity data not available.")
            
            if not is_client:
                # Summary insights (staff only)
                st.subheader("📈 Key Insights")
                
                col1, col2 = st.columns(2)
                
                with col1:
                    st.write("**Refusal Statistics:**")
                    st.write(f"• Total refusals: {total_refusals:,}")
                    st.write(f"• Overall refusal rate: {refusal_rate:.1f}%")
                    
                    if 'interviewer_stats_display' in locals() and not interviewer_stats_display.empty:
                        max_refusal_interviewer = interviewer_stats_display.nlargest(1, 'Refusal Rate %')
                        if not max_refusal_interviewer.empty:
                            st.write(f"• Highest refusal rate interviewer: {max_refusal_interviewer.iloc[0]['Interviewer']} ({max_refusal_interviewer.iloc[0]['Refusal Rate %']}%)")
                    
                    if 'route_stats_display' in locals() and not route_stats_display.empty:
                        max_refusal_route = route_stats_display.nlargest(1, 'Refusal Rate %')
                        if not max_refusal_route.empty:
                            st.write(f"• Highest refusal rate route: {max_refusal_route.iloc[0]['Route']} ({max_refusal_route.iloc[0]['Refusal Rate %']}%)")
                
                with col2:
                    st.write("**Recommendations:**")
                    st.write("• Focus training on interviewers with high refusal rates")
                    st.write("• Investigate routes with consistently high refusal rates")
                    st.write("• Consider language assistance for non-English speakers")
                    st.write("• Review approach techniques in high-refusal demographic groups")

                with tab_blanks:
                    _render_refusal_blanks_table(
                        refusal_blanks_totals_df,
                        "Refusal / No Answer (Blanks) — % of Totals",
                        default_sort_col="TOTAL_PCT",
                        is_daily=False,
                    )

                with tab_blanks_day:
                    _render_refusal_blanks_table(
                        refusal_blanks_daily_df,
                        "Refusal / No Answer (Blanks) — % by Day",
                        default_sort_col="TOTAL_PCT",
                        is_daily=True,
                    )

            # Navigation
            if st.button("🔙 Home Page", key="refusal_tab4_home"):
                st.query_params["page"] = "main"
                st.rerun()

        def location_maps_page():
            """
            Display the location maps interface integrated with existing filter structure
            """
            st.title("🗺️ Location Maps")

            try:
                # Load the Elvis data for mapping
                from automated_refresh_flow_new import PROJECTS, fetch_data
                from automated_sync_flow_constants_maps import KCATA_HEADER_MAPPING
                from automated_sync_flow_utils import prepare_location_data

                project_config = PROJECTS[st.session_state["selected_project"]]
                elvis_config = project_config["databases"]["elvis"]
                table_name = elvis_config["table"]
                database_name = elvis_config["database"]

                with st.spinner("🔄 Loading location data..."):
                    csv_buffer = fetch_data(database_name, table_name)

                    if not csv_buffer:
                        st.error("❌ Failed to fetch location data from Elvis table")
                        return

                    csv_buffer.seek(0)
                    elvis_df = pd.read_csv(csv_buffer, low_memory=False)

                    # Safely drop junk header row if present
                    if elvis_df.iloc[0].isnull().all():
                        elvis_df = elvis_df.drop(index=0)

                    elvis_df = elvis_df.reset_index(drop=True)

                    # Apply column renaming
                    try:
                        elvis_df.columns = elvis_df.columns.str.strip()
                        elvis_df = elvis_df.rename(columns=KCATA_HEADER_MAPPING)
                        st.success("✅ Data loaded and columns renamed successfully!")
                    except Exception as e:
                        st.warning(
                            f"Column renaming failed: {str(e)}. Using original column names."
                        )
                    # ------------------------
                    # Apply LACMTA Agency Filter
                    # ------------------------
                    selected_agency = st.session_state.get("selected_agency")
                    selected_project = st.session_state.get("selected_project")

                    if selected_project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":
                        elvis_df, _ = apply_lacmta_agency_filter(
                            df=elvis_df,
                            project=selected_project,
                            agency=selected_agency,
                            bucket_name=os.getenv("bucket_name"),
                            project_config=project_config
                        )

                    # Prepare location data
                    location_df, unique_routes = prepare_location_data(elvis_df)

                    if location_df.empty:
                        st.warning("No location data available after filtering.")
                        if st.button("🔙 Home Page", key="location_maps_empty_home"):
                            st.query_params["page"] = "main"
                            st.rerun()
                        return

                    # Human-readable route label for the map filter (fallback to code if name is blank).
                    route_labels = (
                        location_df["route_name"].astype(str).str.strip()
                        .replace({"": pd.NA, "nan": pd.NA, "None": pd.NA, "none": pd.NA})
                    )
                    location_df = location_df.copy()
                    location_df["_route_filter_label"] = route_labels.fillna(
                        location_df["route_code"].astype(str)
                    )

                    # Search (consistent with other pages)
                    search_query = st.text_input("🔍 Search", value="")
                    filtered_locations = filter_dataframe(location_df, search_query)

                    # Statistics
                    col1, col2, col3, col4 = st.columns(4)
                    with col1:
                        st.metric("📍 Total Points", len(filtered_locations))
                    with col2:
                        st.metric("🛣️ Unique Routes", filtered_locations["route_code"].nunique())
                    with col3:
                        st.metric(
                            "📊 Location Types",
                            filtered_locations["location_type"].nunique(),
                        )
                    with col4:
                        st.metric("👥 Survey Records", filtered_locations["id"].nunique())

                    # Initialize session state
                    if "location_routes" not in st.session_state:
                        st.session_state.location_routes = []

                    if "location_types" not in st.session_state:
                        st.session_state.location_types = sorted(
                            location_df["location_type"].dropna().unique().tolist()
                        )

                    st.subheader("📍 Map Filters")

                    route_options = sorted(
                        location_df["_route_filter_label"].dropna().unique().tolist()
                    )
                    location_type_options = sorted(
                        location_df["location_type"].dropna().unique().tolist()
                    )
                    stored_routes = st.session_state.get("location_routes") or []
                    if stored_routes and not set(stored_routes).issubset(set(route_options)):
                        st.session_state.location_routes = []

                    col1, col2, col3 = st.columns(3)

                    with col1:
                        selected_routes = st.multiselect(
                            "Select Routes:",
                            options=route_options,
                            default=st.session_state.location_routes,
                            key="location_routes_multiselect",
                        )

                    with col2:
                        selected_location_types = st.multiselect(
                            "Select Location Types:",
                            options=location_type_options,
                            default=st.session_state.location_types,
                            key="location_types_multiselect",
                        )

                    with col3:
                        st.write("**Quick Actions**")
                        col3a, col3b = st.columns(2)
                        with col3a:
                            if st.button("Select All Routes", key="location_select_all_routes"):
                                st.session_state.location_routes = route_options
                                st.rerun()
                        with col3b:
                            if st.button("Clear Routes", key="location_clear_routes"):
                                st.session_state.location_routes = []
                                st.rerun()

                    col4, col5 = st.columns(2)
                    with col4:
                        if st.button("Select All Types", key="location_select_all_types"):
                            st.session_state.location_types = location_type_options
                            st.rerun()
                    with col5:
                        if st.button("Clear Types", key="location_clear_types"):
                            st.session_state.location_types = []
                            st.rerun()

                    st.write("**Quick Filters**")
                    q1, q2, q3 = st.columns(3)
                    with q1:
                        if st.button("Just Alighting", key="just_alighting_btn"):
                            st.session_state.location_types = ["Alighting"]
                            st.session_state.location_routes = []
                            st.rerun()
                    with q2:
                        if st.button("Just Origin", key="just_origin_btn"):
                            st.session_state.location_types = ["Origin"]
                            st.session_state.location_routes = []
                            st.rerun()
                    with q3:
                        if st.button("Show All", key="show_all_btn"):
                            st.session_state.location_routes = []
                            st.session_state.location_types = location_type_options
                            st.rerun()

                    # Persist state
                    st.session_state.location_routes = selected_routes
                    st.session_state.location_types = selected_location_types

                    # Apply filters
                    temp_filtered = filtered_locations.copy()

                    if selected_routes:
                        temp_filtered = temp_filtered[
                            temp_filtered["_route_filter_label"].isin(selected_routes)
                        ]

                    if selected_location_types:
                        temp_filtered = temp_filtered[
                            temp_filtered["location_type"].isin(selected_location_types)
                        ]

                    # Filter summary
                    filter_info = []
                    if selected_routes:
                        filter_info.append(
                            f"Routes: {len(selected_routes)} selected"
                            if len(selected_routes) > 3
                            else f"Routes: {', '.join(selected_routes)}"
                        )
                    if selected_location_types:
                        filter_info.append(
                            f"Types: {len(selected_location_types)} selected"
                            if len(selected_location_types) > 3
                            else f"Types: {', '.join(selected_location_types)}"
                        )

                    if filter_info:
                        st.info(f"**Active Filters:** {', '.join(filter_info)}")
                    else:
                        st.info("**Showing all routes and location types**")

                    # Data table
                    st.subheader("📍 Location Data")
                    display_columns = [
                        "route_code",
                        "route_name",
                        "location_type",
                        "latitude",
                        "longitude",
                        "address",
                        "city",
                    ]
                    st.dataframe(
                        temp_filtered[display_columns],
                        use_container_width=True,
                        hide_index=True,
                    )

                    # Map
                    st.subheader("🗺️ Interactive Map")

                    if temp_filtered.empty:
                        st.warning("No data available for the selected filters.")
                    else:
                        temp_filtered["latitude"] = pd.to_numeric(
                            temp_filtered["latitude"], errors="coerce"
                        )
                        temp_filtered["longitude"] = pd.to_numeric(
                            temp_filtered["longitude"], errors="coerce"
                        )

                        map_data = temp_filtered.dropna(
                            subset=["latitude", "longitude"]
                        ).copy()

                        if map_data.empty:
                            st.warning("No valid coordinates to display on map.")
                        else:
                            color_map = {
                                "Home": "#1f77b4",
                                "Origin": "#2ca02c",
                                "Boarding": "#ff7f0e",
                                "Alighting": "#d62728",
                                "Destination": "#9467bd",
                            }

                            map_data["color_hex"] = map_data["location_type"].map(color_map)

                            try:
                                st.map(
                                    map_data,
                                    latitude="latitude",
                                    longitude="longitude",
                                    color="color_hex",
                                    size=100,
                                    use_container_width=True,
                                )
                            except Exception:
                                st.map(
                                    map_data,
                                    latitude="latitude",
                                    longitude="longitude",
                                    size=100,
                                    use_container_width=True,
                                )

                            st.sidebar.subheader("🎨 Map Legend")
                            for loc, col in color_map.items():
                                if loc in map_data["location_type"].unique():
                                    st.sidebar.markdown(
                                        f"<span style='color:{col}'>■</span> {loc}",
                                        unsafe_allow_html=True,
                                    )

                            st.sidebar.subheader("📊 Map Stats")
                            st.sidebar.metric("Points on Map", len(map_data))
                            st.sidebar.metric(
                                "Routes on Map", map_data["route_code"].nunique()
                            )

                    # Download
                    st.subheader("📥 Data Export")
                    if st.button("Download Location Data as CSV", key="location_download_btn"):
                        csv_data, file_name = create_csv(
                            temp_filtered, "location_data.csv"
                        )
                        download_csv(csv_data, file_name, "Download Location Data")

            except Exception as e:
                st.error(f"❌ Error loading location data: {str(e)}")
                st.info("Please ensure the Elvis table is available and accessible.")

                with st.expander("🔧 Technical Details"):
                    import traceback
                    st.code(traceback.format_exc())

            # Navigation
            if st.button("Home Page", key="location_maps_home_btn"):
                st.query_params["page"] = "main"
                st.rerun()

        def demographic_review_page(df: pd.DataFrame):
            st.title("🧭 Demographic Review")

            # --- MAIN LAYOUT ---
            left_col, right_col = st.columns([2, 1])

            # --- RIGHT: QUESTIONS PANEL ---
            with right_col:
                with st.container(height=600, border=True):
                    st.markdown("### Survey Questions")
                    search_query = st.text_input("🔍 Search Question", placeholder="Type to search a question...")

                    # Filter questions
                    all_questions = df["Question"].unique()
                    filtered_questions = [
                        q for q in all_questions if search_query.lower() in q.lower()
                    ]

                    selected_question = st.radio(
                        "Select a Question",
                        filtered_questions,
                        label_visibility="collapsed",
                        index=None,
                    )

            # --- LEFT: GRAPH AREA ---
            with left_col:
                with st.container(height=600, border=True):
                    st.markdown("### Results")

                    if selected_question:
                        question_data = df[df["Question"] == selected_question].copy()
                        question_data = question_data.sort_values(by="Percentage", ascending=False).reset_index(drop=True)

                        # Calculate dynamic width based on number of bars
                        # Each bar gets ~200 pixels of width to show only 5-6 bars at once
                        num_bars = len(question_data)
                        chart_width = num_bars * 200  # 200px per bar

                        # Create the bar chart manually (one trace only)
                        fig = go.Figure()

                        fig.add_trace(
                            go.Bar(
                                x=question_data["Answer Text"],
                                y=question_data["Percentage"],
                                text=[f"{p:.1f}%" for p in question_data["Percentage"]],
                                textposition="outside",
                                hovertemplate="<b>%{x}</b><br>Percentage: %{y:.1f}%<br>Count: %{customdata}<extra></extra>",
                                customdata=question_data["Count"],
                                marker=dict(color="#0068c9"),
                            )
                        )

                        fig.update_layout(
                            xaxis_title=None,
                            yaxis_title=None,
                            yaxis=dict(ticksuffix="%", range=[0, 100]),
                            showlegend=False,
                            height=500,
                            width=chart_width,  # Dynamic width
                            margin=dict(t=50, b=50, l=50, r=50),
                            plot_bgcolor="white",
                            font=dict(color="black"),
                            autosize=False  # Disable autosize
                        )

                        # Use width="content" instead of use_container_width=False
                        st.plotly_chart(fig, width="content")
                    else:
                        st.info("👆 Select a question from the right to view its results.")

        def safe_delete_file(file_path, max_retries=3, delay=0.5):
            """
            Safely delete a file with retry logic to handle Windows file locking issues.
            
            Args:
                file_path: Path to the file to delete
                max_retries: Maximum number of retry attempts
                delay: Delay in seconds between retries
            """
            if not file_path or not os.path.exists(file_path):
                return
            
            for attempt in range(max_retries):
                try:
                    os.remove(file_path)
                    return  # Success
                except PermissionError:
                    if attempt < max_retries - 1:
                        time.sleep(delay)  # Wait before retrying
                    else:
                        # Last attempt failed, log but don't crash
                        print(f"Warning: Could not delete temp file {file_path} after {max_retries} attempts. It may be cleaned up later.")
                except Exception as e:
                    print(f"Error deleting file {file_path}: {e}")
                    return

        def file_management_page():
            """Page for managing project files (CR, Details, KingElvis) upload to S3."""
            st.title("📁 Project File Management")
            st.markdown("**Upload and manage project files in S3 bucket**")
            
            # Get current user email
            current_user_email = st.session_state.get("user", {}).get("email", "")
            
            if not is_super_admin(current_user_email):
                st.error("❌ Access Denied: This page is only accessible to super administrators.")
                return
            
            # Refresh project list from DB so newly added projects appear in dropdown
            projects = filter_frontend_projects(refresh_projects())
            
            # Initialize session state for file management
            if "file_mgmt_upload_key" not in st.session_state:
                st.session_state.file_mgmt_upload_key = 0
            
            # Callback to clear file uploader when project or file type changes
            def clear_file_uploader():
                st.session_state.file_mgmt_upload_key += 1
            
            # ---- Project selection ----
            available_projects = sorted(projects.keys())
            _default_to_current_project("file_mgmt_project_select", available_projects)
            selected_project = st.selectbox(
                "Select Project",
                options=available_projects,
                key="file_mgmt_project_select",
                on_change=clear_file_uploader
            )
            
            if not selected_project:
                st.warning("No projects available.")
                return
            
            # ---- File type selection ----
            file_type_map = {
                "CR File (Sample file)": "cr",
                "Details File (Stops & Routes)": "details",
                "KingElvis File (Review sheet)": "kingelvis"
            }
            
            file_type_label = st.radio(
                "Select File Type",
                options=list(file_type_map.keys()),
                horizontal=True,
                key="file_mgmt_file_type_radio",
                on_change=clear_file_uploader
            )
            
            file_type = file_type_map[file_type_label]
            
            # Get expected filename from project config
            project_config = projects.get(selected_project, {})
            expected_filename = project_config.get("files", {}).get(file_type)
            
            if not expected_filename:
                st.error(f"❌ File type '{file_type}' is not configured for project '{selected_project}'.")
                return
            
            # Display expected filename
            st.info(f"📋 **Expected file name:** `{expected_filename}`")
            
            # ---- File uploader with dynamic key to force reset ----
            uploaded_file = st.file_uploader(
                "📤 Drag & drop Excel file here",
                type=["xlsx", "xls"],
                help="Upload the Excel file matching the expected filename",
                key=f"file_uploader_{st.session_state.file_mgmt_upload_key}"
            )
            
            if not uploaded_file:
                st.info("👆 Please upload a file to continue.")
                return
            
            # ---- Save temporarily ----
            file_bytes = uploaded_file.read()
            with tempfile.NamedTemporaryFile(delete=False, suffix=".xlsx") as tmp:
                tmp.write(file_bytes)
                temp_path = tmp.name
            
            # Calculate file size before validation
            file_size_mb = len(file_bytes) / (1024 * 1024)
            
            try:
                # ---- Filename validation ----
                is_valid_name, expected_name = validate_filename(
                    selected_project, file_type, uploaded_file, projects
                )
                
                if not is_valid_name:
                    st.error(
                        f"❌ **Incorrect file name.**\n\n"
                        f"**Expected:** `{expected_name}`\n"
                        f"**Uploaded:** `{uploaded_file.name}`\n\n"
                        f"Please drag and drop the correct file."
                    )
                    safe_delete_file(temp_path)
                    # Clear file from Streamlit memory on validation error
                    st.session_state.file_mgmt_upload_key += 1
                    time.sleep(1.5)
                    st.rerun()
                
                # ---- KingElvis sheet validation ----
                if file_type == "kingelvis":
                    if not validate_kingelvis_sheet(temp_path):
                        st.error(
                            "❌ **Sheet 'Elvis_Review' not found.**\n\n"
                            "Please upload the correct KingElvis file with the 'Elvis_Review' sheet."
                        )
                        safe_delete_file(temp_path)
                        # Clear file from Streamlit memory on validation error
                        st.session_state.file_mgmt_upload_key += 1
                        time.sleep(1.5)
                        st.rerun()
                
                # ---- CR file sheet validation ----
                if file_type == "cr":
                    is_valid, missing_sheets = validate_cr_sheets(temp_path)
                    if not is_valid:
                        missing_sheets_str = ", ".join(missing_sheets)
                        st.error(
                            f"❌ **Missing required sheets in CR file.**\n\n"
                            f"**Missing sheets:** {missing_sheets_str}\n\n"
                            f"**Required sheets:** WkDAY-Overall, WkDAY-RouteTotal, WkDAY-RAIL, WkDAY-RailTotal, "
                            f"WkEND-Overall, WkEND-RouteTotal, WkEND-RAIL, WkEND-RailTotal, "
                            f"o2o-overall, o2o-RouteLevel, o2o-RAIL, o2o-RailTotal\n\n"
                            f"Please upload the correct CR file with all required sheets."
                        )
                        safe_delete_file(temp_path)
                        # Clear file from Streamlit memory on validation error
                        st.session_state.file_mgmt_upload_key += 1
                        time.sleep(1.5)
                        st.rerun()
                
                # ---- Details file sheet validation ----
                if file_type == "details":
                    is_valid, missing_sheets = validate_details_sheets(temp_path)
                    if not is_valid:
                        missing_sheets_str = ", ".join(missing_sheets)
                        st.error(
                            f"❌ **Missing required sheets in Details file.**\n\n"
                            f"**Missing sheets:** {missing_sheets_str}\n\n"
                            f"**Required sheets:** TOD, STOPS, XFER_STOPS, O2O_STOPS, XFERS, SIS_ROUTE\n\n"
                            f"Please upload the correct Details file with all required sheets."
                        )
                        safe_delete_file(temp_path)
                        # Clear file from Streamlit memory on validation error
                        st.session_state.file_mgmt_upload_key += 1
                        time.sleep(1.5)
                        st.rerun()
                
                # ---- File validation passed ----
                st.success("✅ **File validation passed!**")
                st.markdown("---")
                
                # Display file info
                col1, col2 = st.columns(2)
                with col1:
                    st.metric("File Name", uploaded_file.name)
                with col2:
                    st.metric("File Size", f"{file_size_mb:.2f} MB")
                
                # ---- Upload confirmation ----
                st.markdown("### Upload to S3")
                
                bucket_name = os.getenv('bucket_name', 'etc-streamlit')
                object_name = uploaded_file.name
                
                col1, col2 = st.columns([1, 1])
                with col1:
                    if st.button("🚀 Upload to S3", type="primary", use_container_width=True):
                        with st.spinner("Uploading file to S3..."):
                            success = upload_file_to_s3(
                                file_path=temp_path,
                                bucket_name=bucket_name,
                                object_name=object_name
                            )
                            
                            if success:
                                st.success(f"✅ **Uploaded successfully!**\n\nFile `{object_name}` has been uploaded to S3 bucket `{bucket_name}`.")
                                st.balloons()
                                # Clean up temp file after successful upload
                                safe_delete_file(temp_path)
                                # Clear file from Streamlit memory by incrementing upload key
                                st.session_state.file_mgmt_upload_key += 1
                                # Small delay to show success message, then rerun to clear file uploader
                                time.sleep(1.5)
                                st.rerun()
                            else:
                                st.error("❌ **Upload failed.** Please check the console logs for details.")
                                # Clean up temp file on upload failure
                                safe_delete_file(temp_path)
                                # Clear file from Streamlit memory
                                st.session_state.file_mgmt_upload_key += 1
                                time.sleep(1.5)
                                st.rerun()
                
                with col2:
                    if st.button("🔄 Cancel", use_container_width=True):
                        safe_delete_file(temp_path)
                        # Clear file from Streamlit memory
                        st.session_state.file_mgmt_upload_key += 1
                        st.rerun()
                
            except Exception as e:
                st.error(f"❌ **Error processing file:** {str(e)}")
                import traceback
                with st.expander("🔧 Technical Details"):
                    st.code(traceback.format_exc())
                # Clean up temp file on error
                safe_delete_file(temp_path)
                # Clear file from Streamlit memory on error
                st.session_state.file_mgmt_upload_key += 1
                time.sleep(1.5)
                st.rerun()

        def view_s3_files_page():
            """Page for viewing uploaded files on S3 with their metadata."""
            st.title("📦 S3 Files Repository")
            st.markdown("**View all uploaded files in S3 bucket with upload dates**")
            
            # Get current user email
            current_user_email = st.session_state.get("user", {}).get("email", "")
            
            if not is_super_admin(current_user_email):
                st.error("❌ Access Denied: This page is only accessible to super administrators.")
                return
            
            bucket_name = os.getenv('bucket_name', 'etc-streamlit')
            
            # Filter options
            col1, col2 = st.columns([2, 1])
            with col1:
                search_query = st.text_input(
                    "🔍 Search files",
                    placeholder="Search by filename...",
                    key="s3_files_search"
                )
            
            with col2:
                file_type_filter = st.selectbox(
                    "Filter by type",
                    options=["All", "CR Files", "Details Files", "KingElvis Files", "Other"],
                    key="s3_files_type_filter"
                )
            
            # Load files from S3
            with st.spinner("🔄 Loading files from S3..."):
                files_list = list_s3_files(bucket_name)
            
            if not files_list:
                st.warning("⚠️ No files found in S3 bucket or unable to connect to S3.")
                return
            
            # Apply filters
            filtered_files = files_list.copy()
            
            # Search filter
            if search_query:
                filtered_files = [
                    f for f in filtered_files 
                    if search_query.lower() in f['name'].lower()
                ]
            
            # File type filter
            if file_type_filter != "All":
                if file_type_filter == "CR Files":
                    filtered_files = [f for f in filtered_files if 'cr' in f['name'].lower() or f['name'].lower().endswith('_cr.xlsx')]
                elif file_type_filter == "Details Files":
                    filtered_files = [f for f in filtered_files if 'details' in f['name'].lower() or 'detail' in f['name'].lower()]
                elif file_type_filter == "KingElvis Files":
                    filtered_files = [f for f in filtered_files if 'kingelvis' in f['name'].lower() or 'king' in f['name'].lower()]
                elif file_type_filter == "Other":
                    filtered_files = [
                        f for f in filtered_files 
                        if not ('cr' in f['name'].lower() or 'details' in f['name'].lower() or 'kingelvis' in f['name'].lower())
                    ]
            
            # Display statistics
            col1, col2, col3, col4 = st.columns(4)
            with col1:
                st.metric("Total Files", len(files_list))
            with col2:
                st.metric("Filtered Files", len(filtered_files))
            with col3:
                total_size = sum(f['size'] for f in files_list)
                total_size_gb = round(total_size / (1024 * 1024 * 1024), 2)
                st.metric("Total Size", f"{total_size_gb} GB")
            with col4:
                if files_list:
                    latest_file = files_list[0]  # Already sorted by date
                    st.metric("Latest Upload", latest_file['last_modified'].strftime('%Y-%m-%d'))
            
            st.markdown("---")
            
            # Display files table
            if filtered_files:
                # Create DataFrame for display
                display_data = []
                for file_info in filtered_files:
                    display_data.append({
                        'File Name': file_info['name'],
                        'Size (MB)': file_info['size_mb'],
                        'Last Uploaded': file_info['last_modified'].strftime('%Y-%m-%d %H:%M:%S'),
                        'Last Uploaded (Date)': file_info['last_modified'].strftime('%Y-%m-%d')
                    })
                
                files_df = pd.DataFrame(display_data)
                
                # Sort by last uploaded (newest first)
                files_df = files_df.sort_values('Last Uploaded', ascending=False)
                
                st.subheader("📋 Files List")
                st.dataframe(
                    files_df,
                    use_container_width=True,
                    hide_index=True,
                    height=600
                )
                
                # Download button for selected file
                st.markdown("---")
                st.subheader("📥 Download File")
                
                file_names = [f['name'] for f in filtered_files]
                selected_file = st.selectbox(
                    "Select a file to download",
                    options=file_names,
                    key="s3_download_select"
                )
                
                if st.button("⬇️ Download Selected File", type="primary"):
                    try:
                        # Download file from S3
                        s3_client = boto3.client(
                            's3',
                            aws_access_key_id=os.getenv('aws_access_key_id'),
                            aws_secret_access_key=os.getenv('aws_secret_access_key')
                        )
                        
                        with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
                            s3_client.download_fileobj(bucket_name, selected_file, tmp_file)
                            tmp_file.seek(0)
                            file_data = tmp_file.read()
                            tmp_file_path = tmp_file.name
                        
                        # Get file extension
                        file_ext = os.path.splitext(selected_file)[1] or '.bin'
                        
                        st.download_button(
                            label="💾 Click to Save File",
                            data=file_data,
                            file_name=os.path.basename(selected_file),
                            mime="application/octet-stream",
                            key="s3_file_download"
                        )
                        
                        # Clean up temp file
                        if os.path.exists(tmp_file_path):
                            try:
                                os.remove(tmp_file_path)
                            except:
                                pass
                                
                    except Exception as e:
                        st.error(f"❌ Error downloading file: {str(e)}")
            else:
                st.info("No files match the current filters.")
            
            # Refresh button
            if st.button("🔄 Refresh File List", use_container_width=True):
                st.rerun()

        def demographic_setup_page():
            """Page for configuring demographic fields per project from DATA DICTIONARY sheet in Details file."""
            
            st.title("📊 Demographic Setup")
            st.markdown(
                "Configure which fields appear in **Demographic Review** for each project. "
                "Data is read from the **DATA DICTIONARY** sheet (columns: **FIELD NAME**, **DESCRIPTION**, "
                "optional **GROUP NAME**) in the project's Details file on S3. "
                "Rows that share the same **Group Name** appear as one **(Multi-Select)** question "
                "(same idea as Race)."
            )

            current_user_email = st.session_state.get("user", {}).get("email", "")
            if not is_super_admin(current_user_email):
                st.error("❌ Access Denied: This page is only accessible to super administrators.")
                return

            bucket_name = os.getenv('bucket_name')
            if not bucket_name:
                st.error("❌ S3 bucket not configured (bucket_name).")
                return

            # Refresh project list from DB so newly added projects appear in dropdown
            projects = filter_frontend_projects(refresh_projects())

            available_projects = sorted(projects.keys())
            _default_to_current_project("demographic_setup_project", available_projects)
            selected_project = st.selectbox(
                "Select Project",
                options=available_projects,
                key="demographic_setup_project"
            )
            if not selected_project:
                st.warning("No projects available.")
                return

            project_config = projects.get(selected_project, {})
            details_file = project_config.get("files", {}).get("details")
            if not details_file:
                st.error(f"❌ Project '{selected_project}' has no Details file configured.")
                return

            with st.spinner("Loading DATA DICTIONARY from S3..."):
                dd_df = read_data_dictionary_from_s3(bucket_name, details_file)

            if dd_df is None or dd_df.empty:
                st.warning(
                    f"⚠️ **DATA DICTIONARY sheet is not present** in the Details file for **{selected_project}**.\n\n"
                    "Add a sheet named **DATA DICTIONARY** with columns **FIELD NAME** and **DESCRIPTION** "
                    "(optional **GROUP NAME** to combine multi-select columns) "
                    "to the project's Details file in S3 to use this page."
                )
                return

            # -----------------------
            # Get database columns and filter DATA DICTIONARY to only fields that have a match
            # Match: clean both (remove _, [], spaces, #, lower) then compare (same as check_all_characters_present)
            # -----------------------
            def get_project_database_columns(project):
                project_config = projects.get(project, {})
                dbs = project_config.get("databases", {})
                elvis_config = dbs.get("elvis")
                if not elvis_config:
                    return None
                cols = fetch_table_columns(elvis_config["database"], elvis_config["table"])
                if cols is None:
                    return None
                # if project in ["KCATA", "KCATA RAIL", "ACTRANSIT", "SALEM", "LACMTA_FEEDER"]:
                from automated_sync_flow_constants_maps import KCATA_HEADER_MAPPING
                cols = [KCATA_HEADER_MAPPING.get(c, c) for c in cols]
                return cols

            with st.spinner("Loading database columns for matching..."):
                db_columns = get_project_database_columns(selected_project)

            if db_columns is not None:
                # Keep only DATA DICTIONARY rows whose FIELD NAME matches at least one database column (after clean_string)
                db_columns_clean_set = {clean_string(c) for c in db_columns}
                def field_has_match(field_name):
                    return clean_string(str(field_name).strip()) in db_columns_clean_set
                dd_df = dd_df[dd_df["FIELD NAME"].apply(field_has_match)].reset_index(drop=True)
                if dd_df.empty:
                    st.warning("No DATA DICTIONARY fields match database columns for this project.")
                    return
            # If db_columns is None (e.g. DB unavailable), show all DATA DICTIONARY rows (no filtering)

            # Load saved config (question_dict + multi_select_field_names + group_option_columns).
            config = load_demographic_setup_from_s3(bucket_name, selected_project)
            saved_question_dict = config["question_dict"] if config else {}
            saved_multi_list = config.get("multi_select_field_names", []) if config else []
            saved_alert_list = config.get("alert_field_names", []) if config else []
            saved_multi = set(saved_multi_list)
            saved_alert = set(saved_alert_list)

            has_group_name_col = "GROUP NAME" in dd_df.columns
            full_group_option_maps = build_group_option_column_maps(dd_df, db_columns)
            # Treat "Race" as selected if saved has "Race" or any RACE_1, RACE_2, ... (backward compat)
            def is_race_column(fn):
                return bool(re.match(r"^RACE_\d+$", str(fn).strip(), re.IGNORECASE))
            saved_has_race = "Race" in saved_question_dict or any(is_race_column(k) for k in saved_question_dict)
            saved_race_multi = "Race" in saved_multi or any(is_race_column(k) for k in saved_multi_list)
            saved_fields = set(saved_question_dict.keys())

            # -----------------------
            # COLLAPSE RACE_1, RACE_2, ... INTO ONE "Race" ROW (like hardcoded)
            # display_multi: True for Race and for disability columns (auto multi-select; no user checkbox)
            # -----------------------
            RACE_DESCRIPTION = "What is your race / ethnicity? (check all that apply)"
            def is_disability_column(fn):
                return fn == "DisabilitySpecify" or "disability" in clean_string(str(fn))

            display_names = []
            display_descriptions = []
            display_multi = []
            seen_group_names = set()
            legacy_race_row_added = False

            for _, row in dd_df.iterrows():
                fn = str(row["FIELD NAME"]).strip()
                desc = str(row["DESCRIPTION"]).strip()
                raw_gn = row.get("GROUP NAME", "") if has_group_name_col else ""
                gn = str(raw_gn).strip() if has_group_name_col and pd.notna(raw_gn) and str(raw_gn).strip() else ""

                if gn:
                    if gn in seen_group_names:
                        continue
                    seen_group_names.add(gn)
                    disp = demographic_display_key_for_group_name(gn)
                    display_names.append(disp)
                    # RACE group: always use standard race wording (first row in sheet may be Hispanic, etc.)
                    if disp == "Race":
                        display_descriptions.append(RACE_DESCRIPTION)
                    else:
                        display_descriptions.append(desc)
                    display_multi.append(True)
                    continue

                if is_race_column(fn):
                    if legacy_race_row_added or "RACE" in seen_group_names:
                        continue
                    display_names.append("Race")
                    display_descriptions.append(RACE_DESCRIPTION)
                    display_multi.append(True)
                    legacy_race_row_added = True
                    continue

                display_names.append(fn)
                display_descriptions.append(desc)
                display_multi.append(is_disability_column(fn))

            st.subheader("Select fields for Demographic Review")
            st.caption(
                "Check the fields you want to include. "
                "Any field with **(Multi-Select)** is stored as one question (Group Name in the dictionary, "
                "or legacy Race / Disability heuristics)."
            )
            st.markdown("---")

            # -----------------------
            # SESSION STATE INIT
            # -----------------------
            state_key_prefix = f"demographic_check_{selected_project}_"
            init_key = "demographic_setup_init_project"

            # Use display list (Race grouped as one row); multi is auto for Race/disability (no checkbox)
            field_names_list = display_names
            descriptions = display_descriptions
            multi_defaults = display_multi

            if st.session_state.get(init_key) != selected_project:
                for i, fn in enumerate(field_names_list):
                    if fn == "Race":
                        st.session_state[f"{state_key_prefix}{i}_{fn}"] = saved_has_race
                    else:
                        st.session_state[f"{state_key_prefix}{i}_{fn}"] = fn in saved_fields
                    alert_cb = f"demographic_alert_{selected_project}_{i}_{fn}"
                    st.session_state[alert_cb] = fn in saved_alert
                st.session_state[init_key] = selected_project

            # -----------------------
            # SELECT ALL BUTTONS
            # -----------------------
            col1, col2 = st.columns(2)

            with col1:
                if st.button("Select All"):
                    for i, fn in enumerate(field_names_list):
                        st.session_state[f"{state_key_prefix}{i}_{fn}"] = True
                    st.rerun()

            with col2:
                if st.button("Deselect All"):
                    for i, fn in enumerate(field_names_list):
                        st.session_state[f"{state_key_prefix}{i}_{fn}"] = False
                    st.rerun()

            st.markdown("---")

            # -----------------------
            # SEARCH FILTER (VERY IMPORTANT FOR PERFORMANCE)
            # -----------------------
            search = st.text_input("🔍 Search Field Name")

            filtered_fields = [
                (i, fn, desc, multi_defaults[i] if i < len(multi_defaults) else False)
                for i, (fn, desc) in enumerate(zip(field_names_list, descriptions))
                if search.lower() in fn.lower()
            ]

            # -----------------------
            # FORM STARTS HERE (single column; no Multi-select checkbox; Race/Disability show (Multi-Select) read-only)
            # -----------------------
            with st.form("demographic_setup_form"):

                selected_fields = []  # (fn, desc, is_multi_select) with is_multi_select auto for Race/disability

                for i, fn, desc, is_multi in filtered_fields:
                    cb_key = f"{state_key_prefix}{i}_{fn}"
                    alert_key = f"demographic_alert_{selected_project}_{i}_{fn}"
                    col_field, col_alert = st.columns([4, 1])
                    with col_field:
                        if is_multi:
                            label = f"**{fn}** (Multi-Select) — {desc[:80]}{'…' if len(desc) > 80 else ''}"
                        else:
                            label = f"**{fn}** — {desc[:80]}{'…' if len(desc) > 80 else ''}"
                        checked = st.checkbox(label, key=cb_key)
                    with col_alert:
                        # Do not disable inside st.form — form widgets do not rerun until submit,
                        # so disabled= would stay True after checking Include in the same form.
                        st.checkbox(
                            "Missing Alert",
                            key=alert_key,
                            help="Email alert when blank % exceeds 2.5% on a single day (Refusal/Blanks). "
                            "Only saved when the field above is also checked.",
                        )
                    if checked:
                        selected_fields.append((fn, desc, is_multi))

                submitted = st.form_submit_button("✅ Save demographic dictionary for this project")

                if submitted:
                    # Build from the FULL dictionary list (session state), not only search-filtered rows.
                    # Otherwise saving with a non-empty search drops every field hidden by the filter from S3
                    # and breaks alignment with group_option_columns.
                    merged_selected = []
                    for i, fn in enumerate(field_names_list):
                        desc = descriptions[i] if i < len(descriptions) else ""
                        is_multi = multi_defaults[i] if i < len(multi_defaults) else False
                        cb_key = f"{state_key_prefix}{i}_{fn}"
                        if st.session_state.get(cb_key, False):
                            merged_selected.append((fn, desc, is_multi))

                    if merged_selected:
                        question_dict = {fn: desc for fn, desc, _ in merged_selected}
                        multi_select_field_names = [fn for fn, _, is_multi in merged_selected if is_multi]
                        alert_field_names = []
                        for fn, _, _ in merged_selected:
                            ak = None
                            for idx2, fn2 in enumerate(field_names_list):
                                if fn2 == fn:
                                    ak = f"demographic_alert_{selected_project}_{idx2}_{fn}"
                                    break
                            if ak and st.session_state.get(ak, False):
                                alert_field_names.append(fn)
                        group_option_columns = {
                            k: dict(v)
                            for k, v in full_group_option_maps.items()
                            if k in question_dict
                        }
                        if save_demographic_setup_to_s3(
                            bucket_name,
                            selected_project,
                            question_dict,
                            multi_select_field_names,
                            group_option_columns=group_option_columns,
                            alert_field_names=alert_field_names,
                        ):
                            st.session_state[f"demographic_setup_saved_{selected_project}"] = {
                                "count": len(question_dict),
                                "alerts": len(alert_field_names),
                            }
                            st.rerun()
                        else:
                            st.error("❌ Failed to save to S3.")
                    else:
                        st.warning("Select at least one field before saving.")

            # -----------------------
            # SAVED CONFIG SUMMARY TABLE (below form — reloads from S3 on each run)
            # -----------------------
            saved_banner = st.session_state.pop(f"demographic_setup_saved_{selected_project}", None)
            if saved_banner:
                st.success(
                    f"✅ Saved **{saved_banner['count']}** fields for **{selected_project}**. "
                    f"Missing Alert enabled on **{saved_banner['alerts']}** field(s). "
                    "Run **Sync** on Home to refresh Refusal/Blanks tables."
                )

            config = load_demographic_setup_from_s3(bucket_name, selected_project)
            if config and config.get("question_dict"):
                summary_qd = config["question_dict"]
                summary_multi = set(config.get("multi_select_field_names") or [])
                summary_alert = set(config.get("alert_field_names") or [])
                summary_rows = []
                for fn, desc in summary_qd.items():
                    summary_rows.append(
                        {
                            "Field Name": fn,
                            "Description": (
                                str(desc)[:120] + ("…" if len(str(desc)) > 120 else "")
                            ),
                            "Multi-Select": "Yes" if fn in summary_multi else "No",
                            "Missing Alert": "Enabled" if fn in summary_alert else "Off",
                        }
                    )
                summary_df = pd.DataFrame(summary_rows)
                st.markdown("---")
                st.subheader("Saved field configuration")
                st.caption(
                    f"**{len(summary_df)}** fields selected for Demographic Review and Refusal/Blanks analysis."
                )

                def _style_missing_alert(val):
                    if val == "Enabled":
                        return "background-color:#d3f9d8;color:#2b8a3e;font-weight:bold"
                    return "color:#868e96"

                styled_summary = summary_df.style.applymap(
                    _style_missing_alert, subset=["Missing Alert"]
                )
                st.dataframe(styled_summary, use_container_width=True, hide_index=True, height=min(400, 35 * len(summary_df) + 38))
            elif not config:
                st.markdown("---")
                st.info(
                    "No saved configuration yet for this project. Select fields above and click **Save**."
                )

        def projects_configuration_page():
            st.header("Add New Project")
            st.caption("Client signup URLs use project name directly and respect APP_PUBLIC_BASE_URL.")

            existing_projects = list(get_frontend_projects().keys())
            if existing_projects:
                with st.expander("Project-specific client signup URLs", expanded=False):
                    _default_to_current_project("client_signup_project_selector", existing_projects)
                    selected_for_link = st.selectbox(
                        "Choose a project",
                        sorted(existing_projects),
                        key="client_signup_project_selector",
                    )
                    signup_url = app_public_url(
                        f"/?page=client_signup&project={quote_plus(selected_for_link)}"
                    )
                    st.code(signup_url, language=None)

            # Time period config: Load/Clear buttons must be outside st.form (st.button not allowed inside form)
            if "time_period_config_table" not in st.session_state:
                st.session_state["time_period_config_table"] = None
            st.markdown("**Time Period Config (optional)**")
            load_ex_col, clear_col, _ = st.columns([1, 1, 2])
            with load_ex_col:
                if st.button("Load Example Table", key="load_time_period_example"):
                    example_data = {
                        "TIME_ON[Code]": ["AM1", "AM2", "AM3", "AM4", "AM5", "AM6", "MID1", "MID2", "MID3", "MID4", "MID5", "MID6", "PM1", "PM2", "PM3", "EV1", "EV2", "EV3", "EV4"],
                        "TIME_ON": ["Before 5:00 am", "5:00 am - 6:00 am", "6:00 am - 7:00 am", "7:00 am - 8:00 am", "8:00 am - 9:00 am", "9:00 am - 10:00 am", "10:00 am - 11:00 am", "11:00 am - 12:00 pm", "12:00 pm - 1:00 pm", "1:00 pm - 2:00 pm", "2:00 pm - 3:00 pm", "3:00 pm - 4:00 pm", "4:00 pm - 5:00 pm", "5:00 pm - 6:00 pm", "6:00 pm - 7:00 pm", "7:00 pm - 8:00 pm", "8:00 pm - 9:00 pm", "9:00 pm - 10:00 pm", "After 10:00 pm"],
                        "TIME_PERIOD[Code]": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3, 3, 3, 4, 4, 4, 4],
                        "TIME_PERIOD": ["AM PEAK", "AM PEAK", "AM PEAK", "AM PEAK", "AM PEAK", "AM PEAK", "MIDDAY", "MIDDAY", "MIDDAY", "MIDDAY", "MIDDAY", "MIDDAY", "PM PEAK", "PM PEAK", "PM PEAK", "EVENING", "EVENING", "EVENING", "EVENING"]
                    }
                    st.session_state["time_period_config_table"] = pd.DataFrame(example_data)
                    st.rerun()
            with clear_col:
                if st.button("Clear", key="clear_time_period_table"):
                    st.session_state["time_period_config_table"] = None
                    st.rerun()

            _created_rail = st.session_state.pop("create_rail_check", None)
            if _created_rail:
                st.markdown(f"**Rail Station Goals check for {_created_rail[0]}**")
                _render_rail_cr_check(
                    _created_rail[1],
                    f"Open **{_created_rail[0]}** and press **Sync** to load the bus and rail pages. 🚆",
                )
            _created_sat_sun = st.session_state.pop("create_sat_sun_check", None)
            if _created_sat_sun:
                st.markdown(f"**Saturday / Sunday Goals check for {_created_sat_sun[0]}**")
                _render_sat_sun_cr_check(
                    _created_sat_sun[1],
                    f"Open **{_created_sat_sun[0]}** and press **Sync** to load the Saturday and Sunday pages. 📅",
                )

            with st.form("add_project_form"):
                st.caption("All fields in this form are required (trim spaces before save).")
                project_name = st.text_input("Project Name *")
                schema_name = st.text_input("Schema Name *")

                elvis_db = st.text_input("ELVIS Database * (name only; .csv auto-removed)")
                elvis_table = st.text_input("ELVIS Table * (name only; .csv auto-removed)")

                main_db = st.text_input("Main Database * (name only; .csv auto-removed)")
                main_table = st.text_input("Main Table * (name only; .csv auto-removed)")

                details_file = st.text_input("Details File * (name only; .xlsx auto-added)")
                cr_file = st.text_input("CR File * (name only; .xlsx auto-added)")
                kingelvis_file = st.text_input("KingElvis File * (name only; .xlsx auto-added)")
                elvis_project_name = st.text_input(
                    "Elvis project name (All Possible Records URL segment) *",
                    help=(
                        "The path segment in the Elvis heremap URL after the record id, e.g. "
                        "`ac-transit25` in .../elvisheremap/{id}/ac-transit25/lime. "
                        "Letters, digits, period, underscore, hyphen only."
                    ),
                )

                st.markdown("---")
                st.markdown("**Rail Station Goals**")
                create_rail_station_goals = st.toggle(
                    "Enable Rail Station Goals (bus + rail in one project)",
                    value=False,
                    key="create_rail_station_goals",
                    help=(
                        "When ON, one Sync loads bus and rail pages into this project "
                        "(no separate RAIL project card). Requires CR rail sheets. "
                        "The CR is checked for them when you save."
                    ),
                )

                st.markdown("---")
                st.markdown("**Saturday / Sunday Goals**")
                create_sat_sun_goals = st.toggle(
                    "Separate Saturday / Sunday goals",
                    value=False,
                    key="create_sat_sun_goals",
                    help=(
                        "When ON, Sync also builds Saturday and Sunday pages from the CR's DAY "
                        "column (SAT / SUN) on the weekend sheets. The CR is checked when you save."
                    ),
                )

                st.markdown("---")
                st.markdown("**Time Period Config**")
                st.caption("Paste table data with columns: TIME_ON[Code], TIME_ON, TIME_PERIOD[Code], TIME_PERIOD. OPPO_TIME[CODE] column will be ignored if present. Leave empty to use built-in defaults.")
                
                # Text area for pasting tab-separated or comma-separated table data
                time_period_table_input = st.text_area(
                    "Time period config (Table - paste tab or comma separated)",
                    value="",
                    height=220,
                    placeholder="TIME_ON[Code]\tTIME_ON\tTIME_PERIOD[Code]\tTIME_PERIOD\nAM1\tBefore 5:00 am\t1\tAM PEAK\nAM2\t5:00 am - 6:00 am\t1\tAM PEAK",
                    key="time_period_config_table_input",
                )
                
                # Parse the input if provided
                time_period_df = None
                if time_period_table_input and time_period_table_input.strip():
                    try:
                        # Try tab-separated first, then comma-separated
                        if '\t' in time_period_table_input:
                            time_period_df = pd.read_csv(StringIO(time_period_table_input), sep='\t')
                        else:
                            time_period_df = pd.read_csv(StringIO(time_period_table_input), sep=',')
                        
                        st.session_state["time_period_config_table"] = time_period_df
                    except Exception as e:
                        st.warning(f"Could not parse table data: {e}. Please check the format.")
                        time_period_df = None
                
                # Display parsed table if available
                if st.session_state.get("time_period_config_table") is not None:
                    st.dataframe(st.session_state["time_period_config_table"], use_container_width=True)

                st.markdown("---")
                st.markdown("**Day Type Assignment (Weekday / Weekend)**")

                default_mapping = {
                    "Monday": "Weekday",
                    "Tuesday": "Weekday",
                    "Wednesday": "Weekday",
                    "Thursday": "Weekday",
                    "Friday": "Weekday",
                    "Saturday": "Weekend",
                    "Sunday": "Weekend",
                }

                day_assignment = {}

                # Header row
                header_col1, header_col2 = st.columns([2, 3])
                with header_col1:
                    st.markdown("**Day**")
                with header_col2:
                    st.markdown("**Type**")

                for day, default in default_mapping.items():
                    col1, col2 = st.columns([2, 3])
                    with col1:
                        st.write(day)
                    with col2:
                        day_assignment[day] = st.selectbox(
                            f"{day} Type",
                            ["Weekday", "Weekend"],
                            index=0 if default == "Weekday" else 1,
                            key=f"{day}_type",
                            label_visibility="collapsed",  # hides the redundant label
                        )

                submit = st.form_submit_button("Save Project")

            if submit:
                # Normalize: treat None/whitespace-only as empty (avoids SQL like CREATE SCHEMA IF NOT EXISTS <EOF>)
                project_name = (project_name or "").strip()
                schema_name = (schema_name or "").strip()
                elvis_db = _normalize_name_without_csv(elvis_db)
                elvis_table = _normalize_name_without_csv(elvis_table)
                main_db = _normalize_name_without_csv(main_db)
                main_table = _normalize_name_without_csv(main_table)
                details_file = _normalize_required_xlsx(details_file)
                cr_file = _normalize_required_xlsx(cr_file)
                kingelvis_file = _normalize_required_xlsx(kingelvis_file)
                elvis_project_name = (elvis_project_name or "").strip()

                # Required fields (including main_db and main_table)
                missing = []
                if not project_name:
                    missing.append("Project Name")
                if not schema_name:
                    missing.append("Schema Name")
                if not elvis_db:
                    missing.append("ELVIS Database")
                if not elvis_table:
                    missing.append("ELVIS Table")
                if not main_db:
                    missing.append("Main Database")
                if not main_table:
                    missing.append("Main Table")
                if not details_file:
                    missing.append("Details File")
                if not cr_file:
                    missing.append("CR File")
                if not kingelvis_file:
                    missing.append("KingElvis File")
                if not elvis_project_name:
                    missing.append("Elvis project name (All Possible Records URL segment)")

                if missing:
                    st.error(
                        "Please fill all required fields (no leading/trailing spaces): "
                        + ", ".join(missing)
                    )
                    st.stop()

                if not _ELVIS_PROJECT_NAME_SLUG.match(elvis_project_name):
                    st.error(
                        "Elvis project name must be one URL path segment: start with a letter or digit, "
                        "then only letters, digits, period, underscore, or hyphen (no spaces or /)."
                    )
                    st.stop()

                if not _SNOWFLAKE_UNQUOTED_IDENTIFIER.match(schema_name):
                    st.error(
                        "Schema Name must be a valid Snowflake identifier: start with a letter or underscore, "
                        "then letters, digits, underscore, or $. No spaces or special characters "
                        "(this is required for CREATE SCHEMA)."
                    )
                    st.stop()

                # Time Period Config is required to avoid partial project setup
                time_period_df_required = st.session_state.get("time_period_config_table")
                if time_period_df_required is None or time_period_df_required.empty:
                    st.error(
                        "Time Period Config is required. Please paste/load the table before saving the project."
                    )
                    st.stop()

                conn = None
                cur = None
                try:
                    conn = create_snowflake_connection()
                    cur = conn.cursor()

                    # Ensure app-config schema/table exist before duplicate checks (no project schema yet)
                    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {APP_CONFIG_SCHEMA}")
                    cur.execute(f"""
                        CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS (
                            PROJECT_NAME VARCHAR NOT NULL,
                            BASE_SCHEMA VARCHAR NOT NULL,
                            ELVIS_DATABASE VARCHAR,
                            ELVIS_TABLE VARCHAR,
                            MAIN_DATABASE VARCHAR,
                            MAIN_TABLE VARCHAR,
                            DETAILS_FILE_NAME VARCHAR,
                            CR_FILE_NAME VARCHAR,
                            KINGELVIS_FILE_NAME VARCHAR,
                            ELVIS_PROJECT_NAME VARCHAR,
                            IS_ACTIVE BOOLEAN DEFAULT TRUE
                        )
                    """)
                    ensure_project_configs_elvis_project_name_column(cur)
                    ensure_project_configs_rail_station_goals_column(cur)
                    ensure_project_configs_sat_sun_goals_column(cur)

                    duplicate_check_query = f"""
                        SELECT
                            MAX(CASE WHEN UPPER(PROJECT_NAME) = UPPER(%s) THEN 1 ELSE 0 END) AS PROJECT_EXISTS,
                            MAX(CASE WHEN UPPER(BASE_SCHEMA) = UPPER(%s) THEN 1 ELSE 0 END) AS SCHEMA_EXISTS
                        FROM {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS
                    """
                    cur.execute(duplicate_check_query, (project_name, schema_name))
                    duplicate_row = cur.fetchone() or (0, 0)
                    project_exists = int(duplicate_row[0] or 0) == 1
                    schema_exists = int(duplicate_row[1] or 0) == 1
                    if project_exists or schema_exists:
                        duplicate_messages = []
                        if project_exists:
                            duplicate_messages.append(f"Project '{project_name}' already exists")
                        if schema_exists:
                            duplicate_messages.append(f"Base schema '{schema_name}' is already configured")
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        st.error("Duplicate configuration not allowed: " + "; ".join(duplicate_messages))
                        st.stop()

                    # Only create the project schema after duplicate check passes (avoids orphan schemas on reject)
                    create_schema_query = f"CREATE SCHEMA IF NOT EXISTS {schema_name}"
                    cur.execute(create_schema_query)
                    st.info(f"📘 Schema '{schema_name}' created at the database level")

                    query = f"""
                        INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS
                        (
                            PROJECT_NAME,
                            BASE_SCHEMA,
                            ELVIS_DATABASE,
                            ELVIS_TABLE,
                            MAIN_DATABASE,
                            MAIN_TABLE,
                            DETAILS_FILE_NAME,
                            CR_FILE_NAME,
                            KINGELVIS_FILE_NAME,
                            ELVIS_PROJECT_NAME,
                            RAIL_STATION_GOALS,
                            SAT_SUN_GOALS
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """
                    cur.execute(
                        query,
                        (
                            project_name,
                            schema_name,
                            elvis_db,
                            elvis_table,
                            main_db,
                            main_table,
                            details_file,
                            cr_file,
                            kingelvis_file,
                            elvis_project_name,
                            bool(create_rail_station_goals),
                            bool(create_sat_sun_goals),
                        ),
                    )
                    new_signup_url = app_public_url(
                        f"/?page=client_signup&project={quote_plus(project_name)}"
                    )
                    st.info(f"Client signup URL for {project_name}: {new_signup_url}")

                    # Parse pasted Excel table and create TOD, PERIOD_GROUPS, and PROJECT_PERIOD_MAPPING tables
                    time_period_df = st.session_state.get("time_period_config_table")
                    if time_period_df is not None and not time_period_df.empty:
                        try:
                            # Expected columns (ignore OPPO_TIME[CODE] if present)
                            required_columns = ["TIME_ON[Code]", "TIME_ON", "TIME_PERIOD[Code]", "TIME_PERIOD"]
                            
                            # Get actual column names (case-insensitive check)
                            df_columns = [col.strip() for col in time_period_df.columns]
                            
                            # Check if all required columns are present
                            missing_cols = []
                            for req_col in required_columns:
                                if req_col not in df_columns:
                                    missing_cols.append(req_col)
                            
                            if missing_cols:
                                st.error(f"Missing required columns: {', '.join(missing_cols)}. Found columns: {', '.join(df_columns)}")
                                st.stop()
                            
                            # Remove OPPO_TIME[CODE] if present (ignore it)
                            if "OPPO_TIME[CODE]" in df_columns:
                                time_period_df = time_period_df.drop(columns=["OPPO_TIME[CODE]"])
                            
                            # Clean and prepare the TOD dataframe
                            tod_df = time_period_df[required_columns].copy()
                            tod_df = tod_df.rename(columns={
                                "TIME_ON[Code]": "TIME_ON_CODE",
                                "TIME_ON": "TIME_ON_LABEL",
                                "TIME_PERIOD[Code]": "TIME_PERIOD_CODE",
                                "TIME_PERIOD": "TIME_PERIOD_NAME"
                            })
                            
                            # Store TOD table in the schema
                            tod_table_name = f"{schema_name}.TOD"
                            
                            # Drop table if exists
                            cur.execute(f"DROP TABLE IF EXISTS {tod_table_name}")
                            
                            # Create TOD table
                            create_tod_sql = f"""
                                CREATE TABLE {tod_table_name} (
                                    "TIME_ON_CODE" VARCHAR NOT NULL,
                                    "TIME_ON_LABEL" VARCHAR NOT NULL,
                                    "TIME_PERIOD_CODE" INTEGER NOT NULL,
                                    "TIME_PERIOD_NAME" VARCHAR NOT NULL
                                )
                            """
                            cur.execute(create_tod_sql)
                            
                            # Insert data into TOD table using INSERT statements
                            for _, row in tod_df.iterrows():
                                cur.execute(
                                    f"""
                                    INSERT INTO {tod_table_name}
                                    ("TIME_ON_CODE", "TIME_ON_LABEL", "TIME_PERIOD_CODE", "TIME_PERIOD_NAME")
                                    VALUES (%s, %s, %s, %s)
                                    """,
                                    (
                                        str(row["TIME_ON_CODE"]).strip(),
                                        str(row["TIME_ON_LABEL"]).strip(),
                                        int(row["TIME_PERIOD_CODE"]),
                                        str(row["TIME_PERIOD_NAME"]).strip()
                                    )
                                )
                            st.info(f"📊 TOD table created in schema '{schema_name}'")
                            
                            # Create PERIOD_GROUPS table (unique period groups)
                            period_groups_df = tod_df[["TIME_PERIOD_CODE", "TIME_PERIOD_NAME"]].drop_duplicates().sort_values("TIME_PERIOD_CODE")
                            period_groups_table_name = f"{schema_name}.PERIOD_GROUPS"
                            
                            # Drop table if exists
                            cur.execute(f"DROP TABLE IF EXISTS {period_groups_table_name}")
                            
                            # Create PERIOD_GROUPS table
                            create_period_groups_sql = f"""
                                CREATE TABLE {period_groups_table_name} (
                                    "PERIOD_CODE" INTEGER NOT NULL PRIMARY KEY,
                                    "PERIOD_NAME" VARCHAR NOT NULL
                                )
                            """
                            cur.execute(create_period_groups_sql)
                            
                            # Insert data into PERIOD_GROUPS table using INSERT statements
                            for _, row in period_groups_df.iterrows():
                                cur.execute(
                                    f"""
                                    INSERT INTO {period_groups_table_name}
                                    ("PERIOD_CODE", "PERIOD_NAME")
                                    VALUES (%s, %s)
                                    """,
                                    (
                                        int(row["TIME_PERIOD_CODE"]),
                                        str(row["TIME_PERIOD_NAME"]).strip()
                                    )
                                )
                            st.info(f"📊 PERIOD_GROUPS table created in schema '{schema_name}'")
                            
                            # Create PROJECT_PERIOD_MAPPING table
                            project_period_mapping_table_name = f"{schema_name}.PROJECT_PERIOD_MAPPING"
                            
                            # Drop table if exists
                            cur.execute(f"DROP TABLE IF EXISTS {project_period_mapping_table_name}")
                            
                            # Create PROJECT_PERIOD_MAPPING table
                            create_project_period_mapping_sql = f"""
                                CREATE TABLE {project_period_mapping_table_name} (
                                    "PROJECT_NAME" VARCHAR NOT NULL,
                                    "TIME_ON_CODE" VARCHAR NOT NULL,
                                    "TIME_ON_LABEL" VARCHAR NOT NULL,
                                    "PERIOD_CODE" INTEGER NOT NULL,
                                    "PERIOD_NAME" VARCHAR NOT NULL,
                                    PRIMARY KEY ("PROJECT_NAME", "TIME_ON_CODE")
                                )
                            """
                            cur.execute(create_project_period_mapping_sql)
                            
                            # Insert data into PROJECT_PERIOD_MAPPING table using INSERT statements
                            for _, row in tod_df.iterrows():
                                cur.execute(
                                    f"""
                                    INSERT INTO {project_period_mapping_table_name}
                                    ("PROJECT_NAME", "TIME_ON_CODE", "TIME_ON_LABEL", "PERIOD_CODE", "PERIOD_NAME")
                                    VALUES (%s, %s, %s, %s, %s)
                                    """,
                                    (
                                        project_name,
                                        str(row["TIME_ON_CODE"]).strip(),
                                        str(row["TIME_ON_LABEL"]).strip(),
                                        int(row["TIME_PERIOD_CODE"]),
                                        str(row["TIME_PERIOD_NAME"]).strip()
                                    )
                                )
                            st.info(f"📊 PROJECT_PERIOD_MAPPING table created in schema '{schema_name}'")
                            
                            # Create app-config schema if it doesn't exist
                            try:
                                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {APP_CONFIG_SCHEMA}")
                            except Exception as e:
                                # Schema might already exist or we don't have permission, continue
                                pass
                            
                            # Create PROJECT_TIME_PERIODS table if it doesn't exist
                            try:
                                cur.execute(f"""
                                    CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_TIME_PERIODS (
                                        PROJECT_NAME    VARCHAR NOT NULL,
                                        PERIOD_ORDER    INTEGER NOT NULL,
                                        CR_NAME         VARCHAR NOT NULL,
                                        DB_NAME         VARCHAR NOT NULL,
                                        DIFF_NAME       VARCHAR NOT NULL,
                                        CR_COL          VARCHAR NOT NULL,
                                        CODES           VARCHAR NOT NULL,
                                        PRIMARY KEY (PROJECT_NAME, PERIOD_ORDER)
                                    )
                                """)
                            except Exception as e:
                                # Table might already exist, continue
                                pass
                            
                            # Create PROJECT_TIME_MAPPING table if it doesn't exist
                            try:
                                cur.execute(f"""
                                    CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_TIME_MAPPING (
                                        PROJECT_NAME    VARCHAR NOT NULL,
                                        CODE            VARCHAR NOT NULL,
                                        DISPLAY_LABEL   VARCHAR NOT NULL,
                                        PRIMARY KEY (PROJECT_NAME, CODE)
                                    )
                                """)
                            except Exception as e:
                                # Table might already exist, continue
                                pass
                            
                            # Now populate PROJECT_TIME_PERIODS and PROJECT_TIME_MAPPING
                            # Group by PERIOD_CODE to create periods
                            periods_by_code = tod_df.groupby(["TIME_PERIOD_CODE", "TIME_PERIOD_NAME"]).agg({
                                "TIME_ON_CODE": lambda x: list(x)
                            }).reset_index()
                            
                            # Generate period names based on PERIOD_NAME (shared with sync normalization)
                            for i, row in periods_by_code.iterrows():
                                period_code = int(row["TIME_PERIOD_CODE"])
                                period_name = str(row["TIME_PERIOD_NAME"]).strip()
                                codes_list = row["TIME_ON_CODE"]
                                
                                period_config = get_period_field_names(period_name)
                                
                                codes_str = ",".join(str(c).strip() for c in codes_list if str(c).strip())
                                
                                cur.execute(
                                    f"""
                                    INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_TIME_PERIODS
                                    (PROJECT_NAME, PERIOD_ORDER, CR_NAME, DB_NAME, DIFF_NAME, CR_COL, CODES)
                                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                                    """,
                                    (project_name, period_code, period_config["cr_name"], period_config["db_name"],
                                     period_config["diff_name"], str(period_code), codes_str),
                                )
                            
                            # Insert time mapping
                            for _, row in tod_df.iterrows():
                                code = str(row["TIME_ON_CODE"]).strip()
                                label = str(row["TIME_ON_LABEL"]).strip()
                                if code:
                                    cur.execute(
                                        f"""
                                        INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_TIME_MAPPING
                                        (PROJECT_NAME, CODE, DISPLAY_LABEL)
                                        VALUES (%s, %s, %s)
                                        """,
                                        (project_name, code, label),
                                    )

                        except Exception as te:
                            try:
                                conn.rollback()
                            except Exception:
                                pass
                            st.error(f"Failed to process time period table: {te}")
                            import traceback
                            st.error(traceback.format_exc())
                            st.stop()

                    # Create and populate day assignment table (Weekday/Weekend)
                    try:
                        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {APP_CONFIG_SCHEMA}")
                        cur.execute(f"""
                            CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS (
                                PROJECT_NAME VARCHAR NOT NULL,
                                DAY_NAME VARCHAR NOT NULL,
                                DAY_TYPE VARCHAR NOT NULL,
                                PRIMARY KEY (PROJECT_NAME, DAY_NAME)
                            )
                        """)
                    except Exception as day_table_error:
                        st.error(
                            f"Could not create {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS. "
                            f"Please verify schema name and role permissions. Error: {day_table_error}"
                        )
                        st.stop()

                    cur.execute(
                        f"DELETE FROM {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS WHERE PROJECT_NAME = %s",
                        (project_name,),
                    )
                    for day_name, day_type in day_assignment.items():
                        cur.execute(
                            f"""
                            INSERT INTO {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS
                            (PROJECT_NAME, DAY_NAME, DAY_TYPE)
                            VALUES (%s, %s, %s)
                            """,
                            (project_name, str(day_name).strip(), str(day_type).strip()),
                        )

                    conn.commit()
                    refresh_projects()
                    clear_projects_cache()

                    if create_rail_station_goals:
                        # Shown above the form after the rerun below.
                        st.session_state["create_rail_check"] = (project_name, cr_file)
                    if create_sat_sun_goals:
                        st.session_state["create_sat_sun_check"] = (project_name, cr_file)
                    st.success("✅ Project added successfully")
                    st.balloons()  # celebratory balloons on success
                    time.sleep(2)  # small delay to show success message before rerun
                    st.rerun()  # rerun to refresh project list in sidebar
                except Exception as e:
                    # Roll back if something went wrong
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    st.error(f"❌ Failed to add project: {e}")
                finally:
                    try:
                        if cur:
                            cur.close()
                    except Exception:
                        pass
                    try:
                        if conn:
                            conn.close()
                    except Exception:
                        pass

        def edit_project_configs_page():
            st.header("Edit Project Configs")
            st.caption("Project Name is read-only to avoid breaking linked records in other config tables.")

            conn = None
            cur = None
            try:
                conn = create_snowflake_connection()
                cur = conn.cursor()

                # Ensure app-config schema/table exist and column exists, matching existing page behavior.
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {APP_CONFIG_SCHEMA}")
                cur.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS (
                        PROJECT_NAME VARCHAR NOT NULL,
                        BASE_SCHEMA VARCHAR NOT NULL,
                        ELVIS_DATABASE VARCHAR,
                        ELVIS_TABLE VARCHAR,
                        MAIN_DATABASE VARCHAR,
                        MAIN_TABLE VARCHAR,
                        DETAILS_FILE_NAME VARCHAR,
                        CR_FILE_NAME VARCHAR,
                        KINGELVIS_FILE_NAME VARCHAR,
                        ELVIS_PROJECT_NAME VARCHAR,
                        IS_ACTIVE BOOLEAN DEFAULT TRUE
                    )
                    """
                )
                ensure_project_configs_elvis_project_name_column(cur)
                ensure_project_configs_rail_station_goals_column(cur)
                ensure_project_configs_sat_sun_goals_column(cur)

                cur.execute(
                    f"""
                    SELECT
                        pc.PROJECT_NAME,
                        pc.BASE_SCHEMA,
                        pc.ELVIS_DATABASE,
                        pc.ELVIS_TABLE,
                        pc.MAIN_DATABASE,
                        pc.MAIN_TABLE,
                        pc.DETAILS_FILE_NAME,
                        pc.CR_FILE_NAME,
                        pc.KINGELVIS_FILE_NAME,
                        pc.ELVIS_PROJECT_NAME,
                        COALESCE(pc.IS_ACTIVE, TRUE) AS IS_ACTIVE,
                        COALESCE(pc.RAIL_STATION_GOALS, FALSE) AS RAIL_STATION_GOALS,
                        COALESCE(pc.SAT_SUN_GOALS, FALSE) AS SAT_SUN_GOALS
                    FROM {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS pc
                    ORDER BY pc.PROJECT_NAME
                    """
                )
                rows = cur.fetchall()
            except Exception as e:
                st.error(f"❌ Failed to load project configs: {e}")
                return
            finally:
                try:
                    if cur:
                        cur.close()
                except Exception:
                    pass
                try:
                    if conn:
                        conn.close()
                except Exception:
                    pass

            if not rows:
                st.info("No project configs found.")
                return

            project_map = filter_frontend_projects(
                {
                    r[0]: {
                        "BASE_SCHEMA": r[1] or "",
                        "ELVIS_DATABASE": r[2] or "",
                        "ELVIS_TABLE": r[3] or "",
                        "MAIN_DATABASE": r[4] or "",
                        "MAIN_TABLE": r[5] or "",
                        "DETAILS_FILE_NAME": _display_xlsx_name_only(r[6] or ""),
                        "CR_FILE_NAME": _display_xlsx_name_only(r[7] or ""),
                        "KINGELVIS_FILE_NAME": _display_xlsx_name_only(r[8] or ""),
                        "ELVIS_PROJECT_NAME": r[9] or "",
                        "IS_ACTIVE": bool(r[10]),
                        "RAIL_STATION_GOALS": bool(r[11]),
                        "SAT_SUN_GOALS": bool(r[12]),
                    }
                    for r in rows
                }
            )
            if not project_map:
                st.info("No visible project configs found.")
                return
            project_names = list(project_map.keys())

            _default_to_current_project("edit_project_configs_selected_project", project_names)
            selected_project_name = st.selectbox(
                "Select Project",
                project_names,
                key="edit_project_configs_selected_project",
            )
            selected = project_map[selected_project_name]

            st.markdown(
                """
                <style>
                .project-availability {
                    border: 1px solid #dbe3ec;
                    border-left: 6px solid var(--status-color);
                    border-radius: 12px;
                    padding: 1rem 1.15rem;
                    margin: .35rem 0 .75rem 0;
                    background: #f8fafc;
                }
                .project-availability.active { --status-color: #16a34a; }
                .project-availability.inactive { --status-color: #dc2626; }
                .project-availability-label {
                    color: #475569;
                    font-size: .82rem;
                    font-weight: 700;
                    letter-spacing: .04em;
                    text-transform: uppercase;
                }
                .project-availability-name {
                    color: #0f172a;
                    font-size: 1.65rem;
                    font-weight: 800;
                    line-height: 1.2;
                    margin-top: .15rem;
                    word-break: break-word;
                }
                .project-availability-status {
                    display: inline-block;
                    color: #ffffff;
                    background: var(--status-color);
                    border-radius: 999px;
                    padding: .18rem .7rem;
                    font-size: .85rem;
                    font-weight: 700;
                    margin-top: .45rem;
                }
                .project-availability-copy {
                    color: #475569;
                    font-size: .9rem;
                    margin-top: .45rem;
                }
                </style>
                """,
                unsafe_allow_html=True,
            )

            project_is_active = bool(selected["IS_ACTIVE"])
            status_class = "active" if project_is_active else "inactive"
            status_label = (
                "● Active — visible to users" if project_is_active else "● Inactive — hidden from users"
            )
            status_copy = (
                "This project is available in project lists for users who have access."
                if project_is_active
                else "This project is removed from project lists. Its configuration and data are preserved."
            )
            st.markdown(
                f"""
                <div class="project-availability {status_class}">
                    <div class="project-availability-label">Selected project</div>
                    <div class="project-availability-name">{html.escape(selected_project_name)}</div>
                    <div class="project-availability-status">{status_label}</div>
                    <div class="project-availability-copy">{status_copy}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

            status_message = st.session_state.pop("project_status_message", None)
            if status_message:
                st.success(status_message)

            def _set_project_active_status(new_status: bool):
                status_conn = None
                status_cur = None
                try:
                    status_conn = create_snowflake_connection()
                    status_cur = status_conn.cursor()
                    status_cur.execute(
                        f"""
                        UPDATE {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS
                        SET IS_ACTIVE = %s
                        WHERE UPPER(PROJECT_NAME) = UPPER(%s)
                        """,
                        (new_status, selected_project_name),
                    )
                    if status_cur.rowcount != 1:
                        status_conn.rollback()
                        st.error(
                            f"Status change aborted: expected one project named "
                            f"'{selected_project_name}', but updated {status_cur.rowcount}."
                        )
                        return
                    status_conn.commit()
                    refresh_projects()
                    clear_projects_cache()
                    st.session_state["project_status_message"] = (
                        f"'{selected_project_name}' is now "
                        f"{'active and available to users' if new_status else 'inactive and hidden from users'}."
                    )
                    st.rerun()
                except Exception as status_error:
                    try:
                        if status_conn:
                            status_conn.rollback()
                    except Exception:
                        pass
                    st.error(f"Failed to change project status: {status_error}")
                finally:
                    try:
                        if status_cur:
                            status_cur.close()
                    except Exception:
                        pass
                    try:
                        if status_conn:
                            status_conn.close()
                    except Exception:
                        pass

            @st.dialog("Activate project?")
            def _confirm_project_activation():
                st.markdown(f"### Activate `{selected_project_name}`?")
                st.write(
                    f"**{selected_project_name}** will become available again in project lists. "
                    "Users will only see it if their role and project access allow it."
                )
                st.info("The existing project configuration and data will be used.")
                confirm_col, cancel_col = st.columns(2)
                with confirm_col:
                    if st.button(
                        "Yes, activate project",
                        type="primary",
                        use_container_width=True,
                        key="confirm_activate_project",
                    ):
                        _set_project_active_status(True)
                with cancel_col:
                    if st.button(
                        "Cancel",
                        use_container_width=True,
                        key="cancel_activate_project",
                    ):
                        st.rerun()

            @st.dialog("Deactivate project?")
            def _confirm_project_deactivation():
                st.markdown(f"### Deactivate `{selected_project_name}`?")
                st.warning(
                    f"**{selected_project_name}** will be removed from project lists for everyone, "
                    "and users will not be able to open it."
                )
                st.write(
                    "No project configuration or survey data will be deleted. "
                    "You can return here and activate the project again at any time."
                )
                confirm_col, cancel_col = st.columns(2)
                with confirm_col:
                    if st.button(
                        "Yes, deactivate project",
                        type="primary",
                        use_container_width=True,
                        key="confirm_deactivate_project",
                    ):
                        _set_project_active_status(False)
                with cancel_col:
                    if st.button(
                        "Cancel",
                        use_container_width=True,
                        key="cancel_deactivate_project",
                    ):
                        st.rerun()

            activate_col, deactivate_col = st.columns(2)
            with activate_col:
                if st.button(
                    f"Activate {selected_project_name}",
                    icon=":material/check_circle:",
                    type="primary" if not project_is_active else "secondary",
                    disabled=project_is_active,
                    use_container_width=True,
                    key=f"activate_project_{selected_project_name}",
                    help=(
                        f"{selected_project_name} is already active."
                        if project_is_active
                        else f"Make {selected_project_name} available to users."
                    ),
                ):
                    _confirm_project_activation()
            with deactivate_col:
                if st.button(
                    f"Deactivate {selected_project_name}",
                    icon=":material/block:",
                    type="primary" if project_is_active else "secondary",
                    disabled=not project_is_active,
                    use_container_width=True,
                    key=f"deactivate_project_{selected_project_name}",
                    help=(
                        f"Hide {selected_project_name} from every user."
                        if project_is_active
                        else f"{selected_project_name} is already inactive."
                    ),
                ):
                    _confirm_project_deactivation()

            st.divider()

            # Prefill Time Config / Day Type when project changes (outside form for Load/Clear buttons).
            edit_time_input_key = f"edit_time_period_input_{selected_project_name}"
            _saved_state = st.session_state.pop("edit_cfg_saved_state", None)
            if _saved_state and _saved_state.get("project") == selected_project_name:
                # Just saved: what's in the widgets now matches the DB, so reuse it as the
                # baseline instead of opening 3 new Snowflake connections to reload it.
                st.session_state["edit_time_baseline_text"] = _saved_state["time_text"]
                st.session_state["edit_day_assignments"] = _saved_state["day_assignments"]
                st.session_state["edit_route_prefix_map"] = _saved_state["route_map"]
                st.session_state.pop(f"edit_route_prefix_editor_{selected_project_name}", None)
                st.session_state["edit_cfg_loaded_project"] = selected_project_name
            _flash = st.session_state.pop("edit_cfg_flash", None)
            if _flash:
                st.success(_flash)
            if st.session_state.get("edit_cfg_loaded_project") != selected_project_name:
                loaded_time_df = _load_project_time_config_table(selected_project_name)
                st.session_state["edit_time_period_config_table"] = loaded_time_df
                st.session_state[edit_time_input_key] = (
                    loaded_time_df.to_csv(sep="\t", index=False)
                    if loaded_time_df is not None and not loaded_time_df.empty
                    else ""
                )
                # Baseline = what is in the DB; Save skips sections that still match it.
                st.session_state["edit_time_baseline_text"] = st.session_state[edit_time_input_key]
                st.session_state["edit_day_assignments"] = _load_project_day_assignments(
                    selected_project_name
                )
                st.session_state["edit_route_prefix_map"] = _load_project_route_prefix_map(
                    selected_project_name
                )
                # Drop stale widget state so the editor reloads for this project.
                st.session_state.pop(f"edit_route_prefix_editor_{selected_project_name}", None)
                st.session_state["edit_cfg_loaded_project"] = selected_project_name

            route_editor_key = f"edit_route_prefix_editor_{selected_project_name}"
            st.markdown("**Time Period Config**")
            st.caption(
                "Same format as Create Project. Prefills from DB. "
                "Leave blank on save to keep the existing time config unchanged."
            )
            load_ex_col, reload_col, clear_col, _ = st.columns([1, 1, 1, 2])
            with load_ex_col:
                if st.button("Load Example Table", key="edit_load_time_period_example"):
                    example_df = _example_time_period_config_df()
                    st.session_state["edit_time_period_config_table"] = example_df
                    st.session_state[edit_time_input_key] = example_df.to_csv(sep="\t", index=False)
                    st.rerun()
            with reload_col:
                if st.button("Reload from DB", key="edit_reload_time_period"):
                    loaded_time_df = _load_project_time_config_table(selected_project_name)
                    st.session_state["edit_time_period_config_table"] = loaded_time_df
                    st.session_state[edit_time_input_key] = (
                        loaded_time_df.to_csv(sep="\t", index=False)
                        if loaded_time_df is not None and not loaded_time_df.empty
                        else ""
                    )
                    st.session_state["edit_time_baseline_text"] = st.session_state[edit_time_input_key]
                    st.session_state["edit_day_assignments"] = _load_project_day_assignments(
                        selected_project_name
                    )
                    loaded_route_df = _load_project_route_prefix_map(selected_project_name)
                    st.session_state["edit_route_prefix_map"] = loaded_route_df
                    st.session_state.pop(route_editor_key, None)
                    st.rerun()
            with clear_col:
                if st.button("Clear Time Config", key="edit_clear_time_period_table"):
                    st.session_state["edit_time_period_config_table"] = None
                    st.session_state[edit_time_input_key] = ""
                    st.rerun()

            # Outside the form so flipping it checks the CR right away (forms only rerun on submit).
            st.markdown("**Rail Station Goals**")
            rail_station_goals = st.toggle(
                "Enable Rail Station Goals (bus + rail in one project)",
                value=bool(selected.get("RAIL_STATION_GOALS")),
                key=f"edit_rail_station_goals_{selected_project_name}",
                help=(
                    "When ON, one Sync loads bus pages and rail pages into this same project "
                    "(no separate '{project} RAIL' card). Requires CR sheets WkDAY-RAIL, "
                    "WkDAY-RailTotal, WkEND-RAIL, and WkEND-RailTotal. Leave OFF for "
                    "projects that use a separate RAIL sibling (e.g. Oahu)."
                ),
            )
            if rail_station_goals:
                _edit_cr_key = _normalize_required_xlsx(selected["CR_FILE_NAME"])
                _render_rail_cr_check(
                    _edit_cr_key,
                    "Click **Save Configuration Changes**, then press **Sync** on the "
                    "project to load the rail pages. 🚆",
                )
                if st.button("Re-check CR", key="edit_recheck_rail_cr"):
                    _cached_rail_cr_status.clear()
                    st.rerun()
            st.markdown("---")

            # Same pattern as Rail Station Goals: outside the form so the CR check runs right away.
            st.markdown("**Saturday / Sunday Goals**")
            sat_sun_goals = st.toggle(
                "Separate Saturday / Sunday goals",
                value=bool(selected.get("SAT_SUN_GOALS")),
                key=f"edit_sat_sun_goals_{selected_project_name}",
                help=(
                    "When ON, Sync also builds Saturday and Sunday pages from the CR's DAY column "
                    "(SAT / SUN) on the weekend sheets. The Weekend page stays as the combined "
                    "summary. Leave OFF for projects with one weekend goal."
                ),
            )
            if sat_sun_goals:
                _render_sat_sun_cr_check(
                    _normalize_required_xlsx(selected["CR_FILE_NAME"]),
                    "Click **Save Configuration Changes**, then press **Sync** on the "
                    "project to load the Saturday and Sunday pages. 📅",
                )
                if st.button("Re-check CR", key="edit_recheck_sat_sun_cr"):
                    _cached_sat_sun_status.clear()
                    st.rerun()
            st.markdown("---")

            with st.form("edit_project_configs_form"):
                st.caption("All editable fields are required (trim spaces before save).")
                st.text_input("Project Name", value=selected_project_name, disabled=True)

                st.text_input("Schema Name", value=selected["BASE_SCHEMA"], disabled=True)
                elvis_db = st.text_input("ELVIS Database * (name only; .csv auto-removed)", value=selected["ELVIS_DATABASE"])
                elvis_table = st.text_input("ELVIS Table * (name only; .csv auto-removed)", value=selected["ELVIS_TABLE"])
                main_db = st.text_input("Main Database * (name only; .csv auto-removed)", value=selected["MAIN_DATABASE"])
                main_table = st.text_input("Main Table * (name only; .csv auto-removed)", value=selected["MAIN_TABLE"])
                details_file = st.text_input("Details File * (name only; .xlsx auto-added)", value=selected["DETAILS_FILE_NAME"])
                cr_file = st.text_input("CR File * (name only; .xlsx auto-added)", value=selected["CR_FILE_NAME"])
                kingelvis_file = st.text_input("KingElvis File * (name only; .xlsx auto-added)", value=selected["KINGELVIS_FILE_NAME"])
                elvis_project_name = st.text_input(
                    "Elvis project name (All Possible Records URL segment) *",
                    value=selected["ELVIS_PROJECT_NAME"],
                    help=(
                        "The path segment in the Elvis heremap URL after the record id, e.g. "
                        "`ac-transit25` in .../elvisheremap/{id}/ac-transit25/lime. "
                        "Letters, digits, period, underscore, hyphen only."
                    ),
                )

                st.markdown("---")
                st.markdown("**Time Period Config**")
                st.caption(
                    "Paste table with columns: TIME_ON[Code], TIME_ON, TIME_PERIOD[Code], TIME_PERIOD. "
                    "OPPO_TIME[CODE] is ignored if present."
                )
                time_period_table_input = st.text_area(
                    "Time period config (Table - paste tab or comma separated)",
                    height=220,
                    key=edit_time_input_key,
                )
                preview_df, preview_err = _parse_time_period_table_text(time_period_table_input)
                if preview_err:
                    st.warning(f"Could not parse time config preview: {preview_err}")
                elif preview_df is not None and not preview_df.empty:
                    st.dataframe(preview_df, use_container_width=True)
                elif st.session_state.get("edit_time_period_config_table") is not None:
                    st.dataframe(
                        st.session_state["edit_time_period_config_table"],
                        use_container_width=True,
                    )

                st.markdown("---")
                st.markdown("**Day Type Assignment (Weekday / Weekend)**")
                day_defaults = st.session_state.get("edit_day_assignments") or dict(
                    _DEFAULT_DAY_ASSIGNMENTS
                )
                day_assignment = {}
                header_col1, header_col2 = st.columns([2, 3])
                with header_col1:
                    st.markdown("**Day**")
                with header_col2:
                    st.markdown("**Type**")
                for day, default in _DEFAULT_DAY_ASSIGNMENTS.items():
                    current = day_defaults.get(day, default)
                    col1, col2 = st.columns([2, 3])
                    with col1:
                        st.write(day)
                    with col2:
                        day_assignment[day] = st.selectbox(
                            f"{day} Type",
                            ["Weekday", "Weekend"],
                            index=0 if current == "Weekday" else 1,
                            key=f"edit_{selected_project_name}_{day}_type",
                            label_visibility="collapsed",
                        )

                st.markdown("---")
                st.markdown("**Route / Stop Code Convert**")
                st.caption(
                    "Each row rewrites codes that start with **Survey code** to **Replace with** "
                    "(e.g. BUS_2_ → BUS_1_). Applied on Sync to ROUTE_SURVEYED, STOP_ON/OFF, "
                    "and transfer routes. Empty rows are ignored. Clear all rows and save to "
                    "remove converts for this project."
                )
                route_editor_df = _route_prefix_editor_df(
                    st.session_state.get("edit_route_prefix_map")
                )
                route_prefix_edited = st.data_editor(
                    route_editor_df,
                    key=route_editor_key,
                    num_rows="dynamic",
                    use_container_width=True,
                    hide_index=True,
                    column_config={
                        "Survey code": st.column_config.TextColumn(
                            "Survey code",
                            help="Prefix found in survey data (e.g. BUS_2_)",
                            required=False,
                            width="medium",
                        ),
                        "→": st.column_config.TextColumn(
                            "→",
                            help="Fixed label — survey code is rewritten to the replace value",
                            disabled=True,
                            width="small",
                        ),
                        "Replace with": st.column_config.TextColumn(
                            "Replace with",
                            help="Prefix to write instead (e.g. BUS_1_)",
                            required=False,
                            width="medium",
                        ),
                    },
                )

                submit_edit = st.form_submit_button("Save Configuration Changes")

            if submit_edit:
                elvis_db = _normalize_name_without_csv(elvis_db)
                elvis_table = _normalize_name_without_csv(elvis_table)
                main_db = _normalize_name_without_csv(main_db)
                main_table = _normalize_name_without_csv(main_table)
                details_file = _normalize_required_xlsx(details_file)
                cr_file = _normalize_required_xlsx(cr_file)
                kingelvis_file = _normalize_required_xlsx(kingelvis_file)
                elvis_project_name = (elvis_project_name or "").strip()

                missing = []
                if not elvis_db:
                    missing.append("ELVIS Database")
                if not elvis_table:
                    missing.append("ELVIS Table")
                if not main_db:
                    missing.append("Main Database")
                if not main_table:
                    missing.append("Main Table")
                if not details_file:
                    missing.append("Details File")
                if not cr_file:
                    missing.append("CR File")
                if not kingelvis_file:
                    missing.append("KingElvis File")
                if not elvis_project_name:
                    missing.append("Elvis project name (All Possible Records URL segment)")

                if missing:
                    st.error(
                        "Please fill all required fields (no leading/trailing spaces): "
                        + ", ".join(missing)
                    )
                    st.stop()

                if not _ELVIS_PROJECT_NAME_SLUG.match(elvis_project_name):
                    st.error(
                        "Elvis project name must be one URL path segment: start with a letter or digit, "
                        "then only letters, digits, period, underscore, or hyphen (no spaces or /)."
                    )
                    st.stop()

                time_period_df, time_parse_err = _parse_time_period_table_text(time_period_table_input)
                if time_parse_err:
                    st.error(f"Could not parse Time Period Config: {time_parse_err}")
                    st.stop()
                if time_period_df is not None and not time_period_df.empty:
                    st.session_state["edit_time_period_config_table"] = time_period_df

                conn = None
                cur = None
                try:
                    conn = create_snowflake_connection()
                    cur = conn.cursor()

                    ensure_project_configs_rail_station_goals_column(cur)
                    ensure_project_configs_sat_sun_goals_column(cur)
                    cur.execute(
                        f"""
                        UPDATE {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS
                        SET
                            ELVIS_DATABASE = %s,
                            ELVIS_TABLE = %s,
                            MAIN_DATABASE = %s,
                            MAIN_TABLE = %s,
                            DETAILS_FILE_NAME = %s,
                            CR_FILE_NAME = %s,
                            KINGELVIS_FILE_NAME = %s,
                            ELVIS_PROJECT_NAME = %s,
                            RAIL_STATION_GOALS = %s,
                            SAT_SUN_GOALS = %s
                        WHERE UPPER(PROJECT_NAME) = UPPER(%s)
                        """,
                        (
                            elvis_db,
                            elvis_table,
                            main_db,
                            main_table,
                            details_file,
                            cr_file,
                            kingelvis_file,
                            elvis_project_name,
                            bool(rail_station_goals),
                            bool(sat_sun_goals),
                            selected_project_name,
                        ),
                    )

                    if cur.rowcount != 1:
                        conn.rollback()
                        st.error(
                            f"❌ Update aborted: expected to update 1 row for '{selected_project_name}', "
                            f"but updated {cur.rowcount}."
                        )
                        return

                    # Only rewrite sections that differ from what was loaded from the DB.
                    # Each rewrite is many rows, so skipping unchanged ones keeps Save fast.
                    notes = []
                    time_baseline = st.session_state.get("edit_time_baseline_text")
                    time_changed = time_baseline is None or (
                        _normalize_config_text(time_period_table_input)
                        != _normalize_config_text(time_baseline)
                    )
                    if time_changed and time_period_df is not None and not time_period_df.empty:
                        _save_project_time_period_config(
                            cur,
                            selected_project_name,
                            selected["BASE_SCHEMA"],
                            time_period_df,
                        )
                        notes.append("time config")

                    day_changed = day_assignment != (st.session_state.get("edit_day_assignments") or {})
                    if not day_changed:
                        # Loader falls back to defaults when the DB has no rows; write those once.
                        try:
                            cur.execute(
                                f"SELECT COUNT(*) FROM {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS "
                                "WHERE PROJECT_NAME = %s",
                                (selected_project_name,),
                            )
                            day_changed = (cur.fetchone() or [0])[0] < len(day_assignment)
                        except Exception:
                            day_changed = True
                    if day_changed:
                        _save_project_day_assignments(cur, selected_project_name, day_assignment)
                        notes.append("day type assignment")

                    route_map_df = _route_prefix_map_from_editor(route_prefix_edited)
                    route_changed = _route_prefix_pairs(route_map_df) != _route_prefix_pairs(
                        st.session_state.get("edit_route_prefix_map")
                    )
                    if route_changed:
                        _save_project_route_prefix_map(cur, selected_project_name, route_map_df)
                        notes.append("route code convert")
                    notes.append(
                        "rail station goals ON" if rail_station_goals else "rail station goals OFF"
                    )
                    notes.append(
                        "Saturday / Sunday goals ON" if sat_sun_goals else "Saturday / Sunday goals OFF"
                    )

                    conn.commit()
                    refresh_projects()
                    clear_projects_cache()
                    # Keep the cached CR check unless the CR file itself changed.
                    if cr_file != _normalize_required_xlsx(selected["CR_FILE_NAME"]):
                        _cached_rail_cr_status.clear()
                        _cached_sat_sun_status.clear()
                    # Saved values become the new baseline (no DB reload needed on rerun).
                    st.session_state["edit_cfg_saved_state"] = {
                        "project": selected_project_name,
                        "time_text": time_period_table_input,
                        "day_assignments": dict(day_assignment),
                        "route_map": route_map_df,
                    }
                    st.session_state["edit_cfg_flash"] = (
                        f"✅ Project config updated for '{selected_project_name}' "
                        f"({', '.join(notes)}). Re-sync the project so dashboard tables rebuild "
                        "with any time period / route convert changes."
                    )
                    st.rerun()
                except Exception as e:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    st.error(f"❌ Failed to update project config: {e}")
                finally:
                    try:
                        if cur:
                            cur.close()
                    except Exception:
                        pass
                    try:
                        if conn:
                            conn.close()
                    except Exception:
                        pass


        # Layout columns
        header_col1, header_col2, header_col3 = st.columns([2, 2, 1])

        # Header Section
        with header_col1:
            # Button to trigger the entire script
            # Initialize flag
            if "sync_running" not in st.session_state:
                st.session_state.sync_running = False

            if not client_view_active:
                # Initialize sync flags
                if "sync_running" not in st.session_state:
                    st.session_state.sync_running = False
                if "sync_completed" not in st.session_state:
                    st.session_state.sync_completed = False

                # Sync always finishes inside one script run. If we start a new run
                # with sync_running still True, the previous run was interrupted
                # (refresh / disconnect) and the button would stay stuck forever.
                if st.session_state.get("sync_running", False):
                    st.session_state.sync_running = False
                    st.session_state.sync_completed = False
                
                # Check if sync is already running (this session or morning/other process)
                is_sync_running = st.session_state.get("sync_running", False)
                sync_completed = st.session_state.get("sync_completed", False)
                other_sync_busy = sync_lock_busy()
                
                # If sync was completed in previous run, reset flags and clear status
                if sync_completed and not is_sync_running:
                    st.session_state.sync_running = False
                    st.session_state.sync_completed = False
                    # Re-read after reset
                    is_sync_running = False
                    sync_completed = False
                
                # Use placeholders for status messages so they can be cleared
                status_placeholder = st.empty()
                warning_placeholder = st.empty()
                
                # Show status message if sync is running (but not if it just completed)
                if is_sync_running and not sync_completed:
                    status_placeholder.info("🔄 Sync is already running. Please wait for it to finish.")
                    warning_placeholder.warning("⚠️ Do not refresh the page or click other buttons while sync is in progress.")
                elif other_sync_busy:
                    status_placeholder.info(
                        "🔄 Another OD sync is in progress (morning job or another session). "
                        "Please wait and try again."
                    )
                    warning_placeholder.caption(
                        f"Lock holder: {sync_lock_holder()}"
                    )
                else:
                    # Clear status messages when sync is not running
                    status_placeholder.empty()
                    warning_placeholder.empty()
                
                sync_blocked = is_sync_running or other_sync_busy
                # A bus project with a rail sibling gets two buttons. Each syncs
                # only its own schema. The selected project does not change.
                rail_sync_clicked = False
                if rail_project_name and not cats_combined:
                    if other_sync_busy:
                        busy_suffix = " (busy...)"
                    elif sync_blocked:
                        busy_suffix = " (running...)"
                    else:
                        busy_suffix = ""
                    sync_button_clicked = st.button(
                        f"Sync Bus{busy_suffix}",
                        disabled=sync_blocked,
                        key="sync_button",
                    )
                    rail_sync_clicked = st.button(
                        f"Sync Rail{busy_suffix}",
                        disabled=sync_blocked,
                        key="sync_rail_button",
                    )
                    st.caption(f"Sync Rail updates {rail_project_name} only.")
                else:
                    sync_button_clicked = st.button(
                        "Sync" if not sync_blocked else (
                            "Sync (busy...)" if other_sync_busy else "Sync (running...)"
                        ),
                        disabled=sync_blocked,
                        key="sync_button"
                    )
                    if cats_combined and rail_project_name:
                        st.caption(
                            "One Sync updates bus pages and rail pages for this project."
                        )
                if rail_goals_warning:
                    st.warning(rail_goals_warning)
                elif rail_goals_ready:
                    st.success(
                        "🚆 Rail goals found in the CR. You're ready! "
                        "Click **Sync** to load the bus and rail pages."
                    )
                if other_sync_busy:
                    if st.button("Check sync status again", key="sync_status_refresh"):
                        st.rerun()
                
                # Determine if we should execute sync:
                # Only execute if button was clicked AND sync is not already running
                # We don't continue sync on rerun - it must complete in one execution
                should_execute_sync = (sync_button_clicked or rail_sync_clicked) and not sync_blocked

                last_sync_error = st.session_state.get("last_sync_error")
                if last_sync_error and not should_execute_sync and not is_sync_running:
                    with st.expander(
                        f"⚠️ Last sync failed: {last_sync_error.get('message', '')}", expanded=False
                    ):
                        st.caption(f"Project: {last_sync_error.get('project', '')}")
                        st.code(last_sync_error.get("traceback", ""), language="text")
                        if st.button("Dismiss", key="dismiss_sync_error"):
                            st.session_state.pop("last_sync_error", None)
                            st.rerun()

                if should_execute_sync:
                    # CRITICAL: Set state immediately to prevent concurrent syncs
                    st.session_state.pop("last_sync_error", None)
                    st.session_state.sync_running = True
                    st.session_state.sync_completed = False

                    try:
                        sync_lock_fd = try_acquire_sync_lock("ui_sync")
                    except BlockingIOError:
                        st.session_state.sync_running = False
                        st.session_state.sync_completed = True
                        st.warning(
                            "Another OD sync just started "
                            f"(holder={sync_lock_holder()!r}). Try again when it finishes."
                        )
                        time.sleep(1.5)
                        st.rerun()
                    
                    # Add session keep-alive mechanism
                    keep_alive_placeholder = st.empty()
                    progress_bar = st.progress(0)
                    status_text = st.empty()
                    time_elapsed = st.empty()

                    def update_progress(step, total_steps, message, start_time):
                        progress = step / total_steps
                        progress_bar.progress(progress)
                        elapsed = time.time() - start_time
                        status_text.text(f"🔄 {message}")
                        time_elapsed.text(f"⏱️ Time elapsed: {elapsed:.1f} seconds")
                        keep_alive_placeholder.text(
                            f"⏳ Processing... Step {step} of {total_steps}: {message}"
                        )
                        time.sleep(0.5)

                    start_time = time.time()
                    sync_hist_run_id = None
                    if rail_sync_clicked:
                        sync_hist_schema = rail_schema_name or ""
                        sync_hist_project = rail_project_name or ""
                    else:
                        sync_hist_schema = st.session_state.get("schema") or ""
                        sync_hist_project = st.session_state.get("selected_project") or ""
                    try:
                        from od_sync_history import (
                            finish_project_row as _sync_hist_finish_project,
                            finish_run as _sync_hist_finish_run,
                            send_run_alert_digest as _sync_hist_alert,
                            start_project_row as _sync_hist_start_project,
                            start_run as _sync_hist_start_run,
                        )

                        sync_hist_run_id = _sync_hist_start_run(
                            trigger="ui",
                            project_total=1,
                            actor=(st.session_state.get("user") or {}).get("email") or "",
                        )
                        _sync_hist_start_project(
                            sync_hist_run_id, sync_hist_project, str(sync_hist_schema)
                        )
                    except Exception as _hist_boot_exc:
                        print(f"Sync history bootstrap skipped: {_hist_boot_exc}")

                    try:
                        update_progress(1, 12, "Starting sync process...", start_time)
                        
                        # Check if we need to sync to agency schema
                        selected_agency = st.session_state.get("selected_agency", None)
                        selected_project = st.session_state.get("selected_project", "")
                        
                        if (
                            not rail_sync_clicked
                            and selected_project == "LACMTA_FEEDER"
                            and selected_agency
                            and selected_agency != "All"
                        ):
                            # Create agency schema if it doesn't exist
                            update_progress(2, 12, f"Preparing agency schema: {selected_agency}...", start_time)
                            # agency_schema_name = create_agency_schema(selected_agency)
                            agency_schema_name = f"LACMTA_FEEDER_{selected_agency}"
                            if agency_schema_name:
                                update_progress(3, 12, f"Syncing to agency schema: {agency_schema_name}...", start_time)
                                # Store current schema
                                current_schema = st.session_state.get("schema")
                                sync_hist_schema = agency_schema_name
                                
                                try:
                                    # Temporarily switch to agency schema
                                    st.session_state["schema"] = agency_schema_name
                                    
                                    result = fetch_and_process_data(
                                        st.session_state["selected_project"],
                                        agency_schema_name,
                                    )
                                    
                                    # Restore original schema
                                    st.session_state["schema"] = current_schema
                                    
                                except Exception as e:
                                    # Restore original schema on error
                                    st.session_state["schema"] = current_schema
                                    raise e
                            else:
                                update_progress(3, 12, "Agency schema creation failed, syncing to default...", start_time)
                                result = fetch_and_process_data(
                                    st.session_state["selected_project"],
                                    st.session_state["schema"],
                                )
                        else:
                            update_progress(2, 12, f"Syncing {sync_hist_project}...", start_time)
                            update_progress(3, 12, "Fetching and processing data from Snowflake...", start_time)

                            result = fetch_and_process_data(
                                sync_hist_project,
                                sync_hist_schema,
                            )

                        cr_goals_only = result == "CR_GOALS_ONLY"

                        update_progress(4, 12, "Data processing completed...", start_time)
                        update_progress(5, 12, "Updating cache...", start_time)

                        if "cache_key" not in st.session_state:
                            st.session_state["cache_key"] = 0
                        st.session_state["cache_key"] += 1

                        update_progress(6, 12, "Loading processed data...", start_time)
                        dataframes = fetch_dataframes_from_snowflake(st.session_state["cache_key"])
                        update_progress(7, 12, "Data loaded successfully...", start_time)

                        update_progress(8, 12, "Updating weekday dataframes...", start_time)
                        wkday_df = dataframes.get('wkday_df', pd.DataFrame())
                        wkday_dir_df = dataframes.get('wkday_dir_df', pd.DataFrame())
                        wkday_time_df = dataframes.get('wkday_time_df', pd.DataFrame())
                        wkday_raw_df = dataframes.get('wkday_raw_df', pd.DataFrame())
                        wkday_stationwise_df = dataframes.get('wkday_stationwise_df', pd.DataFrame())

                        update_progress(9, 12, "Updating weekend dataframes...", start_time)
                        wkend_df = dataframes.get('wkend_df', pd.DataFrame())
                        wkend_dir_df = dataframes.get('wkend_dir_df', pd.DataFrame())
                        wkend_time_df = dataframes.get('wkend_time_df', pd.DataFrame())
                        wkend_raw_df = dataframes.get('wkend_raw_df', pd.DataFrame())
                        wkend_stationwise_df = dataframes.get('wkend_stationwise_df', pd.DataFrame())

                        update_progress(10, 12, "Updating detail dataframes...", start_time)
                        detail_df = dataframes.get('detail_df', pd.DataFrame())
                        surveyor_report_trends_df = dataframes.get('surveyor_report_trends_df', pd.DataFrame())
                        route_report_trends_df = dataframes.get('route_report_trends_df', pd.DataFrame())
                        surveyor_report_date_trends_df = dataframes.get('surveyor_report_date_trends_df', pd.DataFrame())
                        route_report_date_trends_df = dataframes.get('route_report_date_trends_df', pd.DataFrame())

                        update_progress(11, 12, "Updating analysis dataframes...", start_time)
                        low_response_questions_df = dataframes.get('low_response_questions_df', pd.DataFrame())
                        refusal_analysis_df = dataframes.get('refusal_analysis_df', pd.DataFrame())
                        refusal_race_df = dataframes.get('refusal_race_df', pd.DataFrame())
                        by_interv_totals_df = dataframes.get('by_interv_totals_df', pd.DataFrame())
                        by_route_totals_df = dataframes.get('by_route_totals_df', pd.DataFrame())
                        survey_detail_totals_df = dataframes.get('survey_detail_totals_df', pd.DataFrame())
                        route_comparison_df = dataframes.get('route_comparison_df', pd.DataFrame())
                        reverse_routes_df = dataframes.get('reverse_routes_df', pd.DataFrame())
                        reverse_routes_difference_df = dataframes.get('reverse_routes_difference_df', pd.DataFrame())

                        update_progress(12, 12, "Finalizing sync...", start_time)

                        progress_bar.empty()
                        status_text.empty()
                        time_elapsed.empty()
                        keep_alive_placeholder.empty()

                        total_time = time.time() - start_time
                        
                        # Clear status messages
                        status_placeholder.empty()
                        warning_placeholder.empty()
                        
                        # Show appropriate success message
                        if cr_goals_only:
                            st.info(
                                "No usable Pilot surveys yet. CR goals were loaded (Collect = 0)."
                            )
                        elif selected_project == "LACMTA_FEEDER" and selected_agency and selected_agency != "All":
                            st.success(
                                f"✅ Data synced successfully to {selected_agency} schema in {total_time:.1f} seconds! "
                                f"Schema: LACMTA_FEEDER_{selected_agency} 📂"
                            )
                        elif rail_sync_clicked:
                            st.success(
                                f"✅ Rail synced ({rail_project_name}) in {total_time:.1f} seconds!"
                            )
                        elif cats_combined:
                            st.success(
                                f"✅ Bus and rail tables synced into this schema in {total_time:.1f} seconds!"
                            )
                        elif rail_project_name:
                            st.success(
                                f"✅ Bus synced in {total_time:.1f} seconds!"
                            )
                        else:
                            st.success(
                                f"✅ Data synced successfully in {total_time:.1f} seconds! "
                                "Pipelines are tidy, tables are aligned, and we're good to go! 📂"
                            )

                    except Exception as e:
                        progress_bar.empty()
                        status_text.empty()
                        time_elapsed.empty()
                        keep_alive_placeholder.empty()
                        # Clear status messages
                        status_placeholder.empty()
                        warning_placeholder.empty()
                        
                        st.error(f"❌ Sync failed: {str(e)}")
                        st.info("Please try again or contact support if the issue persists.")
                        # Without this the one-line message above is all anyone ever sees,
                        # and the failing file/line has to be guessed from nearby prints.
                        sync_traceback = traceback.format_exc()
                        print(
                            "❌ Sync failed for project "
                            f"{sync_hist_project}:\n{sync_traceback}"
                        )
                        # The rerun below wipes this block, so hand the detail to the next run.
                        st.session_state["last_sync_error"] = {
                            "project": sync_hist_project,
                            "message": str(e),
                            "traceback": sync_traceback,
                        }
                        if sync_hist_run_id:
                            try:
                                meta = _sync_hist_finish_project(
                                    sync_hist_run_id,
                                    sync_hist_project,
                                    status="failed",
                                    started_monotonic=start_time,
                                    error_message=str(e),
                                    error_detail=sync_traceback,
                                    schema_name=str(sync_hist_schema),
                                    collect_counts=False,
                                )
                                _sync_hist_finish_run(
                                    sync_hist_run_id,
                                    status="failed",
                                    project_ok=0,
                                    project_failed=1,
                                )
                                _sync_hist_alert(
                                    run_id=sync_hist_run_id,
                                    trigger="ui",
                                    failures=[meta],
                                    drops=[],
                                )
                            except Exception as _hist_fail_exc:
                                print(f"Sync history failure write skipped: {_hist_fail_exc}")
                        # Mark sync as completed (even on error) so UI can reset
                        st.session_state.sync_running = False
                        st.session_state.sync_completed = True
                        # Small delay to show error message, then rerun to refresh UI
                        time.sleep(2)
                        st.rerun()
                    else:
                        if sync_hist_run_id:
                            try:
                                label = result if isinstance(result, str) else "OK"
                                meta = _sync_hist_finish_project(
                                    sync_hist_run_id,
                                    sync_hist_project,
                                    status="success",
                                    started_monotonic=start_time,
                                    result_label=label,
                                    schema_name=str(sync_hist_schema),
                                )
                                _sync_hist_finish_run(
                                    sync_hist_run_id,
                                    status="success",
                                    project_ok=1,
                                    project_failed=0,
                                )
                                drops = [meta] if meta.get("alert_drop") else []
                                if drops:
                                    _sync_hist_alert(
                                        run_id=sync_hist_run_id,
                                        trigger="ui",
                                        failures=[],
                                        drops=drops,
                                    )
                            except Exception as _hist_ok_exc:
                                print(f"Sync history success write skipped: {_hist_ok_exc}")
                        # Mark sync as completed successfully BEFORE rerun
                        st.session_state.sync_running = False
                        st.session_state.sync_completed = True
                        # Landing-page cards must show the new records/refresh time
                        clear_landing_stats_cache()
                        # Cache key was already incremented during sync (line 4430), so data will be fresh
                        # Small delay to show success message, then rerun to refresh UI and fetch fresh data
                        time.sleep(1.5)
                        # Rerun will clear status messages and fetch fresh data from Snowflake
                        st.rerun()
                    finally:
                        release_sync_lock(sync_lock_fd)

        # Button Section
        with header_col2:
            if not client_view_active:
                if st.button("Export Elvis Data"):
                    export_elvis_data()

        with header_col3:
            cr_direction_exports = {
                "main": (wkday_dir_df, "Download Weekday Direction CR", "weekday_direction_cr"),
                "weekday": (wkday_dir_df, "Download Weekday Direction CR", "weekday_direction_cr"),
                "weekend": (wkend_dir_df, "Download Weekend Direction CR", "weekend_direction_cr"),
                "weekday_station": (wkday_stationwise_df, "Download Weekday Station CR", "weekday_station_cr"),
                "weekend_station": (wkend_stationwise_df, "Download Weekend Station CR", "weekend_station_cr"),
            }
            for _ss_page, _ss_day in SAT_SUN_PAGE_KEYS.items():
                _ss_dir = (sat_sun_frames.get(_ss_day) or {}).get("wkend_dir_df")
                if isinstance(_ss_dir, pd.DataFrame) and len(_ss_dir.columns):
                    _ss_label = "Saturday" if _ss_day == "SAT" else "Sunday"
                    cr_direction_exports[_ss_page] = (
                        _ss_dir, f"Download {_ss_label} Direction CR", f"{_ss_page}_direction_cr"
                    )
            if current_page in cr_direction_exports:
                export_source, export_label, export_stem = cr_direction_exports[current_page]
                export_df = direction_comparison_export_frame(export_source)
                st.download_button(
                    export_label,
                    data=export_df.to_csv(index=False),
                    file_name=f"{export_stem}.csv",
                    mime="text/csv",
                    key=f"download_{export_stem}",
                )
            rail_direction_exports = {
                "rail_weekday": ("wkday_dir_df", "Download Rail Weekday CR", "rail_weekday_cr"),
                "rail_weekend": ("wkend_dir_df", "Download Rail Weekend CR", "rail_weekend_cr"),
                "rail_weekday_station": ("wkday_stationwise_df", "Download Rail Weekday Stations", "rail_weekday_stations"),
                "rail_weekend_station": ("wkend_stationwise_df", "Download Rail Weekend Stations", "rail_weekend_stations"),
            }
            if current_page in rail_direction_exports:
                frame_name, export_label, export_stem = rail_direction_exports[current_page]
                export_source = rail_frames.get(frame_name, pd.DataFrame())
                export_df = direction_comparison_export_frame(export_source)
                st.download_button(
                    export_label,
                    data=export_df.to_csv(index=False),
                    file_name=f"{export_stem}.csv",
                    mime="text/csv",
                    key=f"download_{export_stem}",
                )
            if not client_view_active and current_page not in RAIL_PAGE_KEYS:
                # Raw data is loaded only when asked for (it used to be downloaded and
                # turned into a CSV on every click, costing time and server RAM).
                if current_page == "weekend" or current_page in SAT_SUN_PAGE_KEYS:
                    _raw_table, _raw_label, _raw_key = "wkend_raw", "Weekend", "weekend"
                else:
                    _raw_table, _raw_label, _raw_key = "wkday_raw", "Weekday", "weekday"
                if st.button(f"Prepare {_raw_label} Raw Data", key=f"prepare_raw_{_raw_key}"):
                    with st.spinner(f"Loading {_raw_label.lower()} raw data..."):
                        _raw_frames = fetch_dataframes_from_snowflake(
                            st.session_state["cache_key"],
                            only_tables=(_raw_table,),
                            include_raw=True,
                        )
                        _raw_csv, _raw_file_name = create_csv(
                            _raw_frames.get(f"{_raw_table}_df", pd.DataFrame()),
                            f"{_raw_table}_data.csv",
                        )
                    st.download_button(
                        f"Download {_raw_label} Raw Data",
                        data=_raw_csv,
                        file_name=_raw_file_name,
                        mime="text/csv",
                        key=f"download_{_raw_key}",
                        on_click="ignore",  # keep the button after the click
                    )

        st.markdown('</div>', unsafe_allow_html=True)


        # === End of Unified Button Row ===
        
        # ---- Validation Section Box (staff only; hidden for clients) ----
        if not client_view_active:
            with st.container(key="validation_section"):
                st.html("""
                <style>
                div.st-key-toggle_right {
                    display: flex;
                    justify-content: flex-end;
                }
                </style>
                """)

                with st.container(border=True):
                    bar_left, bar_right = st.columns([10, 2], vertical_alignment="center")

                    with bar_left:
                        st.markdown(
                            "### Dashboard Validation "
                            "<span style='font-size:0.85rem; color:#6b7280;'>"
                            "— enable to view DB metrics"
                            "</span>",
                            unsafe_allow_html=True,
                        )

                    with bar_right:
                        with st.container(key="toggle_right"):
                            show_metrics = st.toggle("Enable", value=False, label_visibility="collapsed")

                    if show_metrics:
                        show_database_metrics_popup()

        # Show "no project data" on every page that uses data (not just main)
        PAGES_NOT_REQUIRING_DATA = {
            "accounts_management", "projects_configuration", "create_accounts",
            "password_update", "file_management", "view_s3_files", "demographic_setup",
            "cs_demographic_setup",
            "survey_tracker_setup", "edit_project_configs", "field_assignments",
            "admin_portal_select", "portal_select", "od_project_select",
            "sync_history",
        }
        if (
            current_page not in PAGES_NOT_REQUIRING_DATA
            and not has_project_data
            and not (current_page in RAIL_PAGE_KEYS and rail_has_data)
        ):
            st.warning("⚠️ No project data available yet.")
            st.info("This project schema exists but no datasets are loaded yet.")
            st.stop()

        # Admin pages and dashboard pages do not depend on the rail vs bus layout, so they are
        # routed before that split. Rail projects used to fall through to Home for any page that
        # only existed in the bus branch (Edit Project Configs, Refusal Analysis, and so on).
        current_user_email = st.session_state.get("user", {}).get("email", "")
        MANAGEMENT_PAGE_RENDERERS = {
            "accounts_management": accounts_management_page,
            "projects_configuration": projects_configuration_page,
            "edit_project_configs": edit_project_configs_page,
            "create_accounts": create_accounts_page,
            "password_update": password_update_page,
            "file_management": file_management_page,
            "view_s3_files": view_s3_files_page,
            "demographic_setup": demographic_setup_page,
            "cs_demographic_setup": lambda: render_cs_setup_page(filter_frontend_projects(refresh_projects())),
            "survey_tracker_setup": lambda: survey_tracker_setup_page(private_key_bytes),
            "sync_history": sync_history_page,
        }
        if current_page in MANAGEMENT_PAGE_RENDERERS and client_view_active:
            # Client view preview must not open management tools.
            st.query_params["page"] = "main"
            st.session_state.selected_page = "🏠︎   Home"
            if "selected_management_page" in st.session_state:
                del st.session_state.selected_management_page
            st.rerun()
        if current_page in MANAGEMENT_PAGE_RENDERERS:
            if not is_super_admin(current_user_email):
                st.error("❌ Access Denied: This page is only accessible to super administrators.")
            else:
                MANAGEMENT_PAGE_RENDERERS[current_page]()
            st.stop()

        requested_page_rendered = True
        if current_page == "weekday":
            weekday_page()
        elif current_page == "weekend":
            weekend_page()
        elif current_page in SAT_SUN_PAGE_KEYS:
            sat_sun_page(SAT_SUN_PAGE_KEYS[current_page])
        elif current_page=='timedetails':
            time_details(detail_df)
        elif current_page == "dailytotals":
            daily_totals_page()
        elif current_page == "low_response_questions_tab":
            low_response_questions_page()
        elif current_page == "refusal" and client_view_active:
            # Staff-only page: a client opening ?page=refusal directly goes back Home.
            st.query_params["page"] = "main"
            st.session_state.selected_page = "🏠︎   Home"
            st.rerun()
        elif current_page == "refusal":  # ADD THIS NEW PAGE FOR REFUSAL ANALYSIS
            show_refusal_analysis(
                refusal_analysis_df,
                refusal_race_df,
                refusal_blanks_totals_df=refusal_blanks_totals_df,
                refusal_blanks_daily_df=refusal_blanks_daily_df,
            )
        elif current_page == "surveyreport":
            if not surveyor_report_trends_df.empty and not route_report_trends_df.empty:
                surveyor_last_row = surveyor_report_trends_df.iloc[-1].to_dict()
                route_last_row = route_report_trends_df.iloc[-1].to_dict()
                # Pick whichever date column exists for the survey report
                if "Date_Surveyor" in surveyor_report_date_trends_df.columns:
                    filter_col = "Date_Surveyor"
                else:
                    filter_col = "Date"

                # ==========================
                # CREATE TABS
                # ==========================
                tab_surveyor, tab_route = st.tabs(["Surveyor Report", "Route Report"])

                # ==========================
                # SURVEYOR TAB
                # ==========================
                with tab_surveyor:
                    render_metrics(
                        surveyor_last_row,
                        "TRIP LOGIC & QAQC REPORT – SURVEYOR REPORT"
                    )

                    display_filtered_or_unfiltered_report(
                        unfiltered_df=dataframes['surveyor_report_trends_df'],
                        filtered_df=dataframes['surveyor_report_date_trends_df'],
                        filter_column_name=filter_col,
                        display_column_name="INTERV_INIT",
                        section_title="Surveyor Report",
                        date_label="Surveyor"
                    )

                # ==========================
                # ROUTE TAB
                # ==========================
                with tab_route:
                    render_metrics(
                        route_last_row,
                        "TRIP LOGIC & QAQC REPORT – ROUTE REPORT"
                    )

                    display_filtered_or_unfiltered_report(
                        unfiltered_df=dataframes['route_report_trends_df'],
                        filtered_df=dataframes['route_report_date_trends_df'],
                        filter_column_name="Date_Route",
                        display_column_name="ROUTE",
                        section_title="Route Report",
                        date_label="Route"
                    )

            else:
                st.warning("No survey/route report data available.")

        elif current_page == "route_comparison":
            route_comparison_page()
        elif current_page == "reverse_routes":
            reverse_routes_page()
        elif current_page == "location_maps":  # Add this line
            location_maps_page()
        elif current_page == "demographic":
            bucket_name = os.getenv("bucket_name")
            proj = st.session_state.get("selected_project")
            demographic_setup = (
                load_demographic_setup_from_s3(bucket_name, proj) if bucket_name and proj else None
            )
            if demographic_setup is None:
                st.title("🧭 Demographic Review")
                st.info(
                    "**Demographics are not configured for this project yet.**\n\n"
                    "There is no demographic setup file in storage, so nothing is shown here on purpose. "
                    "Charts will appear after a super administrator completes **Demographic Setup** and the "
                    "survey refresh runs. If you need this turned on, contact your administrator "
                    "— setup is not available to all users."
                )
            elif not (demographic_setup.get("question_dict") or {}):
                st.title("🧭 Demographic Review")
                st.warning(
                    "A demographic setup file exists, but no survey fields are selected yet. "
                    "Ask a super administrator to open **Demographic Setup** and choose fields from the DATA DICTIONARY."
                )
            elif (
                demographic_review_df is not None
                and not demographic_review_df.empty
                and "Question" in demographic_review_df.columns
            ):
                demographic_review_page(demographic_review_df)
            else:
                st.title("🧭 Demographic Review")
                st.warning(
                    "No demographic breakdown is in the database yet. "
                    "After an administrator saves **Demographic Setup** and the pipeline runs, results will appear here."
                )
        elif current_page == "cs_demographic":
            proj = st.session_state.get("selected_project")
            cs_cfg = get_cs_config_cached(proj) if proj else None
            cs_review_df = pd.DataFrame()
            try:
                cs_fetch = fetch_cs_review_from_snowflake(
                    st.session_state.get("cache_key", 0), st.session_state.get("schema")
                )
                if cs_fetch is not None:
                    cs_review_df = cs_fetch
            except Exception as e:
                print(f"[CS survey] Could not load demographic_review_cs: {e}")
            render_cs_review_page(proj, cs_review_df, cs_cfg)
        elif current_page=='weekday_station':
            weekday_station_page()
        elif current_page=='weekend_station':
            weekend_station_page()
        elif current_page == "rail_weekday":
            rail_overall_page("weekday")
        elif current_page == "rail_weekend":
            rail_overall_page("weekend")
        elif current_page == "rail_weekday_station":
            rail_station_page("weekday")
        elif current_page == "rail_weekend_station":
            rail_station_page("weekend")
        else:
            requested_page_rendered = False

        if requested_page_rendered:
            st.stop()

        if 'rail' in schema_key:
            # Home dashboard: rail projects use station-level tables.
            # Use dynamic time period columns from config when available
            frontend_cols = get_frontend_time_period_columns(selected_project)
            if frontend_cols:
                wkday_dir_columns, wkday_time_columns = frontend_cols
                wkday_df_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']
            else:
                if 'uta' in selected_project:
                    wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED','STATION_ID',  '(0) Collect', '(0) Remain','(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain','(5) Collect', '(5) Remain',
                                            '(0) Goal','(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal','(5) Goal']
                    wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4','5']
                elif 'tucson' in selected_project:
                    wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                            '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                    wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                elif 'stl' in selected_project:
                    wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                            '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                    wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                elif 'kcata' in selected_project:
                    wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                            '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                    wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                else:
                    # New/unknown projects: derive columns from data dynamically
                    wkday_dir_columns = get_dynamic_direction_columns(wkday_dir_df)
                    wkday_time_columns = get_dynamic_time_columns(wkday_time_df)
                    if not wkday_dir_columns:
                        wkday_dir_columns = list(wkday_dir_df.columns)
                    if not wkday_time_columns:
                        wkday_time_columns = list(wkday_time_df.columns)
                wkday_df_columns = get_dynamic_route_level_columns(wkday_df) if not any(x in selected_project for x in ['uta', 'tucson', 'stl', 'kcata']) else ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']

            main_page(
                wkday_dir_df[cols_with_cr_sort(wkday_dir_df, wkday_dir_columns)],
                wkday_time_df[[c for c in wkday_time_columns if c in wkday_time_df.columns]],
                wkday_df[cols_with_cr_sort(wkday_df, wkday_df_columns)],
                route_level_title="Station Level Comparison",
                route_goal_label="Station Level Goal",
            )
        else:
            # Home dashboard: bus and other projects use route-level tables.
            # Use dynamic time period columns from config when available
            frontend_cols = get_frontend_time_period_columns(selected_project)
            if frontend_cols:
                wkday_dir_columns, wkday_time_columns = frontend_cols
                wkday_df_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']
            else:
                if 'tucson' in selected_project:
                    wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                            '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                    wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                elif 'lacmta_feeder' in selected_project:
                    wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain',
                                            '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal']
                    wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4']
                elif 'kcata' in selected_project or 'actransit' in selected_project or 'salem' in selected_project:
                    wkday_dir_columns = ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', '(1) Collect', '(1) Remain',
                                            '(2) Collect', '(2) Remain', '(3) Collect', '(3) Remain', '(4) Collect', '(4) Remain', '(5) Collect', '(5) Remain',
                                            '(1) Goal', '(2) Goal', '(3) Goal', '(4) Goal', '(5) Goal']
                    wkday_time_columns=['Display_Text', 'Original Text', 'Time Range', '1', '2', '3', '4', '5']
                else:
                    # New/unknown projects: derive columns from data dynamically
                    wkday_dir_columns = get_dynamic_direction_columns(wkday_dir_df)
                    wkday_time_columns = get_dynamic_time_columns(wkday_time_df)
                    if not wkday_dir_columns:
                        wkday_dir_columns = list(wkday_dir_df.columns)
                    if not wkday_time_columns:
                        wkday_time_columns = list(wkday_time_df.columns)
                wkday_df_columns = get_dynamic_route_level_columns(wkday_df) if not any(x in selected_project for x in ['tucson', 'lacmta_feeder', 'kcata', 'actransit', 'salem']) else ['ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'Route Level Goal', '# of Surveys', 'Remaining']

            try:
                main_page(
                    wkday_dir_df[cols_with_cr_sort(wkday_dir_df, wkday_dir_columns)],
                    wkday_time_df[[c for c in wkday_time_columns if c in wkday_time_df.columns]],
                    wkday_df[cols_with_cr_sort(wkday_df, wkday_df_columns)],
                )
            except KeyError as e:
                st.error(f"⚠️ Missing columns in data: {e}")
                st.error("Available columns in weekday direction data:")
                st.write(wkday_dir_df.columns.tolist())
                st.stop()  # Prevent further execution