import pandas as pd
import numpy as np
from datetime import date
import warnings
import copy
import os
import re
from dotenv import load_dotenv
import math
import streamlit as st
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import boto3
from botocore.exceptions import ClientError
from io import BytesIO
import os
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from automated_sync_flow_utils import *
from automated_sync_flow_constants_maps import KCATA_HEADER_MAPPING
from rail_cr_direction import apply_rail_cr_directional_logic
from cs_survey import (
    CS_REVIEW_TABLE,
    alias_ok2invite_column,
    build_cs_review_for_project,
    is_cs_enabled,
    load_cs_survey_config,
)
from utils import extract_race_labels_from_header, fetch_data, fetch_mysql_tables, apply_lacmta_agency_filter, load_demographic_setup_from_s3

warnings.filterwarnings('ignore')

load_dotenv()
APP_CONFIG_SCHEMA = os.getenv("APP_CONFIG_SCHEMA", "APP_CONFIG").strip() or "APP_CONFIG"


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

# PROJECTS = {
#     "TUCSON": {
#         "databases": {
#                     "main": {
#                         "database": os.getenv("TUCSON_DATABASE_NAME"),
#                         "table": os.getenv("TUCSON_TABLE_NAME")
#                     },
#                     "elvis": {
#                         "database": os.getenv("TUCSON_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("TUCSON_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_TUCSON_AZ_od_excel.xlsx",
#             "cr": "TUCSON_AZ_CR.xlsx",
#             'kingelvis':'Tucson_az_2025_KINGElvis.xlsx'
#         }
#     },
#     "TUCSON RAIL": {
#         "databases": {
#                     "main": {
#                         "database": os.getenv("TUCSON_DATABASE_NAME"),
#                         "table": os.getenv("TUCSON_TABLE_NAME")
#                     },
#                     "elvis": {
#                         "database": os.getenv("TUCSON_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("TUCSON_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_TUCSON_AZ_od_excel.xlsx",
#             "cr": "TUCSON_AZ_CR.xlsx",
#             'kingelvis':'Tucson_az_2025_KINGElvis.xlsx'
#         }
#     },
#     "UTA": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("UTA_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("UTA_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_project_od_excel_UTA.xlsx",
#             "cr": "UTA_SL_CR.xlsx"
#         }
#     },
#     "VTA": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("VTA_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("VTA_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_vta_CA_od_excel.xlsx",
#             "cr": "VTA_CA_CR.xlsx",
#             'kingelvis':'VTA_CA_OB_KINGElvis.xlsx'
#         }
#     },
#     "STL": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("STL_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("STL_ELVIS_TABLE_NAME")
#                     },
#                     "baby_elvis": {
#                         "database": os.getenv("STL_BABY_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("STL_BABY_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_saint_louis_MO_od_excel.xlsx",
#             "cr": "STL_MO_CR.xlsx",
#             'kingelvis':'STL_MO_2025_KINGElvis.xlsx'
#         }
#     },
#     "KCATA": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("KCATA_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("KCATA_ELVIS_TABLE_NAME")
#                     },
#                     "baby_elvis": {
#                         "database": os.getenv("KCATA_BABY_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("KCATA_BABY_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_KCATA_od_excel.xlsx",
#             "cr": "KCATA_MO_CR_UPDATE.xlsx",
#             'kingelvis':'KCATA_2025_KINGElvis.xlsx'
#         }
#     },
#     "KCATA RAIL": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("KCATA_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("KCATA_ELVIS_TABLE_NAME")
#                     },
#                     "baby_elvis": {
#                         "database": os.getenv("KCATA_BABY_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("KCATA_BABY_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_KCATA_od_excel.xlsx",
#             "cr": "KCATA_MO_CR_UPDATE.xlsx",
#             'kingelvis':'KCATA_2025_KINGElvis.xlsx'
#         }
#     },
#     "ACTRANSIT": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("ACTRANSIT_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("ACTRANSIT_ELVIS_TABLE_NAME")
#                     },
#                     "main": {
#                         "database": os.getenv("ACTRANSIT_BABY_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("ACTRANSIT_BABY_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_AC_Transit_od_excel.xlsx",
#             "cr": "ACTRANSIT_CA_CR.xlsx",
#             'kingelvis':'ACT_2025_KINGElvis.xlsx'
#         }
#     },
#     "SALEM": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("SALEM_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("SALEM_ELVIS_TABLE_NAME")
#                     },
#                     "main": {
#                         "database": os.getenv("SALEM_BABY_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("SALEM_BABY_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_project_od_Salem.xlsx",
#             "cr": "SALEM_OR_CR_UPDATE.xlsx",
#             'kingelvis':'SALEM_OR_2025_KINGElvis.xlsx'
#         }
#     },
#     "LACMTA_FEEDER": {
#         "databases": {
#                     "elvis": {
#                         "database": os.getenv("LACMTA_FEEDER_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("LACMTA_FEEDER_ELVIS_TABLE_NAME")
#                     },
#                     "main": {
#                         "database": os.getenv("LACMTA_FEEDER_BABY_ELVIS_DATABASE_NAME"),
#                         "table": os.getenv("LACMTA_FEEDER_BABY_ELVIS_TABLE_NAME")
#                     }
#                 },
#         "files": {
#             "details": "details_lacmta-feeder_733524_od_excel.xlsx",
#             "cr": "LACMTA_FEEDER_CR.xlsx",
#             'kingelvis':'LACMTA_FEEDER_2025_KINGElvis.xlsx'
#         }
#     }
# }
def create_snowflake_connection(schema=None):
    # Unquoted schema= uppercases the name; mixed-case schemas need quoted USE SCHEMA.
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
    if schema and schema == schema.upper() and schema.replace("_", "").isalnum():
        conn_kwargs["schema"] = schema

    conn = snowflake.connector.connect(**conn_kwargs)

    if schema:
        cur = conn.cursor()
        try:
            for candidate in (schema, str(schema).upper()):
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


def ensure_project_configs_elvis_project_name_column(cur):
    """
    Add ELVIS_PROJECT_NAME to PROJECT_CONFIGS when missing.
    Existing rows keep NULL until backfilled or set via Projects Configuration.
    """
    try:
        cur.execute(
            f"ALTER TABLE {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS ADD COLUMN ELVIS_PROJECT_NAME VARCHAR"
        )
    except Exception as e:
        low = str(e).lower()
        if (
            "already exists" in low
            or "duplicate column" in low
            or "already contains" in low
        ):
            return
        if "does not exist" in low and "table" in low:
            return
        raise


def ensure_project_configs_rail_station_goals_column(cur):
    """
    Add RAIL_STATION_GOALS to PROJECT_CONFIGS when missing.
    Default FALSE keeps existing projects (including Oahu sibling-rail) unchanged.
    When TRUE, one Sync writes bus tables plus rail_ tables in the same schema.
    """
    try:
        cur.execute(
            f"ALTER TABLE {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS "
            f"ADD COLUMN IF NOT EXISTS RAIL_STATION_GOALS BOOLEAN DEFAULT FALSE"
        )
    except Exception as e:
        low = str(e).lower()
        # Snowflake reports an existing column as "ambiguous column name".
        if (
            "already exists" in low
            or "duplicate column" in low
            or "already contains" in low
            or "ambiguous column name" in low
        ):
            return
        if "does not exist" in low and "table" in low:
            return
        raise


def ensure_project_configs_sat_sun_goals_column(cur):
    """
    Add SAT_SUN_GOALS to PROJECT_CONFIGS when missing.
    Default FALSE keeps every existing project on the normal Weekday / Weekend setup.
    When TRUE (e.g. TULSA), Sync also writes separate Saturday and Sunday tables
    from the CR's DAY column on the weekend sheets.
    """
    try:
        cur.execute(
            f"ALTER TABLE {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS "
            f"ADD COLUMN IF NOT EXISTS SAT_SUN_GOALS BOOLEAN DEFAULT FALSE"
        )
    except Exception as e:
        low = str(e).lower()
        if (
            "already exists" in low
            or "duplicate column" in low
            or "already contains" in low
            or "ambiguous column name" in low
        ):
            return
        if "does not exist" in low and "table" in low:
            return
        raise


def load_projects_from_db():
    conn = create_snowflake_connection()
    cur = conn.cursor()
    ensure_project_configs_elvis_project_name_column(cur)
    ensure_project_configs_rail_station_goals_column(cur)
    ensure_project_configs_sat_sun_goals_column(cur)

    query = f"""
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
        COALESCE(pc.RAIL_STATION_GOALS, FALSE) AS RAIL_STATION_GOALS,
        COALESCE(pc.SAT_SUN_GOALS, FALSE) AS SAT_SUN_GOALS
    FROM {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS pc
    WHERE pc.IS_ACTIVE = TRUE
    """
    cur.execute(query)
    projects = {}
    for row in cur.fetchall():
        (project, schema, elvis_db, elvis_table, main_db, main_table,
         details_file, cr_file, king_file, elvis_project_name, rail_station_goals,
         sat_sun_goals) = row
        slug = (elvis_project_name or "").strip() if elvis_project_name is not None else ""
        projects[project] = {
            "schema": schema,
            "databases": {
                "elvis": {"database": elvis_db, "table": elvis_table},
                "main": {"database": main_db, "table": main_table}
            },
            "files": {
                "details": details_file,
                "cr": cr_file,
                "kingelvis": king_file
            },
            "elvis_project_name": slug or None,
            "rail_station_goals": bool(rail_station_goals),
            "sat_sun_goals": bool(sat_sun_goals),
        }

    # Load time period config from PROJECT_TIME_PERIODS + PROJECT_TIME_MAPPING (if tables exist)
    try:
        cur.execute(f"""
            SELECT PROJECT_NAME, PERIOD_ORDER, CR_NAME, DB_NAME, DIFF_NAME, CR_COL, CODES
            FROM {APP_CONFIG_SCHEMA}.PROJECT_TIME_PERIODS
            ORDER BY PROJECT_NAME, PERIOD_ORDER
        """)
        period_rows = cur.fetchall()
    except Exception:
        period_rows = []
    try:
        cur.execute(f"""
            SELECT PROJECT_NAME, CODE, DISPLAY_LABEL
            FROM {APP_CONFIG_SCHEMA}.PROJECT_TIME_MAPPING
        """)
        mapping_rows = cur.fetchall()
    except Exception:
        mapping_rows = []

    # Build time_period_config per project from tables
    periods_by_project = {}
    for row in period_rows:
        proj, order, cr_name, db_name, diff_name, cr_col, codes_str = row
        if proj not in periods_by_project:
            periods_by_project[proj] = []
        codes = [c.strip() for c in str(codes_str).split(",") if c.strip()]
        periods_by_project[proj].append({
            "cr_name": cr_name, "db_name": db_name, "diff_name": diff_name,
            "cr_col": str(cr_col), "codes": codes
        })
    mapping_by_project = {}
    for row in mapping_rows:
        proj, code, label = row
        if proj not in mapping_by_project:
            mapping_by_project[proj] = {}
        mapping_by_project[proj][str(code).strip()] = str(label).strip()

    for project in projects:
        if project in periods_by_project and periods_by_project[project]:
            projects[project]["time_period_config"] = {
                "periods": deduplicate_periods(periods_by_project[project]),
                "time_mapping": mapping_by_project.get(project) or {}
            }

    cur.close()
    conn.close()
    return projects


def refresh_projects():
    """Reload PROJECTS from DB so newly added projects appear in dropdowns (File Management, Demographic Setup, etc.)."""
    global PROJECTS
    PROJECTS = load_projects_from_db()
    return PROJECTS


PROJECTS = load_projects_from_db()

# Time period config: used for rename_dict, frontend columns, create_route_direction_level_df, create_route_level_df, create_time_value_df_with_display.
# Can be overridden per project via PROJECTS[project]["time_period_config"] (e.g. from DB or Project Config page).
#
# Example input for project config (time_period_config):
# {
#   "periods": [
#     {
#       "cr_name": "CR_Early_AM",      # Completion Report column name (goal)
#       "db_name": "DB_Early_AM_Peak", # DB count column name (collected)
#       "diff_name": "Early_AM_DIFFERENCE",  # Remaining column name
#       "cr_col": "1",                 # Column index in CR Excel (1-based, as string)
#       "codes": ["AM1", "AM2"]        # TIMEON values in survey data that belong to this period
#     },
#     {
#       "cr_name": "CR_AM_Peak",
#       "db_name": "DB_AM_Peak",
#       "diff_name": "AM_DIFFERENCE",
#       "cr_col": "2",
#       "codes": ["AM3", "MID1", "MID2", "MID7"]
#     }
#     // ... more periods
#   ],
#   "time_mapping": {                  # Optional: code -> display label for Time of Day / create_time_value_df_with_display
#     "AM1": "Before 5:00 am",
#     "AM2": "5:00 am - 6:00 am",
#     "AM3": "6:00 am - 7:00 am"
#     // ... one entry per code used in periods
#   }
# }
# 4-period project (e.g. LACMTA_FEEDER): use 4 items in "periods" (no Early_AM). 5-period: use 5 items.
#
TIME_PERIOD_CONFIG_BY_PROJECT = {
    "LACMTA_FEEDER": {
        "periods": [
            {"cr_name": "CR_AM_Peak", "db_name": "DB_AM_Peak", "diff_name": "AM_PEAK_DIFFERENCE", "cr_col": "1", "codes": ["AM1", "AM2", "AM3", "MID1", "MID2"]},
            {"cr_name": "CR_Midday", "db_name": "DB_Midday", "diff_name": "Midday_DIFFERENCE", "cr_col": "2", "codes": ["MID7", "MID3", "MID4", "MID5", "MID6"]},
            {"cr_name": "CR_PM_Peak", "db_name": "DB_PM_Peak", "diff_name": "PM_PEAK_DIFFERENCE", "cr_col": "3", "codes": ["PM1", "PM2", "PM3", "PM4", "PM5"]},
            {"cr_name": "CR_Evening", "db_name": "DB_Evening", "diff_name": "Evening_DIFFERENCE", "cr_col": "4", "codes": ["PM6", "PM7", "PM8", "PM9"]},
        ],
    },
    "KCATA": {
        "periods": [
            {"cr_name": "CR_Early_AM", "db_name": "DB_Early_AM_Peak", "diff_name": "Early_AM_DIFFERENCE", "cr_col": "1", "codes": ["AM1", "AM2"]},
            {"cr_name": "CR_AM_Peak", "db_name": "DB_AM_Peak", "diff_name": "AM_DIFFERENCE", "cr_col": "2", "codes": ["AM3", "MID1", "MID2", "MID7"]},
            {"cr_name": "CR_Midday", "db_name": "DB_Midday", "diff_name": "Midday_DIFFERENCE", "cr_col": "3", "codes": ["MID3", "MID4", "MID5", "MID6", "PM1"]},
            {"cr_name": "CR_PM_Peak", "db_name": "DB_PM_Peak", "diff_name": "PM_PEAK_DIFFERENCE", "cr_col": "4", "codes": ["PM2", "PM3", "PM4", "PM5"]},
            {"cr_name": "CR_Evening", "db_name": "DB_Evening", "diff_name": "Evening_DIFFERENCE", "cr_col": "5", "codes": ["PM6", "PM7", "PM8", "PM9"]},
        ],
    },
    "ACTRANSIT": {
        "periods": [
            {"cr_name": "CR_Early_AM", "db_name": "DB_Early_AM_Peak", "diff_name": "Early_AM_DIFFERENCE", "cr_col": "1", "codes": ["AM1", "AM2"]},
            {"cr_name": "CR_AM_Peak", "db_name": "DB_AM_Peak", "diff_name": "AM_DIFFERENCE", "cr_col": "2", "codes": ["AM3", "MID1", "MID2", "MID7"]},
            {"cr_name": "CR_Midday", "db_name": "DB_Midday", "diff_name": "Midday_DIFFERENCE", "cr_col": "3", "codes": ["MID3", "MID4", "MID5", "MID6", "PM1"]},
            {"cr_name": "CR_PM_Peak", "db_name": "DB_PM_Peak", "diff_name": "PM_PEAK_DIFFERENCE", "cr_col": "4", "codes": ["PM2", "PM3", "PM4", "PM5"]},
            {"cr_name": "CR_Evening", "db_name": "DB_Evening", "diff_name": "Evening_DIFFERENCE", "cr_col": "5", "codes": ["PM6", "PM7", "PM8", "PM9"]},
        ],
    },
    "SALEM": {
        "periods": [
            {"cr_name": "CR_Early_AM", "db_name": "DB_Early_AM_Peak", "diff_name": "Early_AM_DIFFERENCE", "cr_col": "1", "codes": ["AM1", "AM2", "AM3", "MID1", "MID2", "MID7", "MID3"]},
            {"cr_name": "CR_AM_Peak", "db_name": "DB_AM_Peak", "diff_name": "AM_DIFFERENCE", "cr_col": "2", "codes": ["MID4", "MID5", "MID6"]},
            {"cr_name": "CR_Midday", "db_name": "DB_Midday", "diff_name": "Midday_DIFFERENCE", "cr_col": "3", "codes": ["PM1", "PM2", "PM3"]},
            {"cr_name": "CR_PM_Peak", "db_name": "DB_PM_Peak", "diff_name": "PM_PEAK_DIFFERENCE", "cr_col": "4", "codes": ["PM4", "PM5", "PM6", "PM7", "PM8", "PM9"]},
            {"cr_name": "CR_Evening", "db_name": "DB_Evening", "diff_name": "Evening_DIFFERENCE", "cr_col": "5", "codes": ["PM10", "PM11", "PM12", "PM13", "PM14", "PM15"]},
        ],
    },
}

PROJECTS_USING_TIME_PERIOD_CONFIG = {"KCATA", "ACTRANSIT", "SALEM", "LACMTA_FEEDER"}

DEFAULT_DAY_TYPE_MAPPING = {
    "Monday": "Weekday",
    "Tuesday": "Weekday",
    "Wednesday": "Weekday",
    "Thursday": "Weekday",
    "Friday": "Weekday",
    "Saturday": "Weekend",
    "Sunday": "Weekend",
}


def get_day_mapping(project_name):
    """Fetch day->type mapping from APP_CONFIG table; fallback to defaults."""
    normalized_project = str(project_name or "").strip()
    if not normalized_project:
        return DEFAULT_DAY_TYPE_MAPPING.copy()

    conn = None
    cur = None
    try:
        conn = create_snowflake_connection()
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT DAY_NAME, DAY_TYPE
            FROM {APP_CONFIG_SCHEMA}.PROJECT_DAY_ASSIGNMENTS
            WHERE UPPER(PROJECT_NAME) = UPPER(%s)
            """,
            (normalized_project,),
        )
        rows = cur.fetchall()
    except Exception:
        rows = []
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
        return DEFAULT_DAY_TYPE_MAPPING.copy()

    mapping = DEFAULT_DAY_TYPE_MAPPING.copy()
    for day_name, day_type in rows:
        day_key = str(day_name or "").strip()
        day_value = str(day_type or "").strip().title()
        if day_key and day_value in {"Weekday", "Weekend"}:
            mapping[day_key] = day_value
    return mapping


def get_time_period_config(project):
    """Return time period config for project (from PROJECTS or TIME_PERIOD_CONFIG_BY_PROJECT). Periods are deduplicated by (cr_name, db_name, diff_name)."""
    try:
        proj = PROJECTS.get(project, {})
        print(f"Project config for {project}:", proj)
        if isinstance(proj, dict) and proj.get("time_period_config"):
            config = proj["time_period_config"]
            if config and config.get("periods"):
                config = {**config, "periods": deduplicate_periods(config["periods"])}
            return config
    except Exception:
        pass
    cfg = TIME_PERIOD_CONFIG_BY_PROJECT.get(project)
    if cfg and cfg.get("periods"):
        cfg = {**cfg, "periods": deduplicate_periods(cfg["periods"])}
    return cfg


def get_time_period_rename_dict(project):
    """Build rename_dict for Goal/Collect/Remain from time period config. Returns None if project does not use time period config."""
    config = get_time_period_config(project)
    print(f"Time period config for {project}:", config)
    if not config or not config.get("periods"):
        return None
    rename_dict = {}
    for i, p in enumerate(config["periods"]):
        n = i + 1
        rename_dict[p["cr_name"]] = f"({n}) Goal"
        rename_dict[p["db_name"]] = f"({n}) Collect"
        rename_dict[p["diff_name"]] = f"({n}) Remain"
    return rename_dict


def get_frontend_time_period_columns(project):
    """
    Return (wkday_dir_columns, wkday_time_columns) for main/direction/time display.
    Uses time period config when available (including for new projects loaded from DB); otherwise returns None so caller uses project-specific or dynamic data-driven logic.
    """
    config = get_time_period_config(project)
    if not config or not config.get("periods"):
        return None
    periods = config.get("periods", [])
    n = len(periods)
    base = ["ROUTE_SURVEYEDCode", "ROUTE_SURVEYED"]
    if is_rail_project(project):
        # Station Name next to Station ID so users can read the grid quickly.
        base = ["ROUTE_SURVEYEDCode", "ROUTE_SURVEYED", "STATION_ID", "STATION_NAME"]
    collect_remain = []
    goals = []
    for i in range(n):
        collect_remain.extend([f"({i+1}) Collect", f"({i+1}) Remain"])
        goals.append(f"({i+1}) Goal")
    wkday_dir_columns = base + collect_remain + goals
    wkday_time_columns = ["Display_Text", "Original Text", "Time Range"] + [str(i + 1) for i in range(n)]
    return (wkday_dir_columns, wkday_time_columns)


def is_rail_project(project: str) -> bool:
    """True for rail/Skyline-style projects (e.g. KCATA RAIL, Oahu_Honolulu RAIL)."""
    return "RAIL" in str(project or "").upper()


def _rail_cr_route_and_station_ids(*cr_dfs):
    """Unique rail CR route codes and station IDs (including direction-stripped routes)."""
    routes = set()
    stations = set()
    for cr in cr_dfs:
        if cr is None or not isinstance(cr, pd.DataFrame) or cr.empty:
            continue
        if "LS_NAME_CODE" in cr.columns:
            routes.update(cr["LS_NAME_CODE"].dropna().astype(str).str.strip().tolist())
        if "STATION_ID" in cr.columns:
            stations.update(cr["STATION_ID"].dropna().astype(str).str.strip().tolist())
    route_ids = set(routes)
    for code in routes:
        parts = str(code).split("_")
        if len(parts) > 1 and parts[-1] in {"00", "01", "02", "03"}:
            route_ids.add("_".join(parts[:-1]))
    return route_ids, stations


def filter_surveys_to_rail_cr(survey_df, route_ids, station_ids):
    """Keep surveys that match rail CR routes or boarding stations. Bus rows are dropped."""
    if survey_df is None or not isinstance(survey_df, pd.DataFrame) or survey_df.empty:
        return survey_df
    if not route_ids and not station_ids:
        return survey_df

    mask = pd.Series(False, index=survey_df.index)
    if route_ids and "ROUTE_SURVEYEDCode" in survey_df.columns:
        codes = survey_df["ROUTE_SURVEYEDCode"].astype(str).str.strip()
        split_codes = codes.map(
            lambda x: "_".join(x.split("_")[:-1]) if "_" in x else x
        )
        mask = mask | codes.isin(route_ids) | split_codes.isin(route_ids)
    if route_ids and "ROUTE_SURVEYEDCode_Splited" in survey_df.columns:
        mask = mask | survey_df["ROUTE_SURVEYEDCode_Splited"].astype(str).str.strip().isin(route_ids)
    if station_ids:
        for col in ("STATION_ID", "STOP_ON_CLINTID_NEW", "BOARDING LOCATION"):
            if col in survey_df.columns:
                mask = mask | survey_df[col].astype(str).str.strip().isin(station_ids)
        stop_cols = check_all_characters_present(survey_df, ["stoponclntid"])
        if stop_cols:
            mask = mask | survey_df[stop_cols[0]].astype(str).str.strip().isin(station_ids)
    return survey_df.loc[mask].copy()


def apply_cr_sort(df: pd.DataFrame) -> pd.DataFrame:
    """Order rows by CR SORT when present; leave other frames unchanged."""
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return df
    if "SORT" not in df.columns:
        return df
    out = df.copy()
    out["SORT"] = pd.to_numeric(out["SORT"], errors="coerce")
    return out.sort_values(["SORT"], kind="mergesort", na_position="last").reset_index(drop=True)


CATS_RAIL_TABLE_PREFIX = "rail_"


def _blank_token(value):
    if pd.isna(value):
        return ""
    text = str(value).strip()
    if text.lower() in ("", "nan", "none", "nat", "<na>"):
        return ""
    if text.endswith(".0") and text[:-2].lstrip("-").isdigit():
        return text[:-2]
    return text


def _station_name_map(*frames, stops_df=None):
    """Boarding stop id -> station name. CR station names win over the stops sheet."""
    names = {}

    def put(key, value, overwrite=False):
        station_id = _blank_token(key)
        station_name = _blank_token(value)
        if not station_id or not station_name or station_name.lower() == "unknown station":
            return
        if overwrite or station_id not in names:
            names[station_id] = station_name

    for frame in frames:
        if isinstance(frame, pd.DataFrame) and {"STATION_ID", "STATION_NAME"} <= set(frame.columns):
            for key, value in zip(frame["STATION_ID"], frame["STATION_NAME"]):
                put(key, value, overwrite=True)
    if isinstance(stops_df, pd.DataFrame) and {"ETC_STOP_ID", "ETC_STOP_NAME"} <= set(stops_df.columns):
        for key, value in zip(stops_df["ETC_STOP_ID"], stops_df["ETC_STOP_NAME"]):
            put(key, value)
    return names


def _id_value_map(source_df, column):
    return (
        source_df[["id", column]]
        .drop_duplicates(subset="id", keep="last")
        .set_index("id")[column]
        .map(_blank_token)
    )


def _reverse_type_mask(types):
    """True when the new record flips direction, so the original alighting becomes the new boarding."""
    text = types.fillna("").astype(str).str.strip().str.lower()
    return text.eq("reverse") | text.str.startswith("rev-")


def attach_boarding_station(export_df, source_df, name_map):
    """Station the new record will fill on the collection report.

    A reverse record flips direction, so that station is the original alighting stop.
    Other records keep the original boarding stop.
    """
    export_df = export_df.copy()
    export_df["BOARDING_STATION_ID"] = ""
    export_df["BOARDING_STATION"] = ""
    if not isinstance(source_df, pd.DataFrame) or "id" not in source_df.columns or "id" not in export_df.columns:
        return export_df
    on_cols = check_all_characters_present(source_df, ["stoponclntid"])
    off_cols = check_all_characters_present(source_df, ["stopoffclntid"])
    if not on_cols and not off_cols:
        return export_df
    boarding_ids = _id_value_map(source_df, on_cols[0]) if on_cols else None
    alighting_ids = _id_value_map(source_df, off_cols[0]) if off_cols else None
    chosen = export_df["id"].map(boarding_ids).fillna("") if boarding_ids is not None else pd.Series("", index=export_df.index)
    if alighting_ids is not None and "Type" in export_df.columns:
        flipped = _reverse_type_mask(export_df["Type"])
        alighting = export_df["id"].map(alighting_ids).fillna("")
        chosen = chosen.where(~flipped, alighting)
    export_df["BOARDING_STATION_ID"] = chosen.fillna("").astype(str)
    export_df["BOARDING_STATION"] = export_df["BOARDING_STATION_ID"].map(
        lambda station_id: name_map.get(station_id, "") if station_id else ""
    )
    on_addr = check_all_characters_present(source_df, ["stoponaddrnew"])
    off_addr = check_all_characters_present(source_df, ["stopoffaddrnew", "stopoffaddressnew"])
    fallback = pd.Series("", index=export_df.index)
    if on_addr:
        fallback = export_df["id"].map(_id_value_map(source_df, on_addr[0])).fillna("")
    if off_addr and "Type" in export_df.columns:
        off_names = export_df["id"].map(_id_value_map(source_df, off_addr[0])).fillna("")
        flipped = _reverse_type_mask(export_df["Type"])
        fallback = fallback.where(~flipped, off_names)
    missing_name = export_df["BOARDING_STATION"].eq("")
    export_df.loc[missing_name, "BOARDING_STATION"] = fallback[missing_name]
    return export_df


DIRECTION_CHECK_NOTE = (
    "Check direction before cloning. Boarding stop is after the alighting stop, "
    "so the stops may be on the wrong side."
)


def attach_direction_check(export_df, source_df):
    """Flag records whose own trip runs backward along its stops.

    Elvis already warns when the boarding sequence is higher than the alighting
    sequence. Those stops can sit on the wrong side of the road, so the suggested
    direction needs a look. The suggestion itself is left unchanged.
    """
    export_df = export_df.copy()
    export_df["DIRECTION_CHECK"] = ""
    if not isinstance(source_df, pd.DataFrame) or "id" not in source_df.columns or "id" not in export_df.columns:
        return export_df
    on_cols = check_all_characters_present(source_df, ["stoponstpseq"])
    off_cols = check_all_characters_present(source_df, ["stopoffstpseq"])
    flag_cols = check_all_characters_present(source_df, ["flgstopseq"])
    if not on_cols and not off_cols and not flag_cols:
        return export_df

    notes = pd.Series("", index=source_df.index)
    if on_cols and off_cols:
        on_seq = pd.to_numeric(source_df[on_cols[0]], errors="coerce")
        off_seq = pd.to_numeric(source_df[off_cols[0]], errors="coerce")
        backward = on_seq.notna() & off_seq.notna() & (on_seq > off_seq)
        notes = notes.where(~backward, DIRECTION_CHECK_NOTE)
    if flag_cols:
        flag_text = source_df[flag_cols[0]].fillna("").astype(str).str.lower()
        flagged = flag_text.str.contains("boarding stopseq must be less", na=False)
        # A numeric sequence that increases wins over a stale flag.
        if on_cols and off_cols:
            on_seq = pd.to_numeric(source_df[on_cols[0]], errors="coerce")
            off_seq = pd.to_numeric(source_df[off_cols[0]], errors="coerce")
            sequence_known = on_seq.notna() & off_seq.notna()
            flagged = flagged & ~sequence_known
        notes = notes.where(~flagged, DIRECTION_CHECK_NOTE)

    by_id = (
        source_df.assign(_direction_check=notes)
        [["id", "_direction_check"]]
        .drop_duplicates(subset="id", keep="last")
        .set_index("id")["_direction_check"]
    )
    export_df["DIRECTION_CHECK"] = export_df["id"].map(by_id).fillna("").astype(str)
    return export_df


def cats_rail_partner(project_name):
    """CATS bus project name -> its rail project, so one sync writes both."""
    bus_norm = re.sub(r"[\s_]+", " ", str(project_name or "")).strip().upper()
    if not bus_norm or "CATS" not in bus_norm or bus_norm.endswith(" RAIL"):
        return None
    target = f"{bus_norm} RAIL"
    for candidate in PROJECTS:
        cand = re.sub(r"[\s_]+", " ", str(candidate)).strip().upper()
        if cand == target:
            return candidate
    return None


def rail_station_goals_enabled(project_name) -> bool:
    """True when Edit Project Configs has Rail Station Goals turned on."""
    if is_rail_project(project_name):
        return False
    cfg = PROJECTS.get(project_name) or {}
    return bool(cfg.get("rail_station_goals"))


def embedded_rail_enabled(project_name) -> bool:
    """
    True when one Sync should also write rail_ tables in the bus schema.

    Covers:
    - Legacy CATS (sibling RAIL project + name match)
    - New toggle: PROJECT_CONFIGS.RAIL_STATION_GOALS (e.g. SMART_CA_OD)
    """
    if is_rail_project(project_name):
        return False
    return bool(cats_rail_partner(project_name) or rail_station_goals_enabled(project_name))


def embedded_rail_cr_source(project_name):
    """
    CR / details files used for embedded rail_ tables.

    Returns (time_config_project, files_dict) or (None, None).
    Prefers a sibling RAIL project when present (CATS); otherwise the bus
    project's own CR (Rail Station Goals toggle).
    """
    partner = cats_rail_partner(project_name)
    if partner and PROJECTS.get(partner):
        return partner, PROJECTS[partner]["files"]
    if rail_station_goals_enabled(project_name) and PROJECTS.get(project_name):
        return project_name, PROJECTS[project_name]["files"]
    return None, None


REQUIRED_RAIL_CR_SHEETS = (
    "WkDAY-RAIL",
    "WkDAY-RailTotal",
    "WkEND-RAIL",
    "WkEND-RailTotal",
)


def rail_cr_sheet_status(bucket_name, cr_file_key, s3_client=None):
    """
    Check the CR workbook on S3 for the rail goal sheets.

    Returns {"file_found": bool, "missing": [sheet, ...], "error": str|None}.
    file_found=False means the CR could not be opened (wrong name / not uploaded).
    """
    if not bucket_name or not cr_file_key:
        return {
            "file_found": False,
            "missing": list(REQUIRED_RAIL_CR_SHEETS),
            "error": "No S3 bucket or CR file name configured.",
        }
    client = s3_client or boto3.client(
        "s3",
        aws_access_key_id=os.getenv("aws_access_key_id"),
        aws_secret_access_key=os.getenv("aws_secret_access_key"),
    )
    try:
        response = client.get_object(Bucket=bucket_name, Key=cr_file_key)
        xl = pd.ExcelFile(BytesIO(response["Body"].read()))
        present = {str(name).strip() for name in xl.sheet_names}
    except Exception as exc:
        return {
            "file_found": False,
            "missing": list(REQUIRED_RAIL_CR_SHEETS),
            "error": str(exc),
        }
    return {
        "file_found": True,
        "missing": [name for name in REQUIRED_RAIL_CR_SHEETS if name not in present],
        "error": None,
    }


def missing_rail_cr_sheets(bucket_name, cr_file_key, s3_client=None):
    """
    Return names of required rail CR sheets that are missing from the workbook.
    Empty list means all required rail goal sheets are present.
    """
    return rail_cr_sheet_status(bucket_name, cr_file_key, s3_client)["missing"]


# --- Separate Saturday / Sunday goals (PROJECT_CONFIGS.SAT_SUN_GOALS) ----------------
# Only projects with the setting ON use any of this. Everyone else keeps the normal
# Weekday / Weekend tables exactly as before.
SAT_SUN_TABLE_PREFIXES = {"SAT": "sat_", "SUN": "sun_"}
SAT_SUN_SURVEY_DAY = {"SAT": "Saturday", "SUN": "Sunday"}


def sat_sun_goals_enabled(project_name) -> bool:
    """True when Edit Project Configs has 'Separate Saturday / Sunday goals' ON."""
    if not project_name or is_rail_project(project_name):
        return False
    cfg = PROJECTS.get(project_name) or {}
    return bool(cfg.get("sat_sun_goals"))


def _cr_day_code(value):
    """SAT / SUN from a CR DAY cell ('SAT', 'Sat', 'Saturday', ...); None otherwise."""
    text = str(value or "").strip().upper()
    if text.startswith("SAT"):
        return "SAT"
    if text.startswith("SUN"):
        return "SUN"
    return None


def _cr_day_column(cr_df):
    """Name of the CR's DAY column (case-insensitive), or None."""
    if cr_df is None or not hasattr(cr_df, "columns"):
        return None
    for col in cr_df.columns:
        if str(col).strip().upper() == "DAY":
            return col
    return None


def split_weekend_cr_by_day(cr_df):
    """{'SAT': rows, 'SUN': rows} from a weekend CR sheet with a DAY column (copies)."""
    day_col = _cr_day_column(cr_df)
    out = {}
    if day_col is None:
        return out
    codes = cr_df[day_col].apply(_cr_day_code)
    for day in SAT_SUN_TABLE_PREFIXES:
        out[day] = cr_df[codes == day].copy()
    return out


def combine_weekend_cr_days(cr_df):
    """
    One row per LS_NAME_CODE for the combined Weekend: Saturday + Sunday goals added.

    A route that runs on both days has the same code twice (one SAT row, one SUN row).
    Left as-is, the Weekend page lists it twice and a survey matches both rows.
    """
    day_col = _cr_day_column(cr_df)
    if day_col is None or "LS_NAME_CODE" not in cr_df.columns or cr_df.empty:
        return cr_df
    if not cr_df["LS_NAME_CODE"].duplicated().any():
        return cr_df
    goal_cols = [
        c for c in cr_df.columns
        if str(c).strip() in {"0", "1", "2", "3", "4", "5", "Direction Total", "LS_ROUTELEVEL", "ROUTE_TOTAL"}
    ]
    work = cr_df.copy()
    for c in goal_cols:
        work[c] = pd.to_numeric(work[c], errors="coerce")
    keyed = work[work["LS_NAME_CODE"].notna()]
    unkeyed = work[work["LS_NAME_CODE"].isna()]
    agg = {c: "first" for c in work.columns if c != "LS_NAME_CODE"}
    for c in goal_cols:
        agg[c] = lambda s: s.sum(min_count=1)
    combined = keyed.groupby("LS_NAME_CODE", sort=False, as_index=False).agg(agg)
    combined = combined[list(work.columns)]
    return pd.concat([combined, unkeyed], ignore_index=True)


def weekend_day_split_status(bucket_name, cr_file_key, s3_client=None):
    """
    Check the CR's WkEND-Overall sheet for a DAY column with SAT / SUN rows.
    Returns {"file_found", "has_day_column", "sat_rows", "sun_rows", "error"}.
    """
    status = {"file_found": False, "has_day_column": False, "sat_rows": 0, "sun_rows": 0, "error": None}
    if not bucket_name or not cr_file_key:
        status["error"] = "No S3 bucket or CR file name configured."
        return status
    client = s3_client or boto3.client(
        "s3",
        aws_access_key_id=os.getenv("aws_access_key_id"),
        aws_secret_access_key=os.getenv("aws_secret_access_key"),
    )
    try:
        body = client.get_object(Bucket=bucket_name, Key=cr_file_key)["Body"].read()
        overall = pd.read_excel(BytesIO(body), sheet_name="WkEND-Overall")
    except Exception as exc:
        status["error"] = str(exc)
        return status
    status["file_found"] = True
    day_col = _cr_day_column(overall)
    if day_col is None:
        return status
    status["has_day_column"] = True
    codes = overall[day_col].apply(_cr_day_code)
    status["sat_rows"] = int((codes == "SAT").sum())
    status["sun_rows"] = int((codes == "SUN").sum())
    return status


def _prefix_table_info(table_info, table_prefix):
    if not table_prefix:
        return table_info
    return {sheet: f"{table_prefix}{name}" for sheet, name in table_info.items()}


def sync_cr_goals_only(project, schema, table_prefix=None, force_rail_sheets=False, weekend_day=None):
    """
    Load CR goals into Snowflake when Pilot has no usable survey records.
    Does not change cleaning filters; only runs when the normal survey path
    would have nothing to process. Writes goal/comparison/time tables with
    Collect = 0 and leaves survey-derived reports empty.

    force_rail_sheets: read WkDAY-RAIL / RailTotal sheets even when the project
    name is not a RAIL sibling (used by Rail Station Goals on a bus project).
    """
    if project not in PROJECTS:
        raise KeyError(f"Project {project!r} is not in the Projects Configuration.")

    project_config = PROJECTS[project]
    bucket_name = os.getenv("bucket_name")
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("aws_access_key_id"),
        aws_secret_access_key=os.getenv("aws_secret_access_key"),
    )

    def read_excel_from_s3(bucket, file_key, sheet_name):
        try:
            response = s3_client.get_object(Bucket=bucket, Key=file_key)
            return pd.read_excel(BytesIO(response["Body"].read()), sheet_name=sheet_name)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") == "NoSuchKey":
                raise FileNotFoundError(
                    f"S3 file not found: bucket={bucket!r}, key={file_key!r}."
                ) from e
            raise

    print(f"CR goals-only sync for {project}: loading CR/details from S3...")
    detail_df_stops = read_excel_from_s3(
        bucket_name, project_config["files"]["details"], "STOPS"
    )
    detail_df_xfers = read_excel_from_s3(
        bucket_name, project_config["files"]["details"], "XFERS"
    )
    cr_file = project_config["files"]["cr"]

    use_rail_sheets = force_rail_sheets or is_rail_project(project)
    if use_rail_sheets:
        wkend_overall_df = read_excel_from_s3(bucket_name, cr_file, "WkEND-RAIL")
        wkend_route_df = read_excel_from_s3(bucket_name, cr_file, "WkEND-RailTotal")
        wkday_overall_df = read_excel_from_s3(bucket_name, cr_file, "WkDAY-RAIL")
        wkday_route_df = read_excel_from_s3(bucket_name, cr_file, "WkDAY-RailTotal")
    else:
        wkend_overall_df = read_excel_from_s3(bucket_name, cr_file, "WkEND-Overall")
        wkend_route_df = read_excel_from_s3(bucket_name, cr_file, "WkEND-RouteTotal")
        wkday_overall_df = read_excel_from_s3(bucket_name, cr_file, "WkDAY-Overall")
        wkday_route_df = read_excel_from_s3(bucket_name, cr_file, "WkDAY-RouteTotal")

    if wkend_overall_df is not None and "LS_NAME_CODE" in wkend_overall_df.columns:
        wkend_overall_df.dropna(subset=["LS_NAME_CODE"], inplace=True)
    if wkday_overall_df is not None and "LS_NAME_CODE" in wkday_overall_df.columns:
        wkday_overall_df.dropna(subset=["LS_NAME_CODE"], inplace=True)

    # Separate Saturday / Sunday goals (setting ON only; other projects skip this).
    if not use_rail_sheets and sat_sun_goals_enabled(project):
        if weekend_day:
            # One day's goals only (sat_ / sun_ tables).
            wkend_overall_df = split_weekend_cr_by_day(wkend_overall_df).get(
                weekend_day, wkend_overall_df.iloc[0:0].copy()
            )
            wkend_route_df = split_weekend_cr_by_day(wkend_route_df).get(weekend_day, wkend_route_df)
        else:
            # Combined Weekend: a route on both days becomes one row (SAT + SUN goals).
            wkend_overall_df = combine_weekend_cr_days(wkend_overall_df)
            wkend_route_df = combine_weekend_cr_days(wkend_route_df)

    # Empty survey frame with columns required by existing CR builders.
    time_col = "Time_ONCode"
    empty_survey = pd.DataFrame(
        columns=[
            "id",
            "ROUTE_SURVEYEDCode",
            "ROUTE_SURVEYED",
            time_col,
            "Time_ON",
            "Day",
            "DAY_TYPE",
            "LocalTime",
            "DATE_SUBMITTED",
            "ElvisStatus",
        ]
    )
    time_column = [time_col]
    weekday_df = empty_survey.copy()
    weekend_df = empty_survey.copy()

    time_period_config = get_time_period_config(project)
    known_hardcoded = {
        "KCATA", "ACTRANSIT", "SALEM", "LACMTA_FEEDER", "KCATA RAIL", "TUCSON", "TUCSON RAIL"
    }
    if (not time_period_config or not time_period_config.get("periods")) and project not in known_hardcoded:
        raise ValueError(
            f"No time period config for {project}. "
            "Add PROJECT_TIME_PERIODS in APP_CONFIG, then retry Sync."
        )

    wkend_time_value_df = create_time_value_df_with_display(
        wkend_overall_df, weekend_df, time_column, project, time_period_config
    )
    wkday_time_value_df = create_time_value_df_with_display(
        wkday_overall_df, weekday_df, time_column, project, time_period_config
    )
    wkend_route_direction_df = create_route_direction_level_df(
        wkend_overall_df, weekend_df, time_column, project, time_period_config
    )
    wkday_route_direction_df = create_route_direction_level_df(
        wkday_overall_df, weekday_df, time_column, project, time_period_config
    )
    wkday_route_level = create_route_level_df(
        wkday_overall_df, wkday_route_df, weekday_df, time_column, project, time_period_config
    )
    wkend_route_level = create_route_level_df(
        wkend_overall_df, wkend_route_df, weekend_df, time_column, project, time_period_config
    )
    wkday_comparison_df = copy.deepcopy(wkday_route_level)
    wkend_comparison_df = copy.deepcopy(wkend_route_level)

    if not wkday_comparison_df.empty:
        for index, row in wkday_comparison_df.iterrows():
            wkday_comparison_df.loc[index, "Total_DIFFERENCE"] = math.ceil(
                max(0, (row["CR_Total"] - row["DB_Total"]))
            )
    elif "Total_DIFFERENCE" not in wkday_comparison_df.columns:
        wkday_comparison_df["Total_DIFFERENCE"] = 0

    if not wkend_comparison_df.empty:
        for index, row in wkend_comparison_df.iterrows():
            wkend_comparison_df.loc[index, "Total_DIFFERENCE"] = math.ceil(
                max(0, (row["CR_Total"] - row["DB_Total"]))
            )
    elif "Total_DIFFERENCE" not in wkend_comparison_df.columns:
        wkend_comparison_df["Total_DIFFERENCE"] = 0

    rename_dict = get_time_period_rename_dict(project)
    if rename_dict:
        wkday_comparison_df.rename(
            columns={
                **rename_dict,
                "CR_Overall_Goal": "Route Level Goal",
                "DB_Total": "# of Surveys",
                "Overall_Goal_DIFFERENCE": "Remaining",
            },
            inplace=True,
        )
        wkend_comparison_df.rename(
            columns={
                **rename_dict,
                "CR_Overall_Goal": "Route Level Goal",
                "DB_Total": "# of Surveys",
                "Overall_Goal_DIFFERENCE": "Remaining",
            },
            inplace=True,
        )
        wkday_route_direction_df.rename(columns=rename_dict, inplace=True)
        wkend_route_direction_df.rename(columns=rename_dict, inplace=True)

    def sanitize_route_lookup(route_df):
        if route_df is None or route_df.empty:
            return pd.DataFrame(columns=["ETC_ROUTE_ID", "ETC_ROUTE_NAME"])
        required_cols = {"ETC_ROUTE_ID", "ETC_ROUTE_NAME"}
        if not required_cols.issubset(route_df.columns):
            return pd.DataFrame(columns=["ETC_ROUTE_ID", "ETC_ROUTE_NAME"])
        sanitized_df = route_df[["ETC_ROUTE_ID", "ETC_ROUTE_NAME"]].drop_duplicates().copy()
        sanitized_df["ETC_ROUTE_ID"] = sanitized_df["ETC_ROUTE_ID"].astype(str).str.strip()
        sanitized_df["ETC_ROUTE_NAME"] = sanitized_df["ETC_ROUTE_NAME"].astype(str).str.strip()
        return sanitized_df[
            sanitized_df["ETC_ROUTE_ID"].ne("")
            & sanitized_df["ETC_ROUTE_ID"].ne("nan")
            & sanitized_df["ETC_ROUTE_NAME"].ne("")
            & sanitized_df["ETC_ROUTE_NAME"].ne("nan")
        ]

    route_lookup = pd.concat(
        [sanitize_route_lookup(detail_df_xfers), sanitize_route_lookup(detail_df_stops)],
        ignore_index=True,
    ).drop_duplicates(subset=["ETC_ROUTE_ID"], keep="first")

    def normalize_route_code(route_code):
        code = str(route_code).strip()
        if not code or code.lower() in {"nan", "none"}:
            return ""
        parts = code.split("_")
        if len(parts) > 1 and parts[-1] in {"00", "01", "02", "03"}:
            return "_".join(parts[:-1]).strip()
        return code

    route_name_map_exact = (
        route_lookup.drop_duplicates(subset=["ETC_ROUTE_ID"])
        .set_index("ETC_ROUTE_ID")["ETC_ROUTE_NAME"]
        .to_dict()
    )
    route_lookup = route_lookup.copy()
    route_lookup["BASE_ROUTE_ID"] = route_lookup["ETC_ROUTE_ID"].apply(normalize_route_code)
    route_name_map_base = (
        route_lookup[route_lookup["BASE_ROUTE_ID"].ne("")]
        .drop_duplicates(subset=["BASE_ROUTE_ID"])
        .set_index("BASE_ROUTE_ID")["ETC_ROUTE_NAME"]
        .to_dict()
    )

    def add_route_names(df_in):
        df_out = df_in.copy()
        if "ROUTE_SURVEYEDCode" not in df_out.columns:
            return df_out
        # Preserve station-level names already set (RailTotal SINGLE ENTRY STATION).
        preset = None
        if "ROUTE_SURVEYED" in df_out.columns:
            s = df_out["ROUTE_SURVEYED"].astype(str).str.strip()
            preset = s.where(~s.isin(["", "nan", "None", "none"]) & df_out["ROUTE_SURVEYED"].notna())
        df_out["ROUTE_SURVEYEDCode"] = df_out["ROUTE_SURVEYEDCode"].astype(str).str.strip()
        df_out["ROUTE_SURVEYED"] = df_out["ROUTE_SURVEYEDCode"].map(route_name_map_exact)
        missing_mask = df_out["ROUTE_SURVEYED"].isna()
        if missing_mask.any():
            base_codes = df_out.loc[missing_mask, "ROUTE_SURVEYEDCode"].apply(normalize_route_code)
            df_out.loc[missing_mask, "ROUTE_SURVEYED"] = base_codes.map(route_name_map_base)
        df_out["ROUTE_SURVEYED"] = df_out["ROUTE_SURVEYED"].fillna(
            "Unknown Route (" + df_out["ROUTE_SURVEYEDCode"] + ")"
        )
        if preset is not None:
            df_out["ROUTE_SURVEYED"] = preset.combine_first(df_out["ROUTE_SURVEYED"])
        return df_out

    wkday_comparison_df = apply_cr_sort(add_route_names(wkday_comparison_df))
    wkend_comparison_df = apply_cr_sort(add_route_names(wkend_comparison_df))
    wkday_route_direction_df = apply_cr_sort(add_route_names(wkday_route_direction_df))
    wkend_route_direction_df = apply_cr_sort(add_route_names(wkend_route_direction_df))

    from zoneinfo import ZoneInfo
    import datetime as _dt

    last_sync_time = _dt.datetime.now(ZoneInfo("America/Chicago"))
    latest_date_df = pd.DataFrame(
        {"Latest_Survey_Date": [pd.NaT], "Last_Sync_Date": [last_sync_time]}
    )

    drop_cols = ["CR_Total", "Total_DIFFERENCE"]
    weekday_raw_df = empty_survey.copy()
    weekend_raw_df = empty_survey.copy()

    wkday_dir_out = wkday_route_direction_df.drop(
        columns=[c for c in drop_cols if c in wkday_route_direction_df.columns]
    )
    wkend_dir_out = wkend_route_direction_df.drop(
        columns=[c for c in drop_cols if c in wkend_route_direction_df.columns]
    )

    dataframes = {
        "WkDAY Route DIR Comparison": wkday_dir_out,
        "WkEND Route DIR Comparison": wkend_dir_out,
        "WkDAY Route Comparison": wkday_comparison_df.drop(
            columns=[c for c in drop_cols if c in wkday_comparison_df.columns]
        ),
        "WkEND Route Comparison": wkend_comparison_df.drop(
            columns=[c for c in drop_cols if c in wkend_comparison_df.columns]
        ),
        "WkDAY Time Data": wkday_time_value_df,
        "WkEND Time Data": wkend_time_value_df,
        "WkDAY RAW DATA": weekday_raw_df,
        "WkEND RAW DATA": weekend_raw_df,
        "LAST SURVEY DATE": latest_date_df,
    }
    table_info = {
        "WkDAY RAW DATA": "wkday_raw",
        "WkEND RAW DATA": "wkend_raw",
        "WkDAY Route Comparison": "wkday_comparison",
        "WkEND Route Comparison": "wkend_comparison",
        "WkDAY Route DIR Comparison": "wkday_dir_comparison",
        "WkEND Route DIR Comparison": "wkend_dir_comparison",
        "WkDAY Time Data": "wkday_time_data",
        "WkEND Time Data": "wkend_time_data",
        "LAST SURVEY DATE": "last_survey_date",
    }

    # Rail projects (and embedded rail goals) also expose station-wise pages.
    if use_rail_sheets:
        dataframes["WkDAY Stationwise Comparison"] = wkday_dir_out.copy()
        dataframes["WkEND Stationwise Comparison"] = wkend_dir_out.copy()
        table_info["WkDAY Stationwise Comparison"] = "wkday_stationwise_comparison"
        table_info["WkEND Stationwise Comparison"] = "wkend_stationwise_comparison"

    if weekend_day:
        # Saturday / Sunday pass: only that day's weekend tables (sat_ / sun_ prefix).
        keep = {"WkEND Route DIR Comparison", "WkEND Route Comparison", "WkEND Time Data"}
        table_info = {k: v for k, v in table_info.items() if k in keep}

    dtype_mapping = {
        "object": "VARCHAR",
        "int64": "INTEGER",
        "float64": "FLOAT",
        "datetime64[ns]": "TIMESTAMP",
        "bool": "BOOLEAN",
    }
    conn = create_snowflake_connection(schema)
    cur = conn.cursor()
    try:
        # Ensure session schema is set (new schemas can fail DROP/CREATE otherwise).
        try:
            cur.execute(f'USE SCHEMA "{schema}"')
        except Exception:
            cur.execute(f"USE SCHEMA {schema}")
        table_info = _prefix_table_info(table_info, table_prefix)
        for sheet_name, table_name in table_info.items():
            df_out = dataframes.get(sheet_name)
            if df_out is None or len(df_out.columns) == 0:
                print(f"Skipping {sheet_name}: no columns")
                continue
            df_out = df_out.loc[:, ~df_out.columns.duplicated()].copy()
            df_out.columns = df_out.columns.astype(str)
            cur.execute(f"DROP TABLE IF EXISTS {table_name};")
            create_table_sql = f"CREATE TABLE {table_name} (\n"
            for column, dtype in df_out.dtypes.items():
                snowflake_dtype = dtype_mapping.get(str(dtype), "VARCHAR")
                create_table_sql += f'  "{column}" {snowflake_dtype},\n'
            create_table_sql = create_table_sql.rstrip(",\n") + "\n);"
            cur.execute(create_table_sql)
            if not df_out.empty:
                write_pandas(conn, df_out, table_name=table_name.upper())
            print(f"CR goals-only wrote {table_name}: {len(df_out)} rows")
    finally:
        cur.close()
        conn.close()

    print(f"CR goals-only sync complete for {project}")
    return "CR_GOALS_ONLY"


def fetch_and_process_data(project, schema, table_prefix=None, source_frames=None):
    agency = st.session_state.get("selected_agency", None)
    # in some Compeletion Report LSNAMECODE is splited in some it is not so have to check that
    def edit_ls_code_column(x):
        value=x.split('_')
        if len(value)>3:
            route_value="_".join(value[:-1])
        else:
            route_value="_".join(value)
        return route_value

    # for generated file version
    version=2
    project_name=project
    today_date = date.today()
    today_date=''.join(str(today_date).split('-'))

    if project not in PROJECTS:
        known = ", ".join(sorted(PROJECTS.keys())) if PROJECTS else "(none)"
        raise KeyError(
            f"Project {project!r} is not in the Projects Configuration. "
            f"Add it in Snowflake (APP_CONFIG.PROJECT_CONFIGS with IS_ACTIVE = TRUE) or choose a configured project. "
            f"Configured projects: {known}"
        )
    project_config = PROJECTS[project]
    
    # -----------------------
    # Initialize S3 client for file reading
    # -----------------------
    bucket_name = os.getenv('bucket_name')
    s3_client = boto3.client(
        's3',
        aws_access_key_id=os.getenv('aws_access_key_id'),
        aws_secret_access_key=os.getenv('aws_secret_access_key')
    )

    # Function to read an Excel file from S3 into a DataFrame
    def read_excel_from_s3(bucket_name, file_key, sheet_name):
        try:
            response = s3_client.get_object(Bucket=bucket_name, Key=file_key)
            excel_data = response['Body'].read()
            return pd.read_excel(BytesIO(excel_data), sheet_name=sheet_name)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") == "NoSuchKey":
                raise FileNotFoundError(
                    f"S3 file not found: bucket={bucket_name!r}, key={file_key!r}. "
                    "Upload the file to S3 or fix the project file configuration (e.g. Projects Configuration page)."
                ) from e
            raise


    # Fetch data from both databases only once
    elvis_config = project_config['databases']["elvis"]
    table_name = elvis_config['table']
    database_name = elvis_config["database"]

    main_config = project_config['databases'].get("main", None)
    main_table_name = main_config["table"] if main_config else None
    main_database_name = main_config["database"] if main_config else None
    
    # -----------------------
    # Fetch fresh data every run (do NOT store raw data in session).
    # A CATS rail pass receives the frames the bus pass just downloaded.
    # -----------------------
    cats_source_frames = None
    if source_frames is not None:
        print(f"CATS combined sync for {project}: using the surveys already loaded. MySQL stays closed.")
        df = None if source_frames.get("elvis") is None else source_frames["elvis"].copy()
        df1 = None if source_frames.get("main") is None else source_frames["main"].copy()
    else:
        df = None
        df1 = None
        same_mysql = (
            main_config
            and main_database_name == database_name
            and embedded_rail_enabled(project)
        )
        if same_mysql:
            loaded = fetch_mysql_tables(database_name, [table_name, main_table_name])
            if loaded:
                df, df1 = loaded
            else:
                st.error("Failed to load CATS survey data.")
        else:
            csv_buffer = fetch_data(database_name, table_name)
            if csv_buffer:
                df = pd.read_csv(csv_buffer)
            else:
                st.error("Failed to load elvis data.")
                df = None

            df1 = None
            if main_config:
                main_csv_buffer = fetch_data(main_database_name, main_table_name)
                if main_csv_buffer:
                    df1 = pd.read_csv(main_csv_buffer)
                else:
                    st.error("Failed to load main data.")
        cats_source_frames = {
            "elvis": None if df is None else df.copy(),
            "main": None if df1 is None else df1.copy(),
        }

    # -----------------------
    # Step 1: Merge df and df1
    # -----------------------
    merged_df = None
    if df is not None and df1 is not None:
        # Align columns between df1 and df before merging
        column_mapping = {}
        for df1_col in df1.columns:
            cleaned_df1_col = clean_string(df1_col)
            for df_col in df.columns:
                if cleaned_df1_col == clean_string(df_col):
                    column_mapping[df1_col] = df_col
                    break
        
        df1 = df1.rename(columns=column_mapping)
        
        # Merge logic
        df3 = df.copy()  # Keep original df copy as df3
        missing_ids = set(df1['id']) - set(df['id'])
        df1_new = df1[df1['id'].isin(missing_ids)]
        merged_df = pd.concat([df, df1_new], ignore_index=True)
        merged_df.drop_duplicates(subset=['id'], inplace=True)
        merged_df = merged_df.sort_values('id').reset_index(drop=True)
        print("Data merged successfully!")

    # -----------------------
    # Step 2: Apply header mapping to merged dataframe
    # -----------------------
    dropped_first_record = None
    race_label_map = None  # Initialize race_label_map outside the if block
    # if merged_df is not None and project in ["KCATA", "KCATA RAIL", "ACTRANSIT", "SALEM", "LACMTA_FEEDER"]:
    if merged_df is not None:
        merged_df.columns = merged_df.columns.str.strip()
        merged_df = merged_df.rename(columns=KCATA_HEADER_MAPPING)
        merged_df = collapse_duplicate_columns(merged_df, "merged elvis/baby_elvis data")
        if not merged_df.empty:
            dropped_first_record = merged_df.iloc[0].to_dict()
            print("⚠️ Dropping first record (Index 0):")
            race_label_map = extract_race_labels_from_header(dropped_first_record)
            print("race_label_map = ", race_label_map)

        # Remove first row if it exists (as in original code)
        merged_df = merged_df.drop(index=0).reset_index(drop=True)

    # -----------------------
    # Step 3: Create baby_elvis_df for refusal analysis (NO CLEANING)
    # -----------------------
    # This should be the merged data BEFORE any cleaning/filtering
    baby_elvis_df = merged_df.copy() if merged_df is not None else None
    
    # Apply header mapping to baby_elvis_df if needed (but NO cleaning)
    # if baby_elvis_df is not None and project in ["KCATA", "KCATA RAIL", "ACTRANSIT", "SALEM", "LACMTA_FEEDER"]:
    if baby_elvis_df is not None:
        baby_elvis_df.columns = baby_elvis_df.columns.str.strip()
        baby_elvis_df = baby_elvis_df.rename(columns=KCATA_HEADER_MAPPING)
        baby_elvis_df = collapse_duplicate_columns(baby_elvis_df, "baby_elvis refusal data")
        baby_elvis_df = normalize_survey_columns_for_reports(baby_elvis_df)
        # baby_elvis_df = baby_elvis_df.drop(index=0).reset_index(drop=True)

    # -----------------------
    # Step 4: Process and clean df for main analysis
    # -----------------------
    # df will be the cleaned version for main analysis
    df = merged_df.copy() if merged_df is not None else None
    
    if df is not None:
        # Get required column names
        time_value_code_check = ['have5minforsurvecode']
        route_surveyed_code_check = ['routesurveyedcode']
        elvis_status_column_check = ['elvisstatus']
        time_column_check = ['timeoncode']
        time_period_column_check = ['timeon']
        
        route_surveyed_code = check_all_characters_present(df, route_surveyed_code_check)
        time_value_code_df = check_all_characters_present(df, time_value_code_check)
        elvis_status_column = check_all_characters_present(df, elvis_status_column_check)
        time_column_df = check_all_characters_present(df, time_column_check)
        time_period_column_df = check_all_characters_present(df, time_period_column_check)

        # ---- Defensive normalization (CRITICAL) ----
        time_col = time_value_code_df[0]
        df[time_col] = (
            df[time_col]
            .astype(str)
            .str.strip()
            .str.replace('.0', '', regex=False)
        )
        
        # Apply filters and cleaning (SAME AS YOUR ORIGINAL CODE)
        df[time_value_code_df[0]] = df[time_value_code_df[0]].astype(str)
        # ---- Apply required filters ----
        df = df[df[time_col] == '1']
        df = df[df['INTERV_INIT'] != '999']
        
        if elvis_status_column:
            df = df[df[elvis_status_column[0]].str.lower() != 'delete']
        
        df.drop_duplicates(subset='id', inplace=True)
        print("df length after cleaning:", len(df))
        if len(df) == 0:
            # No usable Pilot surveys — still load CR goals (Collect = 0).
            # Filters/logic above are unchanged; this only replaces the hard stop.
            sync_cr_goals_only(project, schema, table_prefix=table_prefix)
            if not table_prefix and embedded_rail_enabled(project):
                partner = cats_rail_partner(project)
                if partner:
                    sync_cr_goals_only(
                        partner, schema, table_prefix=CATS_RAIL_TABLE_PREFIX
                    )
                elif rail_station_goals_enabled(project):
                    sync_cr_goals_only(
                        project,
                        schema,
                        table_prefix=CATS_RAIL_TABLE_PREFIX,
                        force_rail_sheets=True,
                    )
            if not table_prefix and sat_sun_goals_enabled(project):
                for _day, _day_prefix in SAT_SUN_TABLE_PREFIXES.items():
                    sync_cr_goals_only(project, schema, table_prefix=_day_prefix, weekend_day=_day)
            return "CR_GOALS_ONLY"
        # Rename route surveyed column
        if route_surveyed_code:
            df.rename(columns={route_surveyed_code[0]: 'ROUTE_SURVEYEDCode'}, inplace=True)
        
        df = normalize_survey_columns_for_reports(df)
        # Fill missing Time_ONCode values from original df1
        if time_column_df and df1 is not None:
            time_column_df1 = check_all_characters_present(df1, ['timeoncode'])
            if time_column_df1:
                mask = df[time_column_df[0]].isna() | (df[time_column_df[0]].str.strip() == '')
                time_mapping = dict(zip(df1['id'], df1[time_column_df1[0]]))
                df.loc[mask, time_column_df[0]] = df.loc[mask, 'id'].map(time_mapping)

    
    df, baby_elvis_df = apply_lacmta_agency_filter(
        df,
        project,
        agency,
        bucket_name,
        project_config,
        baby_elvis_df
    )

    # -----------------------
    # Step 5: Create other required variables
    # -----------------------
    # baby_elvis_df_merged - cleaned merged dataframe (same as df)
    baby_elvis_df_merged = df.copy() if df is not None else None
    
    # elvis_df - copy of cleaned dataframe (for backward compatibility)
    elvis_df = df.copy() if df is not None else None
    print("elvis_df length:", len(elvis_df) if elvis_df is not None else "elvis_df is None")

    # Also keep time_column_df, time_period_column_df variables available
    # These were already created in Step 4
    
    # For df1 time columns (if needed later)
    time_column_df1 = None
    time_period_column_df1 = None
    if df1 is not None:
        time_column_df1 = check_all_characters_present(df1, ['timeoncode'])
        time_period_column_df1 = check_all_characters_present(df1, ['timeon'])

    # -----------------------
    # Display success
    # -----------------------
    if baby_elvis_df_merged is not None and source_frames is None:
        st.success(f"Collected {len(baby_elvis_df_merged)} records from baby_elvis and elvis 📊 … now normalizing, cleaning, and reshaping the dataset ⏳💪")


    # Now ALL your original variables are available:
    # df, df1, elvis_df, baby_elvis_df, baby_elvis_df_merged
    # time_column_df, time_period_column_df, time_column_df1, time_period_column_df1
    # And all other variables you had in your original code

    if project=='KCATA':
        ke_df = read_excel_from_s3(bucket_name,project_config["files"]["kingelvis"], 'Elvis_Review')

        detail_df_stops = read_excel_from_s3(bucket_name,project_config["files"]["details"], 'STOPS')
        detail_df_xfers = read_excel_from_s3(bucket_name, project_config["files"]["details"], 'XFERS')

        wkend_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkEND-Overall')
        wkend_route_df = read_excel_from_s3(bucket_name,project_config["files"]["cr"], 'WkEND-RouteTotal')

        wkday_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-Overall')
        wkday_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-RouteTotal')

        print("Files read for KCATA")
        
    elif project=='ACTRANSIT':
        ke_df = read_excel_from_s3(bucket_name,project_config["files"]["kingelvis"], 'Elvis_Review')

        detail_df_stops = read_excel_from_s3(bucket_name,project_config["files"]["details"], 'STOPS')
        stops_df = detail_df_stops.copy()
        detail_df_xfers = read_excel_from_s3(bucket_name, project_config["files"]["details"], 'XFERS')

        wkend_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkEND-Overall')
        wkend_route_df = read_excel_from_s3(bucket_name,project_config["files"]["cr"], 'WkEND-RouteTotal')

        wkday_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-Overall')
        wkday_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-RouteTotal')

        print("Files read for ACTRANSIT from S3")

    elif project=='SALEM':
        ke_df = read_excel_from_s3(bucket_name,project_config["files"]["kingelvis"], 'Elvis_Review')

        detail_df_stops = read_excel_from_s3(bucket_name,project_config["files"]["details"], 'STOPS')
        stops_df = detail_df_stops.copy()
        detail_df_xfers = read_excel_from_s3(bucket_name, project_config["files"]["details"], 'XFERS')

        wkend_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkEND-Overall')
        wkend_route_df = read_excel_from_s3(bucket_name,project_config["files"]["cr"], 'WkEND-RouteTotal')

        wkday_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-Overall')
        wkday_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-RouteTotal')

        print("Files read for SALEM from S3")

    elif project=='LACMTA_FEEDER':
        ke_df = read_excel_from_s3(bucket_name,project_config["files"]["kingelvis"], 'Elvis_Review')

        detail_df_stops = read_excel_from_s3(bucket_name,project_config["files"]["details"], 'STOPS')
        stops_df = detail_df_stops.copy()
        detail_df_xfers = read_excel_from_s3(bucket_name, project_config["files"]["details"], 'XFERS')

        wkend_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkEND-Overall')
        wkend_route_df = read_excel_from_s3(bucket_name,project_config["files"]["cr"], 'WkEND-RouteTotal')

        wkday_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-Overall')
        wkday_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-RouteTotal')

        print("Files read for SALEM from S3")

    elif project=='KCATA RAIL':
        ke_df = read_excel_from_s3(bucket_name,project_config["files"]["kingelvis"], 'Elvis_Review')

        detail_df_stops = read_excel_from_s3(bucket_name,project_config["files"]["details"], 'STOPS')
        detail_df_xfers = read_excel_from_s3(bucket_name, project_config["files"]["details"], 'XFERS')

        wkend_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkEND-RAIL')
        wkend_route_df = read_excel_from_s3(bucket_name,project_config["files"]["cr"], 'WkEND-RailTotal')

        wkday_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-RAIL')
        wkday_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-RailTotal')

        print("Files read for KCATA RAIL")
        ke_df['1st Cleaner'] = ke_df['1st Cleaner'].astype(str)
        ke_df['INTERV_INIT'] = ke_df['INTERV_INIT'].astype(str)
        ke_df=ke_df[ke_df['INTERV_INIT']!='999']
        # ke_df=ke_df[ke_df['INTERV_INIT']!=999]
        ke_df=ke_df[ke_df['1st Cleaner']!='No 5 MIN']
        ke_df=ke_df[ke_df['1st Cleaner']!='Test']
        ke_df=ke_df[ke_df['1st Cleaner']!='Test/No 5 MIN']
        ke_df=ke_df[ke_df['Final_Usage'].str.lower()=='use']
        df['ROUTE_SURVEYEDCode'] = df['ROUTE_SURVEYEDCode'].apply(lambda x: '_'.join([str(x).split('_')[0], '1'] + str(x).split('_')[2:]))
        df=pd.merge(df,ke_df['id'],on='id',how='inner')


        df['ROUTE_SURVEYEDCode_Splited']=df['ROUTE_SURVEYEDCode'].apply(lambda x:('_').join(str(x).split('_')[:-1]) )
        stop_on_clntid=['stoponclntid']
        stop_on_clntid=check_all_characters_present(df,stop_on_clntid)
        df['STATION_ID_SPLITTED']=df[stop_on_clntid[0]].apply(lambda x:str(x).split('_')[-1])


        wkend_overall_df['STATION_ID_SPLITTED']=wkend_overall_df['STATION_ID'].apply(lambda x: str(x).split('_')[-1])
        wkday_overall_df['STATION_ID_SPLITTED']=wkday_overall_df['STATION_ID'].apply(lambda x: str(x).split('_')[-1])

        wkday_route_df['ROUTE_TOTAL'] = pd.to_numeric(wkday_route_df['ROUTE_TOTAL'], errors='coerce')
        wkday_route_df['ROUTE_TOTAL'].fillna(0, inplace=True)
        wkend_route_df['ROUTE_TOTAL'] = pd.to_numeric(wkend_route_df['ROUTE_TOTAL'], errors='coerce')
        wkend_route_df['ROUTE_TOTAL'].fillna(0, inplace=True)

        wkday_route_df['ROUTE_TOTAL'] = wkday_route_df['ROUTE_TOTAL'].apply(round_cr_goal)
        wkend_route_df['ROUTE_TOTAL'] = wkend_route_df['ROUTE_TOTAL'].apply(round_cr_goal)

        wkday_overall_df[[0,1,2,3,4,5]]=wkday_overall_df[[0,1,2,3,4,5]].fillna(0)
        wkend_overall_df[[0,1,2,3,4,5]]=wkend_overall_df[[0,1,2,3,4,5]].fillna(0)

    elif is_rail_project(project):
        # Generic rail/Skyline projects (e.g. Oahu_Honolulu RAIL): use RAIL CR sheets.
        ke_df = read_excel_from_s3(bucket_name, project_config["files"]["kingelvis"], "Elvis_Review")
        detail_df_stops = read_excel_from_s3(bucket_name, project_config["files"]["details"], "STOPS")
        stops_df = detail_df_stops.copy()
        detail_df_xfers = read_excel_from_s3(bucket_name, project_config["files"]["details"], "XFERS")
        wkend_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], "WkEND-RAIL")
        wkend_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], "WkEND-RailTotal")
        wkday_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], "WkDAY-RAIL")
        wkday_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], "WkDAY-RailTotal")
        print(f"Files read for rail project {project} from S3")
        if "STATION_ID" in wkday_overall_df.columns:
            wkday_overall_df["STATION_ID_SPLITTED"] = wkday_overall_df["STATION_ID"].apply(
                lambda x: str(x).split("_")[-1]
            )
        if "STATION_ID" in wkend_overall_df.columns:
            wkend_overall_df["STATION_ID_SPLITTED"] = wkend_overall_df["STATION_ID"].apply(
                lambda x: str(x).split("_")[-1]
            )

    else:
        ke_df = read_excel_from_s3(bucket_name,project_config["files"]["kingelvis"], 'Elvis_Review')

        detail_df_stops = read_excel_from_s3(bucket_name,project_config["files"]["details"], 'STOPS')
        stops_df = detail_df_stops.copy()
        detail_df_xfers = read_excel_from_s3(bucket_name, project_config["files"]["details"], 'XFERS')

        wkend_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkEND-Overall')
        wkend_route_df = read_excel_from_s3(bucket_name,project_config["files"]["cr"], 'WkEND-RouteTotal')

        wkday_overall_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-Overall')
        wkday_route_df = read_excel_from_s3(bucket_name, project_config["files"]["cr"], 'WkDAY-RouteTotal')
    print("Filtered df data =", len(df))

    # Safe Final_Usage filtering
    fu = ke_df['Final_Usage'].astype(str).str.strip().str.lower()

    # Get IDs to EXCLUDE (Remove or No Data)
    exclude_ids = ke_df[
        fu.isin(['remove', 'no data'])
    ]['elvis_id' if 'elvis_id' in ke_df.columns else 'id'].unique()
    
        # Get IDs to INCLUDE (everything except Remove/No Data)
        # This includes: Use, Empty, and any other values
    include_ids = ke_df[
        ~fu.isin(['remove', 'no data'])
    ]['elvis_id' if 'elvis_id' in ke_df.columns else 'id'].unique()
        
    print(f"KingElvis - Excluding {len(exclude_ids)} records (Remove/No Data)")
    print(f"KingElvis - Including {len(include_ids)} records (everything else)")
    print(f"Total unique IDs in kingelvis: {len(ke_df)}")

    # Apply kingelvis filter to ALL records
    if ke_df is not None and df is not None:
        # Method 1: Exclude Remove/No Data IDs
        df = df[~df['id'].isin(exclude_ids)]
    
        # OR Method 2: Include all except Remove/No Data (same result)
        # df = df[df['id'].isin(include_ids)]
    
    print(f"After KingElvis filter (exclude Remove/No Data): {len(df)} records")

    # Per-project route/stop/transfer prefix convert (e.g. Honolulu BUS_2_ -> BUS_1_,
    # IndyGo IND_2_ -> IND_4_). Loaded from APP_CONFIG.PROJECT_ROUTE_PREFIX_MAP.
    # Run before filtered copies / stop matching so all downstream joins use remapped IDs.
    try:
        from route_prefix_remap import (
            apply_route_prefix_conversions,
            load_route_prefix_map_from_db,
        )
        _prefix_pairs = load_route_prefix_map_from_db(
            project,
            connect_fn=create_snowflake_connection,
            app_config_schema=APP_CONFIG_SCHEMA,
        )
        if _prefix_pairs:
            df, _ = apply_route_prefix_conversions(
                df, _prefix_pairs, context=f"OD sync {project}"
            )
            if baby_elvis_df is not None:
                baby_elvis_df, _ = apply_route_prefix_conversions(
                    baby_elvis_df, _prefix_pairs, context=f"OD baby_elvis {project}"
                )
    except Exception as _prefix_exc:
        print(f"Route prefix convert skipped for {project}: {_prefix_exc}")

    # Alert when survey route codes are still unknown after remaps (notification only).
    try:
        if bucket_name and df is not None and "ROUTE_SURVEYEDCode" in df.columns:
            from authentication.auth import evaluate_and_send_route_code_alerts

            _known_ids = []
            if detail_df_stops is not None and "ETC_ROUTE_ID" in detail_df_stops.columns:
                _known_ids.extend(detail_df_stops["ETC_ROUTE_ID"].tolist())
            if (
                "detail_df_xfers" in locals()
                and detail_df_xfers is not None
                and "ETC_ROUTE_ID" in detail_df_xfers.columns
            ):
                _known_ids.extend(detail_df_xfers["ETC_ROUTE_ID"].tolist())
            evaluate_and_send_route_code_alerts(
                bucket_name,
                project_name,
                df["ROUTE_SURVEYEDCode"],
                _known_ids,
            )
    except Exception as _route_alert_exc:
        print(f"Route code alert skipped (non-fatal): {_route_alert_exc}")

    baby_elvis_merged_df_filtered = df.copy()
    stop_on_lat_lon_columns_check=['stoponlat','stoponlong']
    stop_off_lat_lon_columns_check=['stopofflat','stopofflong']
    stop_on_lat_lon_columns=check_all_characters_present(df,stop_on_lat_lon_columns_check)
    stop_off_lat_lon_columns=check_all_characters_present(df,stop_off_lat_lon_columns_check)
    stop_off_lat_lon_columns.sort()
    stop_on_lat_lon_columns.sort()

    origin_address_lat_column=['originaddresslat']
    origin_address_long_column=['originaddresslong']
    origin_address_lat=check_all_characters_present(df,origin_address_lat_column)
    origin_address_long=check_all_characters_present(df,origin_address_long_column)

    route_surveyed_column_check=['routesurveyedcode']
    route_surveyed_column=check_all_characters_present(df,route_surveyed_column_check)

    df['ROUTE_SURVEYEDCode_SPLITED']=df['ROUTE_SURVEYEDCode'].apply(lambda x : '_'.join(str(x).split('_')[0:-1]))
    # df[['ROUTE_SURVEYEDCode_SPLITED']]

    detail_df_stops['ETC_ROUTE_ID_SPLITED']=detail_df_stops['ETC_ROUTE_ID'].apply(lambda x : '_'.join(str(x).split('_')[0:-1]))
    # detail_df_stops[['ETC_ROUTE_ID_SPLITED']].head(2)



    detail_df_stops['ETC_STOP_DIRECTION']=detail_df_stops['ETC_STOP_ID'].apply(lambda x : str(x).split('_')[-2])
    # detail_df_stops[['ETC_STOP_DIRECTION']].head(2)
    import time
    # Start the timer
    start_time = time.time()
    # Ensure stop-seq columns exist even if every row skips matching (avoids KeyError).
    for _stop_col in (
        "STOP_ON_ADDR_NEW",
        "STOP_ON_SEQ",
        "STOP_ON_CLINTID_NEW",
        "STOP_ON_LAT_NEW",
        "STOP_ON_LONG_NEW",
        "STOP_OFF_ADDRESS_NEW",
        "STOP_OFF_SEQ",
        "STOP_OFF_CLINTID_NEW",
        "STOP_OFF_LAT_NEW",
        "STOP_OFF_LONG_NEW",
    ):
        if _stop_col not in df.columns:
            df[_stop_col] = np.nan

    def nearest_stop_row(distances, frame):
        """Positional nearest row. None when distance could not be computed."""
        if distances is None or frame is None or frame.empty:
            return None
        arr = np.asarray(distances, dtype=float)
        if arr.size == 0 or np.all(np.isnan(arr)):
            return None
        return frame.iloc[int(np.nanargmin(arr))]

    # -------------------------------------------------------------
    # ✅ STOP_ON: Assign nearest stop for each survey point (MATCHING OLD CODE)
    # -------------------------------------------------------------
    for i, row in df.iterrows():
        route_code = row['ROUTE_SURVEYEDCode']
        
        # Check if route exists in detail_df_stops (same as old code validation)
        if route_code not in detail_df_stops['ETC_ROUTE_ID'].values:
            continue

        stop_on_lat = row[stop_on_lat_lon_columns[0]]
        stop_on_long = row[stop_on_lat_lon_columns[1]]
        
        # Same filtering logic as old code
        filtered_df = detail_df_stops[
            detail_df_stops['ETC_ROUTE_ID'] == route_code
        ][['stop_lat6', 'stop_lon6', 'seq_fixed', 'ETC_STOP_ID', 'ETC_STOP_NAME']]

        if filtered_df.empty:
            continue

        # Vectorized distance calculation for speed
        nearest = nearest_stop_row(
            haversine_distance(
                stop_on_lat,
                stop_on_long,
                filtered_df['stop_lat6'].values,
                filtered_df['stop_lon6'].values,
            ),
            filtered_df,
        )
        if nearest is None:
            continue

        # Use EXACT same column names as old code
        df.loc[i, 'STOP_ON_ADDR_NEW'] = nearest['ETC_STOP_NAME']
        df.loc[i, 'STOP_ON_SEQ'] = nearest['seq_fixed']
        df.loc[i, 'STOP_ON_CLINTID_NEW'] = nearest['ETC_STOP_ID']
        df.loc[i, 'STOP_ON_LAT_NEW'] = nearest['stop_lat6']
        df.loc[i, 'STOP_ON_LONG_NEW'] = nearest['stop_lon6']

    # -------------------------------------------------------------
    # ✅ STOP_OFF: Assign nearest stop in same route & direction (MATCHING OLD CODE)
    # -------------------------------------------------------------
    for i, row in df.iterrows():
        stop_off_lat = row[stop_off_lat_lon_columns[0]]
        stop_off_long = row[stop_off_lat_lon_columns[1]]

        # Same validation as old code
        if pd.isna(stop_off_lat) or pd.isna(stop_off_long):
            continue

        route_code = row['ROUTE_SURVEYEDCode']
        stop_on_clintid = row.get('STOP_ON_CLINTID_NEW')
        
        # Same direction extraction logic as old code
        if not stop_on_clintid or '_' not in str(stop_on_clintid):
            continue

        stop_on_direction = str(stop_on_clintid).split('_')[-2]

        # Same filtering logic as old code with direction constraint
        filtered_df = detail_df_stops[
            (detail_df_stops['ETC_ROUTE_ID'] == route_code)
            & (detail_df_stops['ETC_STOP_DIRECTION'] == stop_on_direction)
        ][['stop_lat6', 'stop_lon6', 'seq_fixed', 'ETC_STOP_ID', 'ETC_STOP_NAME']]

        if filtered_df.empty:
            continue

        # Vectorized distance calculation
        nearest = nearest_stop_row(
            haversine_distance(
                stop_off_lat,
                stop_off_long,
                filtered_df['stop_lat6'].values,
                filtered_df['stop_lon6'].values,
            ),
            filtered_df,
        )
        if nearest is None:
            continue

        # Use EXACT same column names as old code
        df.loc[i, 'STOP_OFF_ADDRESS_NEW'] = nearest['ETC_STOP_NAME']
        df.loc[i, 'STOP_OFF_SEQ'] = nearest['seq_fixed']
        df.loc[i, 'STOP_OFF_CLINTID_NEW'] = nearest['ETC_STOP_ID']
        df.loc[i, 'STOP_OFF_LAT_NEW'] = nearest['stop_lat6']
        df.loc[i, 'STOP_OFF_LONG_NEW'] = nearest['stop_lon6']

    stop_on_matched = int(df["STOP_ON_SEQ"].notna().sum())
    stop_off_matched = int(df["STOP_OFF_SEQ"].notna().sum())
    print(f"Stop matching: STOP_ON={stop_on_matched}, STOP_OFF={stop_off_matched} of {len(df)}")
    if stop_on_matched == 0 or stop_off_matched == 0:
        pilot_routes = sorted(df["ROUTE_SURVEYEDCode"].dropna().astype(str).unique())[:12]
        detail_routes = sorted(detail_df_stops["ETC_ROUTE_ID"].dropna().astype(str).unique())[:12]
        raise ValueError(
            "Stop matching assigned 0 stops (missing STOP_ON_SEQ/STOP_OFF_SEQ). "
            f"Pilot RouteSurveyedCode sample={pilot_routes}; "
            f"details ETC_ROUTE_ID sample={detail_routes}. "
            "Route IDs in Pilot and details file must overlap."
        )

    # -------------------------------------------------------------
    # ✅ Handle reverse route case when SEQ difference < 0 (MATCHING OLD CODE LOGIC)
    # -------------------------------------------------------------
    df['SEQ_DIFFERENCE'] = df['STOP_OFF_SEQ'] - df['STOP_ON_SEQ']
    ids_list = []

    for i, row in df.iterrows():
        route_code = row['ROUTE_SURVEYEDCode']
        
        # Same condition as old code (skip rows that never got a stop match)
        if pd.isna(row['SEQ_DIFFERENCE']) or row['SEQ_DIFFERENCE'] >= 0:
            df.loc[i, 'ROUTE_SURVEYEDCode_New'] = route_code
            df.loc[i, 'ROUTE_SURVEYED_NEW'] = row['ROUTE_SURVEYED']
            continue

        ids_list.append(row['id'])

        # Get coordinates from newly assigned stops (same as old code)
        stop_on_lat = row['STOP_ON_LAT_NEW']
        stop_on_long = row['STOP_ON_LONG_NEW']
        stop_off_lat = row['STOP_OFF_LAT_NEW']
        stop_off_long = row['STOP_OFF_LONG_NEW']
        
        # Same direction extraction logic as old code
        stop_on_direction = str(row['STOP_ON_CLINTID_NEW']).split('_')[-2] if len(str(row['STOP_ON_CLINTID_NEW']).split('_')) >= 2 else None
        stop_off_direction = str(row['STOP_OFF_CLINTID_NEW']).split('_')[-2] if len(str(row['STOP_OFF_CLINTID_NEW']).split('_')) >= 2 else None
        
        if stop_on_direction is None or stop_off_direction is None:
            df.loc[i, 'ROUTE_SURVEYEDCode_New'] = route_code
            df.loc[i, 'ROUTE_SURVEYED_NEW'] = row['ROUTE_SURVEYED']
            continue

        # Same route code transformation logic as old code
        new_route_code = (
            f"{'_'.join(route_code.split('_')[:-1])}_01" 
            if route_code.split('_')[-1] == '00' 
            else f"{'_'.join(route_code.split('_')[:-1])}_00"
        )
        
        # Update route information (same as old code)
        df.loc[i, 'ROUTE_SURVEYEDCode_New'] = route_code  # Temporary assignment
        df.loc[i, 'ROUTE_SURVEYED_NEW'] = row['ROUTE_SURVEYED']  # Temporary assignment
        
        new_route_name_row = detail_df_stops[detail_df_stops['ETC_ROUTE_ID'] == new_route_code]
        if not new_route_name_row.empty:
            new_route_name = new_route_name_row['ETC_ROUTE_NAME'].iloc[0]
            
            df.loc[i, 'ROUTE_SURVEYEDCode_New'] = new_route_code
            df.loc[i, 'ROUTE_SURVEYED_NEW'] = new_route_name

            # SAME FILTERING LOGIC AS OLD CODE - using ETC_ROUTE_ID_SPLITED and opposite direction
            filtered_stop_on_df = detail_df_stops[
                (detail_df_stops['ETC_ROUTE_ID_SPLITED'] == row['ROUTE_SURVEYEDCode_SPLITED'])
                & (detail_df_stops['ETC_STOP_DIRECTION'] != stop_on_direction)
            ][['stop_lat6', 'stop_lon6', 'seq_fixed', 'ETC_STOP_ID', 'ETC_STOP_NAME']]

            if not filtered_stop_on_df.empty:
                # Vectorized distance calculation
                nearest_on = nearest_stop_row(
                    haversine_distance(
                        stop_on_lat,
                        stop_on_long,
                        filtered_stop_on_df['stop_lat6'].values,
                        filtered_stop_on_df['stop_lon6'].values,
                    ),
                    filtered_stop_on_df,
                )
                if nearest_on is not None:
                    # Update STOP_ON with EXACT same column names as old code
                    df.loc[i, 'STOP_ON_ADDR_NEW'] = nearest_on['ETC_STOP_NAME']  # Note: ADDR not ADDRESS
                    df.loc[i, 'STOP_ON_SEQ'] = nearest_on['seq_fixed']
                    df.loc[i, 'STOP_ON_CLINTID_NEW'] = nearest_on['ETC_STOP_ID']
                    df.loc[i, 'STOP_ON_LAT_NEW'] = nearest_on['stop_lat6']
                    df.loc[i, 'STOP_ON_LONG_NEW'] = nearest_on['stop_lon6']

            # SAME FILTERING LOGIC AS OLD CODE - using ETC_ROUTE_ID_SPLITED and opposite direction  
            filtered_stop_off_df = detail_df_stops[
                (detail_df_stops['ETC_ROUTE_ID_SPLITED'] == row['ROUTE_SURVEYEDCode_SPLITED'])
                & (detail_df_stops['ETC_STOP_DIRECTION'] != stop_off_direction)
            ][['stop_lat6', 'stop_lon6', 'seq_fixed', 'ETC_STOP_ID', 'ETC_STOP_NAME']]

            if not filtered_stop_off_df.empty:
                # Vectorized distance calculation
                nearest_off = nearest_stop_row(
                    haversine_distance(
                        stop_off_lat,
                        stop_off_long,
                        filtered_stop_off_df['stop_lat6'].values,
                        filtered_stop_off_df['stop_lon6'].values,
                    ),
                    filtered_stop_off_df,
                )
                if nearest_off is not None:
                    # Update STOP_OFF with EXACT same column names as old code
                    df.loc[i, 'STOP_OFF_ADDRESS_NEW'] = nearest_off['ETC_STOP_NAME']
                    df.loc[i, 'STOP_OFF_SEQ'] = nearest_off['seq_fixed']
                    df.loc[i, 'STOP_OFF_CLINTID_NEW'] = nearest_off['ETC_STOP_ID']
                    df.loc[i, 'STOP_OFF_LAT_NEW'] = nearest_off['stop_lat6']
                    df.loc[i, 'STOP_OFF_LONG_NEW'] = nearest_off['stop_lon6']

    # -------------------------------------------------------------
    # ✅ FINAL CLEANUP
    # -------------------------------------------------------------

    # with open(f'{project_name}_SEQUENCE_DIFFERENCEIDS.txt','w') as f:
    #     for item in ids_list:
    #         f.write(f"{item}\n")

    df.drop(columns=['ROUTE_SURVEYEDCode_SPLITED','SEQ_DIFFERENCE'],inplace=True)
    df.drop_duplicates(subset=['id'],inplace=True)


    # # if we have generated route_direction_database file using route_direction_refator_database.py file then have to replace and rename the columns
    df.drop(columns=['ROUTE_SURVEYEDCode','ROUTE_SURVEYED'],inplace=True)
    df.rename(columns={'ROUTE_SURVEYEDCode_New':'ROUTE_SURVEYEDCode','ROUTE_SURVEYED_NEW':'ROUTE_SURVEYED'},inplace=True) 
    # End the timer
    end_time = time.time()

    total_time = end_time - start_time
    print(f"Total time taken: {total_time:.2f} seconds")


    df['ROUTE_SURVEYEDCode_Splited']=df['ROUTE_SURVEYEDCode'].apply(lambda x:('_').join(str(x).split('_')[:-1]) )

    date_columns_check=['completed','datestarted']
    date_columns=check_all_characters_present(df,date_columns_check)

    # def determine_date(row):
    #     if not pd.isnull(row[date_columns[0]]):
    #         return row[date_columns[0]]
    #     elif not pd.isnull(row[date_columns[1]]):
    #         return row[date_columns[1]]
    #     else:
    #         return pd.NaT

    print("✅ Using LocalTime column for date classification")
    df['Date'] = pd.to_datetime(df['LocalTime'], errors='coerce')
    df['Day'] = df['Date'].dt.day_name()

    # Fill any NaN values
    df['Day'] = df['Day'].fillna('Unknown')
    unknown_count = len(df[df['Day'] == 'Unknown'])
    print("Day = Unknown Count",unknown_count)

    try:
        df['LAST_SURVEY_DATE'] = pd.to_datetime(df['Date'], format='%d/%m/%Y %H:%M', errors='coerce')
    except Exception as e:
        print(f"Error encountered: {e}")
        df['LAST_SURVEY_DATE'] = pd.to_datetime(df['Date'], errors='coerce', dayfirst=True)
    latest_date = df['LAST_SURVEY_DATE'].max()
    
    # Get current sync time in America/Chicago timezone
    from zoneinfo import ZoneInfo
    import datetime
    last_sync_time = datetime.datetime.now(ZoneInfo("America/Chicago"))
    
    latest_date_df = pd.DataFrame({
        'Latest_Survey_Date': [latest_date],
        'Last_Sync_Date': [last_sync_time]
    })


    day_mapping = get_day_mapping(project)
    print("Day mapping used for classification:", day_mapping)
    df['DAY_TYPE'] = df['Day'].map(day_mapping).fillna('Weekday')
    weekend_df = df[df['DAY_TYPE'] == 'Weekend']
    print("Weekend DF length:", len(weekend_df))
    if project == "LACMTA_FEEDER":
        # Preserve existing behavior for feeder project
        weekday_df = df.copy()
    else:
        weekday_df = df[df['DAY_TYPE'] == 'Weekday']
    print("Weekday DF length:", len(weekday_df))
    #to get the TIMEON column
    time_column_check=['timeoncode']
    time_period_column_check=['timeon']
    time_column=check_all_characters_present(df,time_column_check)
    time_period_column=check_all_characters_present(df,time_period_column_check)
    route_survey_column_check=['routesurveyedcode']
    route_survey_column=check_all_characters_present(df,route_survey_column_check)
    stopon_clntid_column_check=['stoponclntid']
    stopon_clntid_column=check_all_characters_present(df,stopon_clntid_column_check)
    stopoff_clntid_column_check=['stopoffclntid']
    stopoff_clntid_column=check_all_characters_present(df,stopoff_clntid_column_check)
    # Embedded rail pages reuse these cleaned surveys. Do not download or clean them again.
    cats_page_weekday = None
    cats_page_weekend = None
    cats_page_time_column = None
    cats_page_stops = None
    if not table_prefix and embedded_rail_enabled(project):
        cats_page_weekday = weekday_df.copy()
        cats_page_weekend = weekend_df.copy()
        cats_page_time_column = time_column
        cats_page_stops = detail_df_stops if "detail_df_stops" in locals() else None


    if wkend_overall_df is not None and 'LS_NAME_CODE' in wkend_overall_df.columns:
        wkend_overall_df.dropna(subset=['LS_NAME_CODE'], inplace=True)

    if wkday_overall_df is not None and 'LS_NAME_CODE' in wkday_overall_df.columns:
        wkday_overall_df.dropna(subset=['LS_NAME_CODE'], inplace=True)

    # Separate Saturday / Sunday goals: setting ON + CR weekend sheets have a DAY column.
    # Every other project skips this block and keeps the normal Weekend exactly as before.
    sat_sun_cr = None
    if (
        not table_prefix
        and sat_sun_goals_enabled(project)
        and not is_rail_project(project)
        and _cr_day_column(wkend_overall_df) is not None
    ):
        _overall_by_day = split_weekend_cr_by_day(wkend_overall_df)
        _route_by_day = split_weekend_cr_by_day(wkend_route_df)
        sat_sun_cr = {
            day: (_overall_by_day.get(day), _route_by_day.get(day, wkend_route_df.copy()))
            for day in SAT_SUN_TABLE_PREFIXES
        }
        wkend_overall_df = combine_weekend_cr_days(wkend_overall_df)
        wkend_route_df = combine_weekend_cr_days(wkend_route_df)
        print(
            f"Saturday/Sunday goals for {project}: "
            + ", ".join(f"{d} {len(o) if o is not None else 0} CR rows" for d, (o, _) in sat_sun_cr.items())
        )
    elif not table_prefix and sat_sun_goals_enabled(project):
        print(f"Saturday/Sunday goals ON for {project}, but WkEND-Overall has no DAY column; skipped.")

    time_period_config = get_time_period_config(project)
    # Prefer matched stop id for station-level rail Collect (Skyline).
    if is_rail_project(project):
        for _rail_df in (weekday_df, weekend_df):
            if _rail_df is None or _rail_df.empty:
                continue
            # Prefer original boarding stop id — it already matches CR STATION_ID
            # (e.g. SKY_1_SKY_00_10030). STOP_ON_CLINTID_NEW can collapse many
            # boardings onto one nearest stop and inflate/skew station Collect.
            stop_cols = check_all_characters_present(_rail_df, ["stoponclntid"])
            if stop_cols:
                _rail_df["STATION_ID"] = _rail_df[stop_cols[0]].astype(str)
            elif "STOP_ON_CLINTID_NEW" in _rail_df.columns:
                _rail_df["STATION_ID"] = _rail_df["STOP_ON_CLINTID_NEW"].astype(str)
            if "STATION_ID" in _rail_df.columns:
                _rail_df["STATION_ID_SPLITTED"] = _rail_df["STATION_ID"].apply(
                    lambda x: str(x).split("_")[-1]
                )
        weekday_df = apply_rail_cr_directional_logic(
            weekday_df, wkday_overall_df, stops_df=detail_df_stops
        )
        weekend_df = apply_rail_cr_directional_logic(
            weekend_df, wkend_overall_df, stops_df=detail_df_stops
        )
        print(
            f"Rail CR directional logic applied for {project}: "
            f"weekday={len(weekday_df) if weekday_df is not None else 0}, "
            f"weekend={len(weekend_df) if weekend_df is not None else 0}"
        )
        # Time Range / Collected Totals must count rail surveys only.
        # Generic rail shares Pilot with bus; KCATA RAIL has its own path.
        if project != "KCATA RAIL":
            _before_wd, _before_we = len(weekday_df), len(weekend_df)
            rail_routes, rail_stations = _rail_cr_route_and_station_ids(
                wkday_overall_df, wkend_overall_df
            )
            weekday_df = filter_surveys_to_rail_cr(weekday_df, rail_routes, rail_stations)
            weekend_df = filter_surveys_to_rail_cr(weekend_df, rail_routes, rail_stations)
            print(
                f"Rail-only survey filter for {project}: "
                f"weekday {len(weekday_df)}/{_before_wd}, "
                f"weekend {len(weekend_df)}/{_before_we}"
            )

    if project not in ["KCATA RAIL"]:
        wkend_time_value_df=create_time_value_df_with_display(wkend_overall_df,weekend_df,time_column,project,time_period_config)
        wkday_time_value_df=create_time_value_df_with_display(wkday_overall_df,weekday_df,time_column,project,time_period_config)
    
    # ----- Route Direction DF -----
    # if project in ["ACTRANSIT", "SALEM", "KCATA", "LACMTA_FEEDER"]:
    #     wkend_route_direction_df = create_route_direction_level_df(wkend_overall_df, weekend_df, time_column, project)
    #     wkday_route_direction_df = create_route_direction_level_df(wkday_overall_df, weekday_df, time_column, project)
    # else:
    print("Creating weekend route direction df for other projects")
    # wkday_overall_df.to_csv('wkday_overall_df.csv')
    # weekday_df.to_csv('weekday_df.csv')
    # weekend_df.to_csv('weekend_df.csv')
    # wkend_overall_df.to_csv('wkend_overall_df.csv')
    wkend_route_direction_df = create_route_direction_level_df(wkend_overall_df, weekend_df, time_column, project, time_period_config)
    wkday_route_direction_df = create_route_direction_level_df(wkday_overall_df, weekday_df, time_column, project, time_period_config)
    # wkday_route_direction_df.to_csv('wkday_route_direction_df_result.csv')
    # wkend_route_direction_df.to_csv('wkend_route_direction_df_result.csv')

    # ----- Station-wise Route DF -----
    if project=='KCATA RAIL':
        wkend_stationwise_route_df=create_station_wise_route_level_df_kcata(wkend_overall_df,weekend_df,time_column)
        wkday_stationwise_route_df=create_station_wise_route_level_df_kcata(wkday_overall_df,weekday_df,time_column)
    elif is_rail_project(project):
        # Generic rail: station goals already live on the direction-level CR rows.
        wkend_stationwise_route_df = wkend_route_direction_df.copy()
        wkday_stationwise_route_df = wkday_route_direction_df.copy()
    else:
        pass


    # if project=='KCATA' or project=='KCATA RAIL' or project=='ACTRANSIT' or project=='SALEM':
    #     weekday_df.dropna(subset=[time_column[0]],inplace=True)
    #     weekday_raw_df=weekday_df[['id', 'DATE_SUBMITTED', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ElvisStatus']]
    #     weekend_df.dropna(subset=[time_column[0]],inplace=True)
    #     weekend_raw_df=weekend_df[['id', 'DATE_SUBMITTED', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ElvisStatus']]
    #     weekend_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
    #     weekday_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
    # else:
    #     weekday_df.dropna(subset=[time_column[0]],inplace=True)
    #     weekday_raw_df=weekday_df[['id', 'Completed', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ELVIS_STATUS']]
    #     weekend_df.dropna(subset=[time_column[0]],inplace=True)
    #     weekend_raw_df=weekend_df[['id', 'Completed', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ELVIS_STATUS']]
    #     weekend_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
    #     weekday_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
    # Include LocalTime column in raw data exports
    if project=='KCATA' or project=='KCATA RAIL' or project=='ACTRANSIT' or project=='SALEM' or project=='LACMTA_FEEDER':
        weekday_df.dropna(subset=[time_column[0]],inplace=True)
        weekday_raw_df=weekday_df[['id', 'LocalTime', 'DATE_SUBMITTED', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ElvisStatus']]
        weekend_df.dropna(subset=[time_column[0]],inplace=True)
        weekend_raw_df=weekend_df[['id', 'LocalTime', 'DATE_SUBMITTED', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ElvisStatus']]
        weekend_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
        weekday_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
    else:
        # weekday_df.dropna(subset=[time_column[0]],inplace=True)
        # weekday_raw_df=weekday_df[['id', 'LocalTime', 'Completed', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ELVIS_STATUS']]
        # weekend_df.dropna(subset=[time_column[0]],inplace=True)
        # weekend_raw_df=weekend_df[['id', 'LocalTime', 'Completed', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ELVIS_STATUS']]
        # weekend_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
        # weekday_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
        weekday_df.dropna(subset=[time_column[0]],inplace=True)
        weekday_raw_df=weekday_df[['id', 'LocalTime', 'DATE_SUBMITTED', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ElvisStatus']]
        weekend_df.dropna(subset=[time_column[0]],inplace=True)
        weekend_raw_df=weekend_df[['id', 'LocalTime', 'DATE_SUBMITTED', route_survey_column[0],'ROUTE_SURVEYED',stopon_clntid_column[0],stopoff_clntid_column[0],time_column[0],time_period_column[0],'Day','ElvisStatus']]
        weekend_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)
        weekday_raw_df.rename(columns={stopon_clntid_column[0]:'BOARDING LOCATION',stopoff_clntid_column[0]:'ALIGHTING LOCATION'},inplace=True)

    wkday_route_level =create_route_level_df(wkday_overall_df,wkday_route_df,weekday_df,time_column,project,time_period_config)
    print("Weekday route level df created",len(wkday_route_level))
    wkend_route_level =create_route_level_df(wkend_overall_df,wkend_route_df,weekend_df,time_column,project,time_period_config)
    wkday_comparison_df=copy.deepcopy(wkday_route_level)
    wkday_new_route_level_df=copy.deepcopy(wkday_route_level)

    wkend_comparison_df=copy.deepcopy(wkend_route_level)
    wkend_new_route_level_df=copy.deepcopy(wkend_route_level)
    # this is for time value data
    if project in ["KCATA RAIL"]:
        wkend_time_value_df = create_time_value_df_with_display(wkend_comparison_df,weekend_df,time_column,project,time_period_config)
        wkday_time_value_df = create_time_value_df_with_display(wkday_comparison_df,weekday_df,time_column,project,time_period_config)

    if not wkday_comparison_df.empty:
        for index , row in wkday_comparison_df.iterrows():
            wkday_comparison_df.loc[index,'Total_DIFFERENCE']=math.ceil(max(0,(row['CR_Total']-row['DB_Total'])))
    else:
        wkday_comparison_df['Total_DIFFERENCE']=0


    if not wkend_comparison_df.empty:
        for index , row in wkend_comparison_df.iterrows():
            wkend_comparison_df.loc[index,'Total_DIFFERENCE']=math.ceil(max(0,(row['CR_Total']-row['DB_Total'])))
    else:
        wkend_comparison_df['Total_DIFFERENCE']=0

    rename_dict = get_time_period_rename_dict(project)
    print(f"Rename dict for project {project}:", rename_dict)
    if rename_dict:
        print("Processing rename dict...")
        # Check if weekend data exists using try/except for robustness
        has_weekend_data = False
        try:
            if 'wkend_comparison_df' in locals() and wkend_comparison_df is not None:
                wkend_comparison_df.rename(columns={**rename_dict, 
                    'CR_Overall_Goal': 'Route Level Goal',
                    'DB_Total': '# of Surveys',
                    'Overall_Goal_DIFFERENCE': 'Remaining'}, inplace=True)
                has_weekend_data = True
        except NameError:
            has_weekend_data = False
            print(f"No weekend comparison data available for {project}")
        try:
            if 'wkend_route_direction_df' in locals() and wkend_route_direction_df is not None:
                wkend_route_direction_df.rename(columns=rename_dict, inplace=True)
                has_weekend_data = has_weekend_data or True
        except NameError:
            print(f"No weekend route direction data available for {project}")

        # Process weekday data (always exists)
        wkday_comparison_df.rename(columns={**rename_dict,
            'CR_Overall_Goal': 'Route Level Goal',
            'DB_Total': '# of Surveys',
            'Overall_Goal_DIFFERENCE': 'Remaining'}, inplace=True)
        wkday_route_direction_df.rename(columns=rename_dict, inplace=True)

        # Build route lookup from Details file with priority:
        # 1) XFERS tab (preferred, usually directionless route IDs)
        # 2) STOPS tab (fallback)
        def sanitize_route_lookup(route_df):
            if route_df is None or route_df.empty:
                return pd.DataFrame(columns=['ETC_ROUTE_ID', 'ETC_ROUTE_NAME'])
            required_cols = {'ETC_ROUTE_ID', 'ETC_ROUTE_NAME'}
            if not required_cols.issubset(route_df.columns):
                return pd.DataFrame(columns=['ETC_ROUTE_ID', 'ETC_ROUTE_NAME'])

            sanitized_df = route_df[['ETC_ROUTE_ID', 'ETC_ROUTE_NAME']].drop_duplicates().copy()
            sanitized_df['ETC_ROUTE_ID'] = sanitized_df['ETC_ROUTE_ID'].astype(str).str.strip()
            sanitized_df['ETC_ROUTE_NAME'] = sanitized_df['ETC_ROUTE_NAME'].astype(str).str.strip()
            sanitized_df = sanitized_df[
                sanitized_df['ETC_ROUTE_ID'].ne('') &
                sanitized_df['ETC_ROUTE_ID'].ne('nan') &
                sanitized_df['ETC_ROUTE_NAME'].ne('') &
                sanitized_df['ETC_ROUTE_NAME'].ne('nan')
            ]
            return sanitized_df

        xfers_route_lookup = sanitize_route_lookup(detail_df_xfers)
        stops_route_lookup = sanitize_route_lookup(detail_df_stops)
        route_lookup = pd.concat([xfers_route_lookup, stops_route_lookup], ignore_index=True)
        route_lookup = route_lookup.drop_duplicates(subset=['ETC_ROUTE_ID'], keep='first')
        print(
            f"Route lookup sources -> XFERS: {len(xfers_route_lookup)}, "
            f"STOPS: {len(stops_route_lookup)}, "
            f"Combined unique: {len(route_lookup)}"
        )

        def normalize_route_code(route_code):
            code = str(route_code).strip()
            if not code or code.lower() in {'nan', 'none'}:
                return ''
            parts = code.split('_')
            # Remove only directional suffix tokens (e.g., _00/_01/_02/_03).
            # Do NOT strip meaningful route segments such as TAM_1_1.
            if len(parts) > 1 and parts[-1] in {'00', '01', '02', '03'}:
                return '_'.join(parts[:-1]).strip()
            return code

        # Exact ID -> route name
        route_name_map_exact = (
            route_lookup.drop_duplicates(subset=['ETC_ROUTE_ID'])
            .set_index('ETC_ROUTE_ID')['ETC_ROUTE_NAME']
            .to_dict()
        )

        # Base ID (suffix removed) -> route name
        # This remains as a fallback for projects where CR route codes are base IDs
        # but detail sheets still carry directional suffixes (e.g., _00/_01).
        route_lookup['BASE_ROUTE_ID'] = route_lookup['ETC_ROUTE_ID'].apply(normalize_route_code)
        route_name_map_base = (
            route_lookup[route_lookup['BASE_ROUTE_ID'].ne('')]
            .drop_duplicates(subset=['BASE_ROUTE_ID'])
            .set_index('BASE_ROUTE_ID')['ETC_ROUTE_NAME']
            .to_dict()
        )

        # Function to safely map route names
        def add_route_names(df):
            df = df.copy()
            # Preserve station-level names already set (RailTotal SINGLE ENTRY STATION).
            preset = None
            if "ROUTE_SURVEYED" in df.columns:
                s = df["ROUTE_SURVEYED"].astype(str).str.strip()
                preset = s.where(~s.isin(["", "nan", "None", "none"]) & df["ROUTE_SURVEYED"].notna())
            df['ROUTE_SURVEYEDCode'] = df['ROUTE_SURVEYEDCode'].astype(str).str.strip()
            df['ROUTE_SURVEYED'] = df['ROUTE_SURVEYEDCode'].map(route_name_map_exact)

            missing_mask = df['ROUTE_SURVEYED'].isna()
            if missing_mask.any():
                base_codes = df.loc[missing_mask, 'ROUTE_SURVEYEDCode'].apply(normalize_route_code)
                df.loc[missing_mask, 'ROUTE_SURVEYED'] = base_codes.map(route_name_map_base)

            df['ROUTE_SURVEYED'] = df['ROUTE_SURVEYED'].fillna(
                'Unknown Route (' + df['ROUTE_SURVEYEDCode'] + ')'
            )
            if preset is not None:
                df["ROUTE_SURVEYED"] = preset.combine_first(df["ROUTE_SURVEYED"])
            return df

        # Apply to all DataFrames that need route names, then CR SORT order.
        wkday_comparison_df = apply_cr_sort(add_route_names(wkday_comparison_df))
        wkday_route_direction_df = apply_cr_sort(add_route_names(wkday_route_direction_df))
        
        # Only process weekend data if it exists
        if has_weekend_data:
            try:
                wkend_comparison_df = apply_cr_sort(add_route_names(wkend_comparison_df))
                wkend_route_direction_df = apply_cr_sort(add_route_names(wkend_route_direction_df))
            except NameError as e:
                print(f"Error processing weekend route names: {e}")
                has_weekend_data = False
        if is_rail_project(project):
            if 'wkday_stationwise_route_df' in locals() and wkday_stationwise_route_df is not None:
                wkday_stationwise_route_df = apply_cr_sort(add_route_names(wkday_stationwise_route_df))
            if 'wkend_stationwise_route_df' in locals() and wkend_stationwise_route_df is not None:
                wkend_stationwise_route_df = apply_cr_sort(add_route_names(wkend_stationwise_route_df))
        print("Processing survey data...")  
        # Process survey data
        df_for_processing = baby_elvis_merged_df_filtered.rename(columns={
            'LocalTime': 'Completed',
            'HAVE_5_MIN_FOR_SURVECode': 'HAVE_5_MIN_FOR_SURVE_Code_',
            'ROUTE_SURVEYEDCode': 'ROUTE_SURVEYED_Code_'
        })
        interviewer_pivot, route_pivot, detail_table = process_survey_data(df_for_processing)

        print("Processing route comparison data...")
        # Process the route comparison data
        new_df = process_route_comparison_data(wkday_overall_df, baby_elvis_merged_df_filtered, ke_df, project, time_period_config)
        route_level_df = create_route_level_comparison(new_df, time_period_config)
        elvis_slug = (PROJECTS.get(project) or {}).get("elvis_project_name")
        comparison_df, all_type_df, reverse_df = process_reverse_direction_logic(
            wkday_overall_df,
            baby_elvis_merged_df_filtered,
            route_level_df,
            project,
            stops_df,
            elvis_project_name=elvis_slug,
            time_period_config=time_period_config,
        )
        print("Route comparison data processed successfully.")
        # Create a lowercase mapping of columns
        col_map = {col.lower(): col for col in df.columns}

        def clean(s):
            return s.replace('_', '').replace('[', '').replace(']', '').replace(' ','').replace('#','').lower()

        col_map = {clean(col): col for col in df.columns}

        if "registertowinyncode" not in col_map and "xregistertowinyncode" in col_map:
            df = df.rename(columns={
                col_map["xregistertowinyncode"]: "REGISTER_TO_WIN_YNCODE"
            })

        # ------------------------------------------------------------------
        # Build an UNFILTERED elvis frame for the Surveyor / Route reports.
        # `df` has already had rows where `ElvisStatus == 'Delete'` and
        # `Final_Usage in ('remove','no data')` stripped out, so counting them
        # from `df` always returns 0. The report functions apply their own
        # `HAVE_5_MIN_FOR_SURVECode == '1'` and `INTERV_INIT != '999'` filters
        # internally, so we just need to mirror the column renames that were
        # applied to `df` without dropping the rows we want to count.
        # ------------------------------------------------------------------
        unfiltered_elvis_df = (
            baby_elvis_df.copy() if baby_elvis_df is not None else df.copy()
        )
        if (
            route_surveyed_code
            and route_surveyed_code[0] in unfiltered_elvis_df.columns
            and "ROUTE_SURVEYEDCode" not in unfiltered_elvis_df.columns
        ):
            unfiltered_elvis_df.rename(
                columns={route_surveyed_code[0]: "ROUTE_SURVEYEDCode"},
                inplace=True,
            )
        ufe_col_map = {clean(col): col for col in unfiltered_elvis_df.columns}
        if (
            "registertowinyncode" not in ufe_col_map
            and "xregistertowinyncode" in ufe_col_map
        ):
            unfiltered_elvis_df = unfiltered_elvis_df.rename(
                columns={
                    ufe_col_map["xregistertowinyncode"]: "REGISTER_TO_WIN_YNCODE"
                }
            )
        if "id" in unfiltered_elvis_df.columns:
            unfiltered_elvis_df = unfiltered_elvis_df.drop_duplicates(subset="id")

        try:
            cs_config = load_cs_survey_config(project)
            if is_cs_enabled(cs_config) and cs_config.get("ok2invite_field"):
                unfiltered_elvis_df = alias_ok2invite_column(unfiltered_elvis_df, cs_config["ok2invite_field"])
        except Exception as e:
            print(f"[CS survey] OK2Invite field mapping skipped for {project}: {e}")

        survey_report_df = process_surveyor_data_transit_ls6(ke_df, unfiltered_elvis_df, project, race_label_map)
        route_report_df = process_route_data_transit_ls6(ke_df, unfiltered_elvis_df, race_label_map, project=project)
        print("Survey and route reports processed successfully.")
        low_response_questions_df = create_low_response_report(df)
        print("Low response questions report created successfully.")
        refusal_analysis_df, refusal_race_df = create_survey_stats_master_table(baby_elvis_df, race_label_map)
        print("Refusal analysis and refusal race data processed successfully.")

        # Use admin-configured demographic fields from S3 only. No JSON file → no demographic rows (dashboard shows setup message).
        bucket_name = os.getenv('bucket_name')
        demographic_config = load_demographic_setup_from_s3(bucket_name, project_name) if bucket_name else None
        if demographic_config is not None:
            demographic_question_dict = demographic_config.get("question_dict") or {}
            demographic_multi_select_names = demographic_config.get("multi_select_field_names") or []
            demographic_group_option_columns = demographic_config.get("group_option_columns") or {}

            demographic_review_df = generate_demographic_summary(
                df,
                project_name,
                race_label_map,
                question_dict=demographic_question_dict,
                multi_select_field_names=demographic_multi_select_names,
                dropped_first_record=dropped_first_record,
                group_option_columns=demographic_group_option_columns,
            )
        else:
            print("No demographic setup JSON in S3 for this project — skipping demographic summary.")
            demographic_review_df = pd.DataFrame(columns=DEMOGRAPHIC_REVIEW_COLUMNS)

        refusal_blanks_totals_df = pd.DataFrame()
        refusal_blanks_daily_df = pd.DataFrame()
        try:
            from refusal_blanks_report import create_refusal_blanks_report

            refusal_blanks_totals_df, refusal_blanks_daily_df = create_refusal_blanks_report(
                baby_elvis_df,
                demographic_config,
                project_name,
            )
            print("Refusal blanks report processed successfully.")
        except Exception as e:
            print(f"Refusal blanks report skipped (non-fatal): {e}")

        try:
            if bucket_name and demographic_config and not refusal_blanks_daily_df.empty:
                from authentication.auth import evaluate_and_send_refusal_blanks_alerts

                alert_names = demographic_config.get("alert_field_names") or []
                evaluate_and_send_refusal_blanks_alerts(
                    bucket_name,
                    project_name,
                    refusal_blanks_daily_df,
                    alert_names,
                    demographic_config,
                )
        except Exception as e:
            print(f"Refusal blanks alert email skipped (non-fatal): {e}")

        # Convert both columns to datetime, handling errors
        ke_df['Elvis_Date'] = pd.to_datetime(ke_df['Elvis_Date'], errors='coerce')
        df['LocalTime'] = pd.to_datetime(df['LocalTime'], errors='coerce')
        # Get valid dates (non-NaN)
        ke_valid_dates = ke_df['Elvis_Date'].dropna()
        df_valid_dates = df['LocalTime'].dropna()

        # Clean route names
        def clean_route_name(route_series):
            return (
                route_series
                .astype(str)
                .str.replace(r' \[(INBOUND|OUTBOUND)\]', '', regex=True)
                .str.strip()
            )
        
        ke_df['ROUTE_ROOT'] = clean_route_name(ke_df['ROUTE_SURVEYED'])
        df['ROUTE_ROOT'] = clean_route_name(df['ROUTE_SURVEYED'])

        # Create date-surveyor and date-route mappings
        if len(ke_valid_dates) > 0 and len(df_valid_dates) > 0:
            min_date = min(ke_valid_dates.min(), df_valid_dates.min())
            max_date = max(ke_valid_dates.max(), df_valid_dates.max())
        elif len(ke_valid_dates) > 0:
            min_date = ke_valid_dates.min()
            max_date = ke_valid_dates.max()
        elif len(df_valid_dates) > 0:
            min_date = df_valid_dates.min()
            max_date = df_valid_dates.max()
        else:
            min_date = pd.Timestamp.today()
            max_date = pd.Timestamp.today()

        all_dates = pd.date_range(min_date, max_date).date

        all_surveyors = sorted(set(ke_df['INTERV_INIT'].astype(str).unique()) | set(df['INTERV_INIT'].astype(str).unique()))
        all_routes = sorted(set(ke_df['ROUTE_ROOT'].unique()) | set(df['ROUTE_ROOT'].unique()))

        # Create mappings with concatenated keys
        survey_date_surveyor = pd.MultiIndex.from_product(
            [all_dates, all_surveyors],
            names=['Date', 'INTERV_INIT']
        ).to_frame(index=False)
        # Ensure Date is formatted consistently as YYYY-MM-DD
        survey_date_surveyor['Date'] = pd.to_datetime(survey_date_surveyor['Date']).dt.strftime('%Y-%m-%d')
        survey_date_surveyor['Date_Surveyor'] = (
            survey_date_surveyor['Date'].astype(str) + "_" + 
            survey_date_surveyor['INTERV_INIT']
        )

        survey_date_route = pd.MultiIndex.from_product(
            [all_dates, all_routes],
            names=['Date', 'ROUTE_ROOT']
        ).to_frame(index=False)
        # Ensure Date is formatted consistently as YYYY-MM-DD
        survey_date_route['Date'] = pd.to_datetime(survey_date_route['Date']).dt.strftime('%Y-%m-%d')
        survey_date_route['Date_Route'] = (
            survey_date_route['Date'].astype(str) + "_" + 
            survey_date_route['ROUTE_ROOT']
        )

        # Convert survey_date dataframes' Date column to datetime to match ke_df and df
        survey_date_surveyor['Date'] = pd.to_datetime(survey_date_surveyor['Date'])
        survey_date_route['Date'] = pd.to_datetime(survey_date_route['Date'])

        # Merge into main DataFrames
        ke_df = ke_df.merge(
            survey_date_surveyor,
            left_on=['Elvis_Date', 'INTERV_INIT'],
            right_on=['Date', 'INTERV_INIT'],
            how='left'
        )

        ke_df = ke_df.merge(
            survey_date_route,
            left_on=['Elvis_Date', 'ROUTE_ROOT'],
            right_on=['Date', 'ROUTE_ROOT'],
            how='left',
            suffixes=('', '_r')
        )
        df['Date_only'] = pd.to_datetime(df['LocalTime'], errors='coerce').dt.normalize()
        df = df.merge(
            survey_date_surveyor,
            left_on=['Date_only', 'INTERV_INIT'],
            right_on=['Date', 'INTERV_INIT'],
            how='left'
        )

        df = df.merge(
            survey_date_route,
            left_on=['Date_only', 'ROUTE_ROOT'],
            right_on=['Date', 'ROUTE_ROOT'],
            how='left',
            suffixes=('', '_r')
        )

        # ------------------------------------------------------------------
        # Mirror the ROUTE_ROOT + date-key construction onto `unfiltered_elvis_df`
        # so the date-variant report functions can group by Date_Surveyor /
        # Date_Route while still seeing rows where ElvisStatus == 'Delete' or
        # Final_Usage in ('remove','no data'). Without this, `# of Supervisor
        # Delete` and `# of Records Remove` come back as 0 on the dated tabs
        # too. The functions apply their own HAVE_5_MIN / INTERV_INIT filters.
        # ------------------------------------------------------------------
        if "ROUTE_SURVEYED" in unfiltered_elvis_df.columns:
            unfiltered_elvis_df["ROUTE_ROOT"] = clean_route_name(
                unfiltered_elvis_df["ROUTE_SURVEYED"]
            )
        elif "ROUTE_ROOT" not in unfiltered_elvis_df.columns:
            unfiltered_elvis_df["ROUTE_ROOT"] = ""

        if "LocalTime" in unfiltered_elvis_df.columns:
            unfiltered_elvis_df["Date_only"] = pd.to_datetime(
                unfiltered_elvis_df["LocalTime"], errors="coerce"
            ).dt.normalize()
        else:
            unfiltered_elvis_df["Date_only"] = pd.NaT

        unfiltered_elvis_df["INTERV_INIT"] = unfiltered_elvis_df["INTERV_INIT"].astype(str)

        unfiltered_elvis_df = unfiltered_elvis_df.merge(
            survey_date_surveyor,
            left_on=["Date_only", "INTERV_INIT"],
            right_on=["Date", "INTERV_INIT"],
            how="left",
        )
        unfiltered_elvis_df = unfiltered_elvis_df.merge(
            survey_date_route,
            left_on=["Date_only", "ROUTE_ROOT"],
            right_on=["Date", "ROUTE_ROOT"],
            how="left",
            suffixes=("", "_r"),
        )

        # Now process with the merged data
        survey_report_by_date_df = process_surveyor_date_data_transit_ls6(ke_df, unfiltered_elvis_df, survey_date_surveyor, race_label_map, project=project)
        route_report_by_date_df = process_route_date_data_transit_ls6(ke_df, unfiltered_elvis_df, survey_date_route, race_label_map)

        # Final DataFrame cleanup
        wkday_comparison_df.rename(columns={'ETC_ROUTE_NAME': 'ROUTE_SURVEYED'}, inplace=True)

        # Only process weekend comparison if data exists
        if has_weekend_data:
            try:
                wkend_comparison_df = wkend_comparison_df.merge(
                    detail_df_xfers[['ETC_ROUTE_ID', 'ETC_ROUTE_NAME']],
                    left_on='ROUTE_SURVEYEDCode',
                    right_on='ETC_ROUTE_ID',
                    how='left'
                )
                wkend_comparison_df.rename(columns={'ETC_ROUTE_NAME': 'ROUTE_SURVEYED'}, inplace=True)
                wkend_comparison_df.drop(columns=['ETC_ROUTE_ID'], inplace=True)
            except NameError as e:
                print(f"Error processing weekend comparison merge: {e}")

        # Just for ROUTE COMPARISON PART #
        # Get column names for consistency
        route_survey_column = check_all_characters_present(elvis_df, ['routesurveyedcode'])
        route_survey_name_column = check_all_characters_present(elvis_df, ['routesurveyed'])

        # Create dataframes that match the exact Excel structure
        # 1. Route Comparison sheet
        route_comparison_export = comparison_df.copy()

        # Ensure all columns are present and in correct order as in Excel
        expected_route_comp_columns = [
            'ROUTE_SURVEYEDCode', 'CR_Early_AM', 'CR_AM_Peak', 'CR_Midday', 
            'CR_PM_Peak', 'CR_Evening', 'CR_Total', 'DB_Early_AM', 'DB_AM_Peak', 
            'DB_Midday', 'DB_PM_Peak', 'DB_Evening', 'DB_Total', 'DB_Early_AM_IDS', 
            'DB_AM_IDS', 'DB_Midday_IDS', 'DB_PM_IDS', 'DB_Evening_IDS', 
            'EARLY_AM_DIFFERENCE', 'AM_DIFFERENCE', 'Midday_DIFFERENCE', 
            'PM_DIFFERENCE', 'Evening_DIFFERENCE', 'Total_DIFFERENCE'
        ]

        # Add missing columns with default values
        for col in expected_route_comp_columns:
            if col not in route_comparison_export.columns:
                route_comparison_export[col] = 0 if 'DIFFERENCE' in col or col.startswith(('CR_', 'DB_')) else ''

        # Reorder columns to match Excel
        route_comparison_export = route_comparison_export[expected_route_comp_columns]

        # 2. Reverse Routes sheet
        reverse_routes_export = all_type_df[[
            'id', route_survey_column[0], route_survey_name_column[0], 'TIME_PERIOD', 'DAY_TYPE', 'FINAL_DIRECTION_CODE', 'FINAL_DIRECTION_NAME', 'Type', 'REVERSE_TRIPS_STATUS', 'COMPLETED By', 'URL'
        ]].copy()

        # Rename columns to match Excel format if needed
        reverse_routes_export = reverse_routes_export.rename(columns={
            route_survey_column[0]: 'ROUTE_SURVEYEDCode',
            route_survey_name_column[0]: 'ROUTE_SURVEYED'
        })

        # 3. Reverse Routes Difference sheet
        reverse_diff_export = reverse_df[reverse_df['Type'] != ''][[
            'id', route_survey_column[0], route_survey_name_column[0], 'TIME_PERIOD', 'DAY_TYPE', 'FINAL_DIRECTION_CODE', 'FINAL_DIRECTION_NAME', 'Type', 'REVERSE_TRIPS_STATUS', 'COMPLETED By', 'URL'
        ]].copy()

        # Rename columns to match Excel format
        reverse_diff_export = reverse_diff_export.rename(columns={
            route_survey_column[0]: 'ROUTE_SURVEYEDCode',
            route_survey_name_column[0]: 'ROUTE_SURVEYED'
        })

        # Boarding station lets rail cloning target the CR station, not only the route.
        try:
            station_names = _station_name_map(
                locals().get("wkday_overall_df"),
                locals().get("wkend_overall_df"),
                stops_df=locals().get("detail_df_stops"),
            )
            station_source = df if isinstance(df, pd.DataFrame) and "id" in df.columns else baby_elvis_merged_df_filtered
            reverse_routes_export = attach_boarding_station(reverse_routes_export, station_source, station_names)
            reverse_diff_export = attach_boarding_station(reverse_diff_export, station_source, station_names)
        except Exception as station_exc:
            print(f"[Reverse routes] Boarding station not added: {station_exc}")

        try:
            direction_source = df if isinstance(df, pd.DataFrame) and "id" in df.columns else baby_elvis_merged_df_filtered
            reverse_routes_export = attach_direction_check(reverse_routes_export, direction_source)
            reverse_diff_export = attach_direction_check(reverse_diff_export, direction_source)
        except Exception as direction_exc:
            print(f"[Reverse routes] Direction check not added: {direction_exc}")

        # Ensure all expected columns are present
        expected_reverse_columns = ['id', 'ROUTE_SURVEYEDCode', 'ROUTE_SURVEYED', 'TIME_PERIOD', 'DAY_TYPE', 'FINAL_DIRECTION_CODE', 'FINAL_DIRECTION_NAME', 'BOARDING_STATION_ID', 'BOARDING_STATION', 'Type', 'DIRECTION_CHECK', 'REVERSE_TRIPS_STATUS', 'COMPLETED By', 'URL']
        for col in expected_reverse_columns:
            if col not in reverse_routes_export.columns:
                reverse_routes_export[col] = ''
            if col not in reverse_diff_export.columns:
                reverse_diff_export[col] = ''

        reverse_routes_export = reverse_routes_export[expected_reverse_columns]
        reverse_diff_export = reverse_diff_export[expected_reverse_columns]

        # Data type conversion to match Excel/Snowflake schema
        # Convert numeric columns to appropriate types
        numeric_columns = ['CR_Early_AM', 'CR_AM_Peak', 'CR_Midday', 'CR_PM_Peak', 'CR_Evening', 
                        'CR_Total', 'DB_Early_AM', 'DB_AM_Peak', 'DB_Midday', 'DB_PM_Peak', 
                        'DB_Evening', 'DB_Total', 'EARLY_AM_DIFFERENCE', 'AM_DIFFERENCE', 
                        'Midday_DIFFERENCE', 'PM_DIFFERENCE', 'Evening_DIFFERENCE', 'Total_DIFFERENCE']

        for col in numeric_columns:
            if col in route_comparison_export.columns:
                route_comparison_export[col] = pd.to_numeric(route_comparison_export[col], errors='coerce').fillna(0).astype(int)

        # Convert ID columns to string
        for df_export in [reverse_routes_export, reverse_diff_export]:
            if 'id' in df_export.columns:
                df_export['id'] = df_export['id'].astype(str)

        # Handle NaN values
        route_comparison_export = route_comparison_export.fillna(0)
        reverse_routes_export = reverse_routes_export.fillna('')
        reverse_diff_export = reverse_diff_export.fillna('')

    elif project == 'KCATA RAIL':
        # For comparison dataframes (with route level goals)
        for df in [wkend_comparison_df, wkday_comparison_df]:
            df.rename(columns={
                'CR_Early_AM': '(1) Goal',
                'CR_AM_Peak': '(2) Goal',
                'CR_Midday': '(3) Goal',
                'CR_PM_Peak': '(4) Goal', 
                'CR_Evening': '(5) Goal',
                'DB_Early_AM_Peak': '(1) Collect',
                'DB_AM_Peak': '(2) Collect',
                'DB_Midday': '(3) Collect',
                'DB_PM_Peak': '(4) Collect',
                'DB_Evening': '(5) Collect',
                'Early_AM_DIFFERENCE': '(1) Remain',
                'AM_DIFFERENCE': '(2) Remain',
                'Midday_DIFFERENCE': '(3) Remain',
                'PM_PEAK_DIFFERENCE': '(4) Remain',
                'Evening_DIFFERENCE': '(5) Remain',
                'CR_Overall_Goal': 'Route Level Goal',
                'DB_Total': '# of Surveys',
                'Total_DIFFERENCE': 'Remaining'
            }, inplace=True)

        # For route direction dataframes (without route level goals)
        for df in [wkday_route_direction_df, wkend_route_direction_df]:
            df.rename(columns={
                'CR_Early_AM': '(1) Goal',
                'CR_AM_Peak': '(2) Goal',
                'CR_Midday': '(3) Goal',
                'CR_PM_Peak': '(4) Goal',
                'CR_Evening': '(5) Goal',
                'DB_Early_AM_Peak': '(1) Collect',
                'DB_AM_Peak': '(2) Collect',
                'DB_Midday': '(3) Collect',
                'DB_PM_Peak': '(4) Collect',
                'DB_Evening': '(5) Collect',
                'Early_AM_DIFFERENCE': '(1) Remain',
                'AM_DIFFERENCE': '(2) Remain',
                'Midday_DIFFERENCE': '(3) Remain',
                'PM_PEAK_DIFFERENCE': '(4) Remain',
                'Evening_DIFFERENCE': '(5) Remain'
            }, inplace=True)

        # For station-wise route dataframes
        for df in [wkday_stationwise_route_df, wkend_stationwise_route_df]:
            df.rename(columns={
                'CR_Early_AM': '(1) Goal',
                'CR_AM_Peak': '(2) Goal',
                'CR_Midday': '(3) Goal',
                'CR_PM_Peak': '(4) Goal',
                'CR_Evening': '(5) Goal',
                'DB_Early_AM_Peak': '(1) Collect',
                'DB_AM_Peak': '(2) Collect',
                'DB_Midday': '(3) Collect',
                'DB_PM_Peak': '(4) Collect',
                'DB_Evening': '(5) Collect',
                'Early_AM_DIFFERENCE': '(1) Remain',
                'AM_DIFFERENCE': '(2) Remain',
                'Midday_DIFFERENCE': '(3) Remain',
                'PM_PEAK_DIFFERENCE': '(4) Remain',
                'Evening_DIFFERENCE': '(5) Remain'
            }, inplace=True)

        # Merge route names for comparison dataframes
        wkday_comparison_df = wkday_comparison_df.merge(
            detail_df_xfers[['ETC_ROUTE_ID', 'ETC_ROUTE_NAME']],
            left_on='ROUTE_SURVEYEDCode',
            right_on='ETC_ROUTE_ID',
            how='left'
        )
        wkday_comparison_df.rename(columns={'ETC_ROUTE_NAME': 'ROUTE_SURVEYED'}, inplace=True)
        wkday_comparison_df.drop(columns=['ETC_ROUTE_ID'], inplace=True)

        wkend_comparison_df = wkend_comparison_df.merge(
            detail_df_xfers[['ETC_ROUTE_ID', 'ETC_ROUTE_NAME']],
            left_on='ROUTE_SURVEYEDCode',
            right_on='ETC_ROUTE_ID',
            how='left'
        )
        wkend_comparison_df.rename(columns={'ETC_ROUTE_NAME': 'ROUTE_SURVEYED'}, inplace=True)
        wkend_comparison_df.drop(columns=['ETC_ROUTE_ID'], inplace=True)

        # Function to add route and station info
        def add_route_and_station_info(df, overall_df, detail_df_stops, detail_df_xfers=None):
            """Helper function to add route and station information with error handling"""
            for _, row in df.iterrows():
                # Get route information
                try:
                    route_surveyed = detail_df_stops[detail_df_stops['ETC_ROUTE_ID'] == row['ROUTE_SURVEYEDCode']]['ETC_ROUTE_NAME'].iloc[0]
                except IndexError:
                    if detail_df_xfers is not None:
                        try:
                            route_surveyed = detail_df_xfers[detail_df_xfers['ETC_ROUTE_ID'] == row['ROUTE_SURVEYEDCode']]['ETC_ROUTE_NAME'].iloc[0]
                        except IndexError:
                            route_surveyed = "Unknown Route"
                    else:
                        route_surveyed = "Unknown Route"
                
                # Get station information
                try:
                    station_name = overall_df[overall_df['STATION_ID'] == row['STATION_ID']]['STATION_NAME'].iloc[0]
                except IndexError:
                    station_name = "Unknown Station"
                
                df.loc[row.name, 'ROUTE_SURVEYED'] = route_surveyed
                df.loc[row.name, 'STATION_NAME'] = station_name

        # Apply to all dataframes
        add_route_and_station_info(wkday_route_direction_df, wkday_overall_df, detail_df_stops, detail_df_xfers)
        add_route_and_station_info(wkend_route_direction_df, wkend_overall_df, detail_df_stops, detail_df_xfers)
        add_route_and_station_info(wkday_stationwise_route_df, wkday_overall_df, detail_df_stops, detail_df_xfers)
        add_route_and_station_info(wkend_stationwise_route_df, wkend_overall_df, detail_df_stops, detail_df_xfers)
        

    def create_tables_and_insert_data(dataframes, table_info):
        print("creating table")
        # File path and dtype mapping
        dtype_mapping = {
            'object': 'VARCHAR',
            'int64': 'INTEGER',
            'float64': 'FLOAT',
            'datetime64[ns]': 'TIMESTAMP',
            'bool': 'BOOLEAN'
        }
        
        # Create Snowflake connection
        conn = create_snowflake_connection(schema)
        cur = conn.cursor()

        for sheet_name, table_name in table_info.items():
            print(f"Processing {sheet_name} into {table_name}")
            df = dataframes.get(sheet_name)
            if df is not None:
                if len(df.columns) == 0:
                    print(
                        f"Skipping {sheet_name}: DataFrame has no columns "
                        f"(would produce invalid CREATE TABLE). Table {table_name} left unchanged."
                    )
                    continue
                # Drop duplicate columns before creating table
                df = df.loc[:, ~df.columns.duplicated()]
                
                # Convert column names to strings to avoid attribute errors
                df.columns = df.columns.astype(str)
                
                # SPECIAL HANDLING FOR PIVOT TABLES - Ensure first column is properly typed
                if sheet_name in ['By_Interviewer', 'By_Route']:
                    # Get the first column name
                    first_col = df.columns[0]
                    # Ensure the first column is treated as string
                    df[first_col] = df[first_col].astype(str)
                    print(f"Converted first column '{first_col}' to string for sheet {sheet_name}")
                
                # Convert date columns to proper datetime format
                for col in df.columns:
                    col_str = str(col)  # Ensure column name is string
                    if 'date' in col_str.lower() or 'completed' in col_str.lower():
                        try:
                            df[col] = pd.to_datetime(df[col], errors='coerce')
                            # Convert to date string format that Snowflake understands
                            df[col] = df[col].dt.strftime('%Y-%m-%d %H:%M:%S')
                        except Exception as e:
                            print(f"Could not convert column {col} to datetime: {str(e)}")
                            # If conversion fails, keep as string
                            df[col] = df[col].astype(str)

                # Ensure all columns are properly typed
                for col in df.columns:
                    # Skip the first column for pivot tables as we already handled it
                    if sheet_name in ['By_Interviewer', 'By_Route'] and col == df.columns[0]:
                        continue
                        
                    if df[col].dtype == 'object':
                        try:
                            # Try converting to numeric first for numeric-looking strings
                            df[col] = pd.to_numeric(df[col], errors='ignore')
                            # If conversion worked but we want to keep as string for certain columns
                            if col.lower() in ['interviewer', 'route', 'interv_init']:
                                df[col] = df[col].astype(str)
                        except:
                            # If that fails, keep as string
                            df[col] = df[col].astype(str)

                # Drop the table if it exists
                drop_table_sql = f"DROP TABLE IF EXISTS {table_name};"
                cur.execute(drop_table_sql)
                print(f"Table {table_name} dropped successfully (if it existed).")

                # Dynamically generate the CREATE TABLE statement
                create_table_sql = f"CREATE TABLE {table_name} (\n"
                for column, dtype in df.dtypes.items():
                    sanitized_column = f'"{column}"'  # Handle special characters
                    snowflake_dtype = dtype_mapping.get(str(dtype), 'VARCHAR')
                    
                    # Special handling for first columns of pivot tables
                    if sheet_name in ['By_Interviewer', 'By_Route'] and column == df.columns[0]:
                        snowflake_dtype = 'VARCHAR'  # Force VARCHAR for the first column
                        
                    create_table_sql += f"  {sanitized_column} {snowflake_dtype},\n"
                create_table_sql = create_table_sql.rstrip(",\n") + "\n);"

                # Execute the CREATE TABLE statement
                cur.execute(create_table_sql)
                print(f"Table {table_name} created successfully.")

                # Insert data into the Snowflake table
                try:
                    write_pandas(conn, df, table_name=table_name.upper())
                    print(f"Data inserted into table {table_name} successfully.")
                except Exception as e:
                    print(f"Error writing to table {table_name}: {str(e)}")
                    # Try again with all columns as strings if first attempt fails
                    df = df.astype(str)
                    write_pandas(conn, df, table_name=table_name.upper())
                    print(f"Data inserted as strings into table {table_name}")

        # Close the Snowflake connection
        cur.close()
        conn.close()



    # if project=='KCATA' or project=='ACTRANSIT' or project=='SALEM' or project == 'LACMTA_FEEDER':
    if project:
        # Check if weekend data exists
        has_weekend_data = False
        weekend_dataframes = {}
        # Define columns that might need to be dropped
        columns_to_possibly_drop = ['CR_Total', 'Total_DIFFERENCE']
        try:
            # Safe column dropping - only drop columns that actually exist
            wkend_route_dir_cols_to_drop = [col for col in columns_to_possibly_drop if col in wkend_route_direction_df.columns]
            wkend_comparison_cols_to_drop = [col for col in columns_to_possibly_drop if col in wkend_comparison_df.columns]
            if 'wkend_route_direction_df' in locals() and wkend_route_direction_df is not None:
                weekend_dataframes.update({
                    'WkEND Route DIR Comparison': wkend_route_direction_df.drop(columns=wkend_route_dir_cols_to_drop),
                    'WkEND RAW DATA': weekend_raw_df,
                    'WkEND Time Data': wkend_time_value_df,
                    'WkEND Route Comparison': wkend_comparison_df.drop(columns=wkend_comparison_cols_to_drop)
                })
                has_weekend_data = True
        except NameError:
            has_weekend_data = False

        # Safe column dropping for weekday data - only drop columns that actually exist
        wkday_route_dir_cols_to_drop = [col for col in columns_to_possibly_drop if col in wkday_route_direction_df.columns]
        wkday_comparison_cols_to_drop = [col for col in columns_to_possibly_drop if col in wkday_comparison_df.columns]
        # DataFrames preparation - start with common dataframes
        dataframes = {
            'WkDAY Route DIR Comparison': wkday_route_direction_df.drop(columns=wkday_route_dir_cols_to_drop),
            'WkDAY RAW DATA': weekday_raw_df,
            'WkDAY Time Data': wkday_time_value_df,
            'WkDAY Route Comparison': wkday_comparison_df.drop(columns=wkday_comparison_cols_to_drop),
            'LAST SURVEY DATE': latest_date_df,
            'By_Interviewer': interviewer_pivot,
            'By_Route': route_pivot,
            'Survey_Detail': detail_table,
            'Surveyor Report': survey_report_df,
            'Route Report': route_report_df,
            'Surveyor Report with Date': survey_report_by_date_df,
            'Route Report with Date': route_report_by_date_df,
            'Route Comparison': route_comparison_export,
            'Reverse Routes': reverse_routes_export,
            'Reverse Routes Difference': reverse_diff_export,
            'LOW RESPONSE QUESTIONS': low_response_questions_df,
            'Refusal Analysis Report': refusal_analysis_df,
            'Refusal Race Report': refusal_race_df,
            'Demographic Review': demographic_review_df,
            'Refusal Blanks Totals': refusal_blanks_totals_df,
            'Refusal Blanks Daily': refusal_blanks_daily_df,
        }

        # Add weekend dataframes only if they exist
        if has_weekend_data:
            dataframes.update(weekend_dataframes)

        if is_rail_project(project) and project != "KCATA RAIL":
            drop_sw = ["CR_Total", "Total_DIFFERENCE", "DB_Total"]
            if "wkday_stationwise_route_df" in locals() and wkday_stationwise_route_df is not None:
                dataframes["WkDAY Stationwise Comparison"] = wkday_stationwise_route_df.drop(
                    columns=[c for c in drop_sw if c in wkday_stationwise_route_df.columns]
                )
            if "wkend_stationwise_route_df" in locals() and wkend_stationwise_route_df is not None:
                dataframes["WkEND Stationwise Comparison"] = wkend_stationwise_route_df.drop(
                    columns=[c for c in drop_sw if c in wkend_stationwise_route_df.columns]
                )

        # Table mapping - include weekend tables conditionally
        table_info = {
            'WkDAY RAW DATA': 'wkday_raw', 
            'WkDAY Route Comparison': 'wkday_comparison', 
            'WkDAY Route DIR Comparison': 'wkday_dir_comparison', 
            'WkDAY Time Data': 'wkday_time_data',
            'LAST SURVEY DATE': 'last_survey_date',
            'By_Interviewer': 'by_interv_totals',
            'By_Route': 'by_route_totals',
            'Survey_Detail': 'survey_detail_totals',
            'Surveyor Report': 'surveyor_report_trends',
            'Route Report': 'route_report_trends',
            'Surveyor Report with Date': 'surveyor_report_date_trends',
            'Route Report with Date': 'route_report_date_trends',
            'Route Comparison': 'route_comparison',
            'Reverse Routes': 'reverse_routes',
            'Reverse Routes Difference': 'reverse_routes_difference',
            'LOW RESPONSE QUESTIONS': 'low_response_questions',
            'Refusal Analysis Report': 'refusal_analysis_report',
            'Refusal Race Report': 'refusal_race_report',
            'Demographic Review': 'demographic_review',
            'Refusal Blanks Totals': 'refusal_blanks_totals',
            'Refusal Blanks Daily': 'refusal_blanks_daily',
        }
        if "WkDAY Stationwise Comparison" in dataframes:
            table_info["WkDAY Stationwise Comparison"] = "wkday_stationwise_comparison"
        if "WkEND Stationwise Comparison" in dataframes:
            table_info["WkEND Stationwise Comparison"] = "wkend_stationwise_comparison"

        # Add weekend table mappings only if weekend data exists
        if has_weekend_data:
            table_info.update({
                'WkEND RAW DATA': 'wkend_raw', 
                'WkEND Route Comparison': 'wkend_comparison', 
                'WkEND Route DIR Comparison': 'wkend_dir_comparison', 
                'WkEND Time Data': 'wkend_time_data'
            })

        # # CREATE EXCEL FILE WITH ALL SHEETS
        # timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        # excel_filename = f"{project}_survey_report_{timestamp}.xlsx"
        
        # try:
        #     with pd.ExcelWriter(excel_filename, engine='openpyxl') as writer:
        #         # Write each dataframe to a separate sheet
        #         for sheet_name, dataframe in dataframes.items():
        #             if dataframe is not None and not dataframe.empty:
        #                 # Special handling for different sheet types
        #                 if sheet_name == 'Survey_Detail':
        #                     dataframe.to_excel(writer, sheet_name=sheet_name, index=False)
        #                 else:
        #                     dataframe.to_excel(writer, sheet_name=sheet_name, index=True)
                        
        #                 # Auto-adjust column widths for better readability
        #                 worksheet = writer.sheets[sheet_name]
        #                 for column in worksheet.columns:
        #                     max_length = 0
        #                     column_letter = column[0].column_letter
        #                     for cell in column:
        #                         try:
        #                             if len(str(cell.value)) > max_length:
        #                                 max_length = len(str(cell.value))
        #                         except:
        #                             pass
        #                     adjusted_width = min(max_length + 2, 50)
        #                     worksheet.column_dimensions[column_letter].width = adjusted_width
            
        #     print(f"✅ Excel file '{excel_filename}' created successfully!")
        #     print(f"📊 Sheets included: {len(dataframes)}")
            
        # except Exception as e:
        #     print(f"❌ Error creating Excel file: {e}")


    elif project == 'KCATA RAIL':
        def safe_drop_columns(df, columns_to_drop):
            """Safely drop columns that exist in the DataFrame"""
            existing_cols = [col for col in columns_to_drop if col in df.columns]
            return df.drop(columns=existing_cols, errors='ignore')
        # Create dictionaries for dataframes and table info similar to TUCSON RAIL
        dataframes = {
            'WkDAY Route DIR Comparison': safe_drop_columns(wkday_route_direction_df, ['STATION_ID_SPLITTED', 'CR_Total', 'Total_DIFFERENCE']),
            'WkEND Route DIR Comparison': safe_drop_columns(wkend_route_direction_df, ['STATION_ID_SPLITTED', 'CR_Total', 'Total_DIFFERENCE']),
            'WkEND Time Data': wkend_time_value_df,
            'WkDAY Time Data': wkday_time_value_df,
            'WkEND Stationwise Comparison': safe_drop_columns(wkend_stationwise_route_df, ['CR_Total', 'Total_DIFFERENCE', 'DB_Total']),
            'WkDAY Stationwise Comparison': safe_drop_columns(wkday_stationwise_route_df, ['CR_Total', 'Total_DIFFERENCE', 'DB_Total']),
            'WkDAY Route Comparison': safe_drop_columns(wkday_comparison_df, ['CR_Total', 'DB_AM_IDS', 'DB_Midday_IDS', 'DB_PM_IDS', 'DB_Evening_IDS', 'Total_DIFFERENCE']),
            'WkEND Route Comparison': safe_drop_columns(wkend_comparison_df, ['CR_Total', 'DB_AM_IDS', 'DB_Midday_IDS', 'DB_PM_IDS', 'DB_Evening_IDS', 'Total_DIFFERENCE']),
            "WkDAY RAW DATA": weekday_raw_df[['id', 'LocalTime', 'DATE_SUBMITTED', route_survey_column[0], 'ROUTE_SURVEYED', 'BOARDING LOCATION', 'ALIGHTING LOCATION', time_column[0], time_period_column[0], 'Day', 'ElvisStatus']],
            'WkEND RAW DATA': weekend_raw_df[['id', 'LocalTime', 'DATE_SUBMITTED', route_survey_column[0], 'ROUTE_SURVEYED', 'BOARDING LOCATION', 'ALIGHTING LOCATION', time_column[0], time_period_column[0], 'Day', 'ElvisStatus']],
            'LAST SURVEY DATE': latest_date_df
        }
        
        table_info = {
            'WkDAY RAW DATA': 'wkday_raw', 
            'WkEND RAW DATA': 'wkend_raw', 
            'WkEND Stationwise Comparison': 'wkday_stationwise_comparison', 
            'WkDAY Stationwise Comparison': 'wkend_stationwise_comparison',
            'WkDAY Route Comparison': 'wkday_comparison', 
            'WkDAY Route DIR Comparison': 'wkday_dir_comparison', 
            'WkEND Route Comparison': 'wkend_comparison', 
            'WkEND Route DIR Comparison': 'wkend_dir_comparison', 
            'WkEND Time Data': 'wkend_time_data', 
            'WkDAY Time Data': 'wkday_time_data',
            'LAST SURVEY DATE': 'last_survey_date',
        }


    # Separate Saturday / Sunday tables (setting ON only). Same steps, in the same
    # order, as the Weekend tables above, using the surveys already cleaned here:
    # no second MySQL download and no repeat alert emails.
    if sat_sun_cr:
        _day_col = "Day" if (weekend_df is not None and "Day" in weekend_df.columns) else None
        for _day, (_day_overall, _day_route) in sat_sun_cr.items():
            _day_prefix = SAT_SUN_TABLE_PREFIXES[_day]
            if _day_overall is None:
                continue
            _day_surveys = (
                weekend_df[weekend_df[_day_col].astype(str).str.strip() == SAT_SUN_SURVEY_DAY[_day]].copy()
                if _day_col else weekend_df.iloc[0:0].copy()
            )
            try:
                _day_time = create_time_value_df_with_display(
                    _day_overall, _day_surveys, time_column, project, time_period_config
                )
                _day_dir = create_route_direction_level_df(
                    _day_overall, _day_surveys, time_column, project, time_period_config
                )
                _day_comp = copy.deepcopy(create_route_level_df(
                    _day_overall, _day_route, _day_surveys, time_column, project, time_period_config
                ))
                if not _day_comp.empty:
                    for index, row in _day_comp.iterrows():
                        _day_comp.loc[index, 'Total_DIFFERENCE'] = math.ceil(max(0, (row['CR_Total'] - row['DB_Total'])))
                else:
                    _day_comp['Total_DIFFERENCE'] = 0
                if rename_dict:
                    _day_comp.rename(columns={**rename_dict,
                        'CR_Overall_Goal': 'Route Level Goal',
                        'DB_Total': '# of Surveys',
                        'Overall_Goal_DIFFERENCE': 'Remaining'}, inplace=True)
                    _day_dir.rename(columns=rename_dict, inplace=True)
                    _day_comp = apply_cr_sort(add_route_names(_day_comp))
                    _day_dir = apply_cr_sort(add_route_names(_day_dir))
                    try:
                        _day_comp = _day_comp.merge(
                            detail_df_xfers[['ETC_ROUTE_ID', 'ETC_ROUTE_NAME']],
                            left_on='ROUTE_SURVEYEDCode',
                            right_on='ETC_ROUTE_ID',
                            how='left'
                        )
                        _day_comp.rename(columns={'ETC_ROUTE_NAME': 'ROUTE_SURVEYED'}, inplace=True)
                        _day_comp.drop(columns=['ETC_ROUTE_ID'], inplace=True)
                    except NameError as e:
                        print(f"{_day} comparison route-name merge skipped: {e}")
                _drop = ['CR_Total', 'Total_DIFFERENCE']
                _day_label = SAT_SUN_SURVEY_DAY[_day].upper()
                dataframes[f'{_day_label} Route DIR Comparison'] = _day_dir.drop(
                    columns=[c for c in _drop if c in _day_dir.columns]
                )
                dataframes[f'{_day_label} Route Comparison'] = _day_comp.drop(
                    columns=[c for c in _drop if c in _day_comp.columns]
                )
                dataframes[f'{_day_label} Time Data'] = _day_time
                table_info[f'{_day_label} Route DIR Comparison'] = f'{_day_prefix}wkend_dir_comparison'
                table_info[f'{_day_label} Route Comparison'] = f'{_day_prefix}wkend_comparison'
                table_info[f'{_day_label} Time Data'] = f'{_day_prefix}wkend_time_data'
                print(f"{_day_label}: {len(_day_surveys)} surveys, {len(_day_comp)} routes, {len(_day_dir)} directions")
            except Exception as _day_exc:
                # Never let the Saturday/Sunday extra break the normal Sync.
                print(f"{_day_label if '_day_label' in locals() else _day} tables skipped: {_day_exc}")

    # Call the function. A CATS rail pass prefixes every table so the
    # bus tables already written in this schema are left in place.
    print("Final call")
    create_tables_and_insert_data(dataframes, _prefix_table_info(table_info, table_prefix))

    print("Files Uploaded SuccessFully")
    if not table_prefix:
        try:
            cs_review_df = build_cs_review_for_project(project, PROJECTS.get(project) or {})
            if cs_review_df is not None:
                create_tables_and_insert_data(
                    {'CS Demographic Review': cs_review_df},
                    {'CS Demographic Review': CS_REVIEW_TABLE},
                )
                print("CS Demographic Review uploaded successfully")
        except Exception as e:
            print(f"[CS survey] CS Demographic Review not refreshed for {project}: {e}")
    if cats_page_weekday is not None:
        _write_cats_rail_page_tables(
            project,
            schema,
            cats_page_weekday,
            cats_page_weekend,
            cats_page_time_column,
            cats_page_stops,
            read_excel_from_s3,
            bucket_name,
            create_tables_and_insert_data,
        )


def _write_cats_rail_page_tables(
    project,
    schema,
    weekday_df,
    weekend_df,
    time_column,
    stops_df,
    read_excel_from_s3,
    bucket_name,
    insert_tables,
):
    """Write embedded rail page tables from surveys that are already cleaned.

    Used by CATS (sibling RAIL project) and by Rail Station Goals (same CR).
    Does not download MySQL again and does not re-run bus cleaning.
    Reads rail CR sheets and writes rail_ tables in the bus schema.
    """
    time_config_project, files = embedded_rail_cr_source(project)
    if not files or not time_config_project:
        return None

    missing = missing_rail_cr_sheets(bucket_name, files.get("cr"))
    if missing:
        msg = (
            f"Rail Station Goals is enabled for {project}, but the CR file is missing "
            f"rail goal sheet(s): {', '.join(missing)}. "
            "Add WkDAY-RAIL, WkDAY-RailTotal, WkEND-RAIL, and WkEND-RailTotal to the CR, "
            "then run Sync again."
        )
        print(msg)
        try:
            st.warning(msg)
        except Exception:
            pass
        return None

    print(
        f"Embedded rail pages: building rail_ tables in {schema} "
        f"(source project={time_config_project}) from surveys already cleaned."
    )
    try:
        wkday_overall_df = read_excel_from_s3(bucket_name, files["cr"], "WkDAY-RAIL")
        wkend_overall_df = read_excel_from_s3(bucket_name, files["cr"], "WkEND-RAIL")
        wkday_route_df = read_excel_from_s3(bucket_name, files["cr"], "WkDAY-RailTotal")
        wkend_route_df = read_excel_from_s3(bucket_name, files["cr"], "WkEND-RailTotal")
    except Exception as exc:
        msg = (
            f"Rail Station Goals is enabled for {project}, but rail CR goals could not be read: {exc}"
        )
        print(msg)
        try:
            st.warning(msg)
        except Exception:
            pass
        return None
    if stops_df is None:
        stops_df = read_excel_from_s3(bucket_name, files["details"], "STOPS")
    for frame in (wkday_overall_df, wkend_overall_df):
        if frame is None or frame.empty:
            continue
        if "LS_NAME_CODE" in frame.columns:
            frame.dropna(subset=["LS_NAME_CODE"], inplace=True)
        if "STATION_ID" in frame.columns:
            frame["STATION_ID_SPLITTED"] = frame["STATION_ID"].apply(lambda x: str(x).split("_")[-1])

    weekday_df = weekday_df.copy() if isinstance(weekday_df, pd.DataFrame) else pd.DataFrame()
    weekend_df = weekend_df.copy() if isinstance(weekend_df, pd.DataFrame) else pd.DataFrame()
    for rail_df in (weekday_df, weekend_df):
        if rail_df.empty:
            continue
        stop_cols = check_all_characters_present(rail_df, ["stoponclntid"])
        if stop_cols:
            rail_df["STATION_ID"] = rail_df[stop_cols[0]].astype(str)
        elif "STOP_ON_CLINTID_NEW" in rail_df.columns:
            rail_df["STATION_ID"] = rail_df["STOP_ON_CLINTID_NEW"].astype(str)
        if "STATION_ID" in rail_df.columns:
            rail_df["STATION_ID_SPLITTED"] = rail_df["STATION_ID"].apply(lambda x: str(x).split("_")[-1])

    weekday_df = apply_rail_cr_directional_logic(weekday_df, wkday_overall_df, stops_df=stops_df)
    weekend_df = apply_rail_cr_directional_logic(weekend_df, wkend_overall_df, stops_df=stops_df)
    rail_routes, rail_stations = _rail_cr_route_and_station_ids(wkday_overall_df, wkend_overall_df)
    weekday_df = filter_surveys_to_rail_cr(weekday_df, rail_routes, rail_stations)
    weekend_df = filter_surveys_to_rail_cr(weekend_df, rail_routes, rail_stations)
    print(
        f"Embedded rail pages: weekday {len(weekday_df)}, weekend {len(weekend_df)}. "
        "MySQL stayed closed."
    )

    time_period_config = get_time_period_config(time_config_project)
    wkday_time_df = create_time_value_df_with_display(
        wkday_overall_df, weekday_df, time_column, time_config_project, time_period_config
    )
    wkend_time_df = create_time_value_df_with_display(
        wkend_overall_df, weekend_df, time_column, time_config_project, time_period_config
    )
    wkday_dir_df = create_route_direction_level_df(
        wkday_overall_df, weekday_df, time_column, time_config_project, time_period_config
    )
    wkend_dir_df = create_route_direction_level_df(
        wkend_overall_df, weekend_df, time_column, time_config_project, time_period_config
    )
    wkday_comparison_df = create_route_level_df(
        wkday_overall_df, wkday_route_df, weekday_df, time_column, time_config_project, time_period_config
    )
    wkend_comparison_df = create_route_level_df(
        wkend_overall_df, wkend_route_df, weekend_df, time_column, time_config_project, time_period_config
    )

    def _fill_difference(frame):
        if frame is None or frame.empty or "CR_Total" not in frame.columns or "DB_Total" not in frame.columns:
            return frame
        frame = frame.copy()
        frame["Total_DIFFERENCE"] = [
            math.ceil(max(0, (row["CR_Total"] - row["DB_Total"])))
            for _, row in frame.iterrows()
        ]
        return frame

    wkday_comparison_df = _fill_difference(wkday_comparison_df)
    wkend_comparison_df = _fill_difference(wkend_comparison_df)
    goal_rename = {
        "CR_Overall_Goal": "Route Level Goal",
        "DB_Total": "# of Surveys",
        "Overall_Goal_DIFFERENCE": "Remaining",
    }
    period_rename = get_time_period_rename_dict(time_config_project) or {}
    wkday_comparison_df = wkday_comparison_df.rename(columns={**period_rename, **goal_rename})
    wkend_comparison_df = wkend_comparison_df.rename(columns={**period_rename, **goal_rename})
    wkday_dir_df = wkday_dir_df.rename(columns=period_rename)
    wkend_dir_df = wkend_dir_df.rename(columns=period_rename)
    drop_cols = ["CR_Total", "Total_DIFFERENCE", "DB_Total"]
    wkday_station_df = wkday_dir_df.drop(columns=[c for c in drop_cols if c in wkday_dir_df.columns], errors="ignore")
    wkend_station_df = wkend_dir_df.drop(columns=[c for c in drop_cols if c in wkend_dir_df.columns], errors="ignore")

    dataframes = {
        "WkDAY Route Comparison": wkday_comparison_df,
        "WkEND Route Comparison": wkend_comparison_df,
        "WkDAY Route DIR Comparison": wkday_dir_df,
        "WkEND Route DIR Comparison": wkend_dir_df,
        "WkDAY Time Data": wkday_time_df,
        "WkEND Time Data": wkend_time_df,
        "WkDAY Stationwise Comparison": wkday_station_df,
        "WkEND Stationwise Comparison": wkend_station_df,
    }
    table_info = {
        "WkDAY Route Comparison": "wkday_comparison",
        "WkEND Route Comparison": "wkend_comparison",
        "WkDAY Route DIR Comparison": "wkday_dir_comparison",
        "WkEND Route DIR Comparison": "wkend_dir_comparison",
        "WkDAY Time Data": "wkday_time_data",
        "WkEND Time Data": "wkend_time_data",
        "WkDAY Stationwise Comparison": "wkday_stationwise_comparison",
        "WkEND Stationwise Comparison": "wkend_stationwise_comparison",
    }
    insert_tables(dataframes, _prefix_table_info(table_info, CATS_RAIL_TABLE_PREFIX))
    print(f"Embedded rail pages: rail_ tables written in {schema}.")