import os
import csv
import html
import hmac
import re
from io import StringIO
from urllib.parse import urlencode
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
import jwt
import time
import bcrypt
import base64
import secrets
import smtplib
import streamlit as st
import snowflake.connector
from dotenv import load_dotenv
from email.mime.text import MIMEText
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
import logging
import threading
import streamlit.components.v1 as components

# Set up basic logging (warnings/errors only in production runtime)
logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)
logging.getLogger("botocore").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger("boto3").setLevel(logging.WARNING)
logging.getLogger("streamlit").setLevel(logging.WARNING)
load_dotenv()
APP_CONFIG_SCHEMA = os.getenv("APP_CONFIG_SCHEMA", "APP_CONFIG").strip() or "APP_CONFIG"

# Shared secret for ADMIN self-signup links. Same token is reused until rotated in .env.
STAFF_ADMIN_SIGNUP_TOKEN = (os.getenv("STAFF_ADMIN_SIGNUP_TOKEN") or "").strip()
STAFF_SIGNUP_ROLES = ("CLEANING", "USER", "ADMIN")
_STAFF_SIGNUP_ROLE_LABELS = {
    "CLEANING": "Cleaning Team",
    "USER": "User (staff)",
    "ADMIN": "Admin",
}


def _force_https(url: str) -> str:
    """Prefer https for public app links (emails, bookmarks, signup URLs)."""
    if not url:
        return url
    if url.startswith("http://"):
        return "https://" + url[len("http://"):]
    return url


# Canonical public URL of this Streamlit app. Override via APP_PUBLIC_BASE_URL in .env.
_APP_PUBLIC_BASE_URL = _force_https(
    (os.getenv("APP_PUBLIC_BASE_URL") or "https://odcollection.etc-research.com").rstrip("/")
)


def app_public_url(path_with_query: str = "/") -> str:
    """Build an absolute HTTPS URL to this app for use outside the browser (e.g. activation emails)."""
    if not path_with_query.startswith("/"):
        path_with_query = "/" + path_with_query
    return f"{_APP_PUBLIC_BASE_URL}{path_with_query}"


def app_public_page_link(page: str, token: str) -> str:
    """Build a magic link with proper query encoding (JWTs in URLs must be encoded or they break)."""
    return f"{_APP_PUBLIC_BASE_URL}/?{urlencode({'page': page, 'token': token})}"


def staff_signup_url(role: str, include_admin_token: bool = True) -> str:
    """Build a role-specific staff signup deep-link. ADMIN links include the shared env token."""
    role_key = (role or "").strip().upper()
    params = {"page": "staff_signup", "role": role_key}
    if role_key == "ADMIN" and include_admin_token and STAFF_ADMIN_SIGNUP_TOKEN:
        params["token"] = STAFF_ADMIN_SIGNUP_TOKEN
    return f"{_APP_PUBLIC_BASE_URL}/?{urlencode(params)}"


def _admin_signup_token_ok(provided) -> bool:
    expected = STAFF_ADMIN_SIGNUP_TOKEN
    if not expected:
        return False
    return hmac.compare_digest(str(provided or ""), expected)


def _smtp_port() -> int:
    try:
        return int(os.getenv("EMAIL_PORT") or "587")
    except (TypeError, ValueError):
        return 587


def _query_param_first(key: str, default=None):
    """Streamlit may return a list for a query key; take the first value for stable token/page reads."""
    v = st.query_params.get(key, default)
    if v is None:
        return default
    if isinstance(v, (list, tuple)):
        return str(v[0]) if v else default
    return str(v)


_AUTH_RETURN_PAGES = {"login", "client_login"}


def _safe_auth_page(page: str) -> str:
    """Only allow known in-app login pages as a post-auth redirect."""
    page = str(page or "").strip().lower()
    return page if page in _AUTH_RETURN_PAGES else "login"


def _login_page_for_role(role: str) -> str:
    return "client_login" if str(role or "").upper() == "CLIENT" else "login"

JWT_SECRET = os.getenv("JWT_SECRET")
JWT_ALGORITHM = os.getenv("JWT_ALGORITHM")
EMAIL_HOST = os.getenv("EMAIL_HOST")
EMAIL_PORT = os.getenv("EMAIL_PORT")
EMAIL_ADDRESS = os.getenv("EMAIL_ADDRESS")
EMAIL_PASSWORD = os.getenv("EMAIL_PASSWORD")


# Load the private key from the file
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

def user_connect_to_snowflake():
    return snowflake.connector.connect(
        user=os.getenv('SNOWFLAKE_USER'),
        private_key= private_key_bytes,
        account=os.getenv('SNOWFLAKE_ACCOUNT'),
        warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
        database=os.getenv('SNOWFLAKE_DATABASE'),
        authenticator="SNOWFLAKE_JWT",
        schema='user',
        role=os.getenv('SNOWFLAKE_ROLE'),
    )

# schema_value = {'TUCSON': 'tucson_bus','TUCSON RAIL': 'tucson_rail','VTA': 'public', 'UTA': 'uta_rail', 'STL':'stl_bus', 'KCATA': 'kcata_bus', 'KCATA RAIL': 'kcata_rail', 'ACTRANSIT': 'actransit_bus', 'SALEM': 'salem_bus'}
# schema_value = {'LACMTA_FEEDER': 'lacmta_feeder_bus', 'SALEM': 'salem_bus', 'ACTRANSIT': 'actransit_bus', 'KCATA': 'kcata_bus', 'KCATA RAIL': 'kcata_rail'}
FRONTEND_HIDDEN_PROJECTS = frozenset({
    "LACMTA_FEEDER",
    "ACTRANSIT",
    "SALEM",
    "PARKCITY",
})


def is_frontend_visible_project(project_name: str) -> bool:
    return (project_name or "").strip() not in FRONTEND_HIDDEN_PROJECTS


@st.cache_data(ttl=120, show_spinner=False)
def _active_project_configs() -> dict:
    """Active project -> base schema. Cached so page loads don't re-query Snowflake."""
    conn = user_connect_to_snowflake()
    cur = conn.cursor()

    query = f"""
    SELECT PROJECT_NAME, BASE_SCHEMA
    FROM {APP_CONFIG_SCHEMA}.PROJECT_CONFIGS
    WHERE IS_ACTIVE = TRUE
    """

    cur.execute(query)
    projects = dict(cur.fetchall())

    cur.close()
    conn.close()

    return projects


_LANDING_STATS_TTL_SECONDS = 300
_landing_stats_lock = threading.Lock()
_landing_stats_store: dict = {}
_landing_stats_threads: dict = {}


def clear_landing_stats_cache() -> None:
    """Drop cached landing-page project stats (call after a sync writes new data)."""
    with _landing_stats_lock:
        _landing_stats_store.clear()


def clear_projects_cache() -> None:
    """Drop the cached project list after project configs change."""
    try:
        _active_project_configs.clear()
    except Exception:
        pass
    clear_landing_stats_cache()


def get_projects():
    return dict(_active_project_configs())


def filter_frontend_projects(projects):
    """Remove projects hidden from dashboard/login dropdowns."""
    if not projects:
        return projects
    return {k: v for k, v in projects.items() if k not in FRONTEND_HIDDEN_PROJECTS}


def get_frontend_projects():
    return filter_frontend_projects(get_projects())


_client_access_table_ready = False


def ensure_client_project_access_table():
    """Create additive access-mapping table used for project-scoped client auth.

    Runs once per server process: the table only needs creating once, and this used
    to open an extra Snowflake connection on every client page click.
    """
    global _client_access_table_ready
    if _client_access_table_ready:
        return
    conn = user_connect_to_snowflake()
    cur = conn.cursor()
    try:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {APP_CONFIG_SCHEMA}")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {APP_CONFIG_SCHEMA}.CLIENT_PROJECT_ACCESS (
                USER_EMAIL VARCHAR NOT NULL,
                PROJECT_NAME VARCHAR NOT NULL,
                IS_ACTIVE BOOLEAN DEFAULT TRUE,
                CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                UPDATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
            )
            """
        )
        _client_access_table_ready = True
    finally:
        cur.close()
        conn.close()


def get_client_allowed_projects(email: str):
    """Return active, frontend-visible project names assigned to a client user email."""
    ensure_client_project_access_table()
    conn = user_connect_to_snowflake()
    cur = conn.cursor()
    try:
        cur.execute(
            f"""
            SELECT DISTINCT PROJECT_NAME
            FROM {APP_CONFIG_SCHEMA}.CLIENT_PROJECT_ACCESS
            WHERE LOWER(USER_EMAIL) = LOWER(%s)
              AND COALESCE(IS_ACTIVE, TRUE) = TRUE
            ORDER BY PROJECT_NAME
            """,
            (email,),
        )
        seen = []
        for row in (cur.fetchall() or []):
            name = row[0] if row else None
            if name and is_frontend_visible_project(name) and name not in seen:
                seen.append(name)
        return seen
    finally:
        cur.close()
        conn.close()


def assign_client_project(email: str, project_name: str) -> None:
    """Upsert one active project mapping for a client email."""
    ensure_client_project_access_table()
    conn = user_connect_to_snowflake()
    cur = conn.cursor()
    try:
        cur.execute(
            f"""
            UPDATE {APP_CONFIG_SCHEMA}.CLIENT_PROJECT_ACCESS
            SET IS_ACTIVE = TRUE,
                UPDATED_AT = CURRENT_TIMESTAMP()
            WHERE LOWER(USER_EMAIL) = LOWER(%s)
              AND UPPER(PROJECT_NAME) = UPPER(%s)
            """,
            (email, project_name),
        )
        if cur.rowcount == 0:
            cur.execute(
                f"""
                INSERT INTO {APP_CONFIG_SCHEMA}.CLIENT_PROJECT_ACCESS (USER_EMAIL, PROJECT_NAME, IS_ACTIVE)
                VALUES (%s, %s, TRUE)
                """,
                (email, project_name),
            )
        conn.commit()
    finally:
        cur.close()
        conn.close()


def assign_client_project_with_status(email: str, project_name: str) -> str:
    """
    Upsert one active project mapping for a client email.
    Returns: 'added' | 'reactivated' | 'already_active'
    """
    ensure_client_project_access_table()
    conn = user_connect_to_snowflake()
    cur = conn.cursor()
    try:
        cur.execute(
            f"""
            SELECT IS_ACTIVE
            FROM {APP_CONFIG_SCHEMA}.CLIENT_PROJECT_ACCESS
            WHERE LOWER(USER_EMAIL) = LOWER(%s)
              AND UPPER(PROJECT_NAME) = UPPER(%s)
            """,
            (email, project_name),
        )
        row = cur.fetchone()
        if row is None:
            cur.execute(
                f"""
                INSERT INTO {APP_CONFIG_SCHEMA}.CLIENT_PROJECT_ACCESS (USER_EMAIL, PROJECT_NAME, IS_ACTIVE)
                VALUES (%s, %s, TRUE)
                """,
                (email, project_name),
            )
            conn.commit()
            return "added"

        is_active = bool(row[0])
        if is_active:
            return "already_active"

        cur.execute(
            f"""
            UPDATE {APP_CONFIG_SCHEMA}.CLIENT_PROJECT_ACCESS
            SET IS_ACTIVE = TRUE,
                UPDATED_AT = CURRENT_TIMESTAMP()
            WHERE LOWER(USER_EMAIL) = LOWER(%s)
              AND UPPER(PROJECT_NAME) = UPPER(%s)
            """,
            (email, project_name),
        )
        conn.commit()
        return "reactivated"
    finally:
        cur.close()
        conn.close()


def get_user_basic_by_email(email: str):
    """Return user basics for an email or None."""
    conn = user_connect_to_snowflake()
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT email, username, role, is_active
            FROM user.user_table
            WHERE LOWER(email) = LOWER(%s)
            """,
            (email,),
        )
        row = cur.fetchone()
        if not row:
            return None
        return {
            "email": row[0],
            "username": row[1],
            "role": row[2],
            "is_active": bool(row[3]),
        }
    finally:
        cur.close()
        conn.close()



# Add custom CSS for styling
def add_custom_css():
    st.markdown("""
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Poppins:wght@300;400;500;600;700&display=swap');

    /* Global styles */
    .stApp {
        font-family: 'Poppins', sans-serif;
        background: linear-gradient(135deg, #005f82, #007ca5);
        margin: 0;
        min-height: 100vh;
    }
    header, footer, #MainMenu {visibility: hidden;}

    .main .block-container {
        padding: 0 !important;
        margin: 0 !important;
        width: 100% !important;
        max-width: 100% !important;
    }

    /* Proper flex container alignment */
    .auth-container {
        display: flex;
        width: 100%;
        height: 100vh;
        align-items: center;
        justify-content: center;
        gap: 0;
    }
    .stMainBlockContainer {
        padding: 4rem 10rem !important;
    }
    .left-panel {
        flex: 1.2;
        padding-left: 0rem;
        color: white;
        display: flex;
        flex-direction: column;
        justify-content: center;
        position: fixed;
        top: 50%;
        transform: translateY(-50%);
    }

    .left-panel img {
        width: 200px;
        margin-bottom: 25px;
    }

    .left-panel h1 {
        font-size: 38px;
        font-weight: 800;
        margin-bottom: 15px;
    }

    .left-panel p {
        font-size: 18px;
        opacity: 0.9;
        line-height: 1.6;
    }

    .right-panel {
        flex: 1;
        display: flex;
        justify-content: center;
        padding-right: 5rem;
    }
                
    /* Target the right panel container with custom key */
    .st-key-right-panel-box {
        background: white !important;
        padding: 35px !important;
        border-radius: 15px !important;
        box-shadow: 0 10px 30px rgba(0,0,0,0.2) !important;
    }

    /* Ensure the container fills the column */
    .st-key-right-panel-box > div {
        background: white !important;
    }
                
    /* Form card with title */
    .form-box {
        width: 100%;
        max-width: 450px;
        background: rgba(255,255,255,0.2);
        padding: 35px;
        border-radius: 15px;
        backdrop-filter: blur(14px);
        box-shadow: 0 10px 30px rgba(0,0,0,0.2);
    }

    .form-box h2 {
        font-size: 28px;
        font-weight: 700;
        color: #ffffff;
        text-align: center;
        margin-bottom: 10px;
    }
    .form-box .subtitle {
        font-size: 14px;
        text-align: center;
        color: #e0e0e0;
        margin-bottom: 25px;
    }
     
    .stTextInput > label p, .stSelectbox > label p {
       font-weight: 600 !important;
    } 
                
    .stTextInput input, {
        border-radius:8px !important;
    } 
        
    /* Fix dropdown weird split */
    .stSelectbox > div > div {
        border-radius: 8px !important;
        overflow: hidden !important;
    }
    # /*.stSelectbox > div > div > input {
    #     border: none !important;
    # }*/

    /* Inputs */
    input, select, textarea {
        border: none !important;
        border-radius: 12px !important;
        background: rgba(255,255,255,0.85) !important;
        font-size: 15px !important;
        padding: 12px !important;
    }
    input:focus, select:focus {
        outline: none !important;
    }

    /* Buttons */
    .stButton > button {
        width: 100%;
        background: #006894;
        color: white;
        padding: 12px;
        border-radius: 12px;
        border: none;
        font-weight: 600;
        transition: 0.3s ease;
    }
    .stButton > button:hover {
        transform: translateY(-2px);
        box-shadow: 0 6px 20px rgba(102,126,234,0.4);
    }

    .footer {
        text-align: center;
        margin-top: 25px;
        font-size: 13px;
    }
    .footer a {
        font-weight: 600;
    }
    </style>
    """, unsafe_allow_html=True)


_OVERLAY_CLEANUP_JS = """
(function () {
    function scrub(doc) {
        if (!doc || !doc.body) return;
        // Only delete nodes we detached onto document.body.
        // Never touch Streamlit-managed nodes — that causes removeChild crashes.
        Array.from(doc.body.children).forEach(function (element) {
            try {
                var id = element.id || "";
                var cls = element.className || "";
                if (
                    id === "ref-notif-panel" ||
                    id === "ref-user-panel" ||
                    id === "ref-notif-backdrop" ||
                    (typeof cls === "string" && (
                        cls.indexOf("ref-notif-panel") >= 0 ||
                        cls.indexOf("ref-user-panel") >= 0 ||
                        cls.indexOf("ref-notif-backdrop") >= 0
                    ))
                ) {
                    element.remove();
                }
            } catch (error) {}
        });
        // Close any still-managed open menus without deleting them.
        try {
            doc.querySelectorAll(".ref-notif-panel.ref-open, .ref-user-panel.ref-open, .ref-notif-backdrop.ref-open, .ref-bell-wrap.ref-open, .ref-user-menu.ref-open")
                .forEach(function (element) { element.classList.remove("ref-open"); });
        } catch (error) {}
    }
    try {
        scrub(document);
        if (window.parent && window.parent.document) scrub(window.parent.document);
    } catch (error) {}
})();
"""


def _cleanup_detached_dashboard_overlays():
    """Hide leftover RCD menus on auth pages without breaking Streamlit's DOM.

    Scoped to auth layout only — never use naked #ref-notif-panel rules that
    persist across the session and block the RCD notification panel later.
    """
    st.markdown(
        """
        <style>
        /* Only while the login/auth shell is on screen */
        .stApp:has(.auth-container) #ref-notif-panel,
        .stApp:has(.auth-container) #ref-user-panel,
        .stApp:has(.auth-container) #ref-notif-backdrop,
        .stApp:has(.auth-container) .ref-notif-panel,
        .stApp:has(.auth-container) .ref-user-panel,
        .stApp:has(.auth-container) .ref-notif-backdrop {
            display: none !important;
            visibility: hidden !important;
            pointer-events: none !important;
            opacity: 0 !important;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )
    components.html(
        f"<script>{_OVERLAY_CLEANUP_JS}</script>",
        height=0,
        width=0,
    )


def render_auth_layout(content_function, title, subtitle=None, dashboard_type="supervisor"):
    _cleanup_detached_dashboard_overlays()
    add_custom_css()

    subtitle_html = f"<p class='subtitle'>{subtitle}</p>" if subtitle else ""

    # Determine the dashboard title based on the type
    if dashboard_type == "client":
        dashboard_title = "Client"
    else:
        dashboard_title = "Supervisor"

    # Create the two-column layout using Streamlit columns
    col1, col2 = st.columns([1.1, 1])

    # ---- LEFT PANEL ----
    with col1:
        st.markdown(
            f"""
            <div class="left-panel">
                <img src="https://etcinstitute.com/wp-content/uploads/2023/09/ETC-NewLogo-Horizontal-Web.png"
                        alt="ETC Logo" style="width:300px; margin-bottom:20px;"/> <br/>
                <h1>Welcome to {dashboard_title} <br/> Dashboard</h1>
                    <h4 style="margin-bottom:10px">TRANSIT SURVEY</h4>
                    <h5>Origin-Destination Collection Dashboard</h5>
                    <p>725 W. Frontier Lane, Olathe, KS</p>
                    <p> (913) 829-1215</p>
                    <p>info@etcinstitute.com</p>
            </div>
            """,
            unsafe_allow_html=True
        )

    # ---- RIGHT PANEL ----
    with col2:
        with st.container(key="right-panel-box"):
            st.markdown(
                f"""
                <h2 style="color: rgb(29, 39, 96); padding-top:0"; font-weight: 700>{title}</h2>
                {subtitle_html}
                """,
                unsafe_allow_html=True
            )

            # The actual form content will be rendered here
            content_function()

            # Footer section
            st.markdown('<hr style="border: 0.2px solid black; margin-top: 24px; margin-bottom: 0;">', unsafe_allow_html=True)
            st.markdown(
                """
                <div class="footer">
                    <div class="social-links">
                        <a href="https://www.facebook.com/etcinstitute/">Facebook</a> |
                        <a href="https://twitter.com/EtcInstitute">Twitter</a> |
                        <a href="https://www.linkedin.com/company/etc-institute/">LinkedIn</a> |
                        <a href="https://www.instagram.com/etcinstitute/">Instagram</a>
                    </div>
                    <p>ETC Institute © 2025 All Rights Reserved.</p>
                </div>
                """,
                unsafe_allow_html=True
            )


def send_activation_email(email, activation_token):
    """Send an account activation email with a secure token using HTML format."""
    activation_link = app_public_page_link("activate", activation_token)

    subject = "Activate Your Account - ETC Institute"
    
    # HTML email body
    body = f"""
    <html>
    <head>
         <style>
            .container {{
                font-family: Arial, sans-serif;
                text-align: center;
                padding: 20px;
                background-color: #f4f4f4;
            }}
            .email-box {{
                background: white;
                padding: 30px;
                border-radius: 15px;
                box-shadow: 0 10px 30px rgba(0,0,0,0.1);
                max-width: 500px;
                margin: auto;
            }}
            .logo {{
                color: #667eea;
                font-size: 24px;
                font-weight: bold;
                margin-bottom: 20px;
            }}
            .btn {{
                display: inline-block;
                padding: 12px 30px;
                margin: 20px 0;
                font-size: 16px;
                color: #FFF;
                background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
                text-decoration: none;
                border-radius: 8px;
                font-weight: bold;
            }}
            .footer {{
                margin-top: 30px;
                font-size: 12px;
                color: #666;
                border-top: 1px solid #eee;
                padding-top: 20px;
            }}
        </style>
    </head>
    <body>
        <div class="container">
            <div class="email-box">
                <div class="logo">ETC Institute</div>
                <h2>Welcome to ETC Institute!</h2>
                <p>Thank you for signing up for our analytics platform. Please activate your account by clicking the button below:</p>
                <a class="btn" href="{activation_link}" style="color: #fff">Activate My Account</a>
                <p>If the button above doesn't work, you can also use this link:</p>
                <p><a href="{activation_link}">{activation_link}</a></p>
                <div class="footer">
                    <p>725 W. Frontier Lane, Olathe, KS | (913) 829-1215</p>
                    <p>Helping Organizations Make Better Decisions Since 1982</p>
                </div>
            </div>
        </div>
    </body>
    </html>
    """

    try:
        msg = MIMEMultipart()
        msg['From'] = EMAIL_ADDRESS
        msg['To'] = email
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'html'))

        with smtplib.SMTP(EMAIL_HOST, _smtp_port()) as server:
            server.starttls()
            server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
            server.sendmail(EMAIL_ADDRESS, email, msg.as_string())

        logger.info("Activation email sent to %s", email)
        return True
    except Exception as e:
        logger.exception("Failed to send activation email to %s: %s", email, e)
        return False

def create_new_user(email, username, password, role):
    """Create a new user in Snowflake (admin-only)."""
    conn = user_connect_to_snowflake()
    cursor = conn.cursor()

    cursor.execute("SELECT email FROM user.user_table WHERE email = %s", (email,))
    if cursor.fetchone():
        st.error("User already exists!")
        cursor.close()
        conn.close()
        return False

    hashed_password = bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt())
    encoded_password = base64.b64encode(hashed_password).decode('utf-8')
    activation_token = secrets.token_urlsafe(32)

    insert_query = """
        INSERT INTO user.user_table (email, username, password, role, is_active, activation_token) 
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    try:
        cursor.execute(insert_query, (email, username, encoded_password, role, False, activation_token))
        conn.commit()
        if send_activation_email(email, activation_token):
            st.success(f"User {username} created successfully! Activation email sent.")
        else:
            st.success(f"User {username} created, but the activation email failed to send. Check logs and SMTP settings.")
        return True
    except Exception as e:
        st.error(f"Failed to create user: {e}")
        return False
    finally:
        cursor.close()
        conn.close()

def staff_signup_page(forced_role: str | None = None):
    """
    Role-specific staff self-signup.

    URL: /?page=staff_signup&role=CLEANING|USER|ADMIN
    ADMIN also requires &token=<STAFF_ADMIN_SIGNUP_TOKEN> (shared secret from .env).
    Legacy /?page=create_user maps to CLEANING via create_new_user_page().
    """
    role_raw = forced_role if forced_role is not None else (_query_param_first("role", "") or "")
    role = str(role_raw).strip().upper()
    role_label = _STAFF_SIGNUP_ROLE_LABELS.get(role, role or "Staff")

    def signup_content():
        if role not in STAFF_SIGNUP_ROLES:
            st.error(
                "Missing or invalid role in signup URL. "
                "Use role=CLEANING, role=USER, or role=ADMIN."
            )
            return

        if role == "ADMIN":
            provided_token = _query_param_first("token", "")
            if not STAFF_ADMIN_SIGNUP_TOKEN:
                st.error(
                    "Admin self-signup is not configured. "
                    "Set STAFF_ADMIN_SIGNUP_TOKEN in the server environment."
                )
                return
            if not _admin_signup_token_ok(provided_token):
                st.error("Invalid or missing admin signup token. Ask a super admin for the protected link.")
                return

        st.caption(
            f"Create a **{role_label}** staff account. "
            "An activation email is sent before you can sign in."
        )
        with st.form(key=f"staff_signup_form_{role}"):
            col1, col2 = st.columns(2)
            with col1:
                username = st.text_input("Username", placeholder="Enter username")
            with col2:
                email = st.text_input("Email", placeholder="Enter work email")
            col3, col4 = st.columns(2)
            with col3:
                password = st.text_input("Password", type="password", placeholder="Enter password")
            with col4:
                confirm_password = st.text_input(
                    "Confirm Password", type="password", placeholder="Re-enter password"
                )

            if st.form_submit_button("Create staff account", type="primary", use_container_width=True):
                if not all([username, email, password, confirm_password]):
                    st.error("Please complete all fields.")
                elif password != confirm_password:
                    st.error("Passwords do not match.")
                else:
                    try:
                        if create_new_user(email, username, password, role):
                            st.success(f"User **{username}** created successfully! Activation email sent.")
                            time.sleep(2)
                            login_href = "/?page=login"
                            st.markdown(
                                f'<meta http-equiv="refresh" content="0;url={login_href}">',
                                unsafe_allow_html=True,
                            )
                        else:
                            st.error("Could not create the user. Please try again.")
                    except Exception as e:
                        st.error(f"Error: {str(e)}")

        st.markdown(
            """
            <style>
            .auth-link { text-align: center; }
            .auth-link a:hover { text-decoration: underline; }
            </style>
            """,
            unsafe_allow_html=True,
        )
        st.markdown(
            """
            <div class="auth-link">
                Already have an account? <a href="/?page=login">Login here</a>
            </div>
            """,
            unsafe_allow_html=True,
        )

    render_auth_layout(
        signup_content,
        f"{role_label} Registration" if role in STAFF_SIGNUP_ROLES else "Staff Registration",
        "Request access to ETC Institute staff tools",
    )


def create_new_user_page():
    """Legacy alias: /?page=create_user → CLEANING staff signup."""
    staff_signup_page(forced_role="CLEANING")

def register_new_user(email, username, password, role):
    conn = user_connect_to_snowflake()
    cursor = conn.cursor()

    cursor.execute("SELECT email FROM user.user_table WHERE email = %s", (email,))
    if cursor.fetchone():
        st.error('User already exists!')
        return False, False

    hashed_password = bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt())
    encoded_password = base64.b64encode(hashed_password).decode('utf-8')
    activation_token = secrets.token_urlsafe(32)

    insert_query = """
        INSERT INTO user.user_table (email, username, password, role, is_active, activation_token) 
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    cursor.execute(insert_query, (email, username, encoded_password, role, False, activation_token))
    conn.commit()
    cursor.close()
    conn.close()

    email_sent = send_activation_email(email, activation_token)
    if not email_sent:
        st.warning(
            "Your account was created, but the activation email could not be sent. "
            "Please contact support or try forgot-password after verifying your address."
        )
    return True, email_sent

def register_page():
    """Displays a registration form and handles user registration."""
    def register_content():
        with st.form(key="register_form"):
            # First row - Username and Email
            username = st.text_input("Username", placeholder="Choose a username")
            email = st.text_input("Email", placeholder="Enter your email address")
            password1 = st.text_input("Password", type="password", placeholder="Create a password")
            password2 = st.text_input("Confirm Password", type="password", placeholder="Re-enter your password")

            if st.form_submit_button("Create Account", type='primary' , use_container_width=True):
                if not username or not email or not password1 or not password2:
                    st.error("Please fill in all fields.")
                elif password1 != password2:
                    st.error("Passwords do not match.")
                else:
                    created, email_sent = register_new_user(email, username, password1, 'CLIENT')
                    if created and email_sent:
                        st.success("Registration successful! Check your email for activation link.")
                        time.sleep(2)
                        st.markdown(f'<meta http-equiv="refresh" content="0;url=/?page=login">', unsafe_allow_html=True)
                    elif created:
                        st.info("Account was created. If email delivery failed, use the message above and contact support.")

        st.markdown("""
            <style>
            .auth-link {
                text-align: center;
            }
            .auth-link a:hover {
                text-decoration: underline;
            }
            </style>
            """, unsafe_allow_html=True)

        st.markdown("""
            <div class="auth-link">
                Already have an account? <a href="/?page=login">Login here</a>
            </div>
            """, unsafe_allow_html=True)

    
    render_auth_layout(register_content, "Create Account", "Join ETC Institute's analytics platform", dashboard_type="client")


def _resolve_signup_project_name():
    raw_project = _query_param_first("project", "")
    project = (raw_project or "").strip()
    if not project:
        return None

    projects = get_frontend_projects()
    for name in projects.keys():
        if name.strip().lower() == project.lower():
            return name
    return None


def client_signup_page():
    """Project-scoped signup: creates CLIENT user and assigns that project access."""
    requested_project = (_query_param_first("project", "") or "").strip()

    def register_content():
        # Existing clients are often sent back to this setup link. Give them a
        # direct way onto the client login page before the create-account form.
        st.link_button(
            "Already have a username/password?",
            "/?page=client_login",
            use_container_width=True,
        )
        st.caption("Opens the client login page. Sign in with your email or username.")

        if not requested_project:
            st.error("Missing project in signup URL.")
            return
        try:
            resolved_project = _resolve_signup_project_name()
        except Exception:
            logger.exception("Could not resolve client signup project")
            st.error(
                "Could not load this project right now. "
                "Use the button above if you already have a username and password."
            )
            return
        if not resolved_project:
            st.error("Invalid or inactive project in signup URL.")
            return

        st.info(f"Project access for this signup: {resolved_project}")
        with st.form(key="project_register_form"):
            username = st.text_input("Username", placeholder="Choose a username")
            email = st.text_input("Email", placeholder="Enter your email address")
            password1 = st.text_input("Password", type="password", placeholder="Create a password")
            password2 = st.text_input("Confirm Password", type="password", placeholder="Re-enter your password")

            if st.form_submit_button("Create Account", type='primary', use_container_width=True):
                if not username or not email or not password1 or not password2:
                    st.error("Please fill in all fields.")
                elif password1 != password2:
                    st.error("Passwords do not match.")
                else:
                    existing_user = get_user_basic_by_email(email)
                    if existing_user:
                        existing_role = str(existing_user.get("role", "")).upper()
                        if existing_role != "CLIENT":
                            st.error(
                                "This email already exists as a non-client account. "
                                "Please use a different email or contact administrator."
                            )
                            return

                        status = assign_client_project_with_status(email, resolved_project)
                        if status == "already_active":
                            st.info(
                                f"User already exists and already has access to {resolved_project}."
                            )
                        else:
                            st.success(
                                f"User already exists. Project access added for {resolved_project}."
                            )

                        if not existing_user.get("is_active", False):
                            st.warning(
                                "This account already exists but is not active yet, so login will be refused. "
                                "Ask your administrator to activate it. "
                                "If you can receive email, Forgot password on the client login page can also turn it on."
                            )
                        else:
                            time.sleep(1)
                            st.markdown(
                                f'<meta http-equiv="refresh" content="0;url=/?page=client_login">',
                                unsafe_allow_html=True,
                            )
                        return

                    created, email_sent = register_new_user(email, username, password1, 'CLIENT')
                    if created:
                        assign_client_project_with_status(email, resolved_project)
                    if created and email_sent:
                        st.success("Registration successful! Check your email for activation link.")
                        time.sleep(2)
                        st.markdown(f'<meta http-equiv="refresh" content="0;url=/?page=client_login">', unsafe_allow_html=True)
                    elif created:
                        st.info("Account created. If activation email failed, contact support.")

        st.markdown(
            """
            <div class="auth-link" style="text-align: center; margin-top: 1rem;">
                Already have a username/password?
                <a href="/?page=client_login">Sign in</a>
            </div>
            """,
            unsafe_allow_html=True,
        )

    render_auth_layout(
        register_content,
        "Client Signup",
        "Create your account for your assigned project.",
        dashboard_type="client",
    )


def activate_account():
    """Activate the user account based on the verification token."""
    def activate_content():
        token = _query_param_first("token")

        if not token:
            st.error("Invalid activation link.")
            return

        conn = user_connect_to_snowflake()
        cursor = conn.cursor()
        
        cursor.execute(
            "SELECT email, is_active, role FROM user.user_table WHERE activation_token = %s",
            (token,),
        )
        user_record = cursor.fetchone()

        if not user_record:
            st.error("Invalid or expired activation token.")
            cursor.close()
            conn.close()
            return

        email = user_record[0]
        is_active = bool(user_record[1]) if len(user_record) > 1 else False
        dest = _login_page_for_role(user_record[2] if len(user_record) > 2 else "")

        if is_active:
            cursor.close()
            conn.close()
            st.success("Your account is already activated. Please log in.")
            st.markdown(
                f'<meta http-equiv="refresh" content="1;url=/?page={dest}">',
                unsafe_allow_html=True,
            )
            return

        st.info("Click Activate to complete your account activation.")
        if st.button("Activate Account", type="primary", use_container_width=True):
            cursor.execute(
                """
                UPDATE user.user_table
                SET is_active = %s, activation_token = NULL
                WHERE email = %s AND activation_token = %s
                """,
                (True, email, token),
            )
            updated = cursor.rowcount
            conn.commit()
            cursor.close()
            conn.close()

            if updated == 0:
                st.error("This activation link was already used or is no longer valid.")
                return

            st.success("Your account has been activated. You can now log in.")
            st.info("Redirecting to login page...")
            st.markdown(
                f'<meta http-equiv="refresh" content="2;url=/?page={dest}">',
                unsafe_allow_html=True,
            )
            return

        cursor.close()
        conn.close()
    
    render_auth_layout(activate_content, "Account Activation", "Your account is being activated...")

def generate_jwt(email, username, role):
    payload = {
        "email": email,
        "username": username,
        "role": role,
        "exp": datetime.utcnow() + timedelta(hours=1)
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)

def store_user_in_session(user_data):
    st.session_state["logged_in"] = True
    st.session_state["user"] = user_data
    st.session_state["token"] = generate_jwt(user_data["email"], user_data["username"], user_data["role"])

def check_user_login(email, password):
    """Match email first, then a unique username. Comparison is case-insensitive."""
    ident = (email or "").strip()
    if not ident or password is None:
        return None

    conn = user_connect_to_snowflake()
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            SELECT email, username, password, role, is_active
            FROM user.user_table
            WHERE LOWER(email) = LOWER(%s)
            """,
            (ident,),
        )
        user = cursor.fetchone()
        if not user:
            cursor.execute(
                """
                SELECT email, username, password, role, is_active
                FROM user.user_table
                WHERE LOWER(username) = LOWER(%s)
                """,
                (ident,),
            )
            matches = cursor.fetchall()
            user = matches[0] if len(matches) == 1 else None

        if not user:
            return None

        stored_hashed_password = base64.b64decode(user[2])
        is_active = user[4]
        if not is_active:
            return "inactive"
        if bcrypt.checkpw(password.encode("utf-8"), stored_hashed_password):
            return {"email": user[0], "username": user[1], "role": user[3]}
        return None
    finally:
        cursor.close()
        conn.close()

def is_super_admin(email):
    """Check if the email belongs to a super admin."""
    return email.lower() in [admin_email.lower() for admin_email in SUPER_ADMIN_EMAILS]


# PMs who can preview the OD Dashboard as a client without changing their real role.
# Super admins also get the switch via can_use_client_view_switch().
PM_VIEW_SWITCH_EMAILS = [
    "aaron.hekele@etcinstitute.com",
    "fred.gsell@etcinstitute.com",
    "brad.carlson@etcinstitute.com",
    "henry.danneberg@etcinstitute.com",
    "tyler.mather@etcinstitute.com",
    "kevin.arnold@etcinstitute.com",
]


def can_use_client_view_switch(email: str | None = None) -> bool:
    """True for allowlisted PMs and Super Admins (OD Client/Admin view toggle)."""
    email_l = str(email or "").strip().lower()
    if not email_l:
        return False
    if is_super_admin(email_l):
        return True
    return email_l in {e.lower() for e in PM_VIEW_SWITCH_EMAILS}


def is_client_view(user=None) -> bool:
    """
    True when the UI should look like a CLIENT dashboard.

    Real CLIENT accounts always get client UI. Allowlisted staff only get it when
    session od_view_mode is "client" (Admin view is the default after login).
    """
    if user is None:
        user = st.session_state.get("user") or {}
    if str(user.get("role", "")).upper() == "CLIENT":
        return True
    if not can_use_client_view_switch(user.get("email", "")):
        return False
    return str(st.session_state.get("od_view_mode", "admin")).lower() == "client"


def can_access_survey_assignment_manager(email: str, role: str | None = None) -> bool:
    """Survey Assignment Manager: super admins and ADMIN role only (not CLIENT or USER)."""
    if is_super_admin(email):
        return True
    return str(role or "").upper() == "ADMIN"


PORTAL_OD = "od"
PORTAL_REVIEW_CYCLE = "review_cycle"
PORTAL_SAM = "sam"
PORTAL_EXPANSION = "expansion"

VALID_STAFF_ROLES = {"USER", "ADMIN", "CLEANING", "CLIENT"}


def allowed_portals(email: str, role: str | None = None) -> list[str]:
    """Portals a user may open after login."""
    role_u = str(role or "").upper()
    if is_super_admin(email):
        return [PORTAL_OD, PORTAL_REVIEW_CYCLE, PORTAL_SAM, PORTAL_EXPANSION]
    if role_u == "CLIENT":
        return [PORTAL_OD]
    if role_u == "CLEANING":
        return [PORTAL_REVIEW_CYCLE]
    if role_u == "ADMIN":
        return [PORTAL_OD, PORTAL_REVIEW_CYCLE, PORTAL_SAM]
    if role_u == "USER":
        return [PORTAL_REVIEW_CYCLE]
    return [PORTAL_OD]


def od_role_to_rcd_role(email: str, role: str | None = None) -> str:
    """Map unified OD role to Review Cycle internal role."""
    if is_super_admin(email):
        return "admin"
    role_u = str(role or "").upper()
    if role_u == "ADMIN":
        return "manager"
    if role_u == "CLEANING":
        return "cleaning"
    if role_u == "USER":
        return "field"
    raise ValueError(f"No Review Cycle access for role {role_u or 'unknown'}")


def _portal_entry_page(portal: str) -> str:
    if portal == PORTAL_OD:
        return "od_project_select"
    if portal == PORTAL_SAM:
        return "field_assignments"
    if portal == PORTAL_EXPANSION:
        return "expansion"
    if portal == PORTAL_REVIEW_CYCLE:
        return "review_cycle"
    return "portal_select"


def page_after_login(email: str, role: str | None = None) -> str:
    """First page to open after successful staff login."""
    portals = allowed_portals(email, role)
    if len(portals) == 1:
        return _portal_entry_page(portals[0])
    return "portal_select"


def login(client_mode: bool = False):
    """Displays a login form and handles authentication."""
    def login_content():

        schema_value = get_frontend_projects()
        with st.form(key="login_form"):
            email_label = "Email or username" if client_mode else "Email"
            email_placeholder = (
                "Enter your email or username" if client_mode else "Enter your email address"
            )
            email = st.text_input(email_label, placeholder=email_placeholder)
            password = st.text_input("Password", type="password", placeholder="Enter your password")
            forgot_next = "client_login" if client_mode else "login"
            st.markdown(
                '<div style="text-align: right; margin-bottom: 8px;">'
                f'<a href="/?page=forgot_password&next={forgot_next}" '
                'style="color: red; text-decoration: underline;">Forgot Password?</a>'
                '</div>',
                unsafe_allow_html=True
            )
            login_submit = st.form_submit_button("Login", type="primary", use_container_width=True)

            if login_submit:
                user = check_user_login(email, password)
                if user == "inactive":
                    st.error(
                        "Your account is not active yet, so this password cannot sign in. "
                        "Ask your administrator to activate it. "
                        "If you can receive email, Forgot password will also activate the account."
                    )
                elif user:
                    user_role = str(user.get("role", "")).upper()
                    if client_mode and user_role != "CLIENT":
                        st.session_state.pop("user", None)
                        st.session_state.pop("logged_in", None)
                        st.session_state.pop("token", None)
                        st.session_state.pop("jwt_token", None)
                        st.session_state.pop("selected_project", None)
                        st.session_state.pop("schema", None)
                        st.error("This login page is for client accounts only.")
                        return

                    if user_role == "CLIENT":
                        allowed_projects = get_client_allowed_projects(user["email"])
                        # Reuse this list on the next page load instead of querying again.
                        st.session_state["_client_allowed_projects"] = {
                            "email": str(user["email"] or "").lower(),
                            "at": time.time(),
                            "projects": list(allowed_projects),
                        }
                        valid_allowed = [p for p in allowed_projects if p in schema_value]
                        if not allowed_projects:
                            st.error(
                                "No projects are assigned to this account. "
                                "Contact your administrator."
                            )
                            return
                        if not valid_allowed:
                            st.error(
                                "Your assigned projects are no longer available in the client portal. "
                                "Please contact your administrator."
                            )
                            return
                        if len(valid_allowed) == 1:
                            selected_project = valid_allowed[0]
                            store_user_in_session(user)
                            st.session_state["logged_in"] = True
                            st.session_state["jwt_token"] = generate_jwt(
                                user["email"], user["username"], user["role"]
                            )
                            st.session_state["login_redirect_page"] = "client_login"
                            st.session_state["selected_project"] = selected_project
                            st.session_state["schema"] = schema_value[selected_project]
                            st.query_params["logged_in"] = "true"
                            st.query_params["page"] = "main"
                            st.rerun()
                            return
                        store_user_in_session(user)
                        st.session_state["logged_in"] = True
                        st.session_state["jwt_token"] = generate_jwt(
                            user["email"], user["username"], user["role"]
                        )
                        st.session_state["login_redirect_page"] = "client_login"
                        st.session_state["client_candidate_projects"] = valid_allowed
                        st.query_params["logged_in"] = "true"
                        st.query_params["page"] = "client_project_select"
                        st.rerun()
                        return

                    store_user_in_session(user)
                    st.success(f"Welcome {user['username']}!")
                    jwt_token = generate_jwt(user["email"], user["username"], user["role"])
                    st.session_state["logged_in"] = True
                    st.session_state["jwt_token"] = jwt_token
                    st.session_state["login_redirect_page"] = "client_login" if client_mode else "login"
                    st.session_state.pop("selected_project", None)
                    st.session_state.pop("schema", None)
                    st.query_params["logged_in"] = "true"
                    st.query_params["page"] = page_after_login(user["email"], user_role)
                    st.rerun()
                else:
                    st.error("Incorrect email or password")

        st.markdown(
            '''
            <div style="
                background: #ffffff;
                padding: 5px;
                border-radius: 10px;
                text-align: center;
                margin: 10px 0;
                border: 3px solid transparent;
                background-clip: padding-box;
                position: relative;
                background: linear-gradient(white, white), 
                            linear-gradient(135deg, #ff6b6b, #4ecdc4, #45b7d1, #96ceb4, #ffeaa7);
                background-origin: padding-box, border-box;
                background-clip: padding-box, border-box;
            ">
                <h5 style="color: #2d3436;padding-bottom:10px">Need Access?</h5>
                <p style="color: #636e72; margin: 0; font-size: 14px;">
                    Staff member? <a href="/?page=create_user">Register here</a>.
                    Client project signup uses your project link from your administrator.
                </p>
            </div>
            ''',
            unsafe_allow_html=True
        )

    page_title = "Client Login" if client_mode else "Login"
    subtitle = "Login to your assigned project account" if client_mode else ""
    render_auth_layout(
        login_content,
        page_title,
        subtitle,
        dashboard_type="client" if client_mode else "supervisor",
    )

def logout():
    redirect_page = st.session_state.get("login_redirect_page", "login")
    # Scrub detached RCD overlays before the login page paints.
    _cleanup_detached_dashboard_overlays()
    # Close the dashboard's reused Snowflake connection (see _page_connection in tucson_CR.py).
    _page_conn = (st.session_state.get("_sf_page_conn") or {}).get("conn")
    if _page_conn is not None:
        try:
            _page_conn.close()
        except Exception:
            pass
    st.session_state.clear()
    st.success("Logged out successfully!")
    st.query_params["page"] = redirect_page
    st.rerun()


def _portal_display_name(user: dict) -> str:
    return str(user.get("username") or user.get("name") or user.get("email") or "User").strip() or "User"


def _portal_role_label(email: str, role: str) -> str:
    if is_super_admin(email):
        return "Super Admin"
    role_u = str(role or "").upper()
    labels = {
        "ADMIN": "Admin",
        "USER": "User",
        "CLEANING": "Cleaning Team",
        "CLIENT": "Client",
        "MANAGER": "Manager",
    }
    return labels.get(role_u, role_u.replace("_", " ").title() or "User")


def _portal_initials(name: str) -> str:
    parts = [p for p in str(name or "").strip().split() if p]
    if len(parts) >= 2:
        return (parts[0][0] + parts[1][0]).upper()
    text = "".join(parts) or "?"
    return text[:2].upper()


def _portal_check_icon(color: str) -> str:
    return (
        f'<span class="etc-hub-check" style="color:{html.escape(color)}">'
        '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" aria-hidden="true">'
        '<circle cx="12" cy="12" r="10" fill="currentColor" opacity="0.15"/>'
        '<path d="M7.5 12.5l3 3 6-6.5" stroke="currentColor" stroke-width="2.2" '
        'stroke-linecap="round" stroke-linejoin="round"/>'
        "</svg></span>"
    )


def _portal_feature_row(color: str, text: str) -> str:
    """Single feature row: check SVG + wording on one line (Streamlit-safe)."""
    return (
        '<div class="etc-hub-feature-row">'
        f"{_portal_check_icon(color)}"
        f'<span class="etc-hub-feature-text">{html.escape(str(text))}</span>'
        "</div>"
    )


def _portal_hub_styles() -> None:
    """Styles for the ETC OD Collection Platform portal chooser."""
    st.markdown(
        """
        <style>
        section.main > div { background: #f4f7fb !important; }
        .stApp { background: #f4f7fb !important; color: #0f172a !important; }
        /* Defeat leftover RCD inject_global_css / boot pseudo-overlays */
        .stApp::before,
        .stApp::after {
            content: none !important;
            display: none !important;
            background: transparent !important;
        }
        /* Portal hub has no nav — hide leftover RCD sidebar chrome */
        [data-testid="stSidebar"],
        section[data-testid="stSidebar"],
        [data-testid="stSidebarCollapsedControl"],
        [data-testid="stSidebarCollapseButton"],
        [data-testid="collapsedControl"],
        [data-testid="stExpandSidebarButton"],
        .ref-brand,
        .ref-brand-logo,
        .ref-brand-title,
        .ref-brand-sub,
        .ref-nav-heading,
        .ref-sidebar-divider {
            display: none !important;
            visibility: hidden !important;
            width: 0 !important;
            min-width: 0 !important;
            max-width: 0 !important;
            height: 0 !important;
            overflow: hidden !important;
            opacity: 0 !important;
            pointer-events: none !important;
        }
        /* Restore portal text contrast if RCD muted colors leaked in */
        .etc-hub-topbar,
        .etc-hub-banner,
        .etc-hub-section-head,
        .etc-hub-card,
        .etc-hub-footer,
        .etc-hub-brand-title,
        .etc-hub-username,
        .etc-hub-banner-title,
        .etc-hub-section-title,
        .etc-hub-card-title {
            color: #0f172a !important;
            opacity: 1 !important;
        }
        .etc-hub-userrole,
        .etc-hub-banner-sub,
        .etc-hub-section-sub,
        .etc-hub-card-desc,
        .etc-hub-feature-text,
        .etc-hub-footer {
            color: #64748b !important;
            opacity: 1 !important;
        }
        .main .block-container,
        .stMainBlockContainer,
        div[data-testid="stMainBlockContainer"],
        section.main .block-container,
        .stAppViewContainer .main .block-container {
            width: 100% !important;
            max-width: 1440px !important;
            margin: 0 auto !important;
            padding: 1.25rem 2rem 2rem !important;
            padding-left: 2rem !important;
            padding-right: 2rem !important;
        }
        /* Comfortable vertical rhythm — not cramped */
        div[data-testid="stMainBlockContainer"] > div[data-testid="stVerticalBlock"] {
            gap: 1.15rem !important;
        }
        div[data-testid="stMainBlockContainer"] [data-testid="stVerticalBlockBorderWrapper"] {
            margin-bottom: 0 !important;
        }

        .etc-hub-topbar {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 16px;
            background: #ffffff;
            border: 1px solid #e2e8f0;
            border-radius: 14px;
            padding: 14px 20px;
            margin-bottom: 4px;
            box-shadow: 0 4px 14px rgba(15, 23, 42, 0.04);
        }
        .etc-hub-brand {
            display: flex;
            align-items: center;
            gap: 12px;
            min-width: 0;
        }
        .etc-hub-mark {
            width: 40px; height: 40px; border-radius: 11px;
            background: linear-gradient(145deg, #1d4ed8 0%, #2563eb 100%);
            color: #fff; display: inline-flex; align-items: center; justify-content: center;
            font-size: 12px; font-weight: 800; letter-spacing: 0.02em; flex-shrink: 0;
        }
        .etc-hub-brand-title {
            margin: 0; font-size: 17px; font-weight: 700; color: #0f2744; line-height: 1.2;
        }
        .etc-hub-userchip {
            display: inline-flex; align-items: center; gap: 10px; min-width: 0;
        }
        .etc-hub-avatar {
            width: 38px; height: 38px; border-radius: 50%;
            background: #2563eb; color: #fff; display: inline-flex;
            align-items: center; justify-content: center;
            font-size: 12px; font-weight: 700; flex-shrink: 0;
        }
        .etc-hub-user-meta { min-width: 0; line-height: 1.2; }
        .etc-hub-username {
            margin: 0; font-size: 14px; font-weight: 700; color: #0f172a;
            white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 180px;
        }
        .etc-hub-userrole {
            margin: 2px 0 0; font-size: 12px; color: #64748b; font-weight: 500;
        }
        .etc-hub-chevron { color: #94a3b8; font-size: 12px; margin-left: 2px; }

        [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) {
            background:
                radial-gradient(circle at 12% 20%, rgba(96,165,250,0.22), transparent 42%),
                radial-gradient(circle at 88% 30%, rgba(167,139,250,0.18), transparent 40%),
                linear-gradient(135deg, #eef5ff 0%, #f5f8ff 55%, #eef8ff 100%);
            border: 1px solid #dbe7f8;
            border-radius: 18px;
            padding: 18px 14px 18px 22px !important;
            margin: 4px 0 8px;
            align-items: center !important;
            gap: 0 !important;
        }
        [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) > div[data-testid="stColumn"] > div[data-testid="stVerticalBlock"] {
            gap: 0 !important;
            justify-content: center !important;
        }
        [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) [data-testid="stMarkdownContainer"],
        [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) .stMarkdown {
            margin: 0 !important;
            padding: 0 !important;
        }
        /* Sign out column: pin button to the far right of the banner */
        [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) > div[data-testid="stColumn"]:last-child {
            border-left: 1px solid #c5d5eb !important;
            padding: 0 0 0 16px !important;
            margin: 0 !important;
            display: flex !important;
            align-items: center !important;
            justify-content: flex-end !important;
        }
        [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) > div[data-testid="stColumn"]:last-child > div,
        [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) > div[data-testid="stColumn"]:last-child [data-testid="stVerticalBlock"] {
            width: 100% !important;
            align-items: flex-end !important;
            justify-content: center !important;
            gap: 0 !important;
        }
        .etc-hub-banner {
            display: flex !important;
            flex-direction: row !important;
            align-items: center !important;
            justify-content: space-between;
            gap: 18px;
            background: transparent; border: 0; border-radius: 0;
            padding: 0 !important; margin: 0 !important;
        }
        .etc-hub-banner-left {
            display: flex !important;
            flex-direction: row !important;
            flex-wrap: nowrap !important;
            align-items: center !important;
            gap: 16px !important;
            min-width: 0;
            width: 100%;
        }
        .etc-hub-banner-icon {
            width: 58px; height: 58px; border-radius: 16px;
            background: rgba(255,255,255,0.75); border: 1px solid #dbeafe;
            display: inline-flex !important; align-items: center; justify-content: center;
            flex: 0 0 58px !important;
        }
        .etc-hub-banner-icon svg {
            display: block !important; width: 34px; height: 34px; max-width: 34px !important;
        }
        .etc-hub-banner-copy {
            display: block !important;
            min-width: 0;
            flex: 1 1 auto !important;
            line-height: normal !important;
        }
        .etc-hub-banner-title {
            display: block !important;
            margin: 0 0 8px 0 !important;
            padding: 0 !important;
            font-size: 28px; font-weight: 800; color: #0f172a;
            letter-spacing: -0.02em; line-height: 1.2 !important;
            white-space: normal !important;
        }
        .etc-hub-banner-sub {
            display: block !important;
            margin: 0 !important;
            padding: 0 !important;
            font-size: 14px; color: #64748b; line-height: 1.4 !important;
            white-space: normal !important;
        }

        .etc-hub-section-head {
            display: flex !important;
            flex-direction: row !important;
            flex-wrap: nowrap !important;
            align-items: flex-start !important;
            gap: 14px !important;
            margin: 6px 0 4px !important;
            width: 100%;
        }
        .etc-hub-section-icon {
            width: 34px; height: 34px; border-radius: 10px;
            background: #eff6ff; color: #2563eb;
            display: inline-flex !important; align-items: center; justify-content: center;
            flex: 0 0 34px !important;
            margin-top: 2px;
        }
        .etc-hub-section-icon svg {
            display: block !important; width: 16px; height: 16px; max-width: 16px !important;
        }
        .etc-hub-section-copy {
            display: block !important;
            min-width: 0;
            flex: 1 1 auto !important;
            line-height: normal !important;
        }
        .etc-hub-section-title {
            display: block !important;
            margin: 0 0 4px 0 !important;
            padding: 0 !important;
            font-size: 18px; font-weight: 750; color: #0f172a; line-height: 1.25 !important;
            white-space: normal !important;
        }
        .etc-hub-section-sub {
            display: block !important;
            margin: 0 !important;
            padding: 0 !important;
            font-size: 13px; color: #64748b; line-height: 1.35 !important;
            white-space: normal !important;
        }

        .etc-hub-card {
            background: transparent;
            border: 0;
            border-radius: 0;
            padding: 0;
            min-height: 0 !important;
            height: auto !important;
            box-shadow: none;
            display: flex; flex-direction: column; gap: 14px;
            margin-bottom: 0;
        }
        /* Streamlit can't nest buttons in HTML — wrap column content so Open buttons sit inside the card */
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) > div[data-testid="stColumn"] > div[data-testid="stVerticalBlock"] {
            background: #ffffff !important;
            border: 1px solid #e2e8f0 !important;
            border-radius: 18px !important;
            padding: 24px 22px 20px !important;
            box-shadow: 0 10px 24px rgba(15, 23, 42, 0.05) !important;
            gap: 0.75rem !important;
            height: 100%;
        }
        .etc-hub-card-top {
            display: flex !important;
            flex-direction: row !important;
            align-items: center !important;
            gap: 14px !important;
            width: 100%;
            margin-bottom: 2px;
        }
        .etc-hub-card-icon {
            width: 48px; height: 48px; border-radius: 14px;
            display: inline-flex !important; align-items: center; justify-content: center;
            flex-shrink: 0 !important;
        }
        .etc-hub-card-icon svg {
            display: block !important; width: 22px; height: 22px;
            max-width: 22px !important; flex-shrink: 0;
        }
        .etc-hub-card-icon.od { background: #eff6ff; color: #2563eb; }
        .etc-hub-card-icon.rc { background: #ecfdf5; color: #0f766e; }
        .etc-hub-card-icon.sam { background: #f5f3ff; color: #7c3aed; }
        .etc-hub-card-icon.exp { background: #f0fdfa; color: #087e83; }
        .etc-hub-card-icon.seg { background: #ecfeff; color: #0e7490; }
        .etc-hub-card-title {
            margin: 0 !important; font-size: 18px; font-weight: 750;
            color: #0f172a; line-height: 1.25;
        }
        .etc-hub-card > p, .etc-hub-card-desc {
            margin: 0 !important; font-size: 14px; line-height: 1.5; color: #64748b;
        }
        .etc-hub-features {
            list-style: none; margin: 6px 0 4px !important; padding: 0 !important;
            display: flex !important; flex-direction: column !important;
            gap: 14px !important; flex: 0 0 auto !important;
        }
        .etc-hub-feature-row {
            display: flex !important;
            flex-direction: row !important;
            flex-wrap: nowrap !important;
            align-items: center !important;
            gap: 12px !important;
            width: 100%;
            font-size: 14px; color: #334155; line-height: 1.4;
        }
        .etc-hub-check {
            width: 20px; height: 20px; border-radius: 50%;
            display: inline-flex !important; align-items: center; justify-content: center;
            flex: 0 0 20px !important; margin: 0 !important; padding: 0 !important;
            vertical-align: middle;
        }
        .etc-hub-check svg {
            display: block !important; width: 14px !important; height: 14px !important;
            max-width: 14px !important; flex-shrink: 0;
        }
        .etc-hub-feature-text {
            display: inline !important;
            margin: 0 !important; padding: 0 !important;
            white-space: normal;
            flex: 1 1 auto !important;
            min-width: 0;
        }
        /* Streamlit may wrap SVG/text in <p>; unwrap only inside feature/title rows */
        .etc-hub-feature-row p,
        .etc-hub-card-top p,
        .etc-hub-check p {
            display: contents !important;
            margin: 0 !important;
        }

        .etc-hub-footer {
            display: flex; align-items: center; justify-content: space-between;
            gap: 16px; flex-wrap: wrap;
            margin-top: 8px; padding: 18px 4px 0;
            border-top: 1px solid #e2e8f0; color: #64748b; font-size: 13px;
        }
        .etc-hub-footer-left, .etc-hub-footer-right {
            display: inline-flex; align-items: center; gap: 12px;
        }
        .etc-hub-footer-sep { color: #cbd5e1; }
        .etc-hub-version {
            display: inline-block; padding: 3px 9px; border-radius: 999px;
            background: #eef5ff; border: 1px solid #dbeafe; color: #3b82f6;
            font-size: 12px; font-weight: 650;
        }

        div[class*="st-key-portal_hub_sign_out"] {
            display: block !important;
            width: 100% !important;
            margin: 0 !important;
            padding: 0 !important;
        }
        div[class*="st-key-portal_hub_sign_out"] > div {
            width: 100% !important;
            margin: 0 !important;
        }
        div[class*="st-key-portal_hub_sign_out"] button {
            background: #ffffff !important; color: #0f172a !important;
            border: 1px solid #cbd5e1 !important; border-radius: 10px !important;
            font-weight: 700 !important; font-size: 13px !important;
            box-shadow: none !important;
            height: 38px !important;
            min-height: 38px !important;
            padding: 0 12px !important;
            width: 100% !important;
            gap: 6px !important;
            margin: 0 !important;
            float: none !important;
        }
        div[class*="st-key-portal_hub_sign_out"] button p,
        div[class*="st-key-portal_hub_sign_out"] button span {
            font-weight: 700 !important;
        }
        div[class*="st-key-portal_hub_sign_out"] button:hover {
            background: #f8fafc !important; border-color: #94a3b8 !important;
        }
        /* Divider + space above Open buttons inside cards */
        div[class*="st-key-portal_select_od"],
        div[class*="st-key-portal_select_review_cycle"],
        div[class*="st-key-portal_select_sam"],
        div[class*="st-key-portal_select_expansion"],
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) [data-testid="stLinkButton"] {
            border-top: 1px solid #e2e8f0 !important;
            padding-top: 16px !important;
            margin-top: 8px !important;
        }
        div[class*="st-key-portal_select_od"] button,
        div[class*="st-key-portal_select_od"] button[kind="primary"] {
            background: #2563eb !important; border-color: #2563eb !important; color: #fff !important;
            border-radius: 12px !important; font-weight: 650 !important; height: 48px !important;
            box-shadow: 0 8px 16px rgba(37, 99, 235, 0.22) !important;
        }
        div[class*="st-key-portal_select_review_cycle"] button,
        div[class*="st-key-portal_select_review_cycle"] button[kind="primary"] {
            background: #0f766e !important; border-color: #0f766e !important; color: #fff !important;
            border-radius: 12px !important; font-weight: 650 !important; height: 48px !important;
            box-shadow: 0 8px 16px rgba(15, 118, 110, 0.22) !important;
        }
        div[class*="st-key-portal_select_sam"] button,
        div[class*="st-key-portal_select_sam"] button[kind="primary"] {
            background: #7c3aed !important; border-color: #7c3aed !important; color: #fff !important;
            border-radius: 12px !important; font-weight: 650 !important; height: 48px !important;
            box-shadow: 0 8px 16px rgba(124, 58, 237, 0.22) !important;
        }
        div[class*="st-key-portal_select_expansion"] button,
        div[class*="st-key-portal_select_expansion"] button[kind="primary"] {
            background: #087e83 !important; border-color: #087e83 !important; color: #fff !important;
            border-radius: 12px !important; font-weight: 650 !important; height: 48px !important;
            box-shadow: 0 8px 16px rgba(8, 126, 131, 0.22) !important;
        }
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) [data-testid="stLinkButton"] a,
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) [data-testid="stLinkButton"] button {
            background: #0e7490 !important; border-color: #0e7490 !important; color: #fff !important;
            border-radius: 12px !important; font-weight: 650 !important; height: 48px !important;
            box-shadow: 0 8px 16px rgba(14, 116, 144, 0.22) !important;
            display: flex !important; align-items: center; justify-content: center;
            text-decoration: none !important; width: 100% !important;
        }
        div[class*="st-key-portal_select_od"] button,
        div[class*="st-key-portal_select_review_cycle"] button,
        div[class*="st-key-portal_select_sam"] button,
        div[class*="st-key-portal_select_expansion"] button {
            margin-top: 0 !important;
        }
        div[class*="st-key-portal_select_od"] button:hover,
        div[class*="st-key-portal_select_od"] button[kind="primary"]:hover,
        div[class*="st-key-portal_select_review_cycle"] button:hover,
        div[class*="st-key-portal_select_review_cycle"] button[kind="primary"]:hover,
        div[class*="st-key-portal_select_sam"] button:hover,
        div[class*="st-key-portal_select_sam"] button[kind="primary"]:hover,
        div[class*="st-key-portal_select_expansion"] button:hover,
        div[class*="st-key-portal_select_expansion"] button[kind="primary"]:hover,
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) [data-testid="stLinkButton"] a:hover {
            filter: brightness(0.96); transform: translateY(-1px);
            color: #fff !important;
        }
        div[class*="st-key-portal_select_od"] button:hover,
        div[class*="st-key-portal_select_od"] button[kind="primary"]:hover {
            background: #2563eb !important; border-color: #2563eb !important;
        }
        div[class*="st-key-portal_select_review_cycle"] button:hover,
        div[class*="st-key-portal_select_review_cycle"] button[kind="primary"]:hover {
            background: #0f766e !important; border-color: #0f766e !important;
        }
        div[class*="st-key-portal_select_sam"] button:hover,
        div[class*="st-key-portal_select_sam"] button[kind="primary"]:hover {
            background: #7c3aed !important; border-color: #7c3aed !important;
        }
        div[class*="st-key-portal_select_expansion"] button:hover,
        div[class*="st-key-portal_select_expansion"] button[kind="primary"]:hover {
            background: #087e83 !important; border-color: #087e83 !important;
        }
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) [data-testid="stLinkButton"] a:hover {
            background: #0e7490 !important; border-color: #0e7490 !important;
        }
        /* Line up portal buttons: every card's button sits at the bottom of the card */
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) > div[data-testid="stColumn"] > div[data-testid="stVerticalBlock"] {
            height: 100% !important;
        }
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) > div[data-testid="stColumn"] > div[data-testid="stVerticalBlock"] > *:last-child {
            margin-top: auto !important;
        }
        /* More air between the three portal cards */
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) {
            align-items: stretch !important;
            gap: 1.5rem !important;
            column-gap: 1.5rem !important;
            margin-top: 4px !important;
        }
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) [data-testid="stVerticalBlock"] {
            gap: 0.75rem !important;
        }
        div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) > div[data-testid="stColumn"] {
            padding-left: 0.35rem !important;
            padding-right: 0.35rem !important;
        }
        @media (max-width: 900px) {
            [data-testid="stHorizontalBlock"]:has(.etc-hub-banner) { padding: 14px; }
            .main .block-container, .stMainBlockContainer, div[data-testid="stMainBlockContainer"] {
                padding: 1rem !important;
            }
            .etc-hub-banner-title { font-size: 24px; }
            div[data-testid="stHorizontalBlock"]:has(.etc-hub-card) {
                gap: 1rem !important;
            }
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def _portal_select_styles() -> None:
    st.markdown(
        """
        <style>
        .project-hero {
            background: linear-gradient(135deg, #0b6b95 0%, #1b8fb8 45%, #4fc3dc 100%);
            border-radius: 16px;
            padding: 22px 22px 18px 22px;
            margin: 4px 0 16px 0;
            color: #ffffff;
            box-shadow: 0 8px 24px rgba(12, 58, 86, 0.18);
        }
        .project-hero-title {
            margin: 0;
            font-size: 22px;
            font-weight: 800;
            letter-spacing: 0.2px;
        }
        .project-hero-sub {
            margin: 8px 0 0 0;
            font-size: 14px;
            color: #eaf7ff;
        }
        .project-select-wrap {
            background: linear-gradient(180deg, #f8fcff 0%, #eef6fb 100%);
            border: 1px solid #d8e8f5;
            border-radius: 14px;
            padding: 18px 20px;
            margin-bottom: 16px;
        }
        .project-select-title {
            margin: 0;
            font-size: 20px;
            font-weight: 700;
            color: #1d2e40;
        }
        .project-select-sub {
            margin: 6px 0 0 0;
            font-size: 14px;
            color: #3c4f63;
        }
        .project-card {
            border: 1px solid #d6e4ef;
            border-radius: 12px;
            padding: 14px 14px 12px 14px;
            background: #ffffff;
            margin: 6px 0 8px 0;
            min-height: 95px;
            box-shadow: 0 4px 12px rgba(19, 55, 79, 0.07);
        }
        .project-card-top {
            display: flex;
            justify-content: space-between;
            align-items: flex-start;
            gap: 12px;
            flex-wrap: wrap;
        }
        .project-card-left {
            min-width: 160px;
            flex: 0 1 180px;
        }
        .project-card-name {
            font-size: 16px;
            font-weight: 700;
            color: #1f2f43;
            margin: 0 0 4px 0;
            word-break: break-word;
        }
        .project-card-meta {
            font-size: 12px;
            color: #63758a;
            margin: 0;
        }
        .project-metrics {
            display: flex;
            gap: 6px;
            flex-wrap: wrap;
            justify-content: flex-end;
            background: rgb(0, 104, 148);
            border-radius: 10px;
            padding: 8px;
            flex: 1 1 360px;
        }
        .project-metric {
            background: rgba(255,255,255,0.62);
            border-radius: 8px;
            border: 1px solid rgba(180, 200, 255, 0.45);
            padding: 6px 8px;
            text-align: center;
            min-width: 108px;
            flex: 1 1 108px;
        }
        .project-metric-label {
            font-size: 10px;
            font-weight: 600;
            color: #123f72;
            margin: 0 0 4px 0;
        }
        .project-metric-value {
            font-size: 12px;
            font-weight: 700;
            color: #1e3a5f;
            background: #ffffff;
            padding: 4px 8px;
            border-radius: 6px;
            display: inline-block;
            font-family: ui-monospace, "Roboto Mono", Menlo, monospace;
            letter-spacing: -0.2px;
        }
        .project-chip {
            display: inline-block;
            margin-top: 8px;
            font-size: 11px;
            font-weight: 700;
            color: #0d5b85;
            background: #e6f4ff;
            border: 1px solid #b9def8;
            border-radius: 999px;
            padding: 3px 9px;
        }
        .project-help {
            margin: 8px 0 14px 0;
            font-size: 13px;
            color: #4a5e73;
            text-align: center;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


_CLIENT_ACCESS_RECHECK_SECONDS = 300


def _session_client_allowed_projects(email: str) -> list:
    """
    Client's assigned projects, re-read from Snowflake at most every 5 minutes per session.

    This list is a few project names kept in the user's own session (cleared on logout),
    not a shared data cache. Removed access still takes effect within 5 minutes.
    """
    key = "_client_allowed_projects"
    now = time.time()
    saved = st.session_state.get(key)
    if (
        isinstance(saved, dict)
        and saved.get("email") == (email or "").lower()
        and now - saved.get("at", 0) < _CLIENT_ACCESS_RECHECK_SECONDS
    ):
        return list(saved.get("projects") or [])
    projects = get_client_allowed_projects(email)
    st.session_state[key] = {"email": (email or "").lower(), "at": now, "projects": list(projects)}
    return projects


def enforce_client_project_session():
    """
    Block CLIENT users from hidden or unassigned projects (e.g. stale browser session).
    No-op for non-client roles. May call st.rerun() when redirecting.
    """
    user = st.session_state.get("user") or {}
    if str(user.get("role", "")).upper() != "CLIENT":
        return

    selected = st.session_state.get("selected_project")
    if not selected:
        return

    email = user.get("email", "")
    visible = get_frontend_projects()
    allowed = [p for p in _session_client_allowed_projects(email) if p in visible]
    session_ok = selected in allowed

    if session_ok:
        return

    st.session_state.pop("selected_project", None)
    st.session_state.pop("schema", None)

    if allowed:
        st.session_state["client_candidate_projects"] = allowed
        if len(allowed) == 1:
            st.session_state["selected_project"] = allowed[0]
            st.session_state["schema"] = visible[allowed[0]]
            st.rerun()
        st.query_params["page"] = "client_project_select"
        st.warning("Please choose an available project to continue.")
        st.rerun()

    st.session_state["logged_in"] = False
    st.session_state.pop("client_candidate_projects", None)
    st.query_params["page"] = "client_login"
    st.error(
        "Your assigned projects are no longer available in the client portal. "
        "Please contact your administrator."
    )
    st.rerun()


_HIDE_WEEKEND_LANDING_PROJECTS = frozenset({"wtp_regional_triangle_nc"})
_AWAITING_DATA = "Awaiting Data"


def _use_project_schema(cur, conn, schema: str) -> bool:
    if not schema:
        return False
    for candidate in (schema, str(schema).upper()):
        try:
            cur.execute(f'USE SCHEMA "{candidate}"')
            return True
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            try:
                cur.execute(f"USE SCHEMA {candidate}")
                return True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
    return False


def _landing_try_scalar(cur, conn, sql: str):
    try:
        cur.execute(sql)
        row = cur.fetchone()
        return row[0] if row else None
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return None


def _format_last_refresh(value) -> str:
    if value is None:
        return _AWAITING_DATA
    try:
        from zoneinfo import ZoneInfo

        dt = value
        if isinstance(value, str):
            text = value.strip()
            if not text or text.lower() in {"nat", "none", "nan"}:
                return _AWAITING_DATA
            dt = datetime.strptime(text[:19], "%Y-%m-%d %H:%M:%S")
        elif hasattr(value, "to_pydatetime"):
            dt = value.to_pydatetime()
        if getattr(dt, "tzinfo", None) is None:
            dt = dt.replace(tzinfo=ZoneInfo("America/Chicago"))
        else:
            dt = dt.astimezone(ZoneInfo("America/Chicago"))
        return dt.strftime("%Y-%m-%d %H:%M:%S %Z")
    except Exception:
        return _AWAITING_DATA


def _format_last_completed(value) -> str:
    if value is None:
        return _AWAITING_DATA
    try:
        dt = value
        if isinstance(value, str):
            text = value.strip()
            if not text or text.lower() in {"nat", "none", "nan"}:
                return _AWAITING_DATA
            dt = datetime.strptime(text[:19], "%Y-%m-%d %H:%M:%S")
        elif hasattr(value, "to_pydatetime"):
            dt = value.to_pydatetime()
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return _AWAITING_DATA


def _empty_landing_stats(project_name: str) -> dict:
    return {
        "weekday": 0,
        "weekend": 0,
        "last_refresh": _AWAITING_DATA,
        "last_completed": _AWAITING_DATA,
        "show_weekend": str(project_name or "").strip().lower() not in _HIDE_WEEKEND_LANDING_PROJECTS,
    }


_LANDING_TABLES = (
    "WKDAY_COMPARISON",
    "WKEND_COMPARISON",
    "LAST_SURVEY_DATE",
    "WKDAY_RAW",
    "WKEND_RAW",
)
_LANDING_COLUMNS = (
    "# of Surveys",
    "Last_Sync_Date",
    "Latest_Survey_Date",
    "LocalTime",
    "DATE_SUBMITTED",
)


def _q(identifier: str) -> str:
    """Quote a Snowflake identifier so mixed-case schema names resolve."""
    return '"' + str(identifier or "").replace('"', '""') + '"'


def _landing_metadata(cur, schemas):
    """One metadata read: database name, which landing tables/columns exist, real schema names."""
    table_list = ", ".join(f"'{t}'" for t in _LANDING_TABLES)
    column_list = ", ".join("'" + c.replace("'", "''") + "'" for c in _LANDING_COLUMNS)
    schema_list = ", ".join(
        "'" + str(s or "").upper().replace("'", "''") + "'" for s in schemas if s
    )
    if not schema_list:
        return None, set(), {}
    cur.execute(
        f"""
        SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE UPPER(TABLE_SCHEMA) IN ({schema_list})
          AND TABLE_NAME IN ({table_list})
          AND COLUMN_NAME IN ({column_list})
        """
    )
    database = None
    available = set()
    schema_names = {}
    for catalog, schema, table, column in (cur.fetchall() or []):
        database = database or str(catalog)
        schema_names.setdefault(str(schema).upper(), str(schema))
        available.add((str(schema).upper(), str(table).upper(), str(column)))
    return database, available, schema_names


def _landing_batch_sql(project_pairs, database, available, schema_names) -> str:
    """Single UNION ALL query so all project cards load in one round trip."""
    selects = []
    for project_name, schema in project_pairs:
        schema_upper = str(schema or "").upper()
        actual_schema = schema_names.get(schema_upper)
        if not actual_schema:
            continue
        prefix = f"{_q(database)}.{_q(actual_schema)}"

        def has(table, column):
            return (schema_upper, table, column) in available

        def sum_surveys(table):
            if not has(table, "# of Surveys"):
                return "NULL"
            return (
                f'(SELECT SUM(TRY_TO_NUMBER(TO_VARCHAR("# of Surveys")))'
                f" FROM {prefix}.{_q(table)})"
            )

        # Header uses LocalTime when the raw tables have it, DATE_SUBMITTED otherwise.
        completed_parts = []
        for column in ("LocalTime", "DATE_SUBMITTED"):
            completed_parts = [
                f'SELECT MAX(TRY_TO_TIMESTAMP(TO_VARCHAR({_q(column)}))) AS ts FROM {prefix}.{_q(table)}'
                for table in ("WKDAY_RAW", "WKEND_RAW")
                if has(table, column)
            ]
            if completed_parts:
                break
        completed_sql = (
            f"(SELECT MAX(ts) FROM ({' UNION ALL '.join(completed_parts)}))"
            if completed_parts
            else "NULL"
        )
        sync_sql = (
            f'(SELECT MAX("Last_Sync_Date") FROM {prefix}.{_q("LAST_SURVEY_DATE")})'
            if has("LAST_SURVEY_DATE", "Last_Sync_Date")
            else "NULL"
        )
        latest_sql = (
            f'(SELECT MAX("Latest_Survey_Date") FROM {prefix}.{_q("LAST_SURVEY_DATE")})'
            if has("LAST_SURVEY_DATE", "Latest_Survey_Date")
            else "NULL"
        )
        escaped_name = str(project_name).replace("'", "''")
        selects.append(
            f"SELECT '{escaped_name}' AS PROJECT,"
            f" {sum_surveys('WKDAY_COMPARISON')} AS WEEKDAY_RECORDS,"
            f" {sum_surveys('WKEND_COMPARISON')} AS WEEKEND_RECORDS,"
            f" TO_VARCHAR({sync_sql}) AS LAST_SYNC,"
            f" TO_VARCHAR({completed_sql}) AS LAST_COMPLETED,"
            f" TO_VARCHAR({latest_sql}) AS LATEST_SURVEY"
        )
    return "\nUNION ALL\n".join(selects)


def fetch_admin_landing_project_stats(project_pairs: tuple) -> dict:
    """Weekday/weekend counts + last refresh/completed for admin project cards."""
    if not project_pairs:
        return {}
    conn = user_connect_to_snowflake()
    cur = conn.cursor()
    try:
        stats = {name: _empty_landing_stats(name) for name, _ in project_pairs}
        database, available, schema_names = _landing_metadata(
            cur, [schema for _, schema in project_pairs]
        )
        sql = _landing_batch_sql(project_pairs, database, available, schema_names) if database else ""
        if sql:
            cur.execute(sql)
            for project_name, weekday, weekend, last_sync, last_completed, latest in (cur.fetchall() or []):
                row_stats = stats.get(project_name)
                if row_stats is None:
                    continue
                for key, value in (("weekday", weekday), ("weekend", weekend)):
                    try:
                        row_stats[key] = int(float(value)) if value is not None else 0
                    except (TypeError, ValueError):
                        row_stats[key] = 0
                row_stats["last_refresh"] = _format_last_refresh(last_sync)
                row_stats["last_completed"] = _format_last_completed(last_completed or latest)
            return stats
        return stats
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return _fetch_landing_stats_per_project(cur, conn, project_pairs)
    finally:
        cur.close()
        conn.close()


def _fetch_landing_stats_per_project(cur, conn, project_pairs: tuple) -> dict:
    """Slower per-project fallback if the batched metadata/stats query fails."""
    stats = {}
    for project_name, schema in project_pairs:
        row_stats = _empty_landing_stats(project_name)
        if not _use_project_schema(cur, conn, schema):
            stats[project_name] = row_stats
            continue
        wd = _landing_try_scalar(
            cur,
            conn,
            'SELECT COALESCE(SUM("# of Surveys"), 0) FROM WKDAY_COMPARISON',
        )
        we = _landing_try_scalar(
            cur,
            conn,
            'SELECT COALESCE(SUM("# of Surveys"), 0) FROM WKEND_COMPARISON',
        )
        sync = _landing_try_scalar(
            cur,
            conn,
            'SELECT MAX("Last_Sync_Date") FROM LAST_SURVEY_DATE',
        )
        completed = None
        for col in ('"LocalTime"', '"DATE_SUBMITTED"'):
            weekday_done = _landing_try_scalar(
                cur,
                conn,
                f'SELECT MAX(TRY_TO_TIMESTAMP(TO_VARCHAR({col}))) FROM WKDAY_RAW',
            )
            weekend_done = _landing_try_scalar(
                cur,
                conn,
                f'SELECT MAX(TRY_TO_TIMESTAMP(TO_VARCHAR({col}))) FROM WKEND_RAW',
            )
            candidates = [v for v in (weekday_done, weekend_done) if v is not None]
            if candidates:
                completed = max(candidates)
                break
        if completed is None:
            completed = _landing_try_scalar(
                cur,
                conn,
                'SELECT MAX("Latest_Survey_Date") FROM LAST_SURVEY_DATE',
            )
        if wd is not None:
            try:
                row_stats["weekday"] = int(wd)
            except (TypeError, ValueError):
                row_stats["weekday"] = 0
        if we is not None:
            try:
                row_stats["weekend"] = int(we)
            except (TypeError, ValueError):
                row_stats["weekend"] = 0
        row_stats["last_refresh"] = _format_last_refresh(sync)
        row_stats["last_completed"] = _format_last_completed(completed)
        stats[project_name] = row_stats
    return stats


def get_landing_stats_if_ready(schema_items: tuple):
    """Return already-loaded project-card stats, or None when they still need loading."""
    with _landing_stats_lock:
        entry = _landing_stats_store.get(schema_items)
    if not entry:
        return None
    loaded_at, stats = entry
    if (time.time() - loaded_at) >= _LANDING_STATS_TTL_SECONDS:
        return None
    return stats


def _landing_stats_ignoring_age(schema_items: tuple):
    """Last loaded stats even if past the TTL. Syncs clear the store, so this is never post-sync data."""
    with _landing_stats_lock:
        entry = _landing_stats_store.get(schema_items)
    return entry[1] if entry else None


def warm_landing_stats(schema_items: tuple) -> None:
    """
    Load project-card stats off the script thread.

    Querying inside a page run keeps the previous page on screen until Snowflake
    answers, so the picker reads whatever is ready and this fills the rest in.
    """
    if not schema_items or get_landing_stats_if_ready(schema_items) is not None:
        return
    with _landing_stats_lock:
        running = _landing_stats_threads.get(schema_items)
        if running is not None and running.is_alive():
            return

        def _load():
            try:
                stats = fetch_admin_landing_project_stats(schema_items)
            except Exception as exc:
                logger.warning("Landing project stats failed: %s", exc)
                return
            with _landing_stats_lock:
                _landing_stats_store[schema_items] = (time.time(), stats)

        thread = threading.Thread(target=_load, name="od-landing-stats", daemon=True)
        _landing_stats_threads[schema_items] = thread
        thread.start()


def wait_for_landing_stats(schema_items: tuple, timeout: float = 12.0):
    """
    Give the background load a bounded head start so the picker opens with numbers.

    Returns None if it is still loading, in which case the caller shows placeholders.
    """
    stats = get_landing_stats_if_ready(schema_items)
    if stats is not None:
        return stats

    warm_landing_stats(schema_items)

    # Expired numbers beat an empty card: show them now, the refresh lands on the next visit.
    stale = _landing_stats_ignoring_age(schema_items)
    if stale is not None:
        return stale

    with _landing_stats_lock:
        thread = _landing_stats_threads.get(schema_items)
    if thread is not None:
        thread.join(timeout)
    return get_landing_stats_if_ready(schema_items)


def _project_metric_html(label: str, value: str) -> str:
    return (
        '<div class="project-metric">'
        f'<p class="project-metric-label">{html.escape(label)}</p>'
        f'<p class="project-metric-value">{html.escape(value)}</p>'
        "</div>"
    )


def _admin_project_card_html(project_name: str, stats: dict | None, loading: bool = False) -> str:
    data = stats or _empty_landing_stats(project_name)
    if loading:
        metrics = [_project_metric_html("Weekday Records", "…")]
        if data.get("show_weekend", True):
            metrics.append(_project_metric_html("Weekend Records", "…"))
        metrics.append(_project_metric_html("⏱ Last Refresh", "…"))
        metrics.append(_project_metric_html("Last Completed", "…"))
    else:
        metrics = [_project_metric_html("Weekday Records", f"{int(data.get('weekday') or 0):,}")]
        if data.get("show_weekend", True):
            metrics.append(_project_metric_html("Weekend Records", f"{int(data.get('weekend') or 0):,}"))
        metrics.append(_project_metric_html("⏱ Last Refresh", str(data.get("last_refresh") or _AWAITING_DATA)))
        metrics.append(_project_metric_html("Last Completed", str(data.get("last_completed") or _AWAITING_DATA)))
    safe_name = html.escape(project_name)
    return f"""
                <div class="project-card">
                    <div class="project-card-top">
                        <div class="project-card-left">
                            <p class="project-card-name">{safe_name}</p>
                            <p class="project-card-meta">OD Collection Dashboard</p>
                            <span class="project-chip">Available</span>
                        </div>
                        <div class="project-metrics">
                            {''.join(metrics)}
                        </div>
                    </div>
                </div>
                """


def client_project_select_page():
    """Post-login page for client users with multiple allowed projects."""
    user = st.session_state.get("user", {})
    role = str(user.get("role", "")).upper()
    if role != "CLIENT":
        st.error("This page is only for client users.")
        st.query_params["page"] = "login"
        return

    schema_value = get_frontend_projects()
    assigned = get_client_allowed_projects(user.get("email", ""))
    projects = [p for p in assigned if p in schema_value]
    st.session_state["client_candidate_projects"] = projects
    if not projects:
        st.error("No projects are assigned to this account. Contact your administrator.")
        if st.button(
            "Sign out",
            key="client_no_project_sign_out",
            icon=":material/logout:",
        ):
            logout()
        return

    if len(projects) == 1:
        chosen = projects[0]
        st.session_state["selected_project"] = chosen
        st.session_state["schema"] = schema_value[chosen]
        st.success(f"Project selected: {chosen}")
        st.query_params["page"] = "main"
        st.rerun()
        return

    _portal_select_styles()
    st.markdown(
        """
        <div class="project-hero">
            <p class="project-hero-title">Pick Your Dashboard</p>
            <p class="project-hero-sub">You have access to multiple projects. Choose one to continue.</p>
        </div>
        <div class="project-select-wrap">
            <p class="project-select-title">Choose Your Project</p>
            <p class="project-select-sub">Select one project to open your dashboard. You can switch later if you have multiple assigned projects.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )
    st.markdown(
        "<p class='project-help'>Tip: project names match your assigned client programs.</p>",
        unsafe_allow_html=True,
    )

    cols = st.columns(2)
    for idx, project_name in enumerate(projects):
        col = cols[idx % 2]
        with col:
            st.markdown(
                f"""
                <div class="project-card">
                    <p class="project-card-name">{project_name}</p>
                    <p class="project-card-meta">Assigned client project</p>
                    <span class="project-chip">Available Now</span>
                </div>
                """,
                unsafe_allow_html=True,
            )
            if st.button(
                f"Enter {project_name}",
                key=f"client_project_card_{idx}_{project_name}",
                use_container_width=True,
                type="primary",
            ):
                st.session_state["selected_project"] = project_name
                st.session_state["schema"] = schema_value[project_name]
                st.session_state["client_candidate_projects"] = projects
                st.success(f"Project selected: {project_name}")
                st.query_params["page"] = "main"
                st.rerun()

def od_project_select_page():
    """Post-login project picker for staff OD Dashboard access."""
    user = st.session_state.get("user", {})
    role = str(user.get("role", "")).upper()
    if role == "CLIENT":
        st.error("Client users should use the client project picker.")
        st.query_params["page"] = "client_project_select"
        st.rerun()
        return

    schema_value = get_frontend_projects()
    projects = list(schema_value.keys())
    if not projects:
        st.error("No active projects found. Contact an administrator.")
        return

    if len(projects) == 1:
        chosen = projects[0]
        st.session_state["selected_project"] = chosen
        st.session_state["schema"] = schema_value[chosen]
        st.query_params["page"] = "main"
        st.rerun()
        return

    _portal_select_styles()
    st.markdown(
        """
        <div class="project-hero">
            <p class="project-hero-title">Pick Your Project</p>
            <p class="project-hero-sub">Choose an OD Collection project to open the dashboard. Cards show weekday/weekend records and last refresh times.</p>
        </div>
        <div class="project-select-wrap">
            <p class="project-select-title">Choose Your Project</p>
            <p class="project-select-sub">You can switch projects later from the dashboard sidebar.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    # Stats are warmed in the background from the portal hub; wait only if still loading.
    schema_items = tuple(schema_value.items())
    landing_stats = wait_for_landing_stats(schema_items)
    stats_warm = landing_stats is not None
    if not stats_warm:
        landing_stats = {}
        if st.button(
            "Refresh project status",
            key="od_project_stats_refresh",
            icon=":material/refresh:",
        ):
            st.rerun()

    cols = st.columns(2)
    for idx, project_name in enumerate(projects):
        col = cols[idx % 2]
        with col:
            st.markdown(
                _admin_project_card_html(
                    project_name,
                    landing_stats.get(project_name),
                    loading=not stats_warm,
                ),
                unsafe_allow_html=True,
            )
            if st.button(
                f"Enter {project_name}",
                key=f"od_project_card_{idx}_{project_name}",
                use_container_width=True,
                type="primary",
            ):
                st.session_state["selected_project"] = project_name
                st.session_state["schema"] = schema_value[project_name]
                st.query_params["page"] = "main"
                st.rerun()

    st.divider()
    portals = allowed_portals(str(user.get("email", "")), role)
    if len(portals) > 1:
        if st.button("← Back to portal selection", use_container_width=True):
            st.query_params["page"] = "portal_select"
            st.rerun()


def portal_select_page():
    """Post-login portal picker (OD Dashboard, Review Cycle, Survey Assignment Manager)."""
    # Leaving RCD clears boot flags so the next RCD open uses a clean splash.
    st.session_state.pop("rcd_boot_complete", None)
    st.session_state.pop("rcd_boot_splash_shown", None)

    # Drop leftover RCD sidebar widgets + body-level boot cover from a prior visit.
    with st.sidebar:
        st.empty()
    try:
        from embed import remove_boot_cover

        remove_boot_cover()
    except ImportError:
        try:
            from REVIEW_CYCLE_DASHBOARD.embed import remove_boot_cover

            remove_boot_cover()
        except Exception:
            pass
    except Exception:
        pass

    user = st.session_state.get("user", {})
    email = str(user.get("email", ""))
    role = str(user.get("role", "")).upper()
    username = _portal_display_name(user)
    role_label = _portal_role_label(email, role)
    portals = allowed_portals(email, role)

    if not portals:
        st.error("No portals are configured for your account. Contact an administrator.")
        return

    if PORTAL_OD in portals and role != "CLIENT":
        # Start loading project-card stats now so the OD picker opens with numbers.
        try:
            warm_landing_stats(tuple(get_frontend_projects().items()))
        except Exception as exc:
            logger.warning("Could not start landing stats warm-up: %s", exc)

    _portal_hub_styles()
    safe_name = html.escape(username)
    safe_role = html.escape(role_label)
    initials = html.escape(_portal_initials(username))

    # Use st.markdown (not st.html) for blocks with inline SVG — Streamlit's
    # st.html DOMPurify strips <svg>, which left empty icon boxes on the hub.
    st.markdown(
        (
            '<div class="etc-hub-topbar">'
            '<div class="etc-hub-brand">'
            '<span class="etc-hub-mark">ETC</span>'
            '<div class="etc-hub-brand-title">ETC OD Collection Platform</div>'
            "</div>"
            '<div class="etc-hub-userchip">'
            f'<span class="etc-hub-avatar">{initials}</span>'
            '<div class="etc-hub-user-meta">'
            f'<div class="etc-hub-username">{safe_name}</div>'
            f'<div class="etc-hub-userrole">{safe_role}</div>'
            "</div>"
            '<span class="etc-hub-chevron" aria-hidden="true">▾</span>'
            "</div></div>"
        ),
        unsafe_allow_html=True,
    )

    # Welcome banner: icon + greeting on one row, compact Sign out on the right
    ban_left, ban_right = st.columns([6.2, 1], vertical_alignment="center")
    with ban_left:
        st.markdown(
            (
                '<div class="etc-hub-banner">'
                '<div class="etc-hub-banner-left">'
                '<div class="etc-hub-banner-icon" aria-hidden="true">'
                '<svg width="34" height="34" viewBox="0 0 34 34" fill="none">'
                '<rect x="2" y="6" width="16" height="16" rx="4" fill="#60a5fa" opacity="0.85"/>'
                '<rect x="10" y="2" width="16" height="16" rx="4" fill="#818cf8" opacity="0.75"/>'
                '<rect x="14" y="12" width="16" height="16" rx="4" fill="#38bdf8" opacity="0.7"/>'
                "</svg></div>"
                '<div class="etc-hub-banner-copy">'
                f'<div class="etc-hub-banner-title">Welcome back, {safe_name}!</div>'
                '<div class="etc-hub-banner-sub">Select a portal below to access your workspace.</div>'
                "</div></div></div>"
            ),
            unsafe_allow_html=True,
        )
    with ban_right:
        if st.button(
            "Sign out",
            key="portal_hub_sign_out",
            use_container_width=True,
            icon=":material/logout:",
        ):
            logout()

    st.markdown(
        (
            '<div class="etc-hub-section-head">'
            '<span class="etc-hub-section-icon" aria-hidden="true">'
            '<svg width="16" height="16" viewBox="0 0 24 24" fill="none">'
            '<rect x="3" y="3" width="8" height="8" rx="2" fill="currentColor"/>'
            '<rect x="13" y="3" width="8" height="8" rx="2" fill="currentColor" opacity="0.75"/>'
            '<rect x="3" y="13" width="8" height="8" rx="2" fill="currentColor" opacity="0.75"/>'
            '<rect x="13" y="13" width="8" height="8" rx="2" fill="currentColor" opacity="0.5"/>'
            "</svg></span>"
            '<div class="etc-hub-section-copy">'
            '<div class="etc-hub-section-title">Available Portals</div>'
            '<div class="etc-hub-section-sub">Choose the application you want to open.</div>'
            "</div></div>"
        ),
        unsafe_allow_html=True,
    )

    portal_cards: list[dict] = []
    if PORTAL_OD in portals:
        portal_cards.append(
            {
                "key": "od",
                "tone": "od",
                "check": "#2563eb",
                "title": "OD Collection Dashboard",
                "description": "Access collection, refusal analysis, and project reports.",
                "features": [
                    "Survey collection overview",
                    "Refusal analysis",
                    "Project reports & analytics",
                ],
                "button": "Open Dashboard →",
                "target_page": "od_project_select",
                "icon": (
                    '<svg width="22" height="22" viewBox="0 0 24 24" fill="none">'
                    '<path d="M4 19V10M10 19V5M16 19V13M22 19H2" '
                    'stroke="currentColor" stroke-width="2" stroke-linecap="round"/></svg>'
                ),
            }
        )
    if PORTAL_REVIEW_CYCLE in portals:
        portal_cards.append(
            {
                "key": "review_cycle",
                "tone": "rc",
                "check": "#0f766e",
                "title": "Review Cycle Dashboard",
                "description": "Review, cleaning, flags, and field workflows.",
                "features": [
                    "Data cleaning & review",
                    "Quality control & flags",
                    "Field workflow management",
                ],
                "button": "Open Review Dashboard →",
                "target_page": "review_cycle",
                "icon": (
                    '<svg width="22" height="22" viewBox="0 0 24 24" fill="none">'
                    '<rect x="6" y="3" width="12" height="18" rx="2" stroke="currentColor" stroke-width="2"/>'
                    '<path d="M9 9h6M9 13h6M9 17h3" stroke="currentColor" stroke-width="2" '
                    'stroke-linecap="round"/>'
                    '<circle cx="17" cy="17" r="4" fill="#ecfdf5" stroke="currentColor" stroke-width="1.5"/>'
                    '<path d="M15.5 17l1.2 1.2L18.8 16" stroke="currentColor" stroke-width="1.6" '
                    'stroke-linecap="round" stroke-linejoin="round"/></svg>'
                ),
            }
        )
    if PORTAL_SAM in portals and can_access_survey_assignment_manager(email, role):
        portal_cards.append(
            {
                "key": "sam",
                "tone": "sam",
                "check": "#7c3aed",
                "title": "Survey Assignment Manager",
                "description": "RunCut upload, assignment rules, Word report export.",
                "features": [
                    "RunCut upload & validation",
                    "Assignment rules management",
                    "Word report export",
                ],
                "button": "Open Assignment Manager →",
                "target_page": "field_assignments",
                "icon": (
                    '<svg width="22" height="22" viewBox="0 0 24 24" fill="none">'
                    '<circle cx="9" cy="8" r="3" stroke="currentColor" stroke-width="2"/>'
                    '<circle cx="16" cy="9" r="2.5" stroke="currentColor" stroke-width="2"/>'
                    '<path d="M4 18c0-2.5 2.2-4.5 5-4.5s5 2 5 4.5" stroke="currentColor" '
                    'stroke-width="2" stroke-linecap="round"/>'
                    '<path d="M14 18c0-1.6 1.2-3 3-3s3 1.4 3 3" stroke="currentColor" '
                    'stroke-width="2" stroke-linecap="round"/></svg>'
                ),
            }
        )
    if PORTAL_EXPANSION in portals:
        portal_cards.append(
            {
                "key": "expansion",
                "tone": "exp",
                "check": "#087e83",
                "title": "Survey Expansion",
                "description": "Expand OD surveys to APC ridership and review areas to fix.",
                "features": [
                    "Workbook with O2O, OD, APC, and SAMPLING",
                    "Ten-pass expansion and nearby pooling",
                    "Areas to fix and Excel export",
                ],
                "button": "Open Survey Expansion →",
                "target_page": "expansion",
                "icon": (
                    '<svg width="22" height="22" viewBox="0 0 24 24" fill="none">'
                    '<path d="M4 19V5M4 19h16" stroke="currentColor" stroke-width="2" stroke-linecap="round"/>'
                    '<path d="M8 15l3-4 2.5 2.5L18 8" stroke="currentColor" stroke-width="2" '
                    'stroke-linecap="round" stroke-linejoin="round"/></svg>'
                ),
            }
        )
    if is_super_admin(email) or str(role).upper() == "ADMIN":
        portal_cards.append(
            {
                "key": "segment",
                "tone": "seg",
                "check": "#0e7490",
                "title": "Segmenting Tool",
                "description": "Review ridership segments and set client-approved breaks.",
                "features": [
                    "Projects assigned to your account",
                    "Ridership segment review",
                    "Client-approved breaks",
                ],
                "button": "Open Segmenting Tool →",
                "href": "https://129-153-189-161.sslip.io/",
                "icon": (
                    '<svg width="22" height="22" viewBox="0 0 24 24" fill="none">'
                    '<path d="M4 19V5M4 19h16" stroke="currentColor" stroke-width="2" stroke-linecap="round"/>'
                    '<path d="M8 15l3.2-3.8 2.4 2.2L18 8" stroke="currentColor" stroke-width="2" '
                    'stroke-linecap="round" stroke-linejoin="round"/></svg>'
                ),
            }
        )

    if not portal_cards:
        st.warning("No portals are available for your account right now.")
        return

    # One card per column. A fifth card used to wrap into the first column and
    # share that card's border and button, which stacked Segmenting under OD.
    per_row = 4
    if len(portal_cards) <= per_row:
        card_rows = [portal_cards]
        row_width = len(portal_cards) or 1
    else:
        card_rows = [portal_cards[i:i + per_row] for i in range(0, len(portal_cards), per_row)]
        row_width = per_row
    for row_index, card_row in enumerate(card_rows):
        if row_index:
            st.markdown("<div style='height: 1.25rem'></div>", unsafe_allow_html=True)
        cols = st.columns(row_width, gap="large")
        for col, card in zip(cols, card_row):
            with col:
                feature_items = "".join(
                    _portal_feature_row(card["check"], point) for point in card["features"]
                )
                # No Current Project / Your Role blocks — features then CTA only
                # Compact HTML (no blank lines) so Streamlit markdown won't inject <p> and break flex rows
                st.markdown(
                    (
                        f'<div class="etc-hub-card">'
                        f'<div class="etc-hub-card-top">'
                        f'<div class="etc-hub-card-icon {html.escape(card["tone"])}">{card["icon"]}</div>'
                        f'<div class="etc-hub-card-title">{html.escape(card["title"])}</div>'
                        f"</div>"
                        f'<p class="etc-hub-card-desc">{html.escape(card["description"])}</p>'
                        f'<div class="etc-hub-features">{feature_items}</div>'
                        f"</div>"
                    ),
                    unsafe_allow_html=True,
                )
                if card.get("href"):
                    st.link_button(
                        card["button"],
                        card["href"],
                        use_container_width=True,
                        type="primary",
                    )
                elif st.button(
                    card["button"],
                    key=f"portal_select_{card['key']}",
                    use_container_width=True,
                    type="primary",
                ):
                    target = card["target_page"]
                    if target == "review_cycle":
                        st.session_state["rcd_boot_complete"] = False
                        st.session_state["rcd_boot_splash_shown"] = False
                        try:
                            from embed import install_boot_cover

                            # Cover the portal immediately so RCD CSS never washes it out mid-nav.
                            install_boot_cover("Opening your Review Cycle workspace…")
                        except ImportError:
                            try:
                                from REVIEW_CYCLE_DASHBOARD.embed import install_boot_cover

                                install_boot_cover("Opening your Review Cycle workspace…")
                            except Exception:
                                pass
                        except Exception:
                            pass
                    st.query_params["page"] = target
                    st.rerun()

    # Single Sign out stays in the welcome banner — footer is help + copyright only
    st.html(
        """
        <div class="etc-hub-footer">
            <div class="etc-hub-footer-left">
                <span>Need help? Contact your administrator.</span>
            </div>
            <div class="etc-hub-footer-right">
                <span>© 2026 ETC Institute</span>
                <span class="etc-hub-version">v1.0.0</span>
            </div>
        </div>
        """
    )


def admin_portal_select_page():
    """Backward-compatible alias for portal_select_page."""
    portal_select_page()

def is_authenticated():
    if "logged_in" in st.session_state and st.session_state.get("logged_in", False):
        token = st.session_state.get("token")
        if token:
            try:
                decoded_token = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
                return True
            except jwt.ExpiredSignatureError:
                st.warning("Session expired, please log in again.")
                logout()
            except jwt.InvalidTokenError:
                st.error("Invalid authentication token.")
                logout()
        else:
            return False
    else:
        return False

def decode_jwt(token):
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except jwt.ExpiredSignatureError:
        st.warning("Session expired, please log in again.")
        logout()
    except jwt.InvalidTokenError:
        st.error("Invalid authentication token.")
        logout()

def generate_reset_token(email):
    payload = {
        "email": email,
        "exp": datetime.utcnow() + timedelta(minutes=15)
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)

def send_reset_email(user_email, reset_token):
    reset_link = app_public_page_link("reset_password", reset_token)
    subject = "Password Reset Request - ETC Institute"

    body = f"""
    <html>
    <head>
        <style>
            .container {{
                font-family: Arial, sans-serif;
                text-align: center;
                padding: 20px;
                background-color: #f4f4f4;
            }}
            .email-box {{
                background: white;
                padding: 30px;
                border-radius: 15px;
                box-shadow: 0 10px 30px rgba(0,0,0,0.1);
                max-width: 500px;
                margin: auto;
            }}
            .logo {{
                color: #667eea;
                font-size: 24px;
                font-weight: bold;
                margin-bottom: 20px;
            }}
            .btn {{
                display: inline-block;
                padding: 12px 30px;
                margin: 20px 0;
                font-size: 16px;
                color: #FFF;
                background: linear-gradient(135deg, #dc3545 0%, #c82333 100%);
                text-decoration: none;
                border-radius: 8px;
                font-weight: bold;
            }}
            .footer {{
                margin-top: 30px;
                font-size: 12px;
                color: #666;
                border-top: 1px solid #eee;
                padding-top: 20px;
            }}
        </style>
    </head>
    <body>
        <div class="container">
            <div class="email-box">
                <div class="logo">ETC Institute</div>
                <h2>Password Reset Request</h2>
                <p>We received a request to reset your password. Click the button below to proceed:</p>
                <a class="btn" href="{reset_link}" style="color: #fff">Reset My Password</a>
                <p>If the button above doesn't work, you can also use this link:</p>
                <p><a href="{reset_link}">{reset_link}</a></p>
                <div class="footer">
                    <p>725 W. Frontier Lane, Olathe, KS | (913) 829-1215</p>
                    <p>Helping Organizations Make Better Decisions Since 1982</p>
                </div>
            </div>
        </div>
    </body>
    </html>
    """

    try:
        msg = MIMEMultipart()
        msg['From'] = EMAIL_ADDRESS
        msg['To'] = user_email
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'html'))

        with smtplib.SMTP(EMAIL_HOST, _smtp_port()) as server:
            server.starttls()
            server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
            server.sendmail(EMAIL_ADDRESS, user_email, msg.as_string())
        return True
    except Exception as e:
        logger.exception("Failed to send password reset email to %s: %s", user_email, e)
        st.error(f"Could not send email. Check SMTP settings and logs. ({e})")
        return False

def forgot_password():
    """Displays the forgot password page."""
    next_page = _safe_auth_page(_query_param_first("next", "login"))

    def forgot_password_content():
        
        email = st.text_input("Email or username", placeholder="Enter your email or username")
        
        if st.button("Send Reset Link", type='primary', use_container_width=True):
            if not email or not email.strip():
                st.error("Email or username is required")
            else:
                conn = user_connect_to_snowflake()
                cursor = conn.cursor()
                try:
                    typed = email.strip()
                    cursor.execute(
                        "SELECT email FROM user.user_table WHERE LOWER(email) = LOWER(%s)",
                        (typed,),
                    )
                    user = cursor.fetchone()
                    if not user:
                        cursor.execute(
                            "SELECT email FROM user.user_table WHERE LOWER(username) = LOWER(%s)",
                            (typed,),
                        )
                        matches = cursor.fetchall()
                        if len(matches) == 1:
                            user = matches[0]

                    if user:
                        account_email = user[0]
                        reset_token = generate_reset_token(account_email)
                        if send_reset_email(account_email, reset_token):
                            st.success("Password reset link has been sent to your email!")
                    else:
                        st.error("No account found for that email or username.")
                finally:
                    cursor.close()
                    conn.close()
        
        st.markdown("""
            <style>
            .auth-link {
                text-align: center;
                margin-top: 1rem;
            }
            .auth-link a {
                color: rgb(29, 39, 96) !important;  /* brand color */
                text-decoration: none;
                font-weight: 600;
            }
            .auth-link a:hover {
                text-decoration: underline;
            }
            </style>
        """, unsafe_allow_html=True)

        back_label = (
            "Already have a username/password? Sign in"
            if next_page == "client_login"
            else "Already have an account? Login here"
        )
        st.markdown(f"""
            <div class="auth-link">
                <a href="/?page={next_page}">{back_label}</a>
            </div>
        """, unsafe_allow_html=True)
    
    render_auth_layout(
        forgot_password_content,
        "Reset Password",
        "We'll help you get back into your account. Enter your email or username and we'll send a reset link.",
        dashboard_type="client" if next_page == "client_login" else "supervisor",
    )

def decode_reset_token(reset_token):
    try:
        decoded_payload = jwt.decode(reset_token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        return decoded_payload["email"]
    except jwt.ExpiredSignatureError:
        st.error("The reset link has expired.")
        return None
    except jwt.InvalidTokenError:
        st.error("Invalid reset token.")
        return None

def update_user_password(email, new_password):
    hashed_password = bcrypt.hashpw(new_password.encode('utf-8'), bcrypt.gensalt())
    encoded_hashed_password = base64.b64encode(hashed_password).decode('utf-8')

    conn = user_connect_to_snowflake()
    cursor = conn.cursor()
    cursor.execute("""
        UPDATE user.user_table
        SET password = %s, is_active = TRUE, activation_token = NULL
        WHERE email = %s
    """, (encoded_hashed_password, email))
    conn.commit()
    cursor.close()
    conn.close()
    st.success("Password updated successfully!")

def reset_password():
    """Displays the reset password form."""
    def reset_password_content():
        reset_token = _query_param_first("token")

        if not reset_token:
            st.error("Reset token is missing or invalid.")
            return

        st.markdown("""
        <div style="text-align: center; margin-bottom: 30px;">
            <p>Create a new password for your account.</p>
        </div>
        """, unsafe_allow_html=True)
        
        new_password = st.text_input("New Password", type="password", placeholder="Enter new password")
        confirm_password = st.text_input("Confirm New Password", type="password", placeholder="Re-enter new password")
        
        if st.button("Reset Password", type='primary', use_container_width=True):
            if new_password != confirm_password:
                st.error("Passwords do not match.")
            else:
                email = decode_reset_token(reset_token)
                if email:
                    update_user_password(email, new_password)
                    dest = _login_page_for_role(
                        (get_user_basic_by_email(email) or {}).get("role", "")
                    )
                    st.success("Password reset successful! Redirecting to login...")
                    st.markdown(
                        f'<meta http-equiv="refresh" content="2;url=/?page={dest}">',
                        unsafe_allow_html=True,
                    )
                else:
                    st.error("Invalid reset token.")
        
        st.markdown("""
        <div class="auth-link">
            <a href="/?page=login">Back to Login</a>
        </div>
        """, unsafe_allow_html=True)
    
    render_auth_layout(reset_password_content, "Reset Password", "Create a new password for your account")

def generate_change_password_token(email):
    payload = {
        "email": email,
        "exp": datetime.utcnow() + timedelta(minutes=30)
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)

def send_change_password_email(email):
    token = generate_change_password_token(email)
    change_link = app_public_page_link("change_password", token)
    
    subject = "Change Your Password - ETC Institute"

    body = f"""
    <html>
    <head>
        <style>
            .container {{
                font-family: Arial, sans-serif;
                text-align: center;
                padding: 20px;
                background-color: #f4f4f4;
            }}
            .email-box {{
                background: white;
                padding: 30px;
                border-radius: 15px;
                box-shadow: 0 10px 30px rgba(0,0,0,0.1);
                max-width: 500px;
                margin: auto;
            }}
            .logo {{
                color: #667eea;
                font-size: 24px;
                font-weight: bold;
                margin-bottom: 20px;
            }}
            .btn {{
                display: inline-block;
                padding: 12px 30px;
                margin: 20px 0;
                font-size: 16px;
                color: #fff;
                background: linear-gradient(135deg, #007bff 0%, #0056b3 100%);
                text-decoration: none;
                border-radius: 8px;
                font-weight: bold;
            }}
            .footer {{
                margin-top: 30px;
                font-size: 12px;
                color: #666;
                border-top: 1px solid #eee;
                padding-top: 20px;
            }}
        </style>
    </head>
    <body>
        <div class="container">
            <div class="email-box">
                <div class="logo">ETC Institute</div>
                <h2>Password Change Request</h2>
                <p>We received a request to change your password. Click the button below to proceed:</p>
                <a class="btn" href="{change_link}" style="color: #fff">Change My Password</a>
                <p>If the button above doesn't work, you can also use this link:</p>
                <p><a href="{change_link}">{change_link}</a></p>
                <div class="footer">
                    <p>This link is valid for <strong>30 minutes</strong>. If you did not request this, please ignore this email.</p>
                    <p>725 W. Frontier Lane, Olathe, KS | (913) 829-1215</p>
                    <p>Helping Organizations Make Better Decisions Since 1982</p>
                </div>
            </div>
        </div>
    </body>
    </html>
    """

    try:
        msg = MIMEMultipart()
        msg["From"] = EMAIL_ADDRESS
        msg["To"] = email
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "html"))

        with smtplib.SMTP(EMAIL_HOST, _smtp_port()) as server:
            server.starttls()
            server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
            server.sendmail(EMAIL_ADDRESS, email, msg.as_string())

        st.success("Password change link sent to your email.")
    except Exception as e:
        logger.exception("Failed to send change-password email to %s: %s", email, e)
        st.error(f"Failed to send email: {e}")

def verify_change_password_token(token):
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=JWT_ALGORITHM)
        return payload["email"]
    except jwt.ExpiredSignatureError:
        st.error("Token has expired. Please request a new change password link.")
        return None
    except jwt.InvalidTokenError:
        st.error("Invalid token.")
        return None

def change_password_form():
    """Display the password change form after clicking the link."""
    def change_password_content():
        token = _query_param_first("token")

        if not token:
            st.error("Invalid request. No change password token found.")
            return

        email = verify_change_password_token(token)
        if not email:
            return

        st.markdown("""
        <div style="text-align: center; margin-bottom: 30px;">
            <p>Create a new password for your account.</p>
        </div>
        """, unsafe_allow_html=True)
        
        current_password = st.text_input("🔒 Current Password", type="password", placeholder="Enter your current password")
        new_password = st.text_input("🔒 New Password", type="password", placeholder="Enter your new password")
        confirm_password = st.text_input("🔒 Confirm New Password", type="password", placeholder="Re-enter your new password")
        
        if st.button("🔄 Change Password", use_container_width=True):
            if not current_password or not new_password or not confirm_password:
                st.error("All fields are required.")
                return
            
            if new_password != confirm_password:
                st.error("Passwords do not match.")
                return
            
            conn = user_connect_to_snowflake()
            cursor = conn.cursor()
            cursor.execute("SELECT password FROM user.user_table WHERE email = %s", (email,))
            user_record = cursor.fetchone()
            
            if not user_record:
                st.error("User not found.")
                cursor.close()
                conn.close()
                return
            
            stored_hashed_password = base64.b64decode(user_record[0])

            if not bcrypt.checkpw(current_password.encode('utf-8'), stored_hashed_password):
                st.error("Current password is incorrect.")
                cursor.close()
                conn.close()
                return

            hashed_password = bcrypt.hashpw(new_password.encode("utf-8"), bcrypt.gensalt())
            encoded_password = base64.b64encode(hashed_password).decode("utf-8")

            cursor.execute("UPDATE user.user_table SET password = %s WHERE email = %s", (encoded_password, email))
            conn.commit()
            cursor.close()
            conn.close()

            st.success("Password changed successfully. You can now log in.")
            st.markdown(f'<meta http-equiv="refresh" content="2;url=/?page=login">', unsafe_allow_html=True)
    
    render_auth_layout(change_password_content, "Change Password", "Update your account password")

def verify_user(email, current_password):
    try:
        conn = user_connect_to_snowflake()
        if not conn:
            logger.error("Failed to connect to Snowflake")
            return False
        
        cursor = conn.cursor()
        cursor.execute("SELECT password FROM user.user_table WHERE email = %s", (email,))
        user_record = cursor.fetchone()
        
        if not user_record:
            logger.debug(f"No user found with email: {email}")
            return False
            
        stored_hashed_password = base64.b64decode(user_record[0])
        is_valid = bcrypt.checkpw(current_password.encode('utf-8'), stored_hashed_password)
        logger.debug(f"Password verification result: {is_valid}")
        return is_valid
        
    except Exception as e:
        logger.error(f"Error in verify_user: {str(e)}")
        return False
    finally:
        if 'cursor' in locals():
            cursor.close()
        if 'conn' in locals():
            conn.close()

def update_change_user_password(email, new_password):
    try:
        hashed_password = bcrypt.hashpw(new_password.encode('utf-8'), bcrypt.gensalt())
        encoded_hashed_password = base64.b64encode(hashed_password).decode('utf-8')

        conn = user_connect_to_snowflake()
        if not conn:
            logger.error("Database connection failed")
            return False
            
        cursor = conn.cursor()
        cursor.execute("""
            UPDATE user.user_table 
            SET password = %s
            WHERE email = %s
        """, (encoded_hashed_password, email))
        
        rows_affected = cursor.rowcount
        conn.commit()
        
        logger.debug(f"Rows affected: {rows_affected}")
        return rows_affected > 0
        
    except Exception as e:
        logger.error(f"Error in update_change_user_password: {str(e)}")
        return False
    finally:
        if 'cursor' in locals():
            cursor.close()
        if 'conn' in locals():
            conn.close()

def change_password(email):
    """Displays the change password form."""
    def change_password_content():
        if "form_submitted" not in st.session_state:
            st.session_state["form_submitted"] = False
            st.session_state["current_password"] = ""
            st.session_state["new_password"] = ""
            st.session_state["confirm_password"] = ""

        st.markdown("""
        <div style="text-align: center; margin-bottom: 30px;">
            <p>Update your password to keep your account secure.</p>
        </div>
        """, unsafe_allow_html=True)

        try:
            with st.form(key="change_password_form", clear_on_submit=False):
                current_password = st.text_input(
                    "🔒 Current Password",
                    type="password",
                    placeholder="Enter your current password",
                    key="current_pwd_input"
                )
                new_password = st.text_input(
                    "🔒 New Password",
                    type="password",
                    placeholder="Enter your new password",
                    key="new_pwd_input"
                )
                confirm_password = st.text_input(
                    "🔒 Confirm New Password",
                    type="password",
                    placeholder="Re-enter your new password",
                    key="confirm_pwd_input"
                )

                submit_button = st.form_submit_button("🔄 Update Password", use_container_width=True)

                if submit_button:
                    st.session_state["form_submitted"] = True
                    st.session_state["current_password"] = current_password
                    st.session_state["new_password"] = new_password
                    st.session_state["confirm_password"] = confirm_password

        except Exception as e:
            st.error(f"An unexpected error occurred: {str(e)}")
            logger.error(f"Unexpected error in change_password: {str(e)}")
            return

        if st.session_state["form_submitted"]:
            if not all([
                st.session_state["current_password"],
                st.session_state["new_password"],
                st.session_state["confirm_password"]
            ]):
                st.error("All fields are required")
                logger.debug("Validation failed: Empty fields")
                return

            if st.session_state["new_password"] != st.session_state["confirm_password"]:
                st.error("New passwords do not match")
                logger.debug("Validation failed: Passwords don't match")
                return

            logger.debug("Verifying user password")
            if not verify_user(email, st.session_state["current_password"]):
                st.error("Current password is incorrect")
                logger.debug("Verification failed: Incorrect current password")
                return

            logger.debug("Attempting to update password")
            success = update_change_user_password(email, st.session_state["new_password"])
            if success:
                st.success("Password updated successfully!")
                st.session_state["form_submitted"] = False
                st.session_state["current_password"] = ""
                st.session_state["new_password"] = ""
                st.session_state["confirm_password"] = ""
                logger.debug("Password update successful")
                
                st.markdown("""
                <div style="text-align: center; margin-top: 20px;">
                    <p>Your password has been updated successfully!</p>
                </div>
                """, unsafe_allow_html=True)
                
                if st.button("🏠 Return to Dashboard", use_container_width=True):
                    st.query_params["page"] = "main"
                    st.rerun()
            else:
                st.error("Failed to update password")
                logger.debug("Password update failed")

        if st.button("🔙 Back to Dashboard", use_container_width=True):
            for key in ["current_password", "new_password", "confirm_password", "form_submitted"]:
                if key in st.session_state:
                    del st.session_state[key]
            st.query_params["page"] = "main"
            st.rerun()
    
    render_auth_layout(change_password_content, "Change Password", "Update your account password")

# ============================================
# List of super admin emails (also used for refusal-blanks alert recipients)
SUPER_ADMIN_EMAILS = [
    "shehryar.iqbal@etcinstitute.com",
    "booali735@gmail.com",
    "jason.jones@etcinstitute.com",
]

REFUSAL_BLANKS_ALERT_THRESHOLD_PCT = 2.5


def get_refusal_blanks_alert_recipients():
    """All super admins receive refusal/blank alerts."""
    return list(SUPER_ADMIN_EMAILS)


def send_refusal_blanks_alert_email(to_emails, project_name, breaches, is_mock_test=False):
    """
    Send QA alert when configured fields exceed blank % threshold on a single day.
    breaches: list of dicts with keys field, date, pct, n, column_name (optional).
    """
    if not breaches or not to_emails:
        return False
    subject_prefix = "[TEST] " if is_mock_test else ""
    subject = f"{subject_prefix}Refusal/Blank Alert — {project_name}"
    rows_html = ""
    for b in breaches:
        rows_html += (
            f"<tr><td>{b.get('field', '')}</td>"
            f"<td>{b.get('date', '')}</td>"
            f"<td>{b.get('pct', '')}%</td>"
            f"<td>{b.get('n', '')}</td></tr>"
        )
    test_banner = ""
    if is_mock_test:
        test_banner = (
            '<div style="background:#fff3cd;border:1px solid #ffc107;padding:14px;margin-bottom:16px;">'
            "<strong>For testing the alert</strong> — this is a mock test email. "
            "No live survey data was changed. Threshold simulated: "
            f"&gt; {REFUSAL_BLANKS_ALERT_THRESHOLD_PCT}% blanks on a single day."
            "</div>"
        )
    body = f"""
    <html><body>
    {test_banner}
    <h2>Refusal / No Answer (Blanks) alert</h2>
    <p>Project: <strong>{project_name}</strong></p>
    <p>One or more Missing Alert fields exceeded {REFUSAL_BLANKS_ALERT_THRESHOLD_PCT}% blanks on a single day.</p>
    <table border="1" cellpadding="6" cellspacing="0">
    <tr><th>Field</th><th>Date</th><th>Blank %</th><th>N</th></tr>
    {rows_html}
    </table>
    <p>Open the dashboard → Refusal Analysis → Blanks % By Day tab for details.</p>
    </body></html>
    """
    try:
        msg = MIMEMultipart()
        msg["From"] = EMAIL_ADDRESS
        msg["To"] = ", ".join(to_emails)
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "html"))
        with smtplib.SMTP(EMAIL_HOST, _smtp_port()) as server:
            server.starttls()
            server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
            server.sendmail(EMAIL_ADDRESS, to_emails, msg.as_string())
        return True
    except Exception as e:
        logger.exception("Failed to send refusal blanks alert: %s", e)
        return False


def evaluate_and_send_refusal_blanks_alerts(
    bucket_name,
    project_name,
    daily_df,
    alert_field_names,
    demographic_config,
):
    """
    Check daily blank % for alert fields; email all super admins for new breaches (>2.5%).
    Returns list of breach dicts emailed (may be empty).
    """
    from utils import load_refusal_blanks_alerts_from_s3, save_refusal_blanks_alerts_to_s3

    if not bucket_name or daily_df is None or daily_df.empty:
        return []
    if not alert_field_names:
        return []

    def _daily_n_by_date(df):
        """Map date label (e.g. '2026 03 18') -> total approaches N from bottom N row."""
        n_map = {}
        if "COLUMN_NAME" not in df.columns:
            return n_map
        n_rows = df[df["COLUMN_NAME"].astype(str).str.strip().str.upper() == "N"]
        if n_rows.empty:
            return n_map
        n_row = n_rows.iloc[-1]
        for col in df.columns:
            if not str(col).endswith("_BLANKS"):
                continue
            date_label = str(col).replace("_BLANKS", "")
            val = n_row.get(col, "")
            if val is None or str(val).strip() in ("", "nan", "None"):
                continue
            try:
                n_map[date_label] = int(round(float(val)))
            except (TypeError, ValueError):
                n_map[date_label] = val
        return n_map

    daily_n = _daily_n_by_date(daily_df)
    notified = load_refusal_blanks_alerts_from_s3(bucket_name, project_name)
    breaches = []
    threshold = REFUSAL_BLANKS_ALERT_THRESHOLD_PCT

    for _, row in daily_df.iterrows():
        if str(row.get("Alert", "")).strip() != "Alert":
            continue
        col_name = str(row.get("COLUMN_NAME", "")).strip()
        if col_name in ("N", "") or col_name.lower() == "n":
            continue
        for col in daily_df.columns:
            if not str(col).endswith("_PCT"):
                continue
            date_label = str(col).replace("_PCT", "")
            try:
                pct = float(row.get(col, 0) or 0)
            except (TypeError, ValueError):
                continue
            if pct <= threshold:
                continue
            key = f"{col_name}_{date_label}"
            if notified.get(key):
                continue
            breaches.append(
                {
                    "field": col_name,
                    "date": date_label,
                    "pct": round(pct, 2),
                    "n": daily_n.get(date_label, ""),
                }
            )
            notified[key] = True

    if not breaches:
        return []

    sent = send_refusal_blanks_alert_email(
        get_refusal_blanks_alert_recipients(),
        project_name,
        breaches,
    )
    if sent:
        save_refusal_blanks_alerts_to_s3(bucket_name, project_name, notified)
    return breaches if sent else []


def send_route_code_alert_email(to_emails, project_name, unknown_codes, is_mock_test=False):
    """
    Email when survey route codes are not in the details route system (after remaps).
    unknown_codes: list of dicts with keys code, n (survey count).
    """
    if not unknown_codes or not to_emails:
        return False
    subject_prefix = "[TEST] " if is_mock_test else ""
    code_preview = ", ".join(str(u.get("code", "")) for u in unknown_codes[:3])
    if len(unknown_codes) > 3:
        code_preview += ", …"
    subject = f"{subject_prefix}Route Code Alert — {project_name}"
    if code_preview:
        subject = f"{subject_prefix}Route Code Alert — {project_name}: {code_preview}"

    rows_html = ""
    for u in unknown_codes:
        rows_html += (
            f"<tr><td>{u.get('code', '')}</td>"
            f"<td>{u.get('n', '')}</td></tr>"
        )
    test_banner = ""
    if is_mock_test:
        test_banner = (
            '<div style="background:#fff3cd;border:1px solid #ffc107;padding:14px;margin-bottom:16px;">'
            "<strong>For testing the alert</strong> — mock email; no live survey data was changed."
            "</div>"
        )
    body = f"""
    <html><body>
    {test_banner}
    <h2>Route Code Alert</h2>
    <p>Project: <strong>{project_name}</strong></p>
    <p>Checked after route/stop code remaps on sync.</p>
    <p>These survey route codes are <strong>not</strong> in the project details route system
    (<code>ETC_ROUTE_ID</code> in STOPS/XFERS):</p>
    <table border="1" cellpadding="6" cellspacing="0">
    <tr><th>Route code</th><th>Surveys (approx)</th></tr>
    {rows_html}
    </table>
    <p>What this means: after applying remaps (e.g. NCS_2 → NCS_1), these codes still do not match details.</p>
    <p>Next steps: add a remap under Edit Project → Route / Stop Code Convert, or update the details file if the code is valid.</p>
    <p>Sync itself was <strong>not</strong> blocked — this is notification only.</p>
    </body></html>
    """
    try:
        msg = MIMEMultipart()
        msg["From"] = EMAIL_ADDRESS
        msg["To"] = ", ".join(to_emails)
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "html"))
        with smtplib.SMTP(EMAIL_HOST, _smtp_port()) as server:
            server.starttls()
            server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
            server.sendmail(EMAIL_ADDRESS, to_emails, msg.as_string())
        return True
    except Exception as e:
        logger.exception("Failed to send route code alert: %s", e)
        return False


def evaluate_and_send_route_code_alerts(
    bucket_name,
    project_name,
    survey_route_codes,
    known_route_ids,
):
    """
    After remaps: email super admins for survey route codes not in details inventory.
    Dedupes per route code via S3 so the same code is not emailed every sync.
    Returns list of unknown code dicts that were emailed (may be empty).
    """
    from utils import load_route_code_alerts_from_s3, save_route_code_alerts_to_s3

    if not bucket_name or survey_route_codes is None:
        return []

    import pandas as pd

    series = pd.Series(survey_route_codes).dropna().astype(str).str.strip()
    series = series[(series != "") & (series.str.lower() != "nan") & (series.str.lower() != "none")]
    if series.empty:
        return []

    known = {
        str(x).strip()
        for x in (known_route_ids or [])
        if x is not None and str(x).strip() and str(x).strip().lower() not in ("nan", "none")
    }
    if not known:
        return []

    counts = series.value_counts()
    unknown = [
        {"code": code, "n": int(n)}
        for code, n in counts.items()
        if code not in known
    ]
    if not unknown:
        return []

    notified = load_route_code_alerts_from_s3(bucket_name, project_name)
    new_unknown = [u for u in unknown if u["code"] not in notified]
    if not new_unknown:
        print(
            f"Route code alert: {len(unknown)} unknown code(s) for {project_name}, "
            "all already emailed — skip."
        )
        return []

    from datetime import datetime, timezone

    sent = send_route_code_alert_email(
        get_refusal_blanks_alert_recipients(),
        project_name,
        new_unknown,
    )
    if sent:
        now = datetime.now(timezone.utc).isoformat()
        for u in new_unknown:
            notified[u["code"]] = {"n": u["n"], "emailed_at": now}
        save_route_code_alerts_to_s3(bucket_name, project_name, notified)
        print(
            f"Route code alert emailed for {project_name}: "
            f"{[u['code'] for u in new_unknown]}"
        )
        return new_unknown
    return []


def run_mock_refusal_blanks_alert_test(project_name):
    """
    Send a mock alert email to all super admins (no live data or S3 dedupe changes).
    Simulates Missing Alert fields breaching >2.5% on a single day.
    """
    mock_breaches = [
        {
            "field": "COUNT_VH_HH",
            "date": "2026 03 18",
            "pct": 8.75,
            "n": 320,
        },
        {
            "field": "TIME_ON",
            "date": "2026 03 18",
            "pct": 6.12,
            "n": 320,
        },
    ]
    recipients = get_refusal_blanks_alert_recipients()
    sent = send_refusal_blanks_alert_email(
        recipients,
        project_name,
        mock_breaches,
        is_mock_test=True,
    )
    return sent, recipients, mock_breaches


# SUPER ADMIN MANAGEMENT FUNCTIONS
# ============================================

def get_all_users():
    conn = user_connect_to_snowflake()
    cursor = conn.cursor(snowflake.connector.DictCursor)

    try:
        cursor.execute("""
            SELECT
                EMAIL,
                USERNAME,
                ROLE,
                IS_ACTIVE,
                CREATED_AT,
                LAST_LOGIN
            FROM USER.USER_TABLE
            ORDER BY EMAIL
        """)

        rows = cursor.fetchall()
        users = []

        for row in rows:
            users.append({
                "email": row["EMAIL"],
                "username": row["USERNAME"],
                "role": row["ROLE"],
                "is_active": row["IS_ACTIVE"],
                "created_at": (
                    row["CREATED_AT"].strftime("%Y-%m-%d %H:%M:%S")
                    if row["CREATED_AT"] else "N/A"
                ),
                "last_login": (
                    row["LAST_LOGIN"].strftime("%Y-%m-%d %H:%M:%S")
                    if row["LAST_LOGIN"] else "Never logged in"
                ),
            })

        return users

    except Exception as e:
        st.error(f"Error fetching users: {e}")
        return []

    finally:
        cursor.close()
        conn.close()

def toggle_user_status(email, new_status):
    """Activate or deactivate a user account."""
    conn = user_connect_to_snowflake()
    cursor = conn.cursor()
    
    try:
        cursor.execute("""
            UPDATE user.user_table 
            SET is_active = %s 
            WHERE email = %s
        """, (new_status, email))
        conn.commit()
        return cursor.rowcount > 0
    except Exception as e:
        st.error(f"Error updating user status: {e}")
        return False
    finally:
        cursor.close()
        conn.close()

def admin_create_user(email, username, password, role):
    """Create a new user account (admin function)."""
    conn = user_connect_to_snowflake()
    cursor = conn.cursor()
    
    try:
        # Check if user already exists
        cursor.execute("SELECT email FROM user.user_table WHERE email = %s", (email,))
        if cursor.fetchone():
            return False, "User already exists!"
        
        # Hash password
        hashed_password = bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt())
        encoded_password = base64.b64encode(hashed_password).decode('utf-8')
        
        # Create user (active by default for admin-created accounts)
        cursor.execute("""
            INSERT INTO user.user_table (email, username, password, role, is_active, activation_token) 
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (email, username, encoded_password, role, True, None))
        
        conn.commit()
        return True, f"User {username} created successfully!"
    except Exception as e:
        return False, f"Error creating user: {str(e)}"
    finally:
        cursor.close()
        conn.close()

def admin_update_password(email, new_password):
    """Update a user's password (admin function)."""
    # Prevent updating passwords for super admins
    if is_super_admin(email):
        return False, "Cannot update password for super admin accounts."
    
    conn = user_connect_to_snowflake()
    cursor = conn.cursor()
    
    try:
        # Check if user exists
        cursor.execute("SELECT email, role FROM user.user_table WHERE email = %s", (email,))
        row = cursor.fetchone()
        if not row:
            return False, "User not found!"
        
        # Hash new password and turn the account on. An admin-set password
        # has to be usable even when the activation email never arrived.
        hashed_password = bcrypt.hashpw(new_password.encode('utf-8'), bcrypt.gensalt())
        encoded_password = base64.b64encode(hashed_password).decode('utf-8')
        
        cursor.execute("""
            UPDATE user.user_table
            SET password = %s, is_active = TRUE, activation_token = NULL
            WHERE email = %s
        """, (encoded_password, email))
        
        conn.commit()
        message = f"Password updated for {email}. The account is now active."
        if str(row[1] or "").upper() == "CLIENT":
            message += f" Client login: {app_public_url('/?page=client_login')}"
        return True, message
    except Exception as e:
        return False, f"Error updating password: {str(e)}"
    finally:
        cursor.close()
        conn.close()


def admin_update_user_role(email: str, new_role: str) -> tuple[bool, str]:
    """Update a user's role (super-admin function). Super-admin accounts cannot be changed."""
    if is_super_admin(email):
        return False, "Cannot change role for super admin accounts."

    role = str(new_role or "").upper()
    if role not in {"USER", "ADMIN", "CLIENT", "CLEANING"}:
        return False, "Invalid role. Choose USER, ADMIN, CLIENT, or CLEANING."

    conn = user_connect_to_snowflake()
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT email, role FROM user.user_table WHERE email = %s", (email,))
        row = cursor.fetchone()
        if not row:
            return False, "User not found!"
        if is_super_admin(row[0]):
            return False, "Cannot change role for super admin accounts."

        cursor.execute(
            """
            UPDATE user.user_table
            SET role = %s
            WHERE email = %s
            """,
            (role, email),
        )
        conn.commit()
        if cursor.rowcount <= 0:
            return False, "Role was not updated."
        return True, f"Role updated to {role} for {email}."
    except Exception as e:
        return False, f"Error updating role: {str(e)}"
    finally:
        cursor.close()
        conn.close()

# ============================================
# MANAGEMENT PAGE FUNCTIONS
# ============================================

def _user_initials(username: str) -> str:
    parts = [p for p in str(username or "").strip().split() if p]
    if not parts:
        return "?"
    if len(parts) == 1:
        return parts[0][:2].upper()
    return (parts[0][0] + parts[-1][0]).upper()


def _accounts_page_size_change() -> None:
    st.session_state["accounts_page_num"] = 1


def _accounts_management_styles() -> None:
    st.markdown(
        """
        <style>
        .acct-page-header h1 {
            margin: 0 0 4px 0;
            font-size: 28px;
            font-weight: 800;
            color: #1d2e40;
        }
        .acct-page-header p {
            margin: 0;
            color: #63758a;
            font-size: 14px;
        }
        .acct-stat-card {
            background: #ffffff;
            border: 1px solid #e6edf5;
            border-radius: 14px;
            padding: 16px 18px;
            box-shadow: 0 4px 14px rgba(19, 55, 79, 0.06);
            min-height: 92px;
        }
        .acct-stat-label {
            font-size: 13px;
            color: #63758a;
            margin-bottom: 8px;
        }
        .acct-stat-value {
            font-size: 30px;
            font-weight: 800;
            line-height: 1;
        }
        .acct-stat-total { color: #1565a8; }
        .acct-stat-active { color: #2e7d32; }
        .acct-stat-inactive { color: #c62828; }
        .acct-stats-gap {
            height: 22px;
        }
        .acct-actions-cell,
        .acct-btn-pw,
        .acct-btn-deact,
        .acct-btn-act,
        .acct-data-row {
            display: none !important;
        }
        div[data-testid="element-container"]:has(.acct-actions-cell),
        div[data-testid="element-container"]:has(.acct-btn-pw),
        div[data-testid="element-container"]:has(.acct-btn-deact),
        div[data-testid="element-container"]:has(.acct-btn-act),
        div[data-testid="element-container"]:has(.acct-data-row) {
            display: none !important;
            width: 0 !important;
            height: 0 !important;
            overflow: hidden !important;
            padding: 0 !important;
            margin: 0 !important;
            flex: 0 0 0 !important;
        }
        .acct-col-head {
            margin: 0;
            padding: 10px 0;
            font-size: 11px;
            font-weight: 700;
            color: #63758a;
            text-transform: uppercase;
            letter-spacing: 0.05em;
        }
        .acct-user-cell {
            display: flex;
            align-items: center;
            gap: 10px;
            min-height: 42px;
            max-width: 100%;
            overflow: hidden;
        }
        .acct-avatar {
            width: 38px;
            height: 38px;
            border-radius: 999px;
            background: linear-gradient(135deg, #0b6b95, #4fc3dc);
            color: #ffffff;
            display: flex;
            align-items: center;
            justify-content: center;
            font-size: 13px;
            font-weight: 700;
            flex-shrink: 0;
        }
        .acct-user-name {
            font-size: 14px;
            font-weight: 700;
            color: #1f2f43;
            overflow: hidden;
            text-overflow: ellipsis;
            white-space: nowrap;
            min-width: 0;
            flex: 1 1 auto;
            max-width: 100%;
        }
        .acct-email {
            font-size: 12px;
            color: #63758a;
            overflow: hidden;
            text-overflow: ellipsis;
            white-space: nowrap;
            padding: 8px 4px 8px 0;
            line-height: 1.35;
            max-width: 100%;
            display: block;
        }
        .acct-role-badge {
            display: inline-block;
            padding: 6px 12px;
            border-radius: 999px;
            font-size: 11px;
            font-weight: 800;
            letter-spacing: 0.03em;
        }
        .acct-role-badge.super-admin {
            background: #f3e8ff;
            color: #7b1fa2;
            border: 1px solid #e1bee7;
        }
        .acct-role-locked {
            margin-top: 6px;
            font-size: 11px;
            color: #8a97a8;
        }
        .acct-status-pill {
            display: inline-flex;
            align-items: center;
            gap: 6px;
            padding: 6px 10px;
            border-radius: 999px;
            font-size: 12px;
            font-weight: 700;
            white-space: nowrap;
        }
        .acct-status-pill.active {
            background: #e8f5e9;
            color: #2e7d32;
        }
        .acct-status-pill.inactive {
            background: #ffebee;
            color: #c62828;
        }
        .acct-status-dot {
            width: 8px;
            height: 8px;
            border-radius: 999px;
            background: currentColor;
            flex-shrink: 0;
        }
        .acct-created {
            font-size: 12px;
            color: #63758a;
            padding: 12px 0;
            white-space: nowrap;
        }
        .acct-note {
            margin-top: 16px;
            background: #eef6ff;
            border: 1px solid #cfe3f7;
            border-radius: 12px;
            padding: 12px 14px;
            color: #35556f;
            font-size: 13px;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div[data-testid="stHorizontalBlock"] {
            align-items: center !important;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div[data-testid="stHorizontalBlock"] > div[data-testid="column"] {
            display: flex;
            align-items: center;
            min-height: 44px;
            overflow: hidden !important;
            min-width: 0 !important;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div[data-testid="stHorizontalBlock"] > div[data-testid="column"] > div {
            width: 100% !important;
            min-width: 0 !important;
            overflow: hidden !important;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div.acct-table-divider {
            height: 1px;
            background: #d8e0ea;
            margin: 0;
            width: 100%;
            display: block;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div[data-testid="element-container"]:has(.acct-table-divider) {
            margin: 0 -1rem !important;
            padding: 0 1rem !important;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div[data-testid="element-container"]:has(.acct-header-divider) {
            padding-top: 0 !important;
            padding-bottom: 8px !important;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div[data-testid="element-container"]:has(.acct-user-row-divider) {
            padding-top: 10px !important;
            padding-bottom: 10px !important;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div[data-testid="stSelectbox"] > div {
            margin-bottom: 0;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div.acct-head-row + div[data-testid="stHorizontalBlock"] {
            background: #f8fbff;
            margin: -1rem -1rem 0 -1rem;
            padding: 0.2rem 1rem 0.05rem 1rem;
            min-height: 42px;
        }
        div[data-testid="stVerticalBlockBorderWrapper"]:has(.acct-table-anchor)
            div.acct-foot-row + div[data-testid="stHorizontalBlock"] {
            border-top: 1px solid #e6edf5;
            margin: 0 -1rem -1rem -1rem;
            padding: 8px 1rem 4px 1rem;
        }
        div[data-testid="column"]:has(.acct-actions-cell)
            div[data-testid="stVerticalBlock"] {
            display: block !important;
        }
        .acct-action-group {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 8px;
            max-width: 100%;
        }
        .acct-action-btn {
            display: inline-flex;
            align-items: center;
            justify-content: center;
            gap: 5px;
            min-width: 68px;
            min-height: 30px;
            padding: 6px 10px;
            border-radius: 8px;
            color: #ffffff !important;
            font-size: 11px;
            font-weight: 700;
            line-height: 1;
            text-decoration: none !important;
            white-space: nowrap;
            box-shadow: 0 2px 6px rgba(0, 104, 148, 0.18);
            transition: transform 120ms ease, box-shadow 120ms ease, background 120ms ease;
        }
        .acct-action-btn:hover {
            color: #ffffff !important;
            text-decoration: none !important;
            transform: translateY(-1px);
            box-shadow: 0 4px 10px rgba(0, 104, 148, 0.22);
        }
        .acct-action-btn.password {
            background-color: #006894 !important;
            border: 1px solid #006894 !important;
        }
        .acct-action-btn.password:hover {
            background-color: #005477 !important;
        }
        .acct-action-btn.danger {
            background-color: #c62828 !important;
            border: 1px solid #c62828 !important;
        }
        .acct-action-btn.danger:hover {
            background-color: #ad1f1f !important;
        }
        .acct-action-btn.success {
            background-color: #2e7d32 !important;
            border: 1px solid #2e7d32 !important;
        }
        .acct-action-btn.success:hover {
            background-color: #246427 !important;
        }
        .acct-action-disabled {
            display: inline-flex;
            align-items: center;
            justify-content: center;
            min-height: 30px;
            padding: 6px 10px;
            border-radius: 8px;
            background-color: #f0f4f8 !important;
            border: 1px solid #cfd8dc !important;
            color: #78909c !important;
            font-size: 11px;
            font-weight: 700;
            white-space: nowrap;
        }
        @media (max-width: 900px) {
            .acct-action-group {
                flex-direction: column;
                align-items: stretch;
            }
            .acct-action-btn,
            .acct-action-disabled {
                width: 100%;
            }
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def _accounts_role_change_handler(email: str, widget_key: str) -> None:
    new_role = st.session_state.get(widget_key)
    if not new_role:
        return
    success, message = admin_update_user_role(email, new_role)
    if success:
        st.session_state["accounts_role_toast"] = "Role updated successfully"
    else:
        st.session_state["accounts_role_error"] = message


def _filter_accounts_users(
    users: list[dict],
    search_term: str,
    role_filter: str,
    status_filter: str,
) -> list[dict]:
    filtered = users
    if search_term:
        term = search_term.lower()
        filtered = [
            u for u in filtered
            if term in u["username"].lower() or term in u["email"].lower()
        ]
    if role_filter != "All Roles":
        if role_filter == "Super Admin":
            filtered = [u for u in filtered if is_super_admin(u["email"])]
        else:
            filtered = [
                u for u in filtered
                if not is_super_admin(u["email"]) and str(u.get("role", "")).upper() == role_filter.upper()
            ]
    if status_filter == "Active":
        filtered = [u for u in filtered if u.get("is_active")]
    elif status_filter == "Inactive":
        filtered = [u for u in filtered if not u.get("is_active")]
    return filtered


def _accounts_users_csv(users: list[dict]) -> str:
    buffer = StringIO()
    writer = csv.writer(buffer)
    writer.writerow(["Username", "Email", "Role", "Status", "Created"])
    for user in users:
        role = "SUPER ADMIN" if is_super_admin(user["email"]) else str(user.get("role", "")).upper()
        writer.writerow([
            user.get("username", ""),
            user.get("email", ""),
            role,
            "Active" if user.get("is_active") else "Inactive",
            user.get("created_at", ""),
        ])
    return buffer.getvalue()


def _query_param_value(name: str) -> str:
    value = st.query_params.get(name, "")
    if isinstance(value, list):
        return value[0] if value else ""
    return str(value or "")


def _clear_accounts_action_params() -> None:
    for key in ("acct_action", "acct_email"):
        if key in st.query_params:
            del st.query_params[key]


def _accounts_action_url(email: str, action: str) -> str:
    return "?" + urlencode({
        "page": "accounts_management",
        "acct_action": action,
        "acct_email": email,
    })


def _accounts_action_link(email: str, action: str, label: str, css_class: str, title: str) -> str:
    return (
        f'<a class="acct-action-btn {css_class}" '
        f'href="{html.escape(_accounts_action_url(email, action), quote=True)}" '
        f'title="{html.escape(title, quote=True)}">{html.escape(label)}</a>'
    )


def _run_accounts_status_action(email: str, make_active: bool) -> None:
    """Activate/deactivate without a full browser navigation (keeps login session)."""
    if is_super_admin(email):
        st.session_state["accounts_role_error"] = "Protected account cannot be changed."
        return
    if toggle_user_status(email, make_active):
        status_label = "activated" if make_active else "deactivated"
        st.session_state["accounts_role_toast"] = f"{email} {status_label} successfully."
    else:
        st.session_state["accounts_role_error"] = f"Could not update status for {email}."


def _go_accounts_password_update(email: str) -> None:
    if is_super_admin(email):
        st.session_state["accounts_role_error"] = "Protected account cannot be changed."
        return
    st.session_state["password_update_target_email"] = email
    st.session_state.pop("password_update_selected_email", None)
    st.query_params["page"] = "password_update"


def _handle_accounts_action_query() -> None:
    action = _query_param_value("acct_action")
    email = _query_param_value("acct_email")
    if not action or not email:
        return

    if is_super_admin(email):
        st.session_state["accounts_role_error"] = "Protected account cannot be changed."
        _clear_accounts_action_params()
        st.rerun()

    if action == "password":
        _go_accounts_password_update(email)
        _clear_accounts_action_params()
        st.rerun()

    if action in {"activate", "deactivate"}:
        _run_accounts_status_action(email, make_active=(action == "activate"))
        _clear_accounts_action_params()
        st.query_params["page"] = "accounts_management"
        st.rerun()


def accounts_management_page():
    """Display all accounts with activate/deactivate functionality."""
    current_user_email = st.session_state.get("user", {}).get("email", "")
    if not is_super_admin(current_user_email):
        st.error("Access Denied: This page is only accessible to super administrators.")
        return

    _accounts_management_styles()
    _handle_accounts_action_query()

    header_left, header_right = st.columns([3.2, 1])
    with header_left:
        st.markdown(
            """
            <div class="acct-page-header">
                <h1>Accounts Management</h1>
                <p>Manage user accounts, roles and permissions</p>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with header_right:
        st.markdown("<div style='height: 18px'></div>", unsafe_allow_html=True)
        if st.button("Create Account", type="primary", use_container_width=True):
            st.query_params["page"] = "create_accounts"
            st.rerun()

    st.markdown("##### Staff self-signup links")
    st.caption(
        "Share the matching role link. Admin signup uses one shared token from "
        "`STAFF_ADMIN_SIGNUP_TOKEN` (same token every time until you rotate it in `.env`)."
    )
    cleaning_url = staff_signup_url("CLEANING")
    user_url = staff_signup_url("USER")
    admin_url = staff_signup_url("ADMIN", include_admin_token=True)
    link_cols = st.columns(3)
    with link_cols[0]:
        st.text_input("Cleaning Team", value=cleaning_url, disabled=True, key="staff_signup_url_cleaning")
    with link_cols[1]:
        st.text_input("User (staff)", value=user_url, disabled=True, key="staff_signup_url_user")
    with link_cols[2]:
        if STAFF_ADMIN_SIGNUP_TOKEN:
            st.text_input("Admin (token-protected)", value=admin_url, disabled=True, key="staff_signup_url_admin")
        else:
            st.warning("Set STAFF_ADMIN_SIGNUP_TOKEN in .env to enable the Admin signup link.")

    users = get_all_users()
    if not users:
        st.info("No users found in the system.")
        return

    total_users = len(users)
    active_users = sum(1 for u in users if u["is_active"])
    inactive_users = total_users - active_users

    stat1, stat2, stat3 = st.columns(3)
    with stat1:
        st.markdown(
            f"""
            <div class="acct-stat-card">
                <div class="acct-stat-label">Total Users</div>
                <div class="acct-stat-value acct-stat-total">{total_users}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with stat2:
        st.markdown(
            f"""
            <div class="acct-stat-card">
                <div class="acct-stat-label">Active Users</div>
                <div class="acct-stat-value acct-stat-active">{active_users}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with stat3:
        st.markdown(
            f"""
            <div class="acct-stat-card">
                <div class="acct-stat-label">Inactive Users</div>
                <div class="acct-stat-value acct-stat-inactive">{inactive_users}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown('<div class="acct-stats-gap"></div>', unsafe_allow_html=True)

    if toast := st.session_state.pop("accounts_role_toast", None):
        st.success(toast)
    if err := st.session_state.pop("accounts_role_error", None):
        st.error(err)

    if "accounts_page_num" not in st.session_state:
        st.session_state["accounts_page_num"] = 1

    with st.container(border=True):
        tool1, tool2, tool3, tool4 = st.columns([2.4, 1, 1, 1], gap="small")
        with tool1:
            search_term = st.text_input(
                "Search",
                placeholder="Search by username or email...",
                label_visibility="collapsed",
                key="accounts_search",
            )
        with tool2:
            role_filter = st.selectbox(
                "Role filter",
                ["All Roles", "USER", "ADMIN", "CLIENT", "Super Admin"],
                label_visibility="collapsed",
                key="accounts_role_filter",
            )
        with tool3:
            status_filter = st.selectbox(
                "Status filter",
                ["All Statuses", "Active", "Inactive"],
                label_visibility="collapsed",
                key="accounts_status_filter",
            )
        with tool4:
            filtered_for_export = _filter_accounts_users(users, search_term, role_filter, status_filter)
            st.download_button(
                "Export CSV",
                data=_accounts_users_csv(filtered_for_export),
                file_name="accounts_export.csv",
                mime="text/csv",
                type="primary",
                use_container_width=True,
            )

    filtered_users = filtered_for_export
    if not filtered_users:
        st.info("No users found matching your search criteria.")
        return

    filter_sig = f"{search_term}|{role_filter}|{status_filter}"
    if st.session_state.get("accounts_filter_sig") != filter_sig:
        st.session_state["accounts_filter_sig"] = filter_sig
        st.session_state["accounts_page_num"] = 1

    page_size = int(st.session_state.get("accounts_page_size", 10))
    if page_size not in {5, 10, 25, 50}:
        page_size = 10
    total_pages = max(1, (len(filtered_users) + page_size - 1) // page_size)
    page_num = st.session_state.get("accounts_page_num", 1)
    page_num = max(1, min(page_num, total_pages))
    st.session_state["accounts_page_num"] = page_num
    start = (page_num - 1) * page_size
    page_users = filtered_users[start:start + page_size]
    col_ratios = [1.45, 2.0, 1.0, 0.85, 1.0, 1.8]
    role_options = ["USER", "ADMIN", "CLIENT", "CLEANING"]

    with st.container(border=True):
        st.markdown('<div class="acct-table-anchor"></div>', unsafe_allow_html=True)
        st.markdown('<div class="acct-head-row"></div>', unsafe_allow_html=True)
        head_cols = st.columns(col_ratios, gap="small")
        for col, label in zip(head_cols, ["User", "Email", "Role", "Status", "Created", "Actions"]):
            with col:
                st.markdown(f'<p class="acct-col-head">{label}</p>', unsafe_allow_html=True)

        st.markdown(
            '<div class="acct-table-divider acct-header-divider"></div>',
            unsafe_allow_html=True,
        )

        for idx, user in enumerate(page_users):
            st.markdown('<div class="acct-data-row"></div>', unsafe_allow_html=True)

            user_email = user["email"]
            username = user.get("username", "")
            display_username = username.split("@", 1)[0] if "@" in str(username) else username
            is_super = is_super_admin(user_email)
            initials = _user_initials(display_username)
            created_display = user.get("created_at", "N/A") or "N/A"
            status_class = "active" if user.get("is_active") else "inactive"
            status_label = "Active" if user.get("is_active") else "Inactive"

            row1, row2, row3, row4, row5, row6 = st.columns(col_ratios, gap="small")
            with row1:
                st.markdown(
                    f"""
                    <div class="acct-user-cell">
                        <div class="acct-avatar">{html.escape(initials)}</div>
                        <div class="acct-user-name" title="{html.escape(username)}">{html.escape(display_username)}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
            with row2:
                st.markdown(
                    f'<div class="acct-email">{html.escape(user_email)}</div>',
                    unsafe_allow_html=True,
                )
            with row3:
                if is_super:
                    st.markdown(
                        """
                        <span class="acct-role-badge super-admin">SUPER ADMIN</span>
                        <div class="acct-role-locked">Role cannot be changed</div>
                        """,
                        unsafe_allow_html=True,
                    )
                else:
                    current_role = str(user.get("role", "USER")).upper()
                    if current_role not in role_options:
                        current_role = "USER"
                    role_key = f"role_select_{user_email}"
                    st.selectbox(
                        "Role",
                        role_options,
                        index=role_options.index(current_role),
                        key=role_key,
                        label_visibility="collapsed",
                        on_change=_accounts_role_change_handler,
                        args=(user_email, role_key),
                    )
            with row4:
                st.markdown(
                    f"""
                    <span class="acct-status-pill {status_class}">
                        <span class="acct-status-dot"></span>{status_label}
                    </span>
                    """,
                    unsafe_allow_html=True,
                )
            with row5:
                st.markdown(
                    f'<div class="acct-created">{html.escape(created_display)}</div>',
                    unsafe_allow_html=True,
                )
            with row6:
                if is_super:
                    st.markdown(
                        '<div class="acct-action-group">'
                        '<span class="acct-action-disabled" title="Protected account">Protected</span>'
                        '</div>',
                        unsafe_allow_html=True,
                    )
                else:
                    # Use Streamlit buttons (not <a href>) so activate/deactivate/password
                    # stay in-session. HTML links force a full reload and drop logged_in.
                    safe_key = re.sub(r"[^a-zA-Z0-9]", "_", str(user_email).lower())
                    action_cols = st.columns(2, gap="small")
                    with action_cols[0]:
                        if st.button(
                            "Pass",
                            key=f"acct_pw_{safe_key}",
                            use_container_width=True,
                            help="Change password",
                        ):
                            _go_accounts_password_update(user_email)
                            st.rerun()
                    with action_cols[1]:
                        if user.get("is_active"):
                            if st.button(
                                "Deact",
                                key=f"acct_deact_{safe_key}",
                                use_container_width=True,
                                help="Deactivate account",
                                type="secondary",
                            ):
                                _run_accounts_status_action(user_email, make_active=False)
                                st.rerun()
                        else:
                            if st.button(
                                "Active",
                                key=f"acct_act_{safe_key}",
                                use_container_width=True,
                                help="Activate account",
                                type="primary",
                            ):
                                _run_accounts_status_action(user_email, make_active=True)
                                st.rerun()

            if idx < len(page_users) - 1:
                st.markdown(
                    '<div class="acct-table-divider acct-user-row-divider"></div>',
                    unsafe_allow_html=True,
                )

        st.markdown('<div class="acct-foot-row"></div>', unsafe_allow_html=True)
        foot_left, foot_mid, foot_right = st.columns([1.5, 1.2, 1], gap="small")
        with foot_left:
            st.caption(
                f"Showing {start + 1} to {min(start + len(page_users), len(filtered_users))} "
                f"of {len(filtered_users)} users"
            )
        with foot_mid:
            pcol1, pcol2, pcol3 = st.columns(3, gap="small")
            with pcol1:
                if st.button("Prev", disabled=page_num <= 1, key="accounts_prev_page"):
                    st.session_state["accounts_page_num"] = page_num - 1
                    st.rerun()
            with pcol2:
                st.markdown(
                    f"<div style='text-align:center;padding-top:6px;color:#63758a;'>"
                    f"Page {page_num} / {total_pages}</div>",
                    unsafe_allow_html=True,
                )
            with pcol3:
                if st.button("Next", disabled=page_num >= total_pages, key="accounts_next_page"):
                    st.session_state["accounts_page_num"] = page_num + 1
                    st.rerun()
        with foot_right:
            st.selectbox(
                "Rows per page",
                [10, 5, 25, 50],
                label_visibility="collapsed",
                key="accounts_page_size",
                on_change=_accounts_page_size_change,
            )

    st.markdown(
        """
        <div class="acct-note">
            <strong>Note:</strong> Role changes take effect immediately. Users may need to log in again to see updated permissions.
        </div>
        """,
        unsafe_allow_html=True,
    )

def create_accounts_page():
    """Page for creating new user accounts."""
    st.title("Create User Account")
    st.markdown("**Create new admin or client accounts**")
    
    # Get current user email
    current_user_email = st.session_state.get("user", {}).get("email", "")
    
    if not is_super_admin(current_user_email):
        st.error("❌ Access Denied: This page is only accessible to super administrators.")
        return
    
    with st.form("create_account_form"):
        col1, col2 = st.columns(2)
        
        with col1:
            username = st.text_input("Username *", placeholder="Enter username")
            email = st.text_input("Email *", placeholder="Enter email address")
        
        with col2:
            password = st.text_input("Password *", type="password", placeholder="Enter password")
            confirm_password = st.text_input("Confirm Password *", type="password", placeholder="Re-enter password")
        
        role = st.selectbox("Role *", ["ADMIN", "CLIENT", "CLEANING"], help="Select user role")
        
        st.markdown("**Note:** Accounts created by super admins are automatically activated.")
        
        if st.form_submit_button("Create Account", type="primary", use_container_width=True):
            if not all([username, email, password, confirm_password]):
                st.error("Please fill in all required fields.")
            elif password != confirm_password:
                st.error("Passwords do not match.")
            else:
                success, message = admin_create_user(email, username, password, role)
                if success:
                    st.success(message)
                    st.balloons()
                    time.sleep(1)
                    st.rerun()
                else:
                    st.error(message)

    # Add a button to go back to Accounts Management
    if st.button("← Back to Accounts Management", type="secondary"):
        # Clear the selected email when going back
        if "password_update_selected_email" in st.session_state:
            del st.session_state["password_update_selected_email"]
        st.query_params["page"] = "accounts_management"
        st.rerun()

def password_update_page():
    """Page for updating user passwords."""
    st.title("Password Update")
    st.markdown("**Update passwords for any user account**")
    
    current_user_email = st.session_state.get("user", {}).get("email", "")
    if not is_super_admin(current_user_email):
        st.error("❌ Access Denied: This page is only accessible to super administrators.")
        return
    
    all_users = get_all_users()
    non_admin_users = [u for u in all_users if not is_super_admin(u['email'])]
    if not non_admin_users:
        st.info("No users available for password update.")
        return
    
    target_email = st.session_state.pop("password_update_target_email", None)
    if target_email:
        st.session_state["password_update_selected_email"] = target_email
    
    selected_email = st.session_state.get("password_update_selected_email")
    if not selected_email:
        st.warning("⚠️ **Note:** You cannot update passwords for super admin accounts (Jason, Shehryar, Boo Ali).")
        user_options = {f"{u['username']} ({u['email']})": u['email'] for u in non_admin_users}
        selected_user_display = st.selectbox("Select User", list(user_options.keys()), key="password_update_user_picker")
        selected_email = user_options[selected_user_display]
        st.session_state["password_update_selected_email"] = selected_email
    
    selected_user = next((u for u in non_admin_users if u["email"] == selected_email), None)
    if not selected_user:
        st.error(f"User with email {selected_email} not found or is a super admin.")
        st.session_state.pop("password_update_selected_email", None)
        return
    
    if is_super_admin(selected_user["email"]):
        st.error("⚠️ **Cannot update password for super admin accounts.**")
        st.session_state.pop("password_update_selected_email", None)
        return
    
    email_to_update = selected_user["email"]
    st.info(
        f"**Updating password for:** {selected_user['username']} ({email_to_update}) | "
        f"**Role:** {selected_user['role']}"
    )
    if str(selected_user.get("role", "")).upper() == "CLIENT":
        st.caption(
            "Saving a password also activates this client. "
            f"Send them to {app_public_url('/?page=client_login')} "
            "and have them sign in with their email or username."
        )
    
    with st.form(f"update_password_form_{email_to_update}"):
        st.text_input("Account email (locked)", value=email_to_update, disabled=True)
        new_password = st.text_input("New Password *", type="password", placeholder="Enter new password")
        confirm_password = st.text_input("Confirm New Password *", type="password", placeholder="Re-enter new password")
        
        if st.form_submit_button("Update Password", type="primary", use_container_width=True):
            if not new_password or not confirm_password:
                st.error("Please fill in both password fields.")
            elif new_password != confirm_password:
                st.error("Passwords do not match.")
            elif len(new_password) < 6:
                st.error("Password must be at least 6 characters long.")
            else:
                success, message = admin_update_password(email_to_update, new_password)
                if success:
                    st.success(message)
                    st.balloons()
                    time.sleep(1)
                    st.rerun()
                else:
                    st.error(message)
    
    if st.button("← Back to Accounts Management", type="secondary", key="password_update_back"):
        st.session_state.pop("password_update_selected_email", None)
        st.query_params["page"] = "accounts_management"
        st.rerun()