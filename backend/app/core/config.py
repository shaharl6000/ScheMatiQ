"""Application constants."""
import os
from schematiq.core.model_specs import ModelNames

# API Configuration
API_TITLE = "ScheMatiQ API"
API_DESCRIPTION = """
## ScheMatiQ API

This API provides endpoints for **ScheMatiQ** - an approach to automatically
discover table schemas from document collections based on user queries.

### Key Features

- **File Upload & Loading**: Upload CSV, JSON, or JSONL files to load existing data
- **ScheMatiQ Pipeline**: Configure and run schema discovery on document collections
- **Schema Editing**: Interactively edit, merge, add, and delete schema columns
- **Real-time Updates**: WebSocket connections for live progress monitoring
- **Data Export**: Export data in CSV, JSON, or ZIP formats with full metadata

### Authentication

Currently, the API does not require authentication. In production deployments,
configure appropriate authentication middleware.

### Rate Limiting

No rate limiting is currently enforced. Consider implementing rate limits for production use.

### WebSocket Endpoints

The API includes WebSocket endpoints for real-time updates:
- `/ws/progress/{session_id}` - Progress updates during processing
- `/ws/logs/{session_id}` - Real-time log streaming

### Contact & Support

For issues and feature requests, visit the project repository.
"""
API_VERSION = "1.0.0"

# Server Configuration
DEFAULT_HOST = os.environ.get("HOST", "0.0.0.0")
DEFAULT_PORT = int(os.environ.get("PORT", 8000))
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")

# CORS Configuration - supports comma-separated origins via ALLOWED_ORIGINS env var
_default_origins = [
    "http://localhost:3000",
    "http://127.0.0.1:3000",
    "https://querydiscovery-production.up.railway.app",  # Production frontend (Railway)
    "https://www.schematiq-ai.com",  # Production frontend (custom domain)
    "https://schematiq-ai.com",  # Production frontend (custom domain, no www)
]
_env_origins = os.environ.get("ALLOWED_ORIGINS", "")
ALLOWED_ORIGINS = (
    [origin.strip() for origin in _env_origins.split(",") if origin.strip()]
    if _env_origins
    else _default_origins
)

# WebSocket Configuration
PROGRESS_CHECK_INTERVAL = 2  # seconds

# File Upload Configuration
MAX_FILE_SIZE = 100 * 1024 * 1024  # 100MB in bytes

# Data Processing Configuration
DEFAULT_PAGE_SIZE = 50
DEFAULT_RETRIEVAL_K = 8

# LLM Configuration
# max_output_tokens is auto-detected per model from schematiq.core.model_specs.
# Do NOT hardcode a default here — each model has its own limit.
DEFAULT_TEMPERATURE = 0

# Storage Configuration
DEFAULT_SESSIONS_DIR = "./sessions"
DEFAULT_DATA_DIR = "./data"
DEFAULT_SCHEMATIQ_WORK_DIR = "./schematiq_work"

# Documents extracted in parallel within one extraction or re-extraction run.
# 1 (default) keeps the original one-at-a-time behavior. Raise it to speed up
# large runs; each worker sends its own Gemini calls, so watch for rate limits.
def _int_env(name: str, default: int) -> int:
    try:
        return max(1, int(os.environ.get(name, default)))
    except ValueError:
        return default


EXTRACTION_MAX_WORKERS = _int_env("SCHEMATIQ_EXTRACTION_WORKERS", 1)

# Storage Backend Selection
# Options: "local" (default) or "supabase"
STORAGE_BACKEND = os.environ.get("STORAGE_BACKEND", "local")

# Supabase Configuration (required if STORAGE_BACKEND=supabase)
SUPABASE_URL = os.environ.get("SUPABASE_URL", "")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "")

# ── Release Mode vs Developer Mode ──────────────────────────────
def _env_flag(name: str, *, default: bool = False) -> bool:
    """Read a boolean environment variable (accepts 1/true/yes, any case)."""
    return os.environ.get(name, str(default)).strip().lower() in {"1", "true", "yes"}


# Default: release mode (restricted). Set DEVELOPER_MODE=true to unlock.
DEVELOPER_MODE = _env_flag("DEVELOPER_MODE")

# All mode-dependent feature flags live here.
# To add a new release restriction, add a key with its release-mode default.
RELEASE_CONFIG = {
    "max_documents": 150,          # release mode cap
    # LLM configuration for release mode (locked to Gemini)
    "schema_creation_model": ModelNames.DEFAULT_SCHEMA_CREATION,
    "value_extraction_model": ModelNames.DEFAULT_RELEASE_EXTRACTION,
    "llm_provider": "gemini",
    "llm_temperature": 0,
}

# Whether users may choose the LLM provider/model. Available to everyone by
# default; set ALLOW_LLM_CONFIG=false to lock the pipeline to the release
# models. Developer mode always allows it.
ALLOW_LLM_CONFIG = _env_flag("ALLOW_LLM_CONFIG", default=True) or DEVELOPER_MODE

# Model used for per-row "fill column from reference" lookups. This is a narrow
# extraction task (pull one value out of a reference excerpt), not open-ended
# chat, so it defaults to the lightweight value-extraction model rather than the
# stronger chat model. Override via the REFERENCE_FILL_MODEL env var.
REFERENCE_FILL_MODEL = os.environ.get(
    "REFERENCE_FILL_MODEL", ModelNames.DEFAULT_RELEASE_EXTRACTION
)

# Effective values (resolved once at startup)
MAX_DOCUMENTS = int(os.environ.get("MAX_DOCUMENTS", str(
    RELEASE_CONFIG["max_documents"] if not DEVELOPER_MODE else 10_000
)))

# ── Figure Extraction (Docling) ────────────────────────────────────
# Extracts captioned images/tables from uploaded PDFs at commit time via
# Docling (docling-project/docling). Kill-switch for ops if the tool
# misbehaves in production, without a redeploy.
ENABLE_FIGURE_EXTRACTION = _env_flag("ENABLE_FIGURE_EXTRACTION", default=True)
# Pre-loading Docling at server startup keeps ~1.5GB resident 24/7 even when no
# PDFs are being uploaded. Default to lazy start on first PDF upload; set
# DOCLING_WARM_UP_ON_STARTUP=true to trade idle RAM for zero cold-start delay.
DOCLING_WARM_UP_ON_STARTUP = _env_flag("DOCLING_WARM_UP_ON_STARTUP", default=False)
# Shut down the idle Docling worker process after this many seconds with no PDF
# conversions, releasing its ~1.5GB model weights and any native allocator
# fragmentation back to the OS. Set to 0 to keep the worker alive indefinitely.
FIGURE_WORKER_IDLE_TIMEOUT_SECONDS = float(
    os.environ.get("FIGURE_WORKER_IDLE_TIMEOUT_SECONDS", "300")
)
# Recycle the Docling worker after this many completed PDF conversions to bound
# native/PyTorch RSS creep during large upload batches. Set to 0 to disable.
FIGURE_WORKER_MAX_JOBS = max(0, int(os.environ.get("FIGURE_WORKER_MAX_JOBS", "50")))
# Optional local path to pre-downloaded Docling model weights (layout +
# table-structure models), populated at image-build time (see Dockerfile:
# `docling-tools models download`). Empty/unset lets Docling fall back to its
# own default HuggingFace cache location, downloading on first use if not
# already cached there. Feature no-ops gracefully if model loading fails.
DOCLING_ARTIFACTS_PATH = os.environ.get("DOCLING_ARTIFACTS_PATH") or None
# Docling occasionally links a real caption to the wrong picture on the page
# (its own layout/reading-order decision, not something we control — see
# figure_extraction_service._verify_figure_caption). This runs one extra
# vision call per extracted figure to catch and correct that. Kill-switch
# for ops (cost/latency), same pattern as ENABLE_FIGURE_EXTRACTION.
ENABLE_FIGURE_CAPTION_VERIFICATION = _env_flag("ENABLE_FIGURE_CAPTION_VERIFICATION", default=True)
FIGURE_CAPTION_VERIFICATION_MODEL = os.environ.get(
    "FIGURE_CAPTION_VERIFICATION_MODEL", ModelNames.GEMINI_35_FLASH_LITE
)

# ── In-Memory Cache Bounds ─────────────────────────────────────────
# Keep long-lived processes from accumulating unbounded RAM across sessions.
SESSION_CACHE_MAX_SIZE = max(1, int(os.environ.get("SESSION_CACHE_MAX_SIZE", "100")))
CHAT_SESSION_CACHE_MAX_SIZE = max(1, int(os.environ.get("CHAT_SESSION_CACHE_MAX_SIZE", "50")))
CHAT_SESSION_TTL_SECONDS = float(os.environ.get("CHAT_SESSION_TTL_SECONDS", "3600"))
MAX_SHARED_EMBEDDING_MODELS = max(1, int(os.environ.get("MAX_SHARED_EMBEDDING_MODELS", "2")))
MAX_SHARED_RETRIEVERS = max(1, int(os.environ.get("MAX_SHARED_RETRIEVERS", "12")))

# ── Research Data Collection (Google Drive) ──────────────────────
GOOGLE_SERVICE_ACCOUNT_JSON = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON", "")
GOOGLE_SERVICE_ACCOUNT_FILE = os.environ.get("GOOGLE_SERVICE_ACCOUNT_FILE", "")
GOOGLE_OAUTH_CREDENTIALS_JSON = os.environ.get("GOOGLE_OAUTH_CREDENTIALS_JSON", "")
GOOGLE_DRIVE_FOLDER_ID = os.environ.get("GOOGLE_DRIVE_FOLDER_ID", "")
GOOGLE_SHEETS_SPREADSHEET_ID = os.environ.get("GOOGLE_SHEETS_SPREADSHEET_ID", "")
GOOGLE_SHEETS_LLM_USAGE_ID = os.environ.get("GOOGLE_SHEETS_LLM_USAGE_ID", "")
SUPPORT_EMAIL_OAUTH_CREDENTIALS_JSON = os.getenv("SUPPORT_EMAIL_OAUTH_CREDENTIALS_JSON")
SUPPORT_EMAIL_TO = os.getenv("SUPPORT_EMAIL_TO", "")
SUPPORT_CC_EMAILS = os.getenv("SUPPORT_CC_EMAILS", "")

DATA_COLLECTION_ENABLED = (
    not DEVELOPER_MODE
    and bool(GOOGLE_DRIVE_FOLDER_ID)
    and bool(GOOGLE_SERVICE_ACCOUNT_JSON or GOOGLE_SERVICE_ACCOUNT_FILE or GOOGLE_OAUTH_CREDENTIALS_JSON)
)

# ── LLM Call Quota ───────────────────────────────────────────────
# Global limit on cumulative LLM API calls across all sessions.
# Always enforced in release mode. In developer mode the quota is bypassed.
# Set to 0 to allow unlimited calls (no quota enforced).
LLM_CALL_GLOBAL_LIMIT = int(os.environ.get("LLM_CALL_GLOBAL_LIMIT", "1000"))

# Optional rolling window (in days) for the quota above.
# 0 (default) keeps the legacy behavior: a lifetime cumulative quota.
# When > 0, only LLM calls recorded within the last N days count toward
# LLM_CALL_GLOBAL_LIMIT, so the quota recovers as old usage ages out.
LLM_CALL_LIMIT_WINDOW_DAYS = int(os.environ.get("LLM_CALL_LIMIT_WINDOW_DAYS", "0"))
LLM_USAGE_SYNC_TTL_SECONDS = float(os.environ.get("LLM_USAGE_SYNC_TTL_SECONDS", "300"))

# Fraction of LLM_CALL_GLOBAL_LIMIT at which to send a one-time "approaching
# limit" warning email (e.g. 0.8 = warn at 80%). Set to 0 to disable the warning.
LLM_CALL_WARN_THRESHOLD = float(os.environ.get("LLM_CALL_WARN_THRESHOLD", "0.8"))

# ── Chat Message Cap ─────────────────────────────────────────────
# Maximum number of user chat messages accepted per workspace session.
# Bounds how much of the global LLM quota any single project can consume,
# independently of what the messages are about. Counted per workspace
# session (not per conversation), in memory, and bypassed in developer mode.
# Set to 0 to disable the cap.
CHAT_MAX_MESSAGES_PER_SESSION = int(
    os.environ.get("CHAT_MAX_MESSAGES_PER_SESSION", "250")
)

# ── Quota Alert Email ────────────────────────────────────────────
# Send an email when the LLM quota is exceeded.
# Uses the same Google OAuth credentials as Google Sheets (no extra passwords).
# Set ALERT_EMAIL_TO to enable; leave empty to disable.
ALERT_EMAIL_TO = os.environ.get("ALERT_EMAIL_TO", "")          # recipient(s), comma-separated

# Recipients for user-submitted issue reports. Add addresses to this list to
# fan the reports out to more people. The SUPPORT_EMAIL_TO env var (comma-
# separated) overrides the list when set.
SUPPORT_EMAIL_RECIPIENTS = [
    "eliya.habba@mail.huji.ac.il",
]
SUPPORT_EMAIL_TO = os.environ.get("SUPPORT_EMAIL_TO", "") or ", ".join(SUPPORT_EMAIL_RECIPIENTS)

# ── Concurrency Configuration ────────────────────────────────────
MAX_CONCURRENT_SESSIONS = int(os.environ.get("MAX_CONCURRENT_SESSIONS", "5"))
SCHEMATIQ_THREAD_POOL_SIZE = int(os.environ.get(
    "SCHEMATIQ_THREAD_POOL_SIZE",
    os.environ.get("QBSD_THREAD_POOL_SIZE", "6"),
))

# Status Messages
HEALTH_CHECK_MESSAGE = "healthy"
API_ROOT_MESSAGE = "ScheMatiQ API"