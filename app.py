"""
B2B Insight Hub Flask Application
Clean data-inspection platform for SAP Integration Suite sources.
"""

import hashlib
import json
import os
import re
from collections import Counter, defaultdict
import smtplib
import ssl
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from email.message import EmailMessage
from email.utils import formataddr, parseaddr
from pathlib import Path

import pandas as pd
from flask import Flask, jsonify, render_template, request, send_from_directory

from dremio_client import DremioClient, get_dremio_client

app = Flask(__name__)
app.secret_key = os.getenv("SECRET_KEY", "b2b-dashboard-secret-key-2024")


class DashboardRowCache:
    """Small bounded in-memory cache for source rows already pulled by the dashboard."""

    def __init__(self):
        self.ttl_seconds = int(os.getenv("DASHBOARD_ROW_CACHE_SECONDS", os.getenv("DREMIO_QUERY_CACHE_SECONDS", 300)))
        self.max_entries = int(os.getenv("DASHBOARD_ROW_CACHE_MAX_ENTRIES", 128))
        self.max_rows_per_entry = int(os.getenv("DASHBOARD_ROW_CACHE_MAX_ROWS_PER_ENTRY", 500000))
        self._entries = {}
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def enabled(self):
        return self.ttl_seconds > 0 and self.max_entries > 0 and self.max_rows_per_entry > 0

    def make_key(self, source_key, start_date, end_date, search):
        return (source_key, start_date, end_date, search or "")

    def _is_stale(self, entry, now):
        return now - entry["updated_at"] > self.ttl_seconds

    def _evict_if_needed(self):
        while len(self._entries) > self.max_entries:
            oldest_key = min(
                self._entries,
                key=lambda cache_key: self._entries[cache_key]["last_accessed_at"],
            )
            self._entries.pop(oldest_key, None)

    def _merge_columns(self, existing_columns, new_columns):
        merged = list(existing_columns or [])
        for column in new_columns or []:
            if column not in merged:
                merged.append(column)
        return merged

    def _normalise_ts(self, value):
        parsed = pd.to_datetime(value, errors="coerce")
        if pd.isna(parsed):
            return str(value) if value is not None else None
        return parsed.strftime("%Y-%m-%d %H:%M:%S")

    def _row_cursor_value(self, row, cursor_column):
        value = row.get(cursor_column)
        if value is None and cursor_column == "log_ts":
            value = row.get("timestamp")
        return value

    def _start_index(self, entry, offset, cursor_ts, cursor_column):
        if cursor_ts:
            cursor_value = self._normalise_ts(cursor_ts)
            if cursor_value is None:
                return None

            for index, row in enumerate(entry["records"]):
                if self._normalise_ts(self._row_cursor_value(row, cursor_column)) == cursor_value:
                    return index + 1

            return None

        return max(0, int(offset or 0))

    def get_payload(
        self,
        source_key,
        config,
        start_date,
        end_date,
        search,
        limit,
        offset,
        cursor_ts,
        cursor_column,
        require_total_count=False,
    ):
        """Return a cached source payload when the requested slice is already available."""
        if not self.enabled():
            return None

        cache_key = self.make_key(source_key, start_date, end_date, search)
        now = time.time()

        with self._lock:
            entry = self._entries.get(cache_key)
            if not entry:
                self.misses += 1
                return None

            if self._is_stale(entry, now):
                self._entries.pop(cache_key, None)
                self.misses += 1
                return None

            if require_total_count and entry.get("total_count") is None and not entry.get("is_complete"):
                self.misses += 1
                return None

            start_index = self._start_index(entry, offset, cursor_ts, cursor_column)
            if start_index is None:
                self.misses += 1
                return None

            end_index = start_index + max(1, int(limit))
            cached_rows = entry["records"]

            if end_index > len(cached_rows) and not entry.get("is_complete"):
                self.misses += 1
                return None

            entry["last_accessed_at"] = now
            self.hits += 1
            records = cached_rows[start_index:min(end_index, len(cached_rows))]
            total_count = entry.get("total_count")
            if total_count is None and entry.get("is_complete"):
                total_count = len(cached_rows)

            return {
                "key": source_key,
                "label": config["label"],
                "description": config["description"],
                "count": total_count,
                "columns": list(entry["columns"]),
                "records": [dict(row) for row in records],
                "_row_cache_hit": True,
                "_row_cache_complete": bool(entry.get("is_complete")),
            }

    def update_total_count(self, source_key, start_date, end_date, search, total_count):
        """Attach a known total count to an existing cache entry, if one exists."""
        if not self.enabled() or total_count is None:
            return

        cache_key = self.make_key(source_key, start_date, end_date, search)
        now = time.time()

        with self._lock:
            entry = self._entries.get(cache_key)
            if not entry or self._is_stale(entry, now):
                return

            entry["total_count"] = int(total_count)
            entry["updated_at"] = now
            entry["last_accessed_at"] = now

    def get_total_count(self, source_key, start_date, end_date, search):
        """Return a cached total count for a source/date/search entry when available."""
        if not self.enabled():
            return None

        cache_key = self.make_key(source_key, start_date, end_date, search)
        now = time.time()

        with self._lock:
            entry = self._entries.get(cache_key)
            if not entry:
                return None

            if self._is_stale(entry, now):
                self._entries.pop(cache_key, None)
                return None

            entry["last_accessed_at"] = now
            if entry.get("total_count") is not None:
                return int(entry["total_count"])

            if entry.get("is_complete"):
                return len(entry["records"])

            return None

    def store_payload(
        self,
        source_key,
        start_date,
        end_date,
        search,
        payload,
        limit,
        offset,
        cursor_ts,
        cursor_column,
        total_count=None,
        has_more=True,
    ):
        """Store a fetched source slice so subsequent requests can reuse its rows."""
        if not self.enabled():
            return

        cache_key = self.make_key(source_key, start_date, end_date, search)
        now = time.time()
        records = [dict(row) for row in payload.get("records", [])]

        with self._lock:
            entry = self._entries.get(cache_key)
            if not entry or self._is_stale(entry, now):
                entry = {
                    "created_at": now,
                    "updated_at": now,
                    "last_accessed_at": now,
                    "columns": [],
                    "records": [],
                    "total_count": None,
                    "is_complete": False,
                }
                self._entries[cache_key] = entry

            entry["columns"] = self._merge_columns(entry["columns"], payload.get("columns", []))

            start_index = self._start_index(entry, offset, cursor_ts, cursor_column)
            if start_index is None:
                start_index = len(entry["records"])

            for record_index, record in enumerate(records):
                target_index = start_index + record_index
                if target_index < len(entry["records"]):
                    entry["records"][target_index] = record
                else:
                    entry["records"].append(record)

            if len(entry["records"]) > self.max_rows_per_entry:
                entry["records"] = entry["records"][:self.max_rows_per_entry]
                entry["is_complete"] = False

            if total_count is not None:
                entry["total_count"] = int(total_count)

            if not has_more:
                entry["is_complete"] = True
                if entry["total_count"] is None:
                    entry["total_count"] = len(entry["records"])

            entry["updated_at"] = now
            entry["last_accessed_at"] = now
            self._evict_if_needed()

    def stats(self):
        now = time.time()
        with self._lock:
            active_entries = {
                cache_key: entry
                for cache_key, entry in self._entries.items()
                if not self._is_stale(entry, now)
            }
            stale_keys = set(self._entries) - set(active_entries)
            for stale_key in stale_keys:
                self._entries.pop(stale_key, None)

            return {
                "enabled": self.enabled(),
                "ttl_seconds": self.ttl_seconds,
                "max_entries": self.max_entries,
                "max_rows_per_entry": self.max_rows_per_entry,
                "entries": len(self._entries),
                "cached_rows": sum(len(entry["records"]) for entry in self._entries.values()),
                "hits": self.hits,
                "misses": self.misses,
            }


dashboard_row_cache = DashboardRowCache()
report_prefetch_jobs = {}
report_prefetch_jobs_by_key = {}
report_prefetch_jobs_lock = threading.Lock()
report_table_page_cache = {}
report_table_page_cache_lock = threading.Lock()
REPORT_PREFETCH_TTL_SECONDS = int(os.getenv("REPORT_PREFETCH_TTL_SECONDS", 300))
REPORT_PREFETCH_MAX_PAGES = int(os.getenv("REPORT_PREFETCH_MAX_PAGES", 200))
REPORT_TABLE_PAGE_CACHE_MAX_ENTRIES = int(os.getenv("REPORT_TABLE_PAGE_CACHE_MAX_ENTRIES", 1500))
widgets_lock = threading.Lock()
alarms_lock = threading.Lock()
alarm_events_lock = threading.Lock()
notification_destinations_lock = threading.Lock()
advanced_sources_lock = threading.Lock()
alarm_scheduler_thread_lock = threading.Lock()
alarm_scheduler_cycle_lock = threading.Lock()
alarm_scheduler_stop_event = threading.Event()
alarm_scheduler_thread = None
alarm_scheduler_last_run = {
    "trigger": None,
    "started_at": None,
    "completed_at": None,
    "evaluated_count": 0,
    "error": "",
}
ALARM_SCHEDULER_ENABLED = str(os.getenv("ALARM_SCHEDULER_ENABLED", "true")).strip().lower() in {
    "1",
    "true",
    "yes",
    "y",
    "on",
}
ALARM_SCHEDULER_INTERVAL_SECONDS = max(5, int(os.getenv("ALARM_SCHEDULER_INTERVAL_SECONDS", 30)))
WIDGETS_FILE = Path(os.getenv("DASHBOARD_WIDGETS_FILE", "dashboard_widgets.json"))
ALARMS_FILE = Path(os.getenv("DASHBOARD_ALARMS_FILE", "dashboard_alarms.json"))
ALARM_EVENTS_FILE = Path(os.getenv("DASHBOARD_ALARM_EVENTS_FILE", "dashboard_alarm_events.json"))
NOTIFICATION_DESTINATIONS_FILE = Path(
    os.getenv("DASHBOARD_NOTIFICATION_DESTINATIONS_FILE", "dashboard_notification_destinations.json")
)
ADVANCED_SOURCES_FILE = Path(
    os.getenv("DASHBOARD_ADVANCED_SOURCES_FILE", "dashboard_advanced_sources.json")
)
ALARM_EVENT_LIMIT = int(os.getenv("DASHBOARD_ALARM_EVENT_LIMIT", 1000))
FILTER_HISTORY_LIMIT = int(os.getenv("FILTER_HISTORY_LIMIT", 500))
FILTER_HISTORY_VALUE_LIMIT_PER_COLUMN = int(os.getenv("FILTER_HISTORY_VALUE_LIMIT_PER_COLUMN", 300))
filter_history_lock = threading.Lock()
filter_history_by_source = {}
FILTER_VALUE_MATCH_RE = re.compile(
    r"""(?ix)
    (?P<column>[A-Za-z_][A-Za-z0-9_]*)
    \s*
    (?:
        (?:=|!=|>=|<=|>|<|~|LIKE|NOT\s+LIKE)
        \s*
        (?P<value>"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[A-Za-z0-9_.:@%-]+)
        |
        (?:IN|NOT\s+IN)
        \s*\(
            (?P<in_values>[^)]*)
        \)
    )
    """
)
ADVANCED_SQL_FORBIDDEN_PATTERN = re.compile(
    r"(?i)\b(insert|update|delete|merge|drop|alter|create|truncate|grant|revoke|call|exec|execute|copy)\b"
)
ADVANCED_SQL_TABLE_TOKEN_PATTERN = re.compile(r"(?is)\b(?:from|join)\s+([A-Za-z0-9_.$\-\"`\[\]]+)")


SOURCE_CONFIG = {
    "sap-b2b-transactions": {
        "label": "SAP B2B Transactions",
        "description": 'B2B scenario transactions from optima.sap."cpi_b2b_vw"',
        "fetch_method": "get_sap_b2b_transactions_range",
        "count_method": "count_sap_b2b_transactions_range",
        "cursor_column": "started_at",
    },
    "sap-b2b-processing-events": {
        "label": "SAP B2B Processing Events",
        "description": 'Document processing events from optima.sap."cpi_b2b_processing_events_vw"',
        "fetch_method": "get_sap_b2b_processing_events_range",
        "count_method": "count_sap_b2b_processing_events_range",
        "cursor_column": "event_date",
    },
    "sap-cpi-logs": {
        "label": "SAP CPI iFlow Logs",
        "description": 'SAP Integration Suite iFlow logs from optima.sap."cpi_logs_vw"',
        "fetch_method": "get_sap_cpi_b2b_logs_range",
        "count_method": "count_sap_cpi_b2b_logs_range",
        "cursor_column": "log_start_ts",
    },
    "xsj-logs": {
        "label": "XSJ Logs",
        "description": 'Legacy XSJ logs from optima.b2b."xsj_logs_vw"',
        "fetch_method": "get_xsj_logs_range",
        "count_method": "count_xsj_logs_range",
        "cursor_column": "log_ts",
    },
    "xap-logs": {
        "label": "XAP Logs",
        "description": 'Legacy XAP logs from optima.b2b."xap_logs_vw"',
        "fetch_method": "get_xap_logs_range",
        "count_method": "count_xap_logs_range",
        "cursor_column": "log_ts",
    },
}


def load_saved_advanced_sources():
    """Load saved advanced sources from local JSON storage."""
    with advanced_sources_lock:
        if not ADVANCED_SOURCES_FILE.exists():
            return []

        try:
            with ADVANCED_SOURCES_FILE.open("r", encoding="utf-8") as file:
                data = json.load(file)
        except json.JSONDecodeError:
            return []

        advanced_sources = data.get("advanced_sources", data if isinstance(data, list) else [])
        if not isinstance(advanced_sources, list):
            return []

        return sorted(
            advanced_sources,
            key=lambda source: (
                source.get("name", "").lower(),
                source.get("created_at", ""),
            ),
        )


def save_advanced_sources(advanced_sources):
    """Persist advanced sources to local JSON storage."""
    with advanced_sources_lock:
        ADVANCED_SOURCES_FILE.parent.mkdir(parents=True, exist_ok=True)
        with ADVANCED_SOURCES_FILE.open("w", encoding="utf-8") as file:
            json.dump({"advanced_sources": advanced_sources}, file, indent=2)


def get_advanced_sources_map():
    """Return advanced sources indexed by source key for DremioClient."""
    return {
        str(source.get("id")): source
        for source in load_saved_advanced_sources()
        if isinstance(source, dict) and source.get("id")
    }


def sync_dremio_advanced_sources():
    """Push persisted advanced-source definitions into DremioClient memory."""
    DremioClient.set_advanced_source_config(get_advanced_sources_map())


def list_advanced_sources():
    """Return persisted advanced sources sorted for UI display."""
    return load_saved_advanced_sources()


def upsert_advanced_source(config, existing_id=None):
    """Create or update one advanced source and persist all sources."""
    normalized_source = normalize_advanced_source_config(config, existing_id=existing_id)
    sources = load_saved_advanced_sources()
    replaced = False

    for index, source in enumerate(sources):
        if source.get("id") == normalized_source["id"]:
            normalized_source["created_at"] = source.get("created_at") or normalized_source.get("created_at")
            sources[index] = normalized_source
            replaced = True
            break

    if not replaced:
        sources.append(normalized_source)

    sources = sorted(
        sources,
        key=lambda source: (
            source.get("name", "").lower(),
            source.get("created_at", ""),
        ),
    )
    save_advanced_sources(sources)
    sync_dremio_advanced_sources()
    return normalized_source, sources


def delete_advanced_source(source_id):
    """Delete one advanced source by id and persist."""
    source_id = str(source_id or "").strip()
    if not source_id:
        raise ValueError("Advanced source id is required")

    sources = load_saved_advanced_sources()
    next_sources = [source for source in sources if source.get("id") != source_id]
    if len(next_sources) == len(sources):
        return False

    save_advanced_sources(next_sources)
    sync_dremio_advanced_sources()
    return True


def list_widgets_using_advanced_source(source_id):
    """Return widget metadata for widgets currently referencing one advanced source id."""
    source_id = str(source_id or "").strip()
    if not source_id:
        return []

    widgets = load_saved_widgets()
    dependent_widgets = []

    for widget in widgets:
        if str(widget.get("source") or "").strip() != source_id:
            continue

        dependent_widgets.append(
            {
                "id": widget.get("id"),
                "title": widget.get("title") or "Untitled widget",
                "type": widget.get("type") or "table",
                "dashboard_tab_id": widget.get("dashboard_tab_id") or "dashboard-1",
                "source": source_id,
            }
        )

    return dependent_widgets


def compute_union_shared_columns(left_source_key, right_source_key):
    """Return ordered shared columns between two physical report sources."""
    if left_source_key == right_source_key:
        raise ValueError("UNION requires two different input tables")

    if left_source_key not in DremioClient.REPORT_SOURCE_CONFIG or right_source_key not in DremioClient.REPORT_SOURCE_CONFIG:
        raise ValueError("UNION input tables must be physical report sources")

    client = get_dremio_client()
    left_source = client._report_source(left_source_key)
    right_source = client._report_source(right_source_key)
    left_columns = client._report_source_columns(left_source)
    right_columns = set(client._report_source_columns(right_source))

    return [column for column in left_columns if column in right_columns]


def _normalize_sql_identifier_token(value):
    """Return a normalized SQL identifier token for allow-list checks."""
    token = str(value or "").strip()
    token = token.rstrip(",")
    token = token.replace("`", "").replace("[", "").replace("]", "").replace('"', "")
    token = re.sub(r"\s+", "", token)
    return token.lower()


def advanced_source_allowed_sql_table_references():
    """Return normalized table references allowed inside advanced-source SQL."""
    references = set()
    for source_key, source in DremioClient.REPORT_SOURCE_CONFIG.items():
        schema = str(source.get("schema") or "").strip()
        view = str(source.get("view") or "").strip()
        if not schema or not view:
            continue

        references.add(_normalize_sql_identifier_token(source_key))
        references.add(_normalize_sql_identifier_token(f'optima.{schema}."{view}"'))
        references.add(_normalize_sql_identifier_token(f"optima.{schema}.{view}"))
        references.add(_normalize_sql_identifier_token(view))

    return references


def _extract_sql_table_tokens(sql_query):
    """Extract raw FROM/JOIN table tokens from an SQL query string."""
    tokens = []
    for match in ADVANCED_SQL_TABLE_TOKEN_PATTERN.finditer(str(sql_query or "")):
        token = str(match.group(1) or "").strip()
        if token:
            tokens.append(token)
    return tokens


def _normalize_advanced_sql_query(sql_query):
    """Return validated/normalized SQL text for an advanced UNION source."""
    query = str(sql_query or "").strip()
    if not query:
        raise ValueError("sql_query is required")

    query = re.sub(r"\s+", " ", query).strip()
    if query.endswith(";"):
        query = query[:-1].strip()

    if ";" in query:
        raise ValueError("Only one SELECT statement is allowed in sql_query")

    if not re.match(r"(?is)^select\b", query):
        raise ValueError("sql_query must start with SELECT")

    if not re.search(r"(?is)\bunion(?:\s+all)?\b", query):
        raise ValueError("sql_query must include UNION or UNION ALL")

    if ADVANCED_SQL_FORBIDDEN_PATTERN.search(query):
        raise ValueError("sql_query contains unsupported SQL keywords")

    table_tokens = _extract_sql_table_tokens(query)
    if not table_tokens:
        raise ValueError("sql_query must include FROM/JOIN source tables")

    allowed_refs = advanced_source_allowed_sql_table_references()
    invalid_refs = []
    for token in table_tokens:
        normalized_token = _normalize_sql_identifier_token(token)
        if normalized_token.startswith("("):
            invalid_refs.append(token)
            continue
        if normalized_token not in allowed_refs:
            invalid_refs.append(token)

    if invalid_refs:
        invalid_preview = ", ".join(f'"{token}"' for token in invalid_refs[:5])
        raise ValueError(
            "sql_query references unsupported tables. Use only configured Source Tables. "
            f"Unsupported reference(s): {invalid_preview}"
        )

    return query


def _coerce_lookback_window(amount, unit):
    """Return a bounded lookback window for advanced-source SQL preview."""
    try:
        normalized_amount = int(amount if amount is not None else 24)
    except (TypeError, ValueError):
        raise ValueError("lookback_amount must be a whole number")

    normalized_amount = min(max(normalized_amount, 1), 10080)
    normalized_unit = str(unit or "hour").strip().lower()

    aliases = {
        "minute": {"minute", "minutes", "min", "mins", "m"},
        "hour": {"hour", "hours", "hr", "hrs", "h"},
        "day": {"day", "days", "d"},
        "week": {"week", "weeks", "wk", "wks", "w"},
        "month": {"month", "months", "mo", "mos"},
    }
    canonical_unit = next((name for name, values in aliases.items() if normalized_unit in values), None)
    if not canonical_unit:
        raise ValueError("lookback_unit must be minute, hour, day, week, or month")

    end_dt = datetime.now().replace(microsecond=0)
    if canonical_unit == "month":
        start_dt = (pd.Timestamp(end_dt) - pd.DateOffset(months=normalized_amount)).to_pydatetime()
    else:
        delta_kwargs = {f"{canonical_unit}s": normalized_amount}
        start_dt = end_dt - timedelta(**delta_kwargs)

    return {
        "amount": normalized_amount,
        "unit": canonical_unit,
        "start": start_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "end": end_dt.strftime("%Y-%m-%d %H:%M:%S"),
    }


def _advanced_source_preview_query(sql_query, timestamp_column=None, lookback=None, preview_limit=200):
    """Build SQL used to preview one advanced-source SQL definition safely."""
    safe_limit = min(max(int(preview_limit or 200), 1), 500)
    where_clause = ""
    order_clause = ""

    if timestamp_column:
        timestamp_sql = DremioClient()._report_column_sql(str(timestamp_column).strip())
        if lookback:
            where_clause = (
                f"\n        WHERE {timestamp_sql} BETWEEN TIMESTAMP '{lookback['start']}' "
                f"AND TIMESTAMP '{lookback['end']}'"
            )
        order_clause = f"\n        ORDER BY {timestamp_sql} DESC"

    return f"""
    WITH advanced_source_preview AS (
        {sql_query}
    )
    SELECT *
    FROM advanced_source_preview
    {where_clause}
    {order_clause}
    LIMIT {safe_limit}
    """


def validate_advanced_source_sql_query(
    sql_query,
    lookback_amount=24,
    lookback_unit="hour",
    preview_limit=200,
    requested_timestamp_column=None,
):
    """Validate advanced-source SQL query, return preview schema/rows metadata."""
    normalized_query = _normalize_advanced_sql_query(sql_query)
    lookback = _coerce_lookback_window(lookback_amount, lookback_unit)
    client = get_dremio_client()

    schema_query = f"""
    WITH advanced_source_preview AS (
        {normalized_query}
    )
    SELECT *
    FROM advanced_source_preview
    WHERE 1 = 0
    """
    schema_df = client.execute_query(schema_query)
    columns = list(schema_df.columns)

    if not columns:
        raise ValueError("sql_query must return at least one output column")

    if requested_timestamp_column and requested_timestamp_column not in columns:
        raise ValueError("timestamp_column must exist in the SQL query output columns")

    timestamp_column = str(requested_timestamp_column or "").strip()
    if not timestamp_column:
        timestamp_preferences = ("started_at", "event_date", "log_start_ts", "log_ts", "timestamp", "created_at")
        timestamp_column = next((column for column in columns if column in timestamp_preferences), columns[0])

    preview_query = _advanced_source_preview_query(
        normalized_query,
        timestamp_column=timestamp_column,
        lookback=lookback,
        preview_limit=preview_limit,
    )
    preview_df = client.execute_query(preview_query)
    preview_payload = dataframe_to_payload(preview_df)

    return {
        "sql_query": normalized_query,
        "columns": columns,
        "timestamp_column": timestamp_column,
        "lookback": {
            "amount": lookback["amount"],
            "unit": lookback["unit"],
            "start_date": lookback["start"],
            "end_date": lookback["end"],
        },
        "preview_columns": preview_payload.get("columns", []),
        "preview_records": preview_payload.get("records", []),
        "preview_row_count": len(preview_payload.get("records", [])),
    }


def normalize_advanced_source_config(config, existing_id=None):
    """Validate and normalize one advanced source definition."""
    if not isinstance(config, dict):
        raise ValueError("Advanced source config must be a JSON object")

    source_id = str(existing_id or config.get("id") or f"advanced-source-{uuid.uuid4().hex[:10]}").strip()
    if not source_id:
        raise ValueError("Advanced source id is required")

    name = str(config.get("name") or config.get("label") or source_id).strip()
    if not name:
        raise ValueError("Advanced source name is required")

    advanced_type = str(config.get("advanced_type") or config.get("type") or "").strip().lower()
    sql_query = str(config.get("sql_query") or "").strip()
    if not advanced_type:
        advanced_type = "sql_query" if sql_query else "union"

    now_iso = datetime.now().isoformat()
    base = {
        "id": source_id,
        "key": source_id,
        "label": name,
        "name": name,
        "description": str(config.get("description") or "").strip()[:500],
        "updated_at": now_iso,
        "created_at": config.get("created_at") or now_iso,
    }

    if advanced_type == "sql_query":
        lookback_amount = config.get("lookback_amount", 24)
        lookback_unit = config.get("lookback_unit", "hour")
        preview_limit = config.get("preview_limit", 200)
        requested_timestamp_column = str(config.get("timestamp_column") or "").strip() or None

        validation = validate_advanced_source_sql_query(
            sql_query=sql_query,
            lookback_amount=lookback_amount,
            lookback_unit=lookback_unit,
            preview_limit=preview_limit,
            requested_timestamp_column=requested_timestamp_column,
        )

        return {
            **base,
            "advanced_type": "sql_query",
            "sql_query": validation["sql_query"],
            "columns": validation["columns"],
            "timestamp_column": validation["timestamp_column"],
            "lookback_amount": validation["lookback"]["amount"],
            "lookback_unit": validation["lookback"]["unit"],
            "left_source_key": "",
            "right_source_key": "",
        }

    if advanced_type != "union":
        raise ValueError("Only UNION and SQL Query advanced sources are currently supported")

    left_source_key = str(config.get("left_source_key") or config.get("source_table_a") or "").strip()
    right_source_key = str(config.get("right_source_key") or config.get("source_table_b") or "").strip()
    if not left_source_key or not right_source_key:
        raise ValueError("UNION requires both input tables")
    if left_source_key == right_source_key:
        raise ValueError("UNION input tables must be different")

    shared_columns = compute_union_shared_columns(left_source_key, right_source_key)
    if not shared_columns:
        raise ValueError("The selected input tables do not share any compatible columns for UNION")

    requested_columns = config.get("columns") if isinstance(config.get("columns"), list) else []
    requested_columns = [str(column).strip() for column in requested_columns if str(column).strip()]
    columns = [column for column in requested_columns if column in shared_columns] or shared_columns

    timestamp_column = str(config.get("timestamp_column") or "").strip()
    if timestamp_column and timestamp_column not in columns:
        raise ValueError("timestamp_column must be one of the shared UNION columns")
    if not timestamp_column:
        timestamp_preferences = ("started_at", "event_date", "log_start_ts", "log_ts", "timestamp", "created_at")
        timestamp_column = next((column for column in columns if column in timestamp_preferences), columns[0])

    return {
        **base,
        "advanced_type": "union",
        "left_source_key": left_source_key,
        "right_source_key": right_source_key,
        "columns": columns,
        "timestamp_column": timestamp_column,
        "sql_query": "",
    }


def default_date_range():
    """Return a small default date range to keep initial backend queries safe."""
    end = date.today()
    start = end - timedelta(days=1)
    return start.isoformat(), end.isoformat()


WIDGET_TIMESPAN_UNITS = {
    "minute": {"aliases": {"minute", "minutes", "min", "mins", "m"}, "max": 10080},
    "hour": {"aliases": {"hour", "hours", "hr", "hrs", "h"}, "max": 8760},
    "day": {"aliases": {"day", "days", "d"}, "max": 366},
    "week": {"aliases": {"week", "weeks", "wk", "wks", "w"}, "max": 104},
    "month": {"aliases": {"month", "months", "mo", "mos"}, "max": 36},
}


def normalize_timespan_unit(unit):
    """Return a canonical widget timespan unit."""
    normalized_unit = str(unit or "day").strip().lower()

    for canonical_unit, unit_config in WIDGET_TIMESPAN_UNITS.items():
        if normalized_unit in unit_config["aliases"]:
            return canonical_unit

    raise ValueError("Widget timespan unit must be minutes, hours, days, weeks, or months")


def normalize_widget_timespan(config):
    """Return a validated relative-to-now widget timespan config."""
    raw_timespan = config.get("timespan") if isinstance(config.get("timespan"), dict) else {}
    amount = raw_timespan.get("amount", config.get("timespan_amount", config.get("time_span_amount")))
    unit = raw_timespan.get("unit", config.get("timespan_unit", config.get("time_span_unit")))

    if amount is None:
        start_date = config.get("start_date")
        end_date = config.get("end_date")
        parsed_start = pd.to_datetime(start_date, errors="coerce")
        parsed_end = pd.to_datetime(end_date, errors="coerce")

        if not pd.isna(parsed_start) and not pd.isna(parsed_end) and parsed_end >= parsed_start:
            elapsed_days = max(1, int((parsed_end.normalize() - parsed_start.normalize()).days) or 1)
            amount = elapsed_days
            unit = "day"
        else:
            amount = 24
            unit = "hour"

    canonical_unit = normalize_timespan_unit(unit)

    try:
        amount = int(amount)
    except (TypeError, ValueError):
        raise ValueError("Widget timespan amount must be a whole number")

    max_amount = WIDGET_TIMESPAN_UNITS[canonical_unit]["max"]
    amount = min(max(amount, 1), max_amount)

    return {
        "amount": amount,
        "unit": canonical_unit,
    }


def resolve_widget_timespan_range(config):
    """Resolve a relative widget timespan into exact timestamps ending now."""
    timespan = normalize_widget_timespan(config)
    end = datetime.now().replace(microsecond=0)

    if timespan["unit"] == "month":
        start = (pd.Timestamp(end) - pd.DateOffset(months=timespan["amount"])).to_pydatetime()
    else:
        delta_kwargs = {f"{timespan['unit']}s": timespan["amount"]}
        start = end - timedelta(**delta_kwargs)

    return start.strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S"), timespan


def load_saved_widgets():
    """Load saved custom dashboard widgets from local JSON storage."""
    with widgets_lock:
        if not WIDGETS_FILE.exists():
            return []

        try:
            with WIDGETS_FILE.open("r", encoding="utf-8") as file:
                data = json.load(file)
        except json.JSONDecodeError:
            return []

        widgets = data.get("widgets", data if isinstance(data, list) else [])
        if not isinstance(widgets, list):
            return []

        return sorted(
            widgets,
            key=lambda widget: (
                int(widget.get("order", 0)) if str(widget.get("order", "")).lstrip("-").isdigit() else 0,
                widget.get("created_at", ""),
            ),
        )


VALID_WIDGET_COL_SPANS = {2, 3, 4, 6, 8, 9, 12}
VALID_WIDGET_ROW_SPANS = {2, 3, 4, 5, 6, 8}


def get_widget_col_span(widget):
    """Return a supported dashboard grid column span."""
    layout = widget.get("layout") if isinstance(widget.get("layout"), dict) else {}

    try:
        col_span = int(layout.get("col_span", widget.get("col_span", 6)))
    except (TypeError, ValueError):
        col_span = 6

    if col_span in VALID_WIDGET_COL_SPANS:
        return col_span

    return min(VALID_WIDGET_COL_SPANS, key=lambda option: abs(option - col_span))


def get_widget_row_span(widget):
    """Return a supported dashboard grid row span."""
    layout = widget.get("layout") if isinstance(widget.get("layout"), dict) else {}

    try:
        row_span = int(layout.get("row_span", widget.get("row_span", 3)))
    except (TypeError, ValueError):
        row_span = 3

    if row_span in VALID_WIDGET_ROW_SPANS:
        return row_span

    return min(VALID_WIDGET_ROW_SPANS, key=lambda option: abs(option - row_span))


def normalize_widget_layout_flow(widgets, forced_row_break_ids=None):
    """Pack widgets left-to-right while preserving explicit drag/drop grid placements."""
    forced_row_break_ids = set(forced_row_break_ids or [])
    row_width = 0
    normalized_widgets = []

    for index, widget in enumerate(widgets or []):
        layout = widget.get("layout") if isinstance(widget.get("layout"), dict) else {}
        col_span = get_widget_col_span(widget)
        row_span = get_widget_row_span(widget)
        row_break_before = index > 0 and (
            widget.get("id") in forced_row_break_ids
            or col_span >= 12
            or row_width + col_span > 12
        )

        try:
            col_start = int(layout.get("col_start", layout.get("colStart", 0)))
        except (TypeError, ValueError):
            col_start = 0

        try:
            row_start = int(layout.get("row_start", layout.get("rowStart", 0)))
        except (TypeError, ValueError):
            row_start = 0

        has_explicit_placement = (
            col_start >= 1
            and row_start >= 1
            and col_start + col_span - 1 <= 12
        )
        normalized_layout = {
            **layout,
            "col_span": col_span,
            "row_span": row_span,
            "row_break_before": row_break_before if not has_explicit_placement else bool(layout.get("row_break_before", False)),
        }

        if has_explicit_placement:
            normalized_layout["col_start"] = col_start
            normalized_layout["row_start"] = row_start
        else:
            normalized_layout.pop("col_start", None)
            normalized_layout.pop("row_start", None)
            normalized_layout.pop("colStart", None)
            normalized_layout.pop("rowStart", None)

        normalized_widget = {
            **widget,
            "layout": normalized_layout,
        }

        row_width = col_span if row_break_before else row_width + col_span
        if row_width >= 12:
            row_width = 12

        normalized_widgets.append(normalized_widget)

    return normalized_widgets


def normalize_dashboard_widget_layouts(widgets, forced_row_break_ids=None):
    """Normalize widget layouts per dashboard tab and assign deterministic global order."""
    forced_row_break_ids = set(forced_row_break_ids or [])
    widgets_by_tab = {}
    tab_order = []

    for widget in widgets or []:
        tab_id = widget.get("dashboard_tab_id") or "dashboard-1"
        if tab_id not in widgets_by_tab:
            widgets_by_tab[tab_id] = []
            tab_order.append(tab_id)
        widgets_by_tab[tab_id].append(widget)

    normalized_widgets = []
    for tab_id in tab_order:
        tab_widgets = sorted(
            widgets_by_tab[tab_id],
            key=lambda widget: int(widget.get("order", 0)) if str(widget.get("order", "")).lstrip("-").isdigit() else 0,
        )
        normalized_widgets.extend(normalize_widget_layout_flow(tab_widgets, forced_row_break_ids))

    for order, widget in enumerate(normalized_widgets):
        widget["order"] = order

    return normalized_widgets


def save_widgets(widgets):
    """Persist custom dashboard widgets to local JSON storage."""
    with widgets_lock:
        WIDGETS_FILE.parent.mkdir(parents=True, exist_ok=True)
        with WIDGETS_FILE.open("w", encoding="utf-8") as file:
            json.dump({"widgets": widgets}, file, indent=2)


ALARM_TIMESPAN_UNITS = {
    "minute": {"aliases": {"minute", "minutes", "min", "mins", "m"}, "max": 10080},
    "hour": {"aliases": {"hour", "hours", "hr", "hrs", "h"}, "max": 8760},
    "day": {"aliases": {"day", "days", "d"}, "max": 366},
    "week": {"aliases": {"week", "weeks", "wk", "wks", "w"}, "max": 104},
    "month": {"aliases": {"month", "months", "mo", "mos"}, "max": 36},
}

ALARM_RULE_TYPES = {"threshold_count", "grouped_threshold_count", "no_data", "freshness"}
ALARM_SEVERITIES = {"info", "warning", "critical"}
ALARM_OPERATORS = {">", ">=", "<", "<=", "=", "==", "!="}
ALARM_ACTIVE_STATES = {"warning", "alerting"}
ALARM_OK_STATE = "ok"


def parse_alarm_reminder_schedule():
    """Return sorted reminder offsets (minutes) for active alarms."""
    raw_schedule = str(os.getenv("ALARM_REMINDER_SCHEDULE_MINUTES", "30,60,120,240,480,1440")).strip()
    values = []
    for token in re.split(r"[;, ]+", raw_schedule):
        token = str(token or "").strip()
        if not token:
            continue

        try:
            value = int(token)
        except (TypeError, ValueError):
            continue

        if value > 0:
            values.append(value)

    if not values:
        return [30, 60, 120, 240, 480, 1440]

    return sorted(set(values))


ALARM_REMINDER_SCHEDULE_MINUTES = parse_alarm_reminder_schedule()


def load_saved_alarms():
    """Load saved alarm rules from local JSON storage."""
    with alarms_lock:
        if not ALARMS_FILE.exists():
            return []

        try:
            with ALARMS_FILE.open("r", encoding="utf-8") as file:
                data = json.load(file)
        except json.JSONDecodeError:
            return []

        alarms = data.get("alarms", data if isinstance(data, list) else [])
        if not isinstance(alarms, list):
            return []

        return sorted(alarms, key=lambda alarm: alarm.get("created_at", ""))


def save_alarms(alarms):
    """Persist alarm rules to local JSON storage."""
    with alarms_lock:
        ALARMS_FILE.parent.mkdir(parents=True, exist_ok=True)
        with ALARMS_FILE.open("w", encoding="utf-8") as file:
            json.dump({"alarms": alarms}, file, indent=2)


def load_alarm_events():
    """Load alarm lifecycle events from local JSON storage."""
    with alarm_events_lock:
        if not ALARM_EVENTS_FILE.exists():
            return []

        try:
            with ALARM_EVENTS_FILE.open("r", encoding="utf-8") as file:
                data = json.load(file)
        except json.JSONDecodeError:
            return []

        events = data.get("events", data if isinstance(data, list) else [])
        return events if isinstance(events, list) else []


def save_alarm_events(events):
    """Persist alarm lifecycle events to local JSON storage."""
    with alarm_events_lock:
        ALARM_EVENTS_FILE.parent.mkdir(parents=True, exist_ok=True)
        trimmed_events = list(events or [])[-ALARM_EVENT_LIMIT:]
        with ALARM_EVENTS_FILE.open("w", encoding="utf-8") as file:
            json.dump({"events": trimmed_events}, file, indent=2)


def append_alarm_event(event):
    """Append one alarm lifecycle event and enforce the retention limit."""
    events = load_alarm_events()
    events.append(event)
    save_alarm_events(events)


def env_bool(name, default=False):
    """Read a flexible boolean from environment variables."""
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    return str(raw_value).strip().lower() in {"1", "true", "yes", "y", "on"}


def load_notification_config():
    """Load reusable notification destinations and recipient groups."""
    with notification_destinations_lock:
        if not NOTIFICATION_DESTINATIONS_FILE.exists():
            return {"destinations": [], "recipient_groups": []}

        try:
            with NOTIFICATION_DESTINATIONS_FILE.open("r", encoding="utf-8") as file:
                data = json.load(file)
        except json.JSONDecodeError:
            return {"destinations": [], "recipient_groups": []}

        if not isinstance(data, dict):
            return {"destinations": [], "recipient_groups": []}

        destinations = data.get("destinations") if isinstance(data.get("destinations"), list) else []
        recipient_groups = data.get("recipient_groups") if isinstance(data.get("recipient_groups"), list) else []

        return {
            "destinations": destinations,
            "recipient_groups": recipient_groups,
        }


def save_notification_config(config):
    """Persist reusable notification destinations and recipient groups."""
    with notification_destinations_lock:
        NOTIFICATION_DESTINATIONS_FILE.parent.mkdir(parents=True, exist_ok=True)
        safe_config = {
            "destinations": config.get("destinations", []) if isinstance(config, dict) else [],
            "recipient_groups": config.get("recipient_groups", []) if isinstance(config, dict) else [],
        }
        with NOTIFICATION_DESTINATIONS_FILE.open("w", encoding="utf-8") as file:
            json.dump(safe_config, file, indent=2)


def default_notification_port(destination_type, security):
    """Return the default mail port for a destination type/security mode."""
    if destination_type == "internet_mx":
        return 25
    if security == "ssl":
        return 465
    if security == "none":
        return 25
    return 587


def normalize_notification_destination(config, existing_id=None):
    """Return a validated reusable SMTP notification destination without resolved secrets."""
    if not isinstance(config, dict):
        raise ValueError("Notification destination config must be a JSON object")

    destination_id = str(existing_id or config.get("id") or "").strip()
    if not destination_id:
        raise ValueError("Notification destination id is required")

    destination_type = str(config.get("type") or "smtp").strip().lower()
    if destination_type not in {"smtp", "internet_mx"}:
        raise ValueError("Notification destination type must be smtp or internet_mx")

    host = str(config.get("host") or "").strip()
    if destination_type == "smtp" and not host:
        raise ValueError("SMTP host is required")

    security = str(config.get("security") or ("none" if destination_type == "internet_mx" else "starttls")).strip().lower()
    if destination_type == "internet_mx":
        security = "none"
    if security not in {"none", "starttls", "ssl"}:
        raise ValueError("SMTP security must be one of none, starttls, or ssl")

    port = default_notification_port(destination_type, security)

    auth = config.get("auth") if isinstance(config.get("auth"), dict) else {}
    auth_type = str(auth.get("type") or "none").strip().lower()
    if destination_type == "internet_mx":
        auth_type = "none"
    if auth_type not in {"none", "env"}:
        raise ValueError("SMTP auth type must be none or env")

    from_config = config.get("from") if isinstance(config.get("from"), dict) else {}
    from_email = normalize_email_list(from_config.get("email"))
    if not from_email:
        raise ValueError("SMTP from email is required")

    tls = config.get("tls") if isinstance(config.get("tls"), dict) else {}

    try:
        timeout_seconds = int(config.get("timeout_seconds") or 15)
    except (TypeError, ValueError):
        raise ValueError("SMTP timeout must be a whole number of seconds")

    allowed_domains = []
    for domain in config.get("allowed_domains", []):
        normalized_domain = str(domain or "").strip().lower().lstrip("@")
        if normalized_domain and normalized_domain not in allowed_domains:
            allowed_domains.append(normalized_domain)

    return {
        "id": destination_id,
        "type": destination_type,
        "name": str(config.get("name") or destination_id).strip()[:120] or destination_id,
        "enabled": bool(config.get("enabled", True)),
        "host": host,
        "port": port,
        "security": security,
        "auth": {
            "type": auth_type,
            "username_env": str(auth.get("username_env") or "").strip(),
            "password_env": str(auth.get("password_env") or "").strip(),
        },
        "from": {
            "email": from_email[0],
            "name": str(from_config.get("name") or "").strip()[:120],
        },
        "tls": {
            "verify": bool(tls.get("verify", True)),
            "ca_bundle_env": str(tls.get("ca_bundle_env") or "").strip(),
        },
        "allowed_domains": allowed_domains,
        "timeout_seconds": min(max(timeout_seconds, 1), 120),
    }


def normalize_recipient_group(config, existing_id=None):
    """Return a validated reusable recipient group."""
    if not isinstance(config, dict):
        raise ValueError("Recipient group config must be a JSON object")

    group_id = str(existing_id or config.get("id") or "").strip()
    if not group_id:
        raise ValueError("Recipient group id is required")

    emails = normalize_email_list(config.get("emails"))
    if not emails:
        raise ValueError("Recipient group must contain at least one valid email address")

    return {
        "id": group_id,
        "name": str(config.get("name") or group_id).strip()[:120] or group_id,
        "emails": emails,
    }


def notification_destinations_by_id(config=None):
    """Return notification destinations indexed by id."""
    config = config or load_notification_config()
    return {
        str(destination.get("id")): destination
        for destination in config.get("destinations", [])
        if isinstance(destination, dict) and destination.get("id")
    }


def notification_recipient_groups_by_id(config=None):
    """Return recipient groups indexed by id."""
    config = config or load_notification_config()
    return {
        str(group.get("id")): group
        for group in config.get("recipient_groups", [])
        if isinstance(group, dict) and group.get("id")
    }


def safe_notification_destination(destination):
    """Return destination metadata safe for API responses, without resolved secrets."""
    if not isinstance(destination, dict):
        return {}

    safe_destination = dict(destination)
    auth = safe_destination.get("auth") if isinstance(safe_destination.get("auth"), dict) else {}
    safe_destination["auth"] = {
        "type": auth.get("type", "none"),
        "username_env": auth.get("username_env", ""),
        "password_env": auth.get("password_env", ""),
        "username_configured": bool(os.getenv(str(auth.get("username_env") or ""))),
        "password_configured": bool(os.getenv(str(auth.get("password_env") or ""))),
    }
    return safe_destination


def normalize_email_list(value):
    """Return a de-duplicated list of syntactically plausible email addresses."""
    if value is None:
        return []

    if isinstance(value, str):
        raw_values = [item.strip() for item in re.split(r"[;,]", value) if item.strip()]
    elif isinstance(value, list):
        raw_values = [str(item).strip() for item in value if str(item).strip()]
    else:
        raw_values = []

    normalized = []
    seen = set()
    for raw_value in raw_values:
        _, parsed_email = parseaddr(raw_value)
        email = parsed_email or raw_value
        if "@" not in email:
            continue

        email = email.strip()
        email_key = email.lower()
        if email_key not in seen:
            normalized.append(email)
            seen.add(email_key)

    return normalized


def normalize_notify_states(value):
    """Return normalized alarm states that should trigger notification sends."""
    valid_states = {"warning", "alerting", "ok"}
    if isinstance(value, str):
        raw_states = [item.strip().lower() for item in re.split(r"[;,]", value) if item.strip()]
    elif isinstance(value, list):
        raw_states = [str(item).strip().lower() for item in value if str(item).strip()]
    else:
        raw_states = ["warning", "alerting", "ok"]

    states = [state for state in raw_states if state in valid_states]
    return states or ["warning", "alerting", "ok"]


def normalize_alarm_notifications(raw_notifications):
    """Return normalized alarm notification channels."""
    raw_notifications = raw_notifications if isinstance(raw_notifications, dict) else {}
    raw_channels = raw_notifications.get("channels") if isinstance(raw_notifications.get("channels"), list) else []
    channels = []

    for raw_channel in raw_channels:
        if not isinstance(raw_channel, dict):
            continue

        channel_type = str(raw_channel.get("type") or "email").strip().lower()
        if channel_type != "email":
            continue

        destination_id = str(raw_channel.get("destination_id") or os.getenv("ALARM_DEFAULT_EMAIL_DESTINATION_ID", "")).strip()
        channels.append(
            {
                "type": "email",
                "enabled": bool(raw_channel.get("enabled", True)),
                **({"name": str(raw_channel.get("name")).strip()} if raw_channel.get("name") else {}),
                **({"destination_id": destination_id} if destination_id else {}),
                "to": normalize_email_list(raw_channel.get("to")),
                "cc": normalize_email_list(raw_channel.get("cc")),
                "bcc": normalize_email_list(raw_channel.get("bcc")),
                "to_groups": [
                    str(group_id).strip()
                    for group_id in raw_channel.get("to_groups", [])
                    if str(group_id).strip()
                ]
                if isinstance(raw_channel.get("to_groups"), list)
                else [],
                "notify_on": normalize_notify_states(raw_channel.get("notify_on")),
            }
        )

    return {"channels": channels}


def resolve_email_channel_recipients(channel, destination, config=None):
    """Resolve direct recipients and reusable recipient groups for one email channel."""
    config = config or load_notification_config()
    groups_by_id = notification_recipient_groups_by_id(config)
    recipients = {
        "to": list(channel.get("to") or []),
        "cc": list(channel.get("cc") or []),
        "bcc": list(channel.get("bcc") or []),
    }

    for group_id in channel.get("to_groups") or []:
        group = groups_by_id.get(group_id)
        if not group:
            raise ValueError(f"Unknown notification recipient group: {group_id}")
        recipients["to"].extend(normalize_email_list(group.get("emails")))

    for key in recipients:
        recipients[key] = normalize_email_list(recipients[key])

    allowed_domains = [
        str(domain).strip().lower().lstrip("@")
        for domain in destination.get("allowed_domains", [])
        if str(domain).strip()
    ]
    if allowed_domains:
        all_recipients = recipients["to"] + recipients["cc"] + recipients["bcc"]
        blocked_recipients = [
            email for email in all_recipients
            if email.rsplit("@", 1)[-1].lower() not in allowed_domains
        ]
        if blocked_recipients:
            raise ValueError(
                "Email recipient domain is not allowed for this destination: "
                + ", ".join(blocked_recipients)
            )

    if not recipients["to"] and not recipients["cc"] and not recipients["bcc"]:
        raise ValueError("Email notification channel has no recipients")

    return recipients


def smtp_ssl_context(destination):
    """Build an SSL context for an SMTP destination."""
    tls_config = destination.get("tls") if isinstance(destination.get("tls"), dict) else {}
    verify_tls = bool(tls_config.get("verify", True))
    if not verify_tls:
        return ssl._create_unverified_context()

    ca_bundle_env = str(tls_config.get("ca_bundle_env") or "").strip()
    ca_bundle = os.getenv(ca_bundle_env, "").strip() if ca_bundle_env else ""
    return ssl.create_default_context(cafile=ca_bundle or None)


def format_email_sender(destination):
    """Return formatted sender address from a destination."""
    from_config = destination.get("from") if isinstance(destination.get("from"), dict) else {}
    from_email = str(from_config.get("email") or "").strip()
    from_name = str(from_config.get("name") or "").strip()

    if not from_email:
        raise ValueError("SMTP destination is missing from.email")

    return formataddr((from_name, from_email)) if from_name else from_email


def build_alarm_email_message(event):
    """Build plain-text alarm notification content."""
    lines = [
        f"Alarm: {event.get('alarm_name', '')}",
        f"Severity: {event.get('severity', '')}",
        f"Event: {event.get('event_type', 'state_change')}",
        f"State: {event.get('previous_state', '')} -> {event.get('new_state', '')}",
        f"Message: {event.get('message', '')}",
        f"Value: {event.get('value')}",
        f"Group: {event.get('group')}",
        f"Active since: {event.get('active_since_at') or ''}",
        f"Active duration: {event.get('active_duration_human') or event.get('active_duration_seconds') or ''}",
        f"Last evaluated: {event.get('last_evaluated_at') or ''}",
        f"Created at: {event.get('created_at', '')}",
    ]

    evaluated_window = event.get("evaluated_window") if isinstance(event.get("evaluated_window"), dict) else {}
    if evaluated_window:
        lines.extend(
            [
                f"Window start: {evaluated_window.get('start_date', '')}",
                f"Window end: {evaluated_window.get('end_date', '')}",
            ]
        )

    return "\n".join(lines) + "\n"


def build_email_message(destination, recipients, subject, body):
    """Build an EmailMessage for a destination and recipient set."""
    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = format_email_sender(destination)
    if recipients.get("to"):
        message["To"] = ", ".join(recipients["to"])
    if recipients.get("cc"):
        message["Cc"] = ", ".join(recipients["cc"])
    message.set_content(body)
    return message


def recipient_domains(recipients):
    """Return sorted unique recipient domains for one recipient set."""
    emails = recipients.get("to", []) + recipients.get("cc", []) + recipients.get("bcc", [])
    return sorted({email.rsplit("@", 1)[-1].lower() for email in emails if "@" in email})


def lookup_mx_hosts(domain):
    """Resolve MX hosts using nslookup for direct internet delivery."""
    try:
        result = subprocess.run(
            ["nslookup", "-type=mx", domain],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except Exception:
        return [domain]

    output = "\n".join([result.stdout or "", result.stderr or ""])
    hosts = []

    for line in output.splitlines():
        match = re.search(r"mail exchanger\s*=\s*([^\s]+)", line, flags=re.IGNORECASE)
        if match:
            hosts.append(match.group(1).rstrip("."))
            continue

        match = re.search(r"MX preference\s*=\s*\d+,\s*mail exchanger\s*=\s*([^\s]+)", line, flags=re.IGNORECASE)
        if match:
            hosts.append(match.group(1).rstrip("."))

    deduped_hosts = []
    seen_hosts = set()
    for host in hosts:
        host_key = host.lower()
        if host_key not in seen_hosts:
            deduped_hosts.append(host)
            seen_hosts.add(host_key)

    return deduped_hosts or [domain]


def send_direct_internet_email(destination, recipients, message):
    """Send email directly to recipient-domain MX hosts.

    This is useful only for lightweight testing when no company SMTP relay is known yet.
    Many networks block outbound port 25 and many recipient systems reject unauthenticated
    direct delivery from non-mail-server IPs.
    """
    domains = recipient_domains(recipients)
    if not domains:
        raise ValueError("Direct internet email requires at least one recipient domain")

    if len(domains) > 1:
        raise ValueError("Direct internet email currently supports one recipient domain per message")

    port = int(destination.get("port") or 25)
    timeout_seconds = int(destination.get("timeout_seconds") or 15)
    envelope_recipients = recipients.get("to", []) + recipients.get("cc", []) + recipients.get("bcc", [])
    from_config = destination.get("from") if isinstance(destination.get("from"), dict) else {}
    envelope_sender = str(from_config.get("email") or "").strip()

    last_error = None
    for mx_host in lookup_mx_hosts(domains[0]):
        try:
            with smtplib.SMTP(mx_host, port, timeout=timeout_seconds) as server:
                server.ehlo()
                server.send_message(message, from_addr=envelope_sender, to_addrs=envelope_recipients)
            return
        except Exception as error:
            last_error = error

    raise ValueError(f"Direct internet email failed for {domains[0]}: {last_error}")


def send_email_notification(destination, recipients, subject, body):
    """Send one email through a configured destination."""
    if not destination.get("enabled", True):
        raise ValueError(f"Notification destination is disabled: {destination.get('id')}")

    message = build_email_message(destination, recipients, subject, body)
    destination_type = str(destination.get("type") or "smtp").strip().lower()

    if destination_type == "internet_mx":
        send_direct_internet_email(destination, recipients, message)
        return

    host = str(destination.get("host") or "").strip()
    if not host:
        raise ValueError("SMTP destination is missing host")

    port = int(destination.get("port") or 587)
    security = str(destination.get("security") or "starttls").strip().lower()
    timeout_seconds = int(destination.get("timeout_seconds") or 15)
    envelope_recipients = recipients.get("to", []) + recipients.get("cc", []) + recipients.get("bcc", [])
    context = smtp_ssl_context(destination)

    if security == "ssl":
        smtp_client = smtplib.SMTP_SSL(host, port, timeout=timeout_seconds, context=context)
    else:
        smtp_client = smtplib.SMTP(host, port, timeout=timeout_seconds)

    with smtp_client as server:
        server.ehlo()
        if security == "starttls":
            server.starttls(context=context)
            server.ehlo()
        elif security != "none" and security != "ssl":
            raise ValueError("SMTP destination security must be one of none, starttls, or ssl")

        auth_config = destination.get("auth") if isinstance(destination.get("auth"), dict) else {}
        auth_type = str(auth_config.get("type") or "none").strip().lower()
        if auth_type == "env":
            username_env = str(auth_config.get("username_env") or "").strip()
            password_env = str(auth_config.get("password_env") or "").strip()
            username = os.getenv(username_env, "").strip() if username_env else ""
            password = os.getenv(password_env, "") if password_env else ""
            if not username or not password:
                raise ValueError("SMTP destination requires username/password environment variables")
            server.login(username, password)
        elif auth_type not in {"none", ""}:
            raise ValueError("SMTP destination auth.type must be none or env")

        server.send_message(message, to_addrs=envelope_recipients)


def dispatch_alarm_event_notifications(event, alarm):
    """Dispatch configured notifications for one alarm lifecycle event."""
    notifications = []
    if not env_bool("ALARM_NOTIFICATIONS_ENABLED", default=False):
        event["notifications"] = [
            {
                "type": "email",
                "status": "skipped",
                "reason": "Alarm notifications are disabled by ALARM_NOTIFICATIONS_ENABLED",
            }
        ]
        return notifications

    config = load_notification_config()
    destinations = notification_destinations_by_id(config)
    channels = alarm.get("notifications", {}).get("channels", [])

    for channel in channels:
        if channel.get("type") != "email" or not channel.get("enabled", True):
            continue

        if event.get("new_state") not in (channel.get("notify_on") or []):
            continue

        destination_id = channel.get("destination_id") or os.getenv("ALARM_DEFAULT_EMAIL_DESTINATION_ID", "")
        destination = destinations.get(destination_id)
        delivery = {
            "type": "email",
            "destination_id": destination_id,
            "status": "pending",
            "created_at": datetime.now().isoformat(),
        }

        try:
            if not destination:
                raise ValueError(f"Unknown notification destination: {destination_id}")

            recipients = resolve_email_channel_recipients(channel, destination, config=config)
            event_type = str(event.get("event_type") or "state_change").lower()
            if event_type == "reminder":
                subject_prefix = "Alarm Still Active"
            elif event_type == "recovery":
                subject_prefix = "Alarm Recovered"
            elif event_type == "evaluation_error":
                subject_prefix = "Alarm Evaluation Error"
            else:
                subject_prefix = "Alarm Triggered"

            subject = (
                f"[{event.get('severity', '').upper()}] "
                f"{subject_prefix}: {event.get('alarm_name')} ({event.get('new_state')})"
            )
            body = build_alarm_email_message(event)
            send_email_notification(destination, recipients, subject, body)

            delivery.update(
                {
                    "status": "sent",
                    "to": recipients.get("to", []),
                    "cc": recipients.get("cc", []),
                    "sent_at": datetime.now().isoformat(),
                }
            )
        except Exception as error:
            delivery.update(
                {
                    "status": "failed",
                    "error": make_user_friendly_error(error, fallback="Alarm notification failed."),
                    "failed_at": datetime.now().isoformat(),
                }
            )

        notifications.append(delivery)

    event["notifications"] = notifications
    return notifications


def normalize_alarm_timespan_unit(unit):
    """Return a canonical alarm timespan/schedule unit."""
    normalized_unit = str(unit or "minute").strip().lower()

    for canonical_unit, unit_config in ALARM_TIMESPAN_UNITS.items():
        if normalized_unit in unit_config["aliases"]:
            return canonical_unit

    raise ValueError("Alarm time unit must be minutes, hours, days, weeks, or months")


def normalize_alarm_timespan(raw_timespan, default_amount=15, default_unit="minute"):
    """Return a bounded relative alarm time window."""
    raw_timespan = raw_timespan if isinstance(raw_timespan, dict) else {}
    unit = normalize_alarm_timespan_unit(raw_timespan.get("unit", default_unit))

    try:
        amount = int(raw_timespan.get("amount", default_amount))
    except (TypeError, ValueError):
        raise ValueError("Alarm time amount must be a whole number")

    max_amount = ALARM_TIMESPAN_UNITS[unit]["max"]
    return {"amount": min(max(amount, 1), max_amount), "unit": unit}


def resolve_alarm_timespan_range(timespan):
    """Resolve a relative alarm time window into exact timestamps ending now."""
    normalized_timespan = normalize_alarm_timespan(timespan)
    end = datetime.now().replace(microsecond=0)

    if normalized_timespan["unit"] == "month":
        start = (pd.Timestamp(end) - pd.DateOffset(months=normalized_timespan["amount"])).to_pydatetime()
    else:
        delta_kwargs = {f"{normalized_timespan['unit']}s": normalized_timespan["amount"]}
        start = end - timedelta(**delta_kwargs)

    return start.strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S"), normalized_timespan


def normalize_alarm_condition(raw_condition, rule_type):
    """Return a validated alarm condition block."""
    raw_condition = raw_condition if isinstance(raw_condition, dict) else {}

    operator = str(raw_condition.get("operator") or ("<=" if rule_type == "no_data" else ">")).strip()
    if operator not in ALARM_OPERATORS:
        raise ValueError("Alarm condition operator must be one of >, >=, <, <=, =, ==, or !=")

    default_threshold = 0
    try:
        threshold = float(raw_condition.get("threshold", default_threshold))
    except (TypeError, ValueError):
        raise ValueError("Alarm condition threshold must be numeric")

    try:
        for_checks = int(raw_condition.get("for_checks", raw_condition.get("checks", 1)))
    except (TypeError, ValueError):
        raise ValueError("Alarm consecutive trigger checks must be a whole number")

    try:
        recovery_checks = int(raw_condition.get("recovery_checks", 1))
    except (TypeError, ValueError):
        raise ValueError("Alarm recovery checks must be a whole number")

    return {
        "operator": operator,
        "threshold": threshold,
        "for_checks": min(max(for_checks, 1), 20),
        "recovery_checks": min(max(recovery_checks, 1), 20),
    }


def normalize_alarm_schedule(raw_schedule):
    """Return a validated alarm evaluation schedule."""
    raw_schedule = raw_schedule if isinstance(raw_schedule, dict) else {}
    every = normalize_alarm_timespan(raw_schedule.get("every"), default_amount=5, default_unit="minute")
    return {"every": every}


def normalize_alarm_status(status):
    """Map persisted/legacy alarm statuses to the simplified operational state model."""
    normalized = str(status or "").strip().lower()
    if normalized in {"alerting", "warning", "ok"}:
        return normalized
    if normalized in {"pending", "recovering"}:
        return "warning"
    return ALARM_OK_STATE


def parse_alarm_datetime(value):
    """Parse one persisted alarm timestamp into a datetime object."""
    parsed = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return None
    return parsed.to_pydatetime()


def alarm_active_duration_seconds(active_since_at, reference_at=None):
    """Return active duration in seconds for an active alarm window."""
    active_since_dt = parse_alarm_datetime(active_since_at)
    if not active_since_dt:
        return 0

    reference_dt = parse_alarm_datetime(reference_at) or datetime.now()
    return max(0, int((reference_dt - active_since_dt).total_seconds()))


def format_alarm_duration_human(duration_seconds):
    """Format a duration in seconds as a compact operator-facing label."""
    total_seconds = max(0, int(duration_seconds or 0))
    days, remainder = divmod(total_seconds, 86400)
    hours, remainder = divmod(remainder, 3600)
    minutes, _seconds = divmod(remainder, 60)

    if days > 0:
        return f"{days}d {hours}h {minutes}m"
    if hours > 0:
        return f"{hours}h {minutes}m"
    return f"{minutes}m"


def next_alarm_reminder_due_at(active_since_at, reminder_index):
    """Return next reminder timestamp for an active alarm, if any."""
    active_since_dt = parse_alarm_datetime(active_since_at)
    if not active_since_dt:
        return None

    reminder_index = max(0, int(reminder_index or 0))
    if reminder_index >= len(ALARM_REMINDER_SCHEDULE_MINUTES):
        return None

    reminder_due = active_since_dt + timedelta(minutes=int(ALARM_REMINDER_SCHEDULE_MINUTES[reminder_index]))
    return reminder_due.isoformat()


def normalize_alarm_config(config, existing_id=None):
    """Return a normalized alarm rule config suitable for persistence."""
    if not isinstance(config, dict):
        raise ValueError("Alarm config must be a JSON object")

    alarm_id = existing_id or config.get("id") or f"alarm-{uuid.uuid4().hex[:12]}"
    rule_type = str(config.get("rule_type") or config.get("type") or "threshold_count").strip().lower()
    if rule_type not in ALARM_RULE_TYPES:
        raise ValueError(f"Unsupported alarm rule type: {rule_type}")

    source = str(config.get("source") or "").strip()
    sync_dremio_advanced_sources()
    supported_sources = set(DremioClient.REPORT_SOURCE_CONFIG) | set(get_advanced_sources_map())
    if source not in supported_sources:
        raise ValueError(f"Unsupported alarm source: {source}")

    search = str(config.get("search") or "").strip()
    validate_widget_backend_filter(search)
    register_filter_history(source, search)

    severity = str(config.get("severity") or "warning").strip().lower()
    if severity not in ALARM_SEVERITIES:
        raise ValueError("Alarm severity must be info, warning, or critical")

    group_by = config.get("group_by") or config.get("dimension") or []
    if isinstance(group_by, str):
        group_by = [group_by] if group_by.strip() else []
    if not isinstance(group_by, list):
        group_by = []
    group_by = [str(column).strip() for column in group_by if str(column).strip()][:3]

    freshness = config.get("freshness") if isinstance(config.get("freshness"), dict) else {}
    try:
        max_age_minutes = int(config.get("max_age_minutes", freshness.get("max_age_minutes", 30)))
    except (TypeError, ValueError):
        raise ValueError("Freshness max age must be a whole number of minutes")

    now_iso = datetime.now().isoformat()
    existing_state = config.get("state") if isinstance(config.get("state"), dict) else {}

    normalized_status = normalize_alarm_status(existing_state.get("status", ALARM_OK_STATE))
    active_since_at = existing_state.get("active_since_at")
    if normalized_status in ALARM_ACTIVE_STATES and not active_since_at:
        active_since_at = existing_state.get("last_triggered_at") or existing_state.get("last_evaluated_at")

    active_duration_seconds = alarm_active_duration_seconds(active_since_at) if normalized_status in ALARM_ACTIVE_STATES else 0
    reminder_index = int(existing_state.get("next_reminder_index", 0) or 0)

    resolved_source_timestamp_column = get_dremio_client()._report_source(source).get("timestamp_column", "")
    alarm = {
        "id": alarm_id,
        "name": str(config.get("name") or "Untitled alarm").strip()[:120] or "Untitled alarm",
        "description": str(config.get("description") or "").strip()[:500],
        "enabled": bool(config.get("enabled", True)),
        "severity": severity,
        "rule_type": rule_type,
        "source": source,
        "search": search,
        "time_window": normalize_alarm_timespan(config.get("time_window") or config.get("timespan")),
        "condition": normalize_alarm_condition(config.get("condition"), rule_type),
        "repeat_notifications_without_status_change": bool(
            config.get("repeat_notifications_without_status_change", False)
        ),
        "schedule": normalize_alarm_schedule(config.get("schedule")),
        "group_by": group_by,
        "freshness": {
            "timestamp_column": str(freshness.get("timestamp_column") or "").strip() or resolved_source_timestamp_column,
            "max_age_minutes": min(max(max_age_minutes, 1), 10080),
        },
        "notifications": normalize_alarm_notifications(config.get("notifications")),
        "state": {
            "status": normalized_status,
            "last_value": existing_state.get("last_value"),
            "last_group": existing_state.get("last_group"),
            "last_message": existing_state.get("last_message", ""),
            "last_evaluated_at": existing_state.get("last_evaluated_at"),
            "last_triggered_at": existing_state.get("last_triggered_at"),
            "active_since_at": active_since_at,
            "active_duration_seconds": int(existing_state.get("active_duration_seconds", active_duration_seconds) or 0),
            "last_active_duration_seconds": int(existing_state.get("last_active_duration_seconds", 0) or 0),
            "last_recovered_at": existing_state.get("last_recovered_at"),
            "next_reminder_index": max(0, reminder_index),
            "next_reminder_due_at": existing_state.get("next_reminder_due_at")
            or next_alarm_reminder_due_at(active_since_at, reminder_index),
            "reminder_schedule_minutes": list(ALARM_REMINDER_SCHEDULE_MINUTES),
            "last_notification_event_type": existing_state.get("last_notification_event_type"),
            "last_notification_at": existing_state.get("last_notification_at"),
            "consecutive_failures": int(existing_state.get("consecutive_failures", 0) or 0),
            "consecutive_recoveries": int(existing_state.get("consecutive_recoveries", 0) or 0),
            "error": existing_state.get("error", ""),
            "last_error_at": existing_state.get("last_error_at"),
        },
        "updated_at": now_iso,
    }

    alarm["created_at"] = config.get("created_at") or now_iso
    return alarm


def compare_alarm_value(value, operator, threshold):
    """Compare a numeric alarm value to a threshold."""
    numeric_value = float(value or 0)
    numeric_threshold = float(threshold or 0)

    if operator == ">":
        return numeric_value > numeric_threshold
    if operator == ">=":
        return numeric_value >= numeric_threshold
    if operator == "<":
        return numeric_value < numeric_threshold
    if operator == "<=":
        return numeric_value <= numeric_threshold
    if operator in {"=", "=="}:
        return numeric_value == numeric_threshold
    if operator == "!=":
        return numeric_value != numeric_threshold

    return False


def alarm_schedule_due(alarm):
    """Return whether an enabled alarm is due for scheduled evaluation."""
    if not alarm.get("enabled", True):
        return False

    last_evaluated_at = pd.to_datetime(alarm.get("state", {}).get("last_evaluated_at"), errors="coerce")
    if pd.isna(last_evaluated_at):
        return True

    every = normalize_alarm_schedule(alarm.get("schedule")).get("every", {})
    if every.get("unit") == "month":
        next_due = pd.Timestamp(last_evaluated_at) + pd.DateOffset(months=every.get("amount", 1))
    else:
        next_due = pd.Timestamp(last_evaluated_at) + timedelta(**{f"{every.get('unit', 'minute')}s": every.get("amount", 5)})

    return pd.Timestamp(datetime.now()) >= next_due


def evaluate_threshold_alarm(client, alarm, start_date, end_date):
    """Evaluate a count-threshold style alarm."""
    report_df = client.get_report_data(
        source_key=alarm.get("source"),
        start_date=start_date,
        end_date=end_date,
        report_type="metric",
        measure={"type": "count", "column": "*"},
        search=alarm.get("search") or None,
        limit=1,
    )
    value = 0 if report_df.empty else float(report_df.iloc[0].get("value", 0) or 0)
    condition = alarm.get("condition", {})
    triggered = compare_alarm_value(value, condition.get("operator"), condition.get("threshold"))

    return {
        "value": value,
        "triggered": triggered,
        "message": f'{alarm.get("name")} evaluated to {int(value) if value.is_integer() else value}.',
        "group": None,
    }


def evaluate_no_data_alarm(client, alarm, start_date, end_date):
    """Evaluate a no-data alarm by checking row count in the time window."""
    report_df = client.get_report_data(
        source_key=alarm.get("source"),
        start_date=start_date,
        end_date=end_date,
        report_type="metric",
        measure={"type": "count", "column": "*"},
        search=alarm.get("search") or None,
        limit=1,
    )
    value = 0 if report_df.empty else float(report_df.iloc[0].get("value", 0) or 0)
    triggered = value <= float(alarm.get("condition", {}).get("threshold", 0) or 0)

    return {
        "value": value,
        "triggered": triggered,
        "message": f'{alarm.get("name")} found {int(value) if value.is_integer() else value} matching rows.',
        "group": None,
    }


def evaluate_grouped_threshold_alarm(client, alarm, start_date, end_date):
    """Evaluate a grouped threshold alarm and return the highest breaching group."""
    group_by = alarm.get("group_by") or []
    if not group_by:
        raise ValueError("Grouped threshold alarms require at least one group-by field")

    report_df = client.get_report_data(
        source_key=alarm.get("source"),
        start_date=start_date,
        end_date=end_date,
        report_type="bar",
        dimension=group_by[0],
        measure={"type": "count", "column": "*"},
        search=alarm.get("search") or None,
        sort={"column": "value", "direction": "desc"},
        limit=1000,
    )

    condition = alarm.get("condition", {})
    top_value = 0.0
    top_group = None
    triggered = False

    for _, row in report_df.iterrows():
        value = float(row.get("value", 0) or 0)
        if value >= top_value:
            top_value = value
            top_group = row.get("dimension")

        if compare_alarm_value(value, condition.get("operator"), condition.get("threshold")):
            triggered = True
            top_value = value
            top_group = row.get("dimension")
            break

    group_label = "(blank)" if top_group in {None, ""} else str(top_group)
    return {
        "value": top_value,
        "triggered": triggered,
        "message": f'{alarm.get("name")} top group {group_label} evaluated to {int(top_value) if top_value.is_integer() else top_value}.',
        "group": group_label,
    }


def evaluate_freshness_alarm(client, alarm):
    """Evaluate whether a source has become stale based on its latest timestamp."""
    source = client._report_source(alarm.get("source"))
    timestamp_column = alarm.get("freshness", {}).get("timestamp_column") or source["timestamp_column"]
    client._validate_report_columns([timestamp_column], client._report_source_columns(source), "Freshness timestamp field")
    client._validate_report_columns(client._search_field_names(alarm.get("search")), client._report_source_columns(source), "Backend filter field")

    search_clause = client._search_filter_clause(alarm.get("search") or None)
    table_sql = client._report_source_table_sql(source)
    timestamp_sql = client._report_column_sql(timestamp_column)
    query = f"""
        SELECT MAX({timestamp_sql}) AS "latest_ts"
        FROM {table_sql}
        WHERE 1 = 1
        {search_clause}
    """
    result = client.execute_query(query)
    latest_ts = None if result.empty else result.iloc[0].get("latest_ts")
    parsed_latest = pd.to_datetime(latest_ts, errors="coerce")

    if pd.isna(parsed_latest):
        return {
            "value": None,
            "triggered": True,
            "message": f'{alarm.get("name")} has no timestamp data for freshness evaluation.',
            "group": None,
        }

    age_minutes = max(0.0, (datetime.now() - parsed_latest.to_pydatetime()).total_seconds() / 60.0)
    max_age_minutes = float(alarm.get("freshness", {}).get("max_age_minutes", 30) or 30)

    return {
        "value": age_minutes,
        "triggered": age_minutes > max_age_minutes,
        "message": f'{alarm.get("name")} latest {timestamp_column} is {round(age_minutes, 1)} minutes old.',
        "group": str(latest_ts),
    }


def build_alarm_lifecycle_event(
    alarm,
    previous_status,
    next_status,
    result,
    now_iso,
    start_date=None,
    end_date=None,
    event_type="state_change",
    message=None,
    active_since_at=None,
    active_duration_seconds=0,
):
    """Build one alarm lifecycle event with transition and duration context."""
    transition = f"{previous_status} -> {next_status}"
    event = {
        "id": f"event-{uuid.uuid4().hex[:12]}",
        "alarm_id": alarm["id"],
        "alarm_name": alarm["name"],
        "severity": alarm["severity"],
        "event_type": event_type,
        "previous_state": previous_status,
        "new_state": next_status,
        "transition": transition,
        "value": result.get("value") if isinstance(result, dict) else None,
        "group": result.get("group") if isinstance(result, dict) else None,
        "message": message if message is not None else (result.get("message", "") if isinstance(result, dict) else ""),
        "evaluated_window": {"start_date": start_date, "end_date": end_date} if start_date and end_date else None,
        "active_since_at": active_since_at,
        "active_duration_seconds": int(active_duration_seconds or 0),
        "active_duration_human": format_alarm_duration_human(active_duration_seconds),
        "last_evaluated_at": now_iso,
        "created_at": now_iso,
    }
    return event


def evaluate_alarm_rule(alarm):
    """Evaluate one alarm rule and return the updated alarm plus optional event."""
    normalized_alarm = normalize_alarm_config(alarm, existing_id=alarm.get("id"))
    previous_state = dict(normalized_alarm.get("state", {}))
    previous_status = normalize_alarm_status(previous_state.get("status", ALARM_OK_STATE))
    now_iso = datetime.now().isoformat()
    now_dt = parse_alarm_datetime(now_iso) or datetime.now()
    start_date, end_date, resolved_window = resolve_alarm_timespan_range(normalized_alarm.get("time_window"))
    client = get_dremio_client()

    try:
        if normalized_alarm["rule_type"] == "freshness":
            result = evaluate_freshness_alarm(client, normalized_alarm)
        elif normalized_alarm["rule_type"] == "no_data":
            result = evaluate_no_data_alarm(client, normalized_alarm, start_date, end_date)
        elif normalized_alarm["rule_type"] == "grouped_threshold_count":
            result = evaluate_grouped_threshold_alarm(client, normalized_alarm, start_date, end_date)
        else:
            result = evaluate_threshold_alarm(client, normalized_alarm, start_date, end_date)

        condition = normalized_alarm.get("condition", {})
        for_checks = max(1, int(condition.get("for_checks", 1) or 1))
        recovery_checks = max(1, int(condition.get("recovery_checks", 1) or 1))

        if result["triggered"]:
            consecutive_failures = int(previous_state.get("consecutive_failures", 0) or 0) + 1
            consecutive_recoveries = 0
            next_status = "alerting" if consecutive_failures >= for_checks else "warning"
        else:
            consecutive_failures = 0
            consecutive_recoveries = int(previous_state.get("consecutive_recoveries", 0) or 0) + 1
            if previous_status in ALARM_ACTIVE_STATES and consecutive_recoveries < recovery_checks:
                next_status = "warning"
            else:
                next_status = ALARM_OK_STATE

        previous_active_since_at = previous_state.get("active_since_at")
        previous_active_duration_seconds = alarm_active_duration_seconds(previous_active_since_at, reference_at=now_iso)

        active_since_at = previous_active_since_at
        if next_status in ALARM_ACTIVE_STATES and not active_since_at:
            active_since_at = now_iso

        active_duration_seconds = (
            alarm_active_duration_seconds(active_since_at, reference_at=now_iso)
            if next_status in ALARM_ACTIVE_STATES
            else 0
        )

        # Reminder notifications are always managed automatically for long-running ALERTING states.
        next_reminder_index = int(previous_state.get("next_reminder_index", 0) or 0)
        next_reminder_due_at = previous_state.get("next_reminder_due_at")
        if next_status == "alerting":
            if previous_status != "alerting":
                next_reminder_index = 0
                next_reminder_due_at = next_alarm_reminder_due_at(active_since_at, next_reminder_index)
            elif not next_reminder_due_at:
                next_reminder_due_at = next_alarm_reminder_due_at(active_since_at, next_reminder_index)
        else:
            next_reminder_index = 0
            next_reminder_due_at = None

        last_triggered_at = previous_state.get("last_triggered_at")
        if next_status in ALARM_ACTIVE_STATES and previous_status not in ALARM_ACTIVE_STATES:
            last_triggered_at = now_iso

        last_active_duration_seconds = int(previous_state.get("last_active_duration_seconds", 0) or 0)
        last_recovered_at = previous_state.get("last_recovered_at")
        if previous_status in ALARM_ACTIVE_STATES and next_status == ALARM_OK_STATE:
            last_active_duration_seconds = previous_active_duration_seconds
            last_recovered_at = now_iso
            active_since_at = None
            active_duration_seconds = 0

        normalized_alarm["time_window"] = resolved_window
        normalized_alarm["state"] = {
            **previous_state,
            "status": next_status,
            "last_value": result.get("value"),
            "last_group": result.get("group"),
            "last_message": result.get("message", ""),
            "last_evaluated_at": now_iso,
            "last_triggered_at": last_triggered_at,
            "active_since_at": active_since_at,
            "active_duration_seconds": int(active_duration_seconds),
            "last_active_duration_seconds": int(last_active_duration_seconds),
            "last_recovered_at": last_recovered_at,
            "next_reminder_index": int(next_reminder_index),
            "next_reminder_due_at": next_reminder_due_at,
            "reminder_schedule_minutes": list(ALARM_REMINDER_SCHEDULE_MINUTES),
            "consecutive_failures": consecutive_failures,
            "consecutive_recoveries": consecutive_recoveries,
            "error": "",
        }

        primary_event = None
        events_to_emit = []

        if next_status != previous_status:
            transition_event_type = "state_change"
            if previous_status in ALARM_ACTIVE_STATES and next_status == ALARM_OK_STATE:
                transition_event_type = "recovery"

            primary_event = build_alarm_lifecycle_event(
                normalized_alarm,
                previous_status,
                next_status,
                result,
                now_iso,
                start_date=start_date,
                end_date=end_date,
                event_type=transition_event_type,
                active_since_at=previous_active_since_at if transition_event_type == "recovery" else active_since_at,
                active_duration_seconds=(
                    previous_active_duration_seconds
                    if transition_event_type == "recovery"
                    else active_duration_seconds
                ),
            )
            events_to_emit.append(primary_event)
            normalized_alarm["state"]["last_notification_event_type"] = transition_event_type
            normalized_alarm["state"]["last_notification_at"] = now_iso
        elif next_status == "alerting":
            repeat_notifications_enabled = bool(
                normalized_alarm.get("repeat_notifications_without_status_change", False)
            )

            if repeat_notifications_enabled:
                reminder_event = build_alarm_lifecycle_event(
                    normalized_alarm,
                    previous_status,
                    next_status,
                    result,
                    now_iso,
                    start_date=start_date,
                    end_date=end_date,
                    event_type="reminder",
                    message=f"{normalized_alarm.get('name')} remains {next_status}.",
                    active_since_at=active_since_at,
                    active_duration_seconds=active_duration_seconds,
                )
                events_to_emit.append(reminder_event)
                normalized_alarm["state"]["last_notification_event_type"] = "reminder"
                normalized_alarm["state"]["last_notification_at"] = now_iso

        for event in events_to_emit:
            dispatch_alarm_event_notifications(event, normalized_alarm)
            append_alarm_event(event)

        if primary_event is None and events_to_emit:
            primary_event = events_to_emit[-1]

        return normalized_alarm, primary_event

    except Exception as error:
        normalized_alarm["state"] = {
            **previous_state,
            "status": previous_status,
            "last_evaluated_at": now_iso,
            "error": make_user_friendly_error(error, fallback="Alarm evaluation failed."),
            "last_error_at": now_iso,
        }

        event = build_alarm_lifecycle_event(
            normalized_alarm,
            previous_status,
            previous_status,
            {"value": None, "group": None, "message": normalized_alarm["state"]["error"]},
            now_iso,
            event_type="evaluation_error",
            message=normalized_alarm["state"]["error"],
            active_since_at=previous_state.get("active_since_at"),
            active_duration_seconds=alarm_active_duration_seconds(previous_state.get("active_since_at"), reference_at=now_iso),
        )
        dispatch_alarm_event_notifications(event, normalized_alarm)
        append_alarm_event(event)
        return normalized_alarm, event


def evaluate_due_alarms_once(trigger="manual"):
    """Evaluate all enabled alarms whose schedules are currently due."""
    started_at = datetime.now().isoformat()

    with alarm_scheduler_cycle_lock:
        alarms = load_saved_alarms()
        updated_alarms = []
        evaluated = []

        for alarm in alarms:
            if alarm_schedule_due(alarm):
                updated_alarm, event = evaluate_alarm_rule(alarm)
                updated_alarms.append(updated_alarm)
                evaluated.append({"alarm": updated_alarm, "event": event})
            else:
                updated_alarms.append(alarm)

        save_alarms(updated_alarms)

    completed_at = datetime.now().isoformat()
    alarm_scheduler_last_run.update(
        {
            "trigger": trigger,
            "started_at": started_at,
            "completed_at": completed_at,
            "evaluated_count": len(evaluated),
            "error": "",
        }
    )

    return {
        "evaluated_count": len(evaluated),
        "evaluated": evaluated,
        "alarms": updated_alarms,
    }


def _alarm_scheduler_loop():
    """Background loop that periodically evaluates due alarms."""
    app.logger.info(
        "Alarm scheduler thread started (interval=%ss, enabled=%s)",
        ALARM_SCHEDULER_INTERVAL_SECONDS,
        ALARM_SCHEDULER_ENABLED,
    )

    while not alarm_scheduler_stop_event.is_set():
        try:
            evaluate_due_alarms_once(trigger="background")
        except Exception as error:
            alarm_scheduler_last_run.update(
                {
                    "trigger": "background",
                    "started_at": alarm_scheduler_last_run.get("started_at") or datetime.now().isoformat(),
                    "completed_at": datetime.now().isoformat(),
                    "evaluated_count": 0,
                    "error": make_user_friendly_error(error, fallback="Background alarm evaluation failed."),
                }
            )
            app.logger.exception("Background alarm evaluation failed.")

        if alarm_scheduler_stop_event.wait(ALARM_SCHEDULER_INTERVAL_SECONDS):
            break

    app.logger.info("Alarm scheduler thread stopped.")


def ensure_alarm_scheduler_running():
    """Start the background alarm scheduler thread once per process."""
    global alarm_scheduler_thread

    if not ALARM_SCHEDULER_ENABLED:
        return False

    with alarm_scheduler_thread_lock:
        if alarm_scheduler_thread and alarm_scheduler_thread.is_alive():
            return True

        alarm_scheduler_stop_event.clear()
        alarm_scheduler_thread = threading.Thread(
            target=_alarm_scheduler_loop,
            name="alarm-scheduler",
            daemon=True,
        )
        alarm_scheduler_thread.start()
        return True


def make_user_friendly_error(error, fallback="The request could not be completed.", operation="widget_query"):
    """Return a concise, user-facing error without exposing raw Dremio SQL/parser output."""
    message = str(error or "").strip()
    if not message:
        return fallback

    lower_message = message.lower()

    if "direct internet email failed" in lower_message:
        if (
            "mail received as unauthenticated" in lower_message
            or "recipient domain configured in a hosted tenant" in lower_message
            or "tenant which has no mail-enabled subscriptions" in lower_message
        ):
            return (
                "Direct internet delivery was rejected by the recipient mail system because the message was unauthenticated. "
                "Use a configured SMTP relay/server for this destination instead of Direct internet MX delivery."
            )

        if "network is unreachable" in lower_message or "timed out" in lower_message or "connection refused" in lower_message:
            return (
                "Direct internet delivery could not connect to the recipient mail exchanger. "
                "Many networks block outbound mail delivery on port 25. Use an SMTP relay/server instead."
            )

        return (
            "Direct internet delivery failed. Many recipient systems reject unauthenticated direct mail. "
            "Use an SMTP relay/server destination for reliable test emails and alarm notifications."
        )

    if isinstance(error, ValueError):
        return message

    if operation == "drilldown" and "widget query" in lower_message:
        if re.search(r"column|field|identifier|not found|unknown", lower_message):
            return (
                "Dremio could not load drill-down rows because one or more drill-down fields were not valid "
                "for this source. Update the widget fields/filter and retry drill-down."
            )

        return (
            "Dremio could not load additional drill-down rows for the selected period. "
            "Already loaded rows remain visible."
        )

    if "dremio_host is not configured" in lower_message:
        return "The Dremio connection is not configured. Check the DREMIO_HOST setting and try again."

    if "timed out" in lower_message or "did not complete within" in lower_message:
        return "The data query took too long to finish. Try a shorter timespan, a smaller limit, or a more specific backend filter."

    if "requires a specific column" in lower_message:
        return message

    if "unsupported report" in lower_message or "unsupported widget" in lower_message:
        return message

    if (
        "dremio query job" in lower_message
        or "encountered" in lower_message
        or "sql" in lower_message
        or "parse" in lower_message
        or "error processing results" in lower_message
        or "error executing query" in lower_message
    ):
        if operation == "drilldown":
            if re.search(r"column|field|identifier|not found|unknown", lower_message):
                return (
                    "Dremio could not load drill-down rows because one or more drill-down fields were not valid "
                    "for this source. Update the widget fields/filter and retry drill-down."
                )

            return (
                "Dremio could not load additional drill-down rows for the selected period. "
                "Already loaded rows remain visible."
            )

        if re.search(r"column|field|identifier|not found|unknown", lower_message):
            return (
                "Dremio could not run this widget query because one of the selected fields or filter fields was not valid "
                "for the selected data source. Choose fields from the dropdowns and check the backend filter field names."
            )

        return (
            "Dremio could not run this widget query. Check the selected fields and backend filter syntax, then try again. "
            'Example filter: status = "FAILED" AND sender_trading_partner_name ~ "acme".'
        )

    return message[:500]


def _clean_filter_value_token(token):
    """Normalize a captured filter value token to plain text."""
    token = str(token or "").strip()
    if not token:
        return ""

    if (token.startswith('"') and token.endswith('"')) or (token.startswith("'") and token.endswith("'")):
        token = token[1:-1]
        token = token.replace(r"\'", "'").replace(r"\"", '"').replace("\\\\", "\\")

    return token.strip()


def register_filter_history(source, search):
    """Track recent filter expressions and value frequencies per source/column."""
    source = str(source or "").strip()
    search = str(search or "").strip()
    if not source or not search:
        return

    with filter_history_lock:
        source_history = filter_history_by_source.setdefault(
            source,
            {
                "expressions": [],
                "column_values": {},
            },
        )

        expressions = source_history["expressions"]
        if search in expressions:
            expressions.remove(search)
        expressions.append(search)
        if len(expressions) > FILTER_HISTORY_LIMIT:
            source_history["expressions"] = expressions[-FILTER_HISTORY_LIMIT:]

        column_values = source_history["column_values"]
        for match in FILTER_VALUE_MATCH_RE.finditer(search):
            column_name = str(match.group("column") or "").strip()
            if not column_name:
                continue

            if match.group("value"):
                values = [_clean_filter_value_token(match.group("value"))]
            else:
                values = [
                    _clean_filter_value_token(token)
                    for token in str(match.group("in_values") or "").split(",")
                ]

            values = [value for value in values if value][:30]
            if not values:
                continue

            value_counter = Counter(column_values.get(column_name, {}))
            for value in values:
                value_counter[value] += 1

            if len(value_counter) > FILTER_HISTORY_VALUE_LIMIT_PER_COLUMN:
                value_counter = Counter(dict(value_counter.most_common(FILTER_HISTORY_VALUE_LIMIT_PER_COLUMN)))

            column_values[column_name] = dict(value_counter)


def filter_history_expression_examples(source, partial=None, limit=5):
    """Return recent filter expressions for a source, optionally filtered by text."""
    source = str(source or "").strip()
    partial = str(partial or "").strip().lower()
    if not source:
        return []

    with filter_history_lock:
        source_history = filter_history_by_source.get(source) or {}
        expressions = list(source_history.get("expressions") or [])

    if partial:
        expressions = [expression for expression in expressions if partial in expression.lower()]

    return list(reversed(expressions))[:max(1, int(limit or 5))]


def filter_history_value_suggestions(source, column, partial=None, limit=20):
    """Return value suggestions from previously used filters."""
    source = str(source or "").strip()
    column = str(column or "").strip()
    partial = str(partial or "").strip().lower()
    if not source or not column:
        return []

    with filter_history_lock:
        source_history = filter_history_by_source.get(source) or {}
        value_counter = Counter((source_history.get("column_values") or {}).get(column) or {})

    suggestions = []
    for value, frequency in value_counter.most_common():
        if partial and partial not in str(value).lower():
            continue
        suggestions.append(
            {
                "value": str(value),
                "frequency": int(frequency or 0),
                "origin": "history",
            }
        )
        if len(suggestions) >= max(1, int(limit or 20)):
            break

    return suggestions


def merge_filter_value_suggestions(*suggestion_lists, limit=20):
    """Merge suggestion lists by value while preserving highest frequency/origin metadata."""
    merged = {}
    for suggestion_list in suggestion_lists:
        for suggestion in suggestion_list or []:
            value = str((suggestion or {}).get("value") or "").strip()
            if not value:
                continue

            frequency = int((suggestion or {}).get("frequency") or 0)
            origin = str((suggestion or {}).get("origin") or "").strip()
            existing = merged.get(value)

            if not existing:
                merged[value] = {"value": value, "frequency": frequency, "origin": origin}
                continue

            existing["frequency"] = max(existing.get("frequency", 0), frequency)
            if origin:
                existing_origin_tokens = set(filter(None, str(existing.get("origin") or "").split(",")))
                for token in origin.split(","):
                    token = token.strip()
                    if token:
                        existing_origin_tokens.add(token)
                existing["origin"] = ",".join(sorted(existing_origin_tokens))

    sorted_suggestions = sorted(
        merged.values(),
        key=lambda suggestion: (-int(suggestion.get("frequency") or 0), str(suggestion.get("value") or "").lower()),
    )
    return sorted_suggestions[:max(1, int(limit or 20))]


def validate_widget_backend_filter(search):
    """Validate the dashboard backend-filter syntax without executing a query."""
    if not search:
        return

    # Reuse the same parser that later builds the controlled SQL WHERE clause.
    DremioClient()._search_filter_clause(search)


def normalize_trend_series(source, config, fallback_search):
    """Return normalized trend-series definitions with backward compatibility."""
    raw_series = config.get("trend_series")
    if not isinstance(raw_series, list) or not raw_series:
        raw_series = config.get("series")
    if not isinstance(raw_series, list):
        raw_series = []

    normalized = []
    for index, item in enumerate(raw_series):
        if not isinstance(item, dict):
            continue

        series_search = str(item.get("search") or "").strip()
        if not series_search:
            continue

        validate_widget_backend_filter(series_search)
        register_filter_history(source, series_search)

        series_name = str(item.get("name") or item.get("display_name") or f"Series {index + 1}").strip()
        if not series_name:
            series_name = f"Series {index + 1}"

        normalized.append(
            {
                "id": str(item.get("id") or f"series-{index + 1}").strip() or f"series-{index + 1}",
                "name": series_name[:80],
                "search": series_search,
                "color": str(item.get("color") or "").strip()[:20] or None,
            }
        )

    if not normalized:
        fallback_name = str(config.get("title") or "Series 1").strip()[:80] or "Series 1"
        normalized = [
            {
                "id": "series-1",
                "name": fallback_name,
                "search": str(fallback_search or "").strip(),
                "color": None,
            }
        ]

    return normalized


def normalize_widget_config(config, existing_id=None):
    """Return a normalised custom widget config suitable for persistence."""
    if not isinstance(config, dict):
        raise ValueError("Widget config must be a JSON object")

    widget_id = existing_id or config.get("id") or f"widget-{uuid.uuid4().hex[:12]}"
    widget_type = str(config.get("type") or "table").strip().lower()

    if widget_type not in DremioClient.REPORT_TYPES:
        raise ValueError(f"Unsupported widget type: {widget_type}")

    source = config.get("source")
    sync_dremio_advanced_sources()
    supported_sources = set(DremioClient.REPORT_SOURCE_CONFIG) | set(get_advanced_sources_map())
    if source not in supported_sources:
        raise ValueError(f"Unsupported widget source: {source}")

    resolved_start, resolved_end, timespan = resolve_widget_timespan_range(config)

    title = str(config.get("title") or "Untitled widget").strip()[:120] or "Untitled widget"
    description = str(config.get("description") or "").strip()[:500]
    bucket_limit_enabled = False
    bucket_limit = None

    if widget_type in {"line", "trend"}:
        bucket_limit_enabled = bool(config.get("bucket_limit_enabled", config.get("limit_time_buckets", False)))
        raw_bucket_limit = config.get(
            "bucket_limit",
            config.get("max_time_buckets", config.get("limit")),
        )

        if bucket_limit_enabled:
            try:
                bucket_limit = int(raw_bucket_limit)
            except (TypeError, ValueError):
                raise ValueError("Maximum time buckets must be a whole number when bucket limiting is enabled")

            if bucket_limit < 1:
                raise ValueError("Maximum time buckets must be greater than zero when bucket limiting is enabled")

        limit = bucket_limit
    else:
        raw_limit = config.get("limit", 200)
        try:
            limit = min(max(int(raw_limit), 1), 1000)
        except (TypeError, ValueError):
            limit = 200

    columns = config.get("columns") or []
    if isinstance(columns, str):
        columns = [column.strip() for column in columns.split(",") if column.strip()]
    if not isinstance(columns, list):
        columns = []
    columns = [str(column).strip() for column in columns if str(column).strip()]

    layout = config.get("layout") or {}
    if not isinstance(layout, dict):
        layout = {}

    col_span = get_widget_col_span({**config, "layout": layout})
    row_span = get_widget_row_span({**config, "layout": layout})

    row_break_before = bool(layout.get("row_break_before", config.get("row_break_before", False)))

    try:
        col_start = int(layout.get("col_start", layout.get("colStart", config.get("col_start", 0))))
    except (TypeError, ValueError):
        col_start = 0

    try:
        row_start = int(layout.get("row_start", layout.get("rowStart", config.get("row_start", 0))))
    except (TypeError, ValueError):
        row_start = 0

    has_explicit_placement = (
        col_start >= 1
        and row_start >= 1
        and col_start + col_span - 1 <= 12
    )

    try:
        order = int(config.get("order", 0))
    except (TypeError, ValueError):
        order = 0

    dashboard_tab_id = str(config.get("dashboard_tab_id") or "dashboard-1").strip()[:80] or "dashboard-1"

    search = str(config.get("search") or "").strip()
    validate_widget_backend_filter(search)
    register_filter_history(source, search)

    trend_display_mode = str(config.get("trend_display_mode") or config.get("display_mode") or "standard").strip().lower()
    if trend_display_mode not in {"standard", "stacked", "stacked_100"}:
        raise ValueError("Trend display mode must be standard, stacked, or stacked_100")

    trend_visualization = str(config.get("trend_visualization") or "line").strip().lower()
    if trend_visualization not in {"line", "bar"}:
        trend_visualization = "line"

    trend_series = normalize_trend_series(source, config, search) if widget_type in {"line", "trend"} else []

    widget = {
        "id": widget_id,
        "title": title,
        "description": description,
        "type": widget_type,
        "dashboard_tab_id": dashboard_tab_id,
        "source": source,
        "timespan": timespan,
        "start_date": resolved_start,
        "end_date": resolved_end,
        "dimension": config.get("dimension") or None,
        "measure": config.get("measure") or {"type": "count", "column": "*"},
        "search": search,
        "time_grain": config.get("time_grain") or "day",
        "columns": columns,
        "sort": config.get("sort") or {},
        "limit": limit,
        "bucket_limit_enabled": bucket_limit_enabled,
        "bucket_limit": bucket_limit,
        "trend_display_mode": trend_display_mode if widget_type in {"line", "trend"} else "standard",
        "trend_visualization": trend_visualization if widget_type in {"line", "trend"} else "line",
        "trend_series": trend_series if widget_type in {"line", "trend"} else [],
        "layout": {
            "col_span": col_span,
            "row_span": row_span,
            "row_break_before": row_break_before,
            **({"col_start": col_start, "row_start": row_start} if has_explicit_placement else {}),
        },
        "order": order,
        "updated_at": datetime.now().isoformat(),
    }

    if "created_at" in config:
        widget["created_at"] = config["created_at"]
    else:
        widget["created_at"] = widget["updated_at"]

    return widget


def normalize_request_args():
    """Read and validate shared date-range request arguments."""
    default_start, default_end = default_date_range()

    start_date = request.args.get("start_date") or default_start
    end_date = request.args.get("end_date") or default_end

    parsed_start = pd.to_datetime(start_date, errors="coerce")
    parsed_end = pd.to_datetime(end_date, errors="coerce")

    if pd.isna(parsed_start) or pd.isna(parsed_end):
        raise ValueError("start_date and end_date must be valid dates in YYYY-MM-DD format")

    if parsed_end < parsed_start:
        raise ValueError("end_date must be on or after start_date")

    return parsed_start.strftime("%Y-%m-%d"), parsed_end.strftime("%Y-%m-%d")


def json_safe_value(value):
    """Convert pandas/numpy/datetime values into JSON-safe Python values."""
    if isinstance(value, dict):
        return {key: json_safe_value(item) for key, item in value.items()}

    if isinstance(value, (list, tuple)):
        return [json_safe_value(item) for item in value]

    if isinstance(value, (pd.Timestamp, datetime)):
        return value.isoformat()

    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    if hasattr(value, "item"):
        try:
            return value.item()
        except ValueError:
            pass

    return value


def dataframe_to_payload(df):
    """Convert a DataFrame into columns and JSON-safe row dictionaries."""
    if df.empty:
        return {"columns": [], "records": []}

    safe_df = df.where(pd.notnull(df), None)
    records = []

    for row in safe_df.to_dict("records"):
        records.append({column: json_safe_value(value) for column, value in row.items()})

    return {
        "columns": list(safe_df.columns),
        "records": records,
    }


def parse_positive_int_arg(name, default, minimum=1, maximum=1000):
    """Read a bounded positive integer query-string argument."""
    raw_value = request.args.get(name, default)

    try:
        value = int(raw_value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a valid integer")

    return min(max(value, minimum), maximum)


def parse_non_negative_int_arg(name, default=0):
    """Read a non-negative integer query-string argument."""
    raw_value = request.args.get(name, default)

    try:
        value = int(raw_value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a valid integer")

    return max(0, value)


def parse_bool_arg(name, default=False):
    """Read a flexible boolean query-string argument."""
    raw_value = request.args.get(name)
    if raw_value is None:
        return default

    return str(raw_value).strip().lower() in {"1", "true", "yes", "y", "on"}


REPORT_DRILLDOWN_DEFAULT_PAGE_SIZE = int(os.getenv("REPORT_DRILLDOWN_DEFAULT_PAGE_SIZE", 200))
REPORT_DRILLDOWN_MAX_PAGE_SIZE = int(os.getenv("REPORT_DRILLDOWN_MAX_PAGE_SIZE", 1000))
CATEGORY_DRILLDOWN_TYPES = {"bar", "pie", "doughnut"}
TREND_DRILLDOWN_TYPES = {"line", "trend"}
METRIC_DRILLDOWN_TYPES = {"metric"}


def _resolve_drilldown_bucket_window(bucket_value, time_grain):
    """Resolve a selected trend bucket into an inclusive timestamp range."""
    parsed_bucket = pd.to_datetime(bucket_value, errors="coerce")
    if pd.isna(parsed_bucket):
        raise ValueError("The selected trend bucket timestamp could not be parsed.")

    grain = str(time_grain or "day").strip().lower()
    if grain not in {"minute", "hour", "day", "week", "month"}:
        raise ValueError("time_grain must be one of minute, hour, day, week, or month.")

    if grain == "month":
        start_ts = parsed_bucket.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        end_ts = (pd.Timestamp(start_ts) + pd.DateOffset(months=1) - pd.Timedelta(seconds=1)).to_pydatetime()
    elif grain == "week":
        # DATE_TRUNC('WEEK', ...) returns the start of week; keep that anchor.
        start_ts = parsed_bucket.replace(hour=0, minute=0, second=0, microsecond=0)
        end_ts = (pd.Timestamp(start_ts) + pd.Timedelta(days=7) - pd.Timedelta(seconds=1)).to_pydatetime()
    elif grain == "day":
        start_ts = parsed_bucket.replace(hour=0, minute=0, second=0, microsecond=0)
        end_ts = (pd.Timestamp(start_ts) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)).to_pydatetime()
    elif grain == "hour":
        start_ts = parsed_bucket.replace(minute=0, second=0, microsecond=0)
        end_ts = (pd.Timestamp(start_ts) + pd.Timedelta(hours=1) - pd.Timedelta(seconds=1)).to_pydatetime()
    else:
        start_ts = parsed_bucket.replace(second=0, microsecond=0)
        end_ts = (pd.Timestamp(start_ts) + pd.Timedelta(minutes=1) - pd.Timedelta(seconds=1)).to_pydatetime()

    return start_ts.strftime("%Y-%m-%d %H:%M:%S"), end_ts.strftime("%Y-%m-%d %H:%M:%S"), grain


def _default_drilldown_columns(available_columns, timestamp_column):
    """Return available columns for trend/category drill-down rows.

    Order is preserved from the source schema, with the timestamp column moved to the
    first position when present. Internal Dremio-only helper columns are excluded.
    """
    available_columns = list(available_columns or [])
    if not available_columns:
        return [timestamp_column] if timestamp_column else []

    excluded_internal_columns = {"extraction_ts", "access_group", "accessgroup"}
    selected_columns = [
        column
        for column in available_columns
        if str(column or "").strip().lower().replace('"', "") not in excluded_internal_columns
    ]

    if timestamp_column and timestamp_column in selected_columns:
        selected_columns = [timestamp_column] + [column for column in selected_columns if column != timestamp_column]

    return selected_columns


def _build_category_drilldown_search(widget_search, dimension, selected_category):
    """Return backend filter expression for one clicked category, merged with widget search."""
    dimension = str(dimension or "").strip()
    if not dimension:
        raise ValueError("Category drill-down requires a widget dimension field.")

    escaped_value = _explorer_escape_filter_value(selected_category)
    if selected_category == "(blank)":
        category_clause = f'({dimension} = "" OR {dimension} IS NULL)'
    else:
        category_clause = f'{dimension} = "{escaped_value}"'

    widget_search = str(widget_search or "").strip()
    if widget_search:
        return f"({widget_search}) AND ({category_clause})"

    return category_clause


def extract_embedded_total_count(df):
    """Extract and remove the SQL window-count helper column from a result DataFrame."""
    if df.empty or "__total_count" not in df.columns:
        return None, df

    total_count = int(df["__total_count"].iloc[0] or 0)
    return total_count, df.drop(columns=["__total_count"])


def _normalize_table_preview_columns(requested_columns, available_columns, default_column):
    """Return table preview columns constrained to fields available in the selected source."""
    normalized_available = [str(column).strip() for column in (available_columns or []) if str(column).strip()]
    available_set = set(normalized_available)
    normalized_requested = []

    for column in requested_columns or []:
        normalized_column = str(column).strip()
        if not normalized_column or normalized_column in normalized_requested:
            continue
        if normalized_column in available_set:
            normalized_requested.append(normalized_column)

    if normalized_requested:
        return normalized_requested

    normalized_default = str(default_column or "").strip()
    if normalized_default and normalized_default in available_set:
        return [normalized_default]

    return normalized_available[:1]


def _normalize_table_preview_sort(sort_config, available_columns, default_column):
    """Return a safe table sort object using only fields available in the selected source."""
    sort_config = sort_config if isinstance(sort_config, dict) else {}
    normalized_available = [str(column).strip() for column in (available_columns or []) if str(column).strip()]
    available_set = set(normalized_available)
    normalized_fields = []
    seen_columns = set()

    raw_fields = sort_config.get("fields") or sort_config.get("sorts") or sort_config.get("order_by") or []
    if isinstance(raw_fields, dict):
        raw_fields = [raw_fields]
    if not isinstance(raw_fields, list):
        raw_fields = []

    for item in raw_fields:
        if not isinstance(item, dict):
            continue

        column = str(item.get("column") or "").strip()
        direction = str(item.get("direction") or "desc").strip().lower()
        if not column or column in seen_columns or column not in available_set:
            continue

        if direction not in {"asc", "desc"}:
            direction = "desc"

        normalized_fields.append({"column": column, "direction": direction})
        seen_columns.add(column)

    legacy_column = str(sort_config.get("column") or "").strip()
    if legacy_column and legacy_column not in seen_columns and legacy_column in available_set:
        legacy_direction = str(sort_config.get("direction") or "desc").strip().lower()
        if legacy_direction not in {"asc", "desc"}:
            legacy_direction = "desc"
        normalized_fields.append({"column": legacy_column, "direction": legacy_direction})
        seen_columns.add(legacy_column)

    fallback_column = str(default_column or "").strip()
    if not fallback_column and normalized_available:
        fallback_column = normalized_available[0]

    if not normalized_fields and fallback_column:
        normalized_fields = [{"column": fallback_column, "direction": "desc"}]

    primary_sort = normalized_fields[0] if normalized_fields else {"column": fallback_column, "direction": "desc"}
    return {
        "column": primary_sort.get("column"),
        "direction": primary_sort.get("direction", "desc"),
        "fields": normalized_fields,
    }


def _report_prefetch_key(config, start_date, end_date, page_size):
    """Return a deterministic key for a table widget query shape."""
    key_payload = {
        "source": config.get("source"),
        "report_type": config.get("type"),
        "dimension": config.get("dimension"),
        "measure": config.get("measure") or {},
        "search": (config.get("search") or "").strip(),
        "time_grain": config.get("time_grain"),
        "columns": config.get("columns") or [],
        "sort": config.get("sort") or {},
        "start_date": start_date,
        "end_date": end_date,
        "page_size": int(page_size),
    }
    return json.dumps(key_payload, sort_keys=True, default=str)


def _cleanup_report_prefetch_state():
    """Drop stale prefetch jobs and stale prefetched table pages."""
    now = time.time()

    with report_prefetch_jobs_lock:
        stale_job_ids = [
            job_id
            for job_id, job in report_prefetch_jobs.items()
            if now - job.get("updated_at", now) > REPORT_PREFETCH_TTL_SECONDS
        ]
        for job_id in stale_job_ids:
            job = report_prefetch_jobs.pop(job_id, None)
            if job:
                report_prefetch_jobs_by_key.pop(job.get("prefetch_key"), None)

    with report_table_page_cache_lock:
        stale_page_keys = [
            page_key
            for page_key, page_entry in report_table_page_cache.items()
            if now - page_entry.get("updated_at", now) > REPORT_PREFETCH_TTL_SECONDS
        ]
        for page_key in stale_page_keys:
            report_table_page_cache.pop(page_key, None)


def _report_page_cache_get(prefetch_key, page):
    """Return a prefetched table page if it is still fresh."""
    _cleanup_report_prefetch_state()
    page_key = f"{prefetch_key}::{int(page)}"
    now = time.time()

    with report_table_page_cache_lock:
        cached = report_table_page_cache.get(page_key)
        if not cached:
            return None

        if now - cached.get("updated_at", now) > REPORT_PREFETCH_TTL_SECONDS:
            report_table_page_cache.pop(page_key, None)
            return None

        cached["updated_at"] = now
        return {
            "columns": list(cached.get("columns", [])),
            "records": [dict(record) for record in cached.get("records", [])],
            "has_more": bool(cached.get("has_more")),
            "total_count": cached.get("total_count"),
            "row_count": int(cached.get("row_count", 0)),
            "page": int(cached.get("page", page)),
            "page_size": int(cached.get("page_size", 0)),
        }


def _report_page_cache_set(prefetch_key, page, page_size, columns, records, has_more, total_count=None):
    """Store one prefetched table page in the short-lived in-memory cache."""
    now = time.time()
    page_key = f"{prefetch_key}::{int(page)}"

    with report_table_page_cache_lock:
        report_table_page_cache[page_key] = {
            "updated_at": now,
            "page": int(page),
            "page_size": int(page_size),
            "columns": list(columns or []),
            "records": [dict(record) for record in records or []],
            "has_more": bool(has_more),
            "row_count": len(records or []),
            "total_count": total_count,
        }

        if len(report_table_page_cache) > REPORT_TABLE_PAGE_CACHE_MAX_ENTRIES:
            oldest_page_key = min(
                report_table_page_cache,
                key=lambda cache_key: report_table_page_cache[cache_key].get("updated_at", now),
            )
            report_table_page_cache.pop(oldest_page_key, None)


def _report_page_cache_max_page(prefetch_key):
    """Return the highest cached page number for one prefetch key."""
    if not prefetch_key:
        return 0

    _cleanup_report_prefetch_state()
    now = time.time()
    prefix = f"{prefetch_key}::"
    max_page = 0

    with report_table_page_cache_lock:
        for page_key, page_entry in report_table_page_cache.items():
            if not str(page_key).startswith(prefix):
                continue

            if now - page_entry.get("updated_at", now) > REPORT_PREFETCH_TTL_SECONDS:
                continue

            try:
                page_number = int(page_entry.get("page", 0))
            except (TypeError, ValueError):
                page_number = 0

            if page_number > max_page:
                max_page = page_number

    return max_page


def _run_table_prefetch_job(job_id):
    """Fetch remaining table pages in the background and cache them for fast follow-up paging."""
    with report_prefetch_jobs_lock:
        job = report_prefetch_jobs.get(job_id)
        if not job:
            return
        job["status"] = "running"
        job["started_at"] = datetime.now().isoformat()
        job["updated_at"] = time.time()

    try:
        client = get_dremio_client()

        while True:
            with report_prefetch_jobs_lock:
                job = report_prefetch_jobs.get(job_id)
                if not job:
                    return

                next_page = int(job.get("next_page", 2))
                page_size = int(job.get("page_size", 100))
                if next_page > int(job.get("max_pages", REPORT_PREFETCH_MAX_PAGES)):
                    job["status"] = "completed"
                    job["has_more"] = False
                    job["message"] = "Background fetch capped at configured max pages."
                    job["updated_at"] = time.time()
                    job["completed_at"] = datetime.now().isoformat()
                    return

                if not job.get("has_more", True):
                    job["status"] = "completed"
                    job["updated_at"] = time.time()
                    job["completed_at"] = datetime.now().isoformat()
                    return

                config = dict(job.get("config") or {})
                resolved_start = job.get("start_date")
                resolved_end = job.get("end_date")
                prefetch_key = job.get("prefetch_key")

            offset = (next_page - 1) * page_size
            report_df = client.get_report_data(
                source_key=config.get("source"),
                start_date=resolved_start,
                end_date=resolved_end,
                report_type="table",
                dimension=config.get("dimension"),
                measure=config.get("measure"),
                search=(config.get("search") or "").strip() or None,
                time_grain=config.get("time_grain"),
                columns=config.get("columns"),
                sort=config.get("sort"),
                limit=page_size + 1,
                offset=offset,
                include_total_count=False,
            )
            _, clean_df = extract_embedded_total_count(report_df)
            has_more = len(clean_df) > page_size
            if has_more:
                clean_df = clean_df.iloc[:page_size].copy()
            payload = dataframe_to_payload(clean_df)

            _report_page_cache_set(
                prefetch_key,
                next_page,
                page_size,
                payload.get("columns", []),
                payload.get("records", []),
                has_more,
                total_count=job.get("total_count"),
            )

            with report_prefetch_jobs_lock:
                job = report_prefetch_jobs.get(job_id)
                if not job:
                    return

                job["fetched_pages"] = int(job.get("fetched_pages", 1)) + 1
                job["next_page"] = next_page + 1
                job["has_more"] = bool(has_more)
                job["updated_at"] = time.time()
                if has_more:
                    job["message"] = f"Background-loading page {job['next_page']}..."
                else:
                    job["status"] = "completed"
                    job["completed_at"] = datetime.now().isoformat()
                    job["message"] = "Background page loading complete."
                    return

    except Exception as error:
        with report_prefetch_jobs_lock:
            job = report_prefetch_jobs.get(job_id)
            if not job:
                return
            job["status"] = "error"
            job["error"] = make_user_friendly_error(error, fallback="Background page loading failed.")
            job["updated_at"] = time.time()
            job["completed_at"] = datetime.now().isoformat()


def _start_or_reuse_table_prefetch_job(config, start_date, end_date, page_size, has_more, total_count=None):
    """Start a background table-prefetch job or reuse an active one for the same query."""
    if not has_more:
        return None

    _cleanup_report_prefetch_state()
    prefetch_key = _report_prefetch_key(config, start_date, end_date, page_size)

    with report_prefetch_jobs_lock:
        existing_job_id = report_prefetch_jobs_by_key.get(prefetch_key)
        existing_job = report_prefetch_jobs.get(existing_job_id) if existing_job_id else None
        if existing_job and existing_job.get("status") in {"running", "queued"}:
            if total_count is not None and existing_job.get("total_count") is None:
                existing_job["total_count"] = int(total_count)
                existing_job["total_pages_estimate"] = max(
                    1,
                    int((int(total_count) + int(page_size) - 1) // int(page_size)),
                )
            existing_job["updated_at"] = time.time()
            return dict(existing_job)

        total_pages_estimate = None
        if total_count is not None:
            total_pages_estimate = max(
                1,
                int((int(total_count) + int(page_size) - 1) // int(page_size)),
            )

        job_id = f"prefetch-{uuid.uuid4().hex[:14]}"
        job = {
            "job_id": job_id,
            "prefetch_key": prefetch_key,
            "status": "queued",
            "config": {
                "source": config.get("source"),
                "type": "table",
                "dimension": config.get("dimension"),
                "measure": config.get("measure"),
                "search": config.get("search"),
                "time_grain": config.get("time_grain"),
                "columns": config.get("columns"),
                "sort": config.get("sort"),
            },
            "start_date": start_date,
            "end_date": end_date,
            "page_size": int(page_size),
            "fetched_pages": 1,
            "next_page": 2,
            "has_more": bool(has_more),
            "total_count": total_count,
            "total_pages_estimate": total_pages_estimate,
            "max_pages": REPORT_PREFETCH_MAX_PAGES,
            "message": "Background-loading additional pages...",
            "created_at": datetime.now().isoformat(),
            "updated_at": time.time(),
        }
        report_prefetch_jobs[job_id] = job
        report_prefetch_jobs_by_key[prefetch_key] = job_id

    thread = threading.Thread(target=_run_table_prefetch_job, args=(job_id,), daemon=True)
    thread.start()

    with report_prefetch_jobs_lock:
        return dict(report_prefetch_jobs.get(job_id) or {})


def normalize_search_arg():
    """Read the optional backend search expression."""
    search = request.args.get("search", "").strip()
    return search or None


def get_next_cursor_ts(records, cursor_column):
    """Return the timestamp cursor for the next keyset-paginated request."""
    if not records or not cursor_column:
        return None

    last_record = records[-1]
    cursor_value = last_record.get(cursor_column)

    if cursor_value is None and cursor_column == "log_ts":
        cursor_value = last_record.get("timestamp")

    if cursor_value is None:
        return None

    parsed_cursor = pd.to_datetime(cursor_value, errors="coerce")
    if pd.isna(parsed_cursor):
        return str(cursor_value)

    return parsed_cursor.strftime("%Y-%m-%d %H:%M:%S")


def fetch_source_payload(
    client,
    source_key,
    config,
    start_date,
    end_date,
    limit=None,
    offset=None,
    count=None,
    include_total_count=False,
    search=None,
    cursor_ts=None,
    columns=None,
):
    """Fetch one configured source and return a dashboard-friendly payload."""
    fetch_method = getattr(client, config["fetch_method"])
    fetch_kwargs = {"start_date": start_date, "end_date": end_date}
    if limit is not None:
        fetch_kwargs["limit"] = limit
    if offset is not None:
        fetch_kwargs["offset"] = offset
    if include_total_count:
        fetch_kwargs["include_total_count"] = True
    if search:
        fetch_kwargs["search"] = search
    if cursor_ts:
        fetch_kwargs["cursor_ts"] = cursor_ts
    if columns:
        fetch_kwargs["columns"] = columns

    df = fetch_method(**fetch_kwargs)
    embedded_count, clean_df = extract_embedded_total_count(df)
    table_payload = dataframe_to_payload(clean_df)
    resolved_count = count if count is not None else embedded_count

    return {
        "key": source_key,
        "label": config["label"],
        "description": config["description"],
        "count": len(clean_df) if resolved_count is None else resolved_count,
        "columns": table_payload["columns"],
        "records": table_payload["records"],
    }


def fetch_source_preview_payload_with_new_client(source_key, start_date, end_date, preview_limit, search=None):
    """Fetch latest-row preview and total count in one Dremio query using a dedicated client."""
    client = DremioClient()
    config = SOURCE_CONFIG[source_key]

    payload = fetch_source_payload(
        client,
        source_key,
        config,
        start_date,
        end_date,
        limit=preview_limit,
        offset=0,
        include_total_count=True,
        search=search,
    )

    if payload["records"]:
        return payload

    # COUNT(*) OVER() returns no row when the filtered range is empty, so run a
    # count only for empty previews. This keeps populated ranges to one query.
    count_method = getattr(client, config["count_method"])
    payload["count"] = count_method(start_date=start_date, end_date=end_date, search=search)
    return payload


def fetch_all_source_payloads(start_date, end_date, searches=None):
    """Fetch limited latest-row previews with embedded counts while preserving display order."""
    max_workers = max(1, int(os.getenv("DASHBOARD_PULL_WORKERS", 5)))
    preview_limit = max(1, int(os.getenv("DASHBOARD_PREVIEW_ROWS", 200)))
    ordered_keys = list(SOURCE_CONFIG.keys())
    searches = searches or {}
    payloads_by_key = {}

    with ThreadPoolExecutor(max_workers=min(max_workers, len(ordered_keys))) as executor:
        future_to_key = {
            executor.submit(
                fetch_source_preview_payload_with_new_client,
                source_key,
                start_date,
                end_date,
                preview_limit,
                searches.get(source_key),
            ): source_key
            for source_key in ordered_keys
        }

        for future in as_completed(future_to_key):
            source_key = future_to_key[future]
            payloads_by_key[source_key] = future.result()

    return [payloads_by_key[source_key] for source_key in ordered_keys]


EXPLORER_SEARCH_TYPES = {"filename", "icn"}
EXPLORER_TIME_RANGE_PRESETS = {
    "last_1_hour": timedelta(hours=1),
    "last_24_hours": timedelta(hours=24),
    "last_7_days": timedelta(days=7),
    "last_30_days": timedelta(days=30),
    "last_3_months": timedelta(days=90),
}
EXPLORER_SOURCE_GROUPS = {
    "sap-b2b-transactions": "SAP Integration Suite",
    "sap-b2b-processing-events": "SAP Integration Suite",
    "sap-cpi-logs": "SAP Integration Suite",
    "xsj-logs": "XSJ Logs",
    "xap-logs": "XAP Logs",
}
EXPLORER_DEFAULT_MAX_ROWS_PER_SOURCE = int(os.getenv("B2B_EXPLORER_MAX_ROWS_PER_SOURCE", 1200))
EXPLORER_MAX_ITERATIONS = int(os.getenv("B2B_EXPLORER_MAX_CORRELATION_ITERATIONS", 3))
EXPLORER_MAX_TERMS_PER_CLAUSE = int(os.getenv("B2B_EXPLORER_MAX_TERMS_PER_CLAUSE", 16))
EXPLORER_MAX_FIELD_TERM_PAIRS = int(os.getenv("B2B_EXPLORER_MAX_FIELD_TERM_PAIRS", 140))
EXPLORER_MAX_EXPRESSIONS_PER_SOURCE = int(os.getenv("B2B_EXPLORER_MAX_EXPRESSIONS_PER_SOURCE", 5))
EXPLORER_ICN_NORMALIZED_MAX_LENGTH = int(os.getenv("B2B_EXPLORER_ICN_NORMALIZED_MAX_LENGTH", 18))
EXPLORER_ICN_NORMALIZED_PAD_WINDOW = int(os.getenv("B2B_EXPLORER_ICN_NORMALIZED_PAD_WINDOW", 6))
EXPLORER_ICN_LEGACY_PREDICATES = ("icn", "interchange", "control", "isa")
EXPLORER_ICN_PRIMARY_HINTS = (
    "icn",
    "interchange",
    "control",
    "isa",
    "edi",
    "interchg",
)
EXPLORER_ICN_DIRECTIONAL_HINTS = (
    "sender",
    "receiver",
    "inbound",
    "outbound",
    "original",
    "partner",
)
EXPLORER_ICN_IDENTIFIER_HINTS = (
    "identifier",
    "id",
    "number",
    "num",
    "reference",
    "ref",
    "message",
    "group",
    "normalized",
    "derived",
    "canonical",
)
EXPLORER_ICN_EXCLUSION_HINTS = (
    "status",
    "type",
    "time",
    "timestamp",
    "_ts",
    "_at",
    "_json",
    "_details",
    "system_id",
    "document_standard",
    "adapter",
)


class ExplorerSearchExecutionError(RuntimeError):
    """Structured explorer execution error with per-source diagnostics."""

    def __init__(self, message, diagnostics=None):
        super().__init__(message)
        self.diagnostics = diagnostics or {}


def _explorer_normalize_timeframe(payload):
    """Resolve required B2B Explorer timeframe from explicit dates or a preset range."""
    payload = payload if isinstance(payload, dict) else {}
    start_raw = str(payload.get("start_date") or payload.get("start") or "").strip()
    end_raw = str(payload.get("end_date") or payload.get("end") or "").strip()
    range_key = str(payload.get("time_range") or payload.get("range") or "").strip().lower()

    if start_raw and end_raw:
        start = pd.to_datetime(start_raw, errors="coerce")
        end = pd.to_datetime(end_raw, errors="coerce")
    elif range_key in EXPLORER_TIME_RANGE_PRESETS:
        end = datetime.now().replace(microsecond=0)
        start = end - EXPLORER_TIME_RANGE_PRESETS[range_key]
    else:
        raise ValueError(
            "A timeframe is required. Provide start_date + end_date, or use one of: "
            "last_1_hour, last_24_hours, last_7_days, last_30_days, last_3_months."
        )

    if pd.isna(start) or pd.isna(end):
        raise ValueError("Timeframe dates must be valid date/time values.")

    if end < start:
        raise ValueError("end_date must be on or after start_date.")

    return start.strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S")


def _explorer_escape_filter_value(value):
    """Escape a value for the dashboard backend-filter syntax."""
    return str(value or "").replace("\\", "\\\\").replace('"', '\\"')


def _explorer_build_or_contains_clause(columns, terms, max_terms=None, max_pairs=None):
    """Build a backend-filter OR clause using contains semantics for columns/terms."""
    clean_columns = [str(column or "").strip() for column in columns if str(column or "").strip()]
    clean_terms = [str(term or "").strip() for term in terms if str(term or "").strip()]
    if not clean_columns or not clean_terms:
        return ""

    unique_columns = list(dict.fromkeys(clean_columns))
    unique_terms = list(dict.fromkeys(clean_terms))
    limited_terms = unique_terms[: max(1, int(max_terms or EXPLORER_MAX_TERMS_PER_CLAUSE))]
    pair_budget = max(1, int(max_pairs or EXPLORER_MAX_FIELD_TERM_PAIRS))

    parts = []
    pair_count = 0
    for column in unique_columns:
        for term in limited_terms:
            if pair_count >= pair_budget:
                break
            parts.append(f'{column} ~ "{_explorer_escape_filter_value(term)}"')
            pair_count += 1
        if pair_count >= pair_budget:
            break

    return "(" + " OR ".join(parts) + ")" if parts else ""


def _explorer_extract_regex_tokens(text, pattern):
    """Extract lower-noise tokens from arbitrary text values using a regex pattern."""
    text = str(text or "")
    if not text:
        return set()

    return {match.group(0) for match in re.finditer(pattern, text, flags=re.IGNORECASE)}


def _explorer_candidate_columns(columns, predicates):
    """Return source columns that match any predicate."""
    selected = []
    for column in columns or []:
        name = str(column or "").lower()
        if any(predicate in name for predicate in predicates):
            selected.append(column)
    return selected


def _explorer_timestamp_for_row(source_key, row):
    """Return a timeline timestamp string for a row when available."""
    source_config = SOURCE_CONFIG.get(source_key, {})
    candidates = [
        source_config.get("cursor_column"),
        "timestamp",
        "log_ts",
        "created_at",
        "updated_at",
    ]
    for column in candidates:
        if not column:
            continue
        value = row.get(column)
        if value is None:
            continue
        parsed = pd.to_datetime(value, errors="coerce")
        if not pd.isna(parsed):
            return parsed.strftime("%Y-%m-%d %H:%M:%S")
        if str(value).strip():
            return str(value)

    return None


def _explorer_pick_field_value(row, candidates):
    """Case-insensitive first non-empty field picker."""
    row = row or {}
    for candidate in candidates:
        if candidate in row and str(row.get(candidate) or "").strip():
            return row.get(candidate)
        for key, value in row.items():
            if str(key or "").lower() == str(candidate).lower() and str(value or "").strip():
                return value
    return None


def _explorer_timeline_stage_label(source_key, row):
    """Build a concise stage/event label for timeline display."""
    row = row or {}
    if source_key == "sap-b2b-transactions":
        return (
            _explorer_pick_field_value(row, ("processing_status", "overall_status", "status"))
            or "Transaction"
        )
    if source_key == "sap-b2b-processing-events":
        return (
            _explorer_pick_field_value(row, ("event_type", "event_name", "processing_event_type"))
            or "Processing Event"
        )
    if source_key == "sap-cpi-logs":
        status = _explorer_pick_field_value(row, ("status",))
        flow = _explorer_pick_field_value(row, ("integration_flow_name", "iflow_name", "flow_name"))
        if status and flow:
            return f"{status} ({flow})"
        return status or flow or "iFlow Log"
    if source_key in {"xsj-logs", "xap-logs"}:
        level = _explorer_pick_field_value(row, ("log_level",))
        process = _explorer_pick_field_value(row, ("process_name",))
        if level and process:
            return f"{level} ({process})"
        return level or process or ("XSJ Log" if source_key == "xsj-logs" else "XAP Log")
    return SOURCE_CONFIG.get(source_key, {}).get("label") or "Event"


def _explorer_timeline_key_identifiers(row):
    """Extract compact key identifiers used in unified timeline display."""
    row = row or {}
    return {
        "icn": _explorer_pick_field_value(
            row,
            (
                "receiver_interchange_control_number",
                "sender_interchange_control_number",
                "interchange_control_number",
                "icn",
            ),
        ),
        "doc_id": _explorer_pick_field_value(row, ("doc_id", "document_id")),
        "monitoring_id": _explorer_pick_field_value(row, ("monitoring_id", "monitoringid")),
        "message_guid": _explorer_pick_field_value(row, ("message_guid", "message_id")),
        "correlation_id": _explorer_pick_field_value(row, ("correlation_id",)),
    }


def _explorer_build_unified_timeline(source_sections, correlation_paths_by_source=None):
    """Build one chronological timeline across all datasource sections."""
    correlation_paths_by_source = correlation_paths_by_source or {}
    timeline_records = []

    for section in source_sections or []:
        source_key = section.get("source_key")
        for row in section.get("records", []) or []:
            timeline_records.append(
                {
                    "event_id": _explorer_record_fingerprint(source_key, row),
                    "timestamp": _explorer_timestamp_for_row(source_key, row),
                    "source_key": source_key,
                    "source_group": section.get("label"),
                    "correlation_paths": correlation_paths_by_source.get(source_key, ["schema_only"]),
                    "stage_label": _explorer_timeline_stage_label(source_key, row),
                    "key_identifiers": _explorer_timeline_key_identifiers(row),
                    "record": row,
                }
            )

    def _timeline_sort_key(item):
        parsed = pd.to_datetime(item.get("timestamp"), errors="coerce")
        if not pd.isna(parsed):
            return parsed
        return pd.Timestamp.min

    timeline_records.sort(key=_timeline_sort_key)
    return timeline_records


def _explorer_record_fingerprint(source_key, row):
    """Generate a stable hash fingerprint for row deduplication."""
    safe_row = {str(key): json_safe_value(value) for key, value in (row or {}).items()}
    raw = json.dumps({"source_key": source_key, "row": safe_row}, sort_keys=True, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _explorer_sort_rows_by_timestamp_desc(source_key, rows):
    """Sort rows by resolved timestamp descending (newest first)."""
    rows = list(rows or [])

    def _sort_key(row):
        timestamp_value = _explorer_timestamp_for_row(source_key, row)
        parsed = pd.to_datetime(timestamp_value, errors="coerce")
        if not pd.isna(parsed):
            return (1, parsed)
        return (0, str(timestamp_value or ""))

    return sorted(rows, key=_sort_key, reverse=True)


def _explorer_extract_filename_candidates(row, filename_columns):
    """Extract filename-like values from explicit columns and free text."""
    candidates = set()

    for column in filename_columns:
        value = str(row.get(column) or "").strip()
        if value and "." in value and 3 <= len(value) <= 220:
            candidates.add(value)

    free_text = " | ".join(str(value or "") for value in row.values())
    for match in re.finditer(r"\b[A-Za-z0-9._-]+\.[A-Za-z0-9]{2,10}\b", free_text):
        token = match.group(0).strip()
        if 3 <= len(token) <= 220:
            candidates.add(token)

    return candidates


def _explorer_extract_icn_candidates(row, icn_columns=None):
    """Extract ICN-like tokens from candidate ICN columns and free text."""
    tokens = set()
    icn_columns = list(icn_columns or [])

    for column in icn_columns:
        column_lower = str(column or "").lower()
        raw_value = str(row.get(column) or "").strip()
        if not raw_value:
            continue

        compact_value = re.sub(r"\s+", "", raw_value)
        is_primary_icn_column = any(hint in column_lower for hint in EXPLORER_ICN_PRIMARY_HINTS)
        is_numeric_icn_like = bool(re.fullmatch(r"(?i)(ICN[-_: ]?)?\d{6,18}", compact_value))

        if compact_value and (is_primary_icn_column or is_numeric_icn_like):
            normalized_token = compact_value.upper() if compact_value.upper().startswith("ICN") else compact_value
            tokens.add(normalized_token)

        digits = re.sub(r"\D", "", raw_value)
        if len(digits) >= 6 and (is_primary_icn_column or is_numeric_icn_like):
            tokens.add(digits)
            tokens.add(f"ICN{digits}")

    free_text = " | ".join(str(value or "") for value in row.values())
    for token in _explorer_extract_regex_tokens(free_text, r"\bICN[-_: ]?\d{5,}\b"):
        normalized = re.sub(r"[-_: ]", "", token).upper()
        tokens.add(normalized)

    for token in _explorer_extract_regex_tokens(free_text, r"\b\d{6,18}\b"):
        tokens.add(token)

    return tokens


def _explorer_normalize_icn_variants(icn_value):
    """Return canonical/zero-padded ICN variants so leading-zero formats match logically."""
    raw_value = str(icn_value or "").strip()
    digits_only = re.sub(r"\D", "", raw_value)
    if not digits_only:
        return {
            "input_value": raw_value,
            "digits_only": "",
            "canonical_digits": "",
            "normalized_values": [],
        }

    canonical_digits = digits_only.lstrip("0") or "0"
    minimum_width = len(canonical_digits)
    maximum_width = max(
        len(digits_only),
        minimum_width + max(0, EXPLORER_ICN_NORMALIZED_PAD_WINDOW),
        9,
    )
    maximum_width = min(maximum_width, max(minimum_width, EXPLORER_ICN_NORMALIZED_MAX_LENGTH))

    normalized_values = [canonical_digits.zfill(width) for width in range(minimum_width, maximum_width + 1)]

    return {
        "input_value": raw_value,
        "digits_only": digits_only,
        "canonical_digits": canonical_digits,
        "normalized_values": normalized_values,
    }


def _explorer_build_icn_log_details_expression(normalized_icn_values):
    """Build an OR expression that searches log_details for ICN patterns."""
    normalized_icn_values = [str(value or "").strip() for value in normalized_icn_values if str(value or "").strip()]
    if not normalized_icn_values:
        return ""

    like_clauses = []
    seen_patterns = set()
    icn_prefixes = ("ICN: ", "ICN:", "icn: ", "icn:")

    for icn_value in normalized_icn_values:
        for prefix in icn_prefixes:
            like_pattern = f"%{prefix}{icn_value}%"
            pattern_key = like_pattern.lower()
            if pattern_key in seen_patterns:
                continue
            seen_patterns.add(pattern_key)
            like_clauses.append(f'log_details LIKE "{_explorer_escape_filter_value(like_pattern)}"')

    return "(" + " OR ".join(like_clauses) + ")" if like_clauses else ""


def _explorer_row_matches_icn_log_details(row, canonical_icn):
    """Return whether one row's log_details embeds the canonical ICN token."""
    canonical_icn = str(canonical_icn or "").strip()
    if not canonical_icn:
        return False

    log_details = str((row or {}).get("log_details") or "")
    if not log_details:
        return False

    if canonical_icn == "0":
        pattern = r"(?i)\bicn\s*:\s*0+\b"
    else:
        pattern = rf"(?i)\bicn\s*:\s*0*{re.escape(canonical_icn)}\b"

    return re.search(pattern, log_details) is not None


def _explorer_extract_sap_identifiers(row, sap_columns):
    """Extract SAP correlation identifiers from explicit columns and free text."""
    identifiers = {
        "message_guid": set(),
        "monitoring_id": set(),
        "correlation_id": set(),
    }

    key_map = {
        "message_guid": ("message_guid", "messageid", "message_id", "guid"),
        "monitoring_id": ("monitoring_id", "monitoringid", "monitoring"),
        "correlation_id": ("correlation_id", "correlationid", "correlation"),
    }

    lower_lookup = {str(column).lower(): column for column in sap_columns}
    for logical_key, patterns in key_map.items():
        for column_lower, column in lower_lookup.items():
            if any(pattern in column_lower for pattern in patterns):
                value = str(row.get(column) or "").strip()
                if value:
                    identifiers[logical_key].add(value)

    free_text = " | ".join(str(value or "") for value in row.values())
    for token in _explorer_extract_regex_tokens(
        free_text,
        r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    ):
        identifiers["message_guid"].add(token)

    return identifiers


def _explorer_icn_legacy_columns(source_columns):
    """Return ICN columns using the legacy predicate set (for diagnostics)."""
    return _explorer_candidate_columns(source_columns, EXPLORER_ICN_LEGACY_PREDICATES)


def _explorer_icn_candidate_columns(source_columns):
    """Infer ICN-related columns from source schema using business-oriented heuristics."""
    candidates = []
    reasons_by_column = {}
    excluded_by_rule = {}

    for column in source_columns or []:
        column_name = str(column or "").strip()
        lowered = column_name.lower()
        if not lowered:
            continue

        reasons = []
        has_primary_hint = any(token in lowered for token in EXPLORER_ICN_PRIMARY_HINTS)
        has_directional_hint = any(token in lowered for token in EXPLORER_ICN_DIRECTIONAL_HINTS)
        has_identifier_hint = any(token in lowered for token in EXPLORER_ICN_IDENTIFIER_HINTS)
        has_exclusion_hint = any(token in lowered for token in EXPLORER_ICN_EXCLUSION_HINTS)

        if has_primary_hint and not has_exclusion_hint:
            reasons.append("primary_icn_hint")

        # Capture interchange-like identifiers even when "interchange/control" is not explicit
        # (for example sender/receiver message numbers, partner refs, original identifiers).
        if has_directional_hint and has_identifier_hint and not has_exclusion_hint:
            reasons.append("directional_identifier_hint")

        # Explicitly keep frequently used SAP B2B interchange-related number patterns.
        if lowered.endswith("_message_number") or lowered.endswith("_group_control_number"):
            reasons.append("known_b2b_identifier_pattern")

        if reasons:
            candidates.append(column_name)
            reasons_by_column[column_name] = sorted(set(reasons))
            continue

        if (has_primary_hint or (has_directional_hint and has_identifier_hint)) and has_exclusion_hint:
            excluded_by_rule[column_name] = ["excluded_by_non_identifier_suffix_or_semantic_hint"]

    ordered_candidates = sorted(set(candidates))
    return {
        "columns": ordered_candidates,
        "reasons_by_column": reasons_by_column,
        "excluded_by_rule": excluded_by_rule,
    }


def _explorer_build_source_search_expressions(
    source_key,
    search_type,
    search_value,
    discovered,
    source_columns,
    icn_columns=None,
):
    """Build one or more backend-filter expressions used for one source iteration."""
    filename_columns = _explorer_candidate_columns(source_columns, ("file", "name", "payload", "source_file", "path"))
    resolved_icn_columns = list(icn_columns or _explorer_icn_candidate_columns(source_columns)["columns"])
    sap_columns = _explorer_candidate_columns(
        source_columns,
        ("guid", "message", "monitoring", "correlation", "mpl"),
    )
    text_columns = _explorer_candidate_columns(source_columns, ("log", "detail", "message", "payload", "error", "status"))
    if not text_columns:
        text_columns = source_columns[:20]

    expression_clauses = []

    if search_type == "filename":
        filename_terms = sorted(discovered["filenames"]) or [search_value]
        filename_clause = _explorer_build_or_contains_clause(
            filename_columns or text_columns,
            filename_terms,
            max_terms=EXPLORER_MAX_TERMS_PER_CLAUSE,
            max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
        )
        if filename_clause:
            expression_clauses.append([filename_clause])

    if search_type == "icn" or discovered["icn_values"]:
        icn_terms = sorted(discovered["icn_values"])
        if search_type == "icn" and not icn_terms:
            icn_terms = [search_value]

        icn_term_chunks = [
            icn_terms[index:index + EXPLORER_MAX_TERMS_PER_CLAUSE]
            for index in range(0, len(icn_terms), EXPLORER_MAX_TERMS_PER_CLAUSE)
        ] or [[search_value]]

        for chunk in icn_term_chunks[:EXPLORER_MAX_EXPRESSIONS_PER_SOURCE]:
            icn_clause = _explorer_build_or_contains_clause(
                resolved_icn_columns or text_columns,
                chunk,
                max_terms=EXPLORER_MAX_TERMS_PER_CLAUSE,
                max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
            )
            if icn_clause:
                expression_clauses.append([icn_clause])

    sap_identifier_terms = sorted(
        discovered["sap_ids"]["message_guid"]
        | discovered["sap_ids"]["monitoring_id"]
        | discovered["sap_ids"]["correlation_id"]
    )
    if sap_identifier_terms and source_key.startswith("sap-"):
        sap_clause = _explorer_build_or_contains_clause(
            sap_columns or text_columns,
            sap_identifier_terms,
            max_terms=EXPLORER_MAX_TERMS_PER_CLAUSE,
            max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
        )
        if sap_clause:
            if expression_clauses:
                for clause_group in expression_clauses:
                    clause_group.append(sap_clause)
            else:
                expression_clauses.append([sap_clause])

    if source_key in {"xsj-logs", "xap-logs"}:
        discovery_terms = sorted(
            set([search_value])
            | discovered["filenames"]
            | discovered["icn_values"]
            | discovered["sap_ids"]["message_guid"]
            | discovered["sap_ids"]["monitoring_id"]
            | discovered["sap_ids"]["correlation_id"]
        )
        discovery_clause = _explorer_build_or_contains_clause(
            text_columns or source_columns,
            discovery_terms,
            max_terms=min(12, EXPLORER_MAX_TERMS_PER_CLAUSE),
            max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
        )
        if discovery_clause:
            if expression_clauses:
                for clause_group in expression_clauses:
                    clause_group.append(discovery_clause)
            else:
                expression_clauses.append([discovery_clause])

    expressions = [
        " OR ".join(f"({clause})" for clause in clause_group if clause)
        for clause_group in expression_clauses
    ]
    expressions = [expression for expression in expressions if expression]

    return expressions[:max(1, EXPLORER_MAX_EXPRESSIONS_PER_SOURCE)]


def run_b2b_explorer_search(search_type, search_value, start_date, end_date):
    """Execute B2B Explorer correlation search across configured sources."""
    if search_type not in EXPLORER_SEARCH_TYPES:
        raise ValueError("search_type must be filename or icn")

    client = get_dremio_client()
    max_rows = max(100, EXPLORER_DEFAULT_MAX_ROWS_PER_SOURCE)

    def _dedupe_rows(source_key, rows):
        seen = set()
        unique = []
        for row in rows or []:
            fingerprint = _explorer_record_fingerprint(source_key, row)
            if fingerprint in seen:
                continue
            seen.add(fingerprint)
            unique.append(row)
        return unique

    if search_type == "filename":
        search_started_at = datetime.now().isoformat()
        total_start = time.perf_counter()
        source_errors = {}
        stage_metrics = []
        source_sections = []
        source_query_diagnostics = {}
        query_count_executed = 0

        filename_term = str(search_value or "").strip()
        if not filename_term:
            raise ValueError("search_value is required")

        normalized_filename_term = filename_term.lower()
        filename_like_pattern = "%" + normalized_filename_term + "%"
        start_timestamp, end_timestamp = client._date_range_timestamp_literals(start_date, end_date)

        sap_source_order = [
            ("sap-b2b-transactions", "B2B Transaction Logs", "b2b_transactions"),
            ("sap-b2b-processing-events", "B2B Processing Event Logs", "process_logs"),
            ("sap-cpi-logs", "IFlow Logs", "iflows"),
        ]
        legacy_source_order = [
            ("xsj-logs", "XSJ Logs", "xsj_logs", "xsj_logs_vw"),
            ("xap-logs", "XAP Logs", "xap_logs", "xap_logs_vw"),
        ]

        explicit_filename_columns = {
            "filename",
            "file_name",
            "source_filename",
            "original_filename",
            "payload_name",
            "document_name",
            "attachment_name",
        }

        def _sap_filename_candidate_columns(columns):
            candidates = []
            for column in columns or []:
                lowered = str(column or "").lower()
                if lowered in explicit_filename_columns or "filename" in lowered or "file_name" in lowered:
                    candidates.append(column)
            return sorted(set(candidates))

        def _sql_filename_like_expression():
            return (
                "LOWER(CAST(log_details AS VARCHAR)) LIKE "
                + client._sql_string_literal(filename_like_pattern)
            )

        sap_filename_candidates = {}
        sap_source_skip_reasons = {}

        stage_start = time.perf_counter()
        tx_source_key, tx_label, tx_section_key = sap_source_order[0]
        tx_columns = client._report_source_columns(client._report_source(tx_source_key))
        query_count_executed += 1
        tx_candidates = _sap_filename_candidate_columns(tx_columns)
        sap_filename_candidates[tx_source_key] = tx_candidates
        sap_source_skip_reasons[tx_source_key] = (
            "No explicit filename-oriented columns found in this source schema."
            if not tx_candidates
            else "Filename candidate fields detected but SAP-side filename correlation is deferred."
        )
        source_sections.append(
            {
                "section_key": tx_section_key,
                "label": tx_label,
                "source_key": tx_source_key,
                "count": 0,
                "records": [],
            }
        )
        stage_metrics.append(
            {
                "stage": 1,
                "name": "Stage 1 - Transaction Search",
                "source_key": tx_source_key,
                "duration_ms": round((time.perf_counter() - stage_start) * 1000.0, 2),
                "matches": 0,
                "search_expression": "",
                "errors": source_errors.get(tx_source_key, []),
                "skipped_reason": sap_source_skip_reasons[tx_source_key],
            }
        )

        stage_start = time.perf_counter()
        pe_source_key, pe_label, pe_section_key = sap_source_order[1]
        pe_columns = client._report_source_columns(client._report_source(pe_source_key))
        query_count_executed += 1
        pe_candidates = _sap_filename_candidate_columns(pe_columns)
        sap_filename_candidates[pe_source_key] = pe_candidates
        sap_source_skip_reasons[pe_source_key] = (
            "No explicit filename-oriented columns found in this source schema."
            if not pe_candidates
            else "Filename candidate fields detected but SAP-side filename correlation is deferred."
        )
        source_sections.append(
            {
                "section_key": pe_section_key,
                "label": pe_label,
                "source_key": pe_source_key,
                "count": 0,
                "records": [],
            }
        )
        stage_metrics.append(
            {
                "stage": 2,
                "name": "Stage 2 - Processing Event Correlation",
                "source_key": pe_source_key,
                "duration_ms": round((time.perf_counter() - stage_start) * 1000.0, 2),
                "matches": 0,
                "search_expression": "",
                "errors": source_errors.get(pe_source_key, []),
                "skipped_reason": sap_source_skip_reasons[pe_source_key],
            }
        )

        stage_start = time.perf_counter()
        iflow_source_key, iflow_label, iflow_section_key = sap_source_order[2]
        iflow_columns = client._report_source_columns(client._report_source(iflow_source_key))
        query_count_executed += 1
        iflow_candidates = _sap_filename_candidate_columns(iflow_columns)
        sap_filename_candidates[iflow_source_key] = iflow_candidates
        sap_source_skip_reasons[iflow_source_key] = (
            "No explicit filename-oriented columns found in this source schema."
            if not iflow_candidates
            else "Filename candidate fields detected but SAP-side filename correlation is deferred."
        )
        source_sections.append(
            {
                "section_key": iflow_section_key,
                "label": iflow_label,
                "source_key": iflow_source_key,
                "count": 0,
                "records": [],
            }
        )
        stage_metrics.append(
            {
                "stage": 3,
                "name": "Stage 3 - IFlow Search",
                "source_key": iflow_source_key,
                "duration_ms": round((time.perf_counter() - stage_start) * 1000.0, 2),
                "matches": 0,
                "search_expression": "",
                "errors": source_errors.get(iflow_source_key, []),
                "skipped_reason": sap_source_skip_reasons[iflow_source_key],
            }
        )

        legacy_raw_rows = {}
        for stage_number, (source_key, section_label, section_key, view_name) in enumerate(legacy_source_order, start=4):
            stage_start = time.perf_counter()
            table_sql = f'optima.b2b."{view_name}"'
            timeframe_where = f"log_ts BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'"
            filename_where_sql = _sql_filename_like_expression()
            full_where_sql = f"{timeframe_where} AND {filename_where_sql}"

            base_count_query = f"""
            SELECT COUNT(*) AS row_count
            FROM {table_sql}
            WHERE {timeframe_where}
            """
            matched_count_query = f"""
            SELECT COUNT(*) AS row_count
            FROM {table_sql}
            WHERE {full_where_sql}
            """
            data_query = f"""
            SELECT
                log_ts,
                host_machine,
                user_name,
                process_name,
                log_level,
                log_details,
                source_file,
                access_group,
                extraction_ts,
                '{'XSJ' if source_key == 'xsj-logs' else 'XAP'}' AS source_system
            FROM {table_sql}
            WHERE {full_where_sql}
            ORDER BY log_ts DESC
            """

            try:
                timeframe_count_df = client.execute_query(base_count_query)
                matched_count_df = client.execute_query(matched_count_query)
                raw_df = client.execute_query(data_query)
                query_count_executed += 3

                timeframe_rows_scanned = int(timeframe_count_df.iloc[0].get("row_count", 0) or 0) if not timeframe_count_df.empty else 0
                matched_rows = int(matched_count_df.iloc[0].get("row_count", 0) or 0) if not matched_count_df.empty else 0
                normalized_df = client._normalize_logs(raw_df)
                payload = dataframe_to_payload(normalized_df)
                raw_rows = payload.get("records", [])
                legacy_raw_rows[source_key] = raw_rows

                source_query_diagnostics[source_key] = {
                    "table_searched": table_sql,
                    "timeframe_constrained_before_text_match": True,
                    "timeframe_where_clause": timeframe_where,
                    "filename_predicate_sql": filename_where_sql,
                    "rows_scanned_in_timeframe": timeframe_rows_scanned,
                    "rows_matching_filename_predicate": matched_rows,
                    "query_count": 3,
                    "full_scan_detected": None,
                    "query_plan_note": "Query plan inspection not available in this instrumentation path.",
                }
            except Exception as source_error:
                legacy_raw_rows[source_key] = []
                source_errors[source_key] = [str(source_error)]
                source_query_diagnostics[source_key] = {
                    "table_searched": table_sql,
                    "timeframe_constrained_before_text_match": True,
                    "timeframe_where_clause": timeframe_where,
                    "filename_predicate_sql": filename_where_sql,
                    "rows_scanned_in_timeframe": None,
                    "rows_matching_filename_predicate": None,
                    "query_count": 0,
                    "full_scan_detected": None,
                    "query_plan_note": "Query execution failed before plan analysis.",
                }

            stage_metrics.append(
                {
                    "stage": stage_number,
                    "name": f"Stage {stage_number} - {'XSJ Search' if source_key == 'xsj-logs' else 'XAP Search'}",
                    "source_key": source_key,
                    "duration_ms": round((time.perf_counter() - stage_start) * 1000.0, 2),
                    "matches": len(legacy_raw_rows.get(source_key, [])),
                    "search_expression": source_query_diagnostics[source_key]["filename_predicate_sql"],
                    "errors": source_errors.get(source_key, []),
                }
            )

        stage_start = time.perf_counter()
        correlation_expansion_note = "Skipped for filename mode pending SAP filename field availability."
        stage_metrics.append(
            {
                "stage": 6,
                "name": "Stage 6 - Correlation Expansion",
                "duration_ms": round((time.perf_counter() - stage_start) * 1000.0, 2),
                "matches": 0,
                "notes": correlation_expansion_note,
                "monitoring_ids_found": 0,
                "correlation_ids_found": 0,
                "filename_variants_generated": 1 if filename_term else 0,
            }
        )

        stage_start = time.perf_counter()
        deduped_by_source = {}
        for source_key, _, _, _ in legacy_source_order:
            deduped_rows = _dedupe_rows(source_key, legacy_raw_rows.get(source_key, []))
            deduped_by_source[source_key] = _explorer_sort_rows_by_timestamp_desc(source_key, deduped_rows)

        for source_key, section_label, section_key, _ in legacy_source_order:
            source_sections.append(
                {
                    "section_key": section_key,
                    "label": section_label,
                    "source_key": source_key,
                    "count": len(deduped_by_source.get(source_key, [])),
                    "records": deduped_by_source.get(source_key, []),
                }
            )

        total_deduped_matches = sum(len(rows) for rows in deduped_by_source.values())
        stage_metrics.append(
            {
                "stage": 7,
                "name": "Stage 7 - Deduplication",
                "duration_ms": round((time.perf_counter() - stage_start) * 1000.0, 2),
                "matches": total_deduped_matches,
            }
        )

        stage_start = time.perf_counter()
        section_order = {
            "sap-b2b-transactions": 0,
            "sap-b2b-processing-events": 1,
            "sap-cpi-logs": 2,
            "xsj-logs": 3,
            "xap-logs": 4,
        }
        source_sections = sorted(source_sections, key=lambda section: section_order.get(section.get("source_key"), 999))

        timeline_records = _explorer_build_unified_timeline(
            source_sections,
            correlation_paths_by_source={
                "xsj-logs": ["filename_log_details_match"],
                "xap-logs": ["filename_log_details_match"],
            },
        )

        grouped_results = [
            {
                "source_group": section.get("label"),
                "count": section.get("count"),
                "records": [
                    {
                        "event_id": _explorer_record_fingerprint(section.get("source_key"), row),
                        "timestamp": _explorer_timestamp_for_row(section.get("source_key"), row),
                        "source_key": section.get("source_key"),
                        "record": row,
                    }
                    for row in section.get("records", [])
                ],
            }
            for section in source_sections
        ]

        total_events = sum(section.get("count", 0) for section in source_sections)
        stage_metrics.append(
            {
                "stage": 8,
                "name": "Stage 8 - Rendering Preparation",
                "duration_ms": round((time.perf_counter() - stage_start) * 1000.0, 2),
                "matches": total_events,
            }
        )

        cumulative = 0
        explosion_analysis = []
        for stage in stage_metrics:
            cumulative += int(stage.get("matches", 0) or 0)
            explosion_analysis.append(
                {
                    "stage": stage.get("stage"),
                    "name": stage.get("name"),
                    "discovered_records": stage.get("matches", 0),
                    "deduplicated_records": stage.get("matches", 0),
                    "cumulative_deduplicated_records": cumulative,
                    "reason_included": stage.get("name"),
                    "correlation_key": stage.get("search_expression", ""),
                }
            )

        total_duration_ms = round((time.perf_counter() - total_start) * 1000.0, 2)

        return {
            "search_type": search_type,
            "search_value": search_value,
            "start_date": start_date,
            "end_date": end_date,
            "total_events": total_events,
            "datasource_sections": source_sections,
            "datasource_groups": grouped_results,
            "timeline": timeline_records,
            "investigation_stages": stage_metrics,
            "expansion_analysis": explosion_analysis,
            "execution_diagnostics": {
                "source_errors": source_errors,
                "filename_search": {
                    "search_started_at": search_started_at,
                    "total_search_duration_ms": total_duration_ms,
                    "query_count_executed": query_count_executed,
                    "search_term": filename_term,
                    "search_mode": "sql_case_insensitive_partial_contains",
                    "legacy_sources_queried_via_log_details": ["xsj-logs", "xap-logs"],
                    "sap_filename_candidates": sap_filename_candidates,
                    "sap_source_skip_reasons": sap_source_skip_reasons,
                    "source_query_diagnostics": source_query_diagnostics,
                    "recursive_correlation_diagnostics": {
                        "monitoring_ids_found": 0,
                        "correlation_ids_found": 0,
                        "filename_variants_generated": 1 if filename_term else 0,
                    },
                },
            },
            "capabilities": {
                "deterministic_exact_icn_search": False,
                "deterministic_filename_search": True,
                "simple_datasource_sections": True,
                "correlation_visualisation_enabled": False,
            },
            "search_definition": {
                "filename": {
                    "description": "Case-insensitive partial filename search in XSJ/XAP log_details with timeframe-first SQL predicate pushdown. SAP sources currently provide schema inspection diagnostics only.",
                    "legacy_lookup_sources": ["xsj-logs", "xap-logs"],
                    "sap_lookup_sources": [source_key for source_key, _, _ in sap_source_order],
                }
            },
        }

    def _extract_identifier_terms(rows):
        terms = set()
        field_hints = (
            "transaction_id",
            "transactionid",
            "document_id",
            "documentid",
            "doc_id",
            "docid",
            "message_guid",
            "messageid",
            "message_id",
            "monitoring_id",
            "monitoringid",
            "correlation_id",
            "correlationid",
            "mplid",
            "mpl_id",
            "guid",
        )
        for row in rows:
            for key, value in row.items():
                key_lower = str(key or "").lower()
                if not any(hint in key_lower for hint in field_hints):
                    continue
                token = str(value or "").strip()
                if token:
                    terms.add(token)
        return sorted(terms)

    def _extract_doc_ids(rows):
        doc_ids = set()
        for row in rows:
            for key, value in row.items():
                key_lower = str(key or "").lower()
                if key_lower not in {"doc_id", "document_id", "docid", "documentid"}:
                    continue
                token = str(value or "").strip()
                if token:
                    doc_ids.add(token)
        return sorted(doc_ids)

    def _exact_equals_expression(columns, values):
        if not values:
            return ""

        preferred_columns = [
            column for column in columns
            if str(column or "").lower() in {"doc_id", "document_id", "docid", "documentid"}
        ]
        candidate_columns = preferred_columns or columns
        if not candidate_columns:
            return ""

        unique_values = list(dict.fromkeys(str(value or "").strip() for value in values if str(value or "").strip()))
        if not unique_values:
            return ""

        clauses = []
        pair_budget = max(1, int(EXPLORER_MAX_FIELD_TERM_PAIRS))
        pair_count = 0

        for column in candidate_columns:
            for value in unique_values[:EXPLORER_MAX_TERMS_PER_CLAUSE]:
                if pair_count >= pair_budget:
                    break
                clauses.append(f'{column} = "{_explorer_escape_filter_value(value)}"')
                pair_count += 1
            if pair_count >= pair_budget:
                break

        return "(" + " OR ".join(clauses) + ")" if clauses else ""

    def _pick_field_value(row, candidates):
        for candidate in candidates:
            if candidate in row and str(row.get(candidate) or "").strip():
                return row.get(candidate)
            for key, value in row.items():
                if str(key or "").lower() == str(candidate).lower() and str(value or "").strip():
                    return value
        return None

    def _related_search_expression(source_columns, terms):
        if not terms:
            return ""
        candidate_columns = _explorer_candidate_columns(
            source_columns,
            (
                "transaction",
                "document",
                "message",
                "guid",
                "monitoring",
                "correlation",
                "mpl",
                "payload",
                "log",
                "detail",
                "iflow",
                "flow",
            ),
        )
        if not candidate_columns:
            candidate_columns = source_columns[:30]
        return _explorer_build_or_contains_clause(
            candidate_columns,
            terms,
            max_terms=min(20, EXPLORER_MAX_TERMS_PER_CLAUSE),
            max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
        )

    source_columns_cache = {}
    stage_metrics = []
    source_errors = {}

    tx_source_key = "sap-b2b-transactions"
    tx_source_cfg = SOURCE_CONFIG[tx_source_key]
    tx_meta = client._report_source(tx_source_key)
    tx_columns = client._report_source_columns(tx_meta)
    source_columns_cache[tx_source_key] = tx_columns

    sender_candidates = [
        column
        for column in tx_columns
        if all(token in str(column).lower() for token in ("sender", "interchange", "control"))
    ]
    receiver_candidates = [
        column
        for column in tx_columns
        if all(token in str(column).lower() for token in ("receiver", "interchange", "control"))
    ]
    exact_icn_columns = list(dict.fromkeys(sender_candidates + receiver_candidates))
    icn_legacy_columns = _explorer_icn_legacy_columns(tx_columns)
    icn_candidate_meta = _explorer_icn_candidate_columns(tx_columns)
    searched_icn_columns = list(icn_candidate_meta.get("columns") or [])
    if not searched_icn_columns:
        searched_icn_columns = exact_icn_columns

    if not searched_icn_columns:
        raise ValueError(
            "Could not resolve ICN-related fields in sap-b2b-transactions schema."
        )

    digit_only_search_value = re.sub(r"\D", "", search_value)
    icn_search_terms = [search_value]
    if digit_only_search_value and digit_only_search_value not in icn_search_terms:
        icn_search_terms.append(digit_only_search_value)
    if digit_only_search_value:
        prefixed = f"ICN{digit_only_search_value}"
        if prefixed not in icn_search_terms:
            icn_search_terms.append(prefixed)

    tx_exact_expression = _exact_equals_expression(searched_icn_columns, icn_search_terms)
    tx_contains_expression = _explorer_build_or_contains_clause(
        searched_icn_columns,
        icn_search_terms,
        max_terms=EXPLORER_MAX_TERMS_PER_CLAUSE,
        max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
    )

    tx_search_expressions_attempted = [
        expression for expression in [tx_exact_expression, tx_contains_expression] if expression
    ]
    if not tx_search_expressions_attempted:
        raise ValueError("Could not build ICN search expression from discovered ICN candidate fields.")

    tx_search_expression = " OR ".join(f"({expression})" for expression in tx_search_expressions_attempted)

    tx_payload = fetch_source_payload(
        client=client,
        source_key=tx_source_key,
        config=tx_source_cfg,
        start_date=start_date,
        end_date=end_date,
        limit=max_rows,
        offset=0,
        include_total_count=False,
        search=tx_search_expression,
        columns=tx_columns[:120],
    )
    tx_raw_rows = tx_payload.get("records", [])
    tx_rows = _dedupe_rows(tx_source_key, tx_raw_rows)

    stage_metrics.append(
        {
            "stage": 1,
            "name": "expanded_icn_match_transactions",
            "source_key": tx_source_key,
            "reason_included": "ICN search evaluated across all discovered interchange-related candidate fields",
            "correlation_key": "schema-discovered ICN candidate fields",
            "correlation_values": icn_search_terms[:20],
            "discovered_records": len(tx_raw_rows),
            "deduplicated_records": len(tx_rows),
            "search_expression": tx_search_expression,
            "search_expressions_attempted": tx_search_expressions_attempted,
        }
    )

    identifier_terms = _extract_identifier_terms(tx_rows)
    doc_ids = _extract_doc_ids(tx_rows)

    processing_events_diagnostics = {
        "enrichment_attempted": bool(doc_ids),
        "doc_ids_requested": doc_ids[:200],
        "matched_events_by_doc_id": {},
        "total_processing_events_matched": 0,
        "filtered_out_counts": {
            "empty_doc_id": 0,
            "deduplicated": 0,
        },
    }
    iflow_correlation_diagnostics = {
        "processing_events_found": 0,
        "unique_monitoring_ids_found": 0,
        "iflow_logs_retrieved_from_monitoring_ids": 0,
        "unique_correlation_ids_found": 0,
        "additional_iflow_logs_retrieved_from_correlation_ids": 0,
        "final_deduplicated_iflow_logs": 0,
        "monitoring_id_columns": [],
        "correlation_id_columns": [],
        "search_expressions_attempted": [],
    }
    processing_events_rows_for_iflow = []

    icn_normalization = _explorer_normalize_icn_variants(search_value)
    canonical_icn_value = icn_normalization.get("canonical_digits") or ""
    normalized_icn_values = list(icn_normalization.get("normalized_values") or [])
    if canonical_icn_value and canonical_icn_value not in normalized_icn_values:
        normalized_icn_values.append(canonical_icn_value)

    icn_log_details_expression = _explorer_build_icn_log_details_expression(normalized_icn_values)
    xsj_xap_icn_pattern_counts = {
        "xsj-logs": 0,
        "xap-logs": 0,
    }

    source_sections = [
        {
            "section_key": "b2b_transactions",
            "label": "B2B Transaction Logs",
            "source_key": tx_source_key,
            "count": len(tx_rows),
            "records": tx_rows,
        }
    ]

    related_source_order = [
        ("sap-b2b-processing-events", "B2B Processing Event Logs", "process_logs"),
        ("xsj-logs", "XSJ Logs", "xsj_logs"),
        ("xap-logs", "XAP Logs", "xap_logs"),
    ]

    for source_key, section_label, section_key in related_source_order:
        config = SOURCE_CONFIG[source_key]
        if source_key not in source_columns_cache:
            source_columns_cache[source_key] = client._report_source_columns(client._report_source(source_key))
        source_columns = source_columns_cache[source_key]

        errors = []
        raw_rows = []
        search_expressions_attempted = []
        expression = ""

        if source_key == "sap-b2b-processing-events":
            exact_doc_expression = _exact_equals_expression(source_columns, doc_ids)
            if exact_doc_expression:
                search_expressions_attempted.append(exact_doc_expression)
                expression = exact_doc_expression
            else:
                fallback_expression = _related_search_expression(source_columns, identifier_terms)
                if fallback_expression:
                    search_expressions_attempted.append(fallback_expression)
                    expression = fallback_expression
        elif source_key in {"xsj-logs", "xap-logs"}:
            if icn_log_details_expression:
                expression = icn_log_details_expression
                search_expressions_attempted.append(icn_log_details_expression)
            else:
                expression = _related_search_expression(source_columns, identifier_terms)
                if expression:
                    search_expressions_attempted.append(expression)
        else:
            expression = _related_search_expression(source_columns, identifier_terms)
            if expression:
                search_expressions_attempted.append(expression)

        if expression:
            try:
                payload = fetch_source_payload(
                    client=client,
                    source_key=source_key,
                    config=config,
                    start_date=start_date,
                    end_date=end_date,
                    limit=max_rows,
                    offset=0,
                    include_total_count=False,
                    search=expression,
                    columns=source_columns[:120],
                )
                raw_rows = payload.get("records", [])
            except Exception as source_error:
                errors.append(str(source_error))
                source_errors[source_key] = errors

        deduped_rows = _dedupe_rows(source_key, raw_rows)

        if source_key in {"xsj-logs", "xap-logs"} and canonical_icn_value:
            deduped_rows = [
                row
                for row in deduped_rows
                if _explorer_row_matches_icn_log_details(row, canonical_icn_value)
            ]
            xsj_xap_icn_pattern_counts[source_key] = len(deduped_rows)

        if source_key == "sap-b2b-processing-events":
            processing_events_rows_for_iflow = list(deduped_rows)
            matched_events_by_doc_id = defaultdict(int)
            for row in deduped_rows:
                doc_id_value = _pick_field_value(row, ("doc_id", "document_id"))
                if not str(doc_id_value or "").strip():
                    processing_events_diagnostics["filtered_out_counts"]["empty_doc_id"] += 1
                    continue
                matched_events_by_doc_id[str(doc_id_value).strip()] += 1

            processing_events_diagnostics["matched_events_by_doc_id"] = dict(matched_events_by_doc_id)
            processing_events_diagnostics["total_processing_events_matched"] = len(deduped_rows)
            processing_events_diagnostics["filtered_out_counts"]["deduplicated"] = max(0, len(raw_rows) - len(deduped_rows))

            tx_rows_by_doc_id = defaultdict(list)
            for tx_row in tx_rows:
                tx_doc_id = _pick_field_value(tx_row, ("doc_id", "document_id"))
                if str(tx_doc_id or "").strip():
                    tx_rows_by_doc_id[str(tx_doc_id).strip()].append(tx_row)

            for pe_row in deduped_rows:
                pe_doc_id = _pick_field_value(pe_row, ("doc_id", "document_id"))
                if not str(pe_doc_id or "").strip():
                    continue
                pe_doc_id = str(pe_doc_id).strip()
                related_event = {
                    "doc_id": pe_doc_id,
                    "event_type": _pick_field_value(pe_row, ("event_type", "event_name", "processing_event_type")),
                    "event_date": _pick_field_value(pe_row, ("event_date", "event_ts", "event_timestamp", "created_at")),
                    "monitoring_type": _pick_field_value(pe_row, ("monitoring_type", "event_type", "status")),
                    "monitoring_id": _pick_field_value(pe_row, ("monitoring_id", "monitoringid", "message_guid", "message_id")),
                    "source_key": source_key,
                    "record": pe_row,
                }
                for tx_row in tx_rows_by_doc_id.get(pe_doc_id, []):
                    tx_row.setdefault("__related_monitoring_events", []).append(related_event)

        source_sections.append(
            {
                "section_key": section_key,
                "label": section_label,
                "source_key": source_key,
                "count": len(deduped_rows),
                "records": deduped_rows,
            }
        )
        stage_metrics.append(
            {
                "stage": len(stage_metrics) + 1,
                "name": f"related_lookup_{source_key}",
                "source_key": source_key,
                "reason_included": (
                    "Matched processing events by exact doc_id correlation with B2B Transactions"
                    if source_key == "sap-b2b-processing-events"
                    else (
                        "Matched by explicit ICN pattern in log_details (ICN: <value>) with leading-zero normalization"
                        if source_key in {"xsj-logs", "xap-logs"}
                        else "Matched by transaction identifiers extracted from B2B Transactions"
                    )
                ),
                "correlation_key": (
                    "cpi_b2b.doc_id = cpi_b2b_processing_events.doc_id"
                    if source_key == "sap-b2b-processing-events"
                    else (
                        "log_details contains ICN pattern"
                        if source_key in {"xsj-logs", "xap-logs"}
                        else "transaction/message/monitoring/correlation identifiers"
                    )
                ),
                "correlation_values": (
                    doc_ids
                    if source_key == "sap-b2b-processing-events"
                    else (
                        normalized_icn_values
                        if source_key in {"xsj-logs", "xap-logs"}
                        else identifier_terms
                    )
                )[:50],
                "discovered_records": len(raw_rows),
                "deduplicated_records": len(deduped_rows),
                "search_expression": expression,
                "search_expressions_attempted": search_expressions_attempted,
                "enrichment_attempted": bool(search_expressions_attempted),
                "errors": errors,
            }
        )

    iflow_source_key = "sap-cpi-logs"
    iflow_source_cfg = SOURCE_CONFIG[iflow_source_key]
    if iflow_source_key not in source_columns_cache:
        source_columns_cache[iflow_source_key] = client._report_source_columns(client._report_source(iflow_source_key))
    iflow_source_columns = source_columns_cache[iflow_source_key]

    processing_events_for_iflow = list(processing_events_rows_for_iflow)

    monitoring_id_values = set()
    monitoring_id_columns_detected = set()
    for row in processing_events_for_iflow:
        for key, value in (row or {}).items():
            key_lower = str(key or "").lower()
            token = str(value or "").strip()
            if not token:
                continue
            if "monitoring" in key_lower:
                monitoring_id_values.add(token)
                monitoring_id_columns_detected.add(str(key))

    iflow_monitoring_columns = [
        column
        for column in iflow_source_columns
        if "monitoring" in str(column or "").lower()
    ]
    if not iflow_monitoring_columns:
        iflow_monitoring_columns = [
            column
            for column in iflow_source_columns
            if any(
                token in str(column or "").lower()
                for token in ("message_guid", "message_id", "messageid", "mpl", "flow")
            )
        ]

    iflow_correlation_columns = [
        column
        for column in iflow_source_columns
        if "correlation" in str(column or "").lower()
    ]
    if not iflow_correlation_columns:
        iflow_correlation_columns = [
            column
            for column in iflow_source_columns
            if any(token in str(column or "").lower() for token in ("correl", "trace", "conversation"))
        ]

    monitoring_search_expression = _explorer_build_or_contains_clause(
        iflow_monitoring_columns or iflow_source_columns[:30],
        sorted(monitoring_id_values),
        max_terms=EXPLORER_MAX_TERMS_PER_CLAUSE,
        max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
    )
    iflow_via_monitoring_raw_rows = []
    if monitoring_search_expression:
        iflow_correlation_diagnostics["search_expressions_attempted"].append(monitoring_search_expression)
        try:
            monitoring_payload = fetch_source_payload(
                client=client,
                source_key=iflow_source_key,
                config=iflow_source_cfg,
                start_date=start_date,
                end_date=end_date,
                limit=max_rows,
                offset=0,
                include_total_count=False,
                search=monitoring_search_expression,
                columns=iflow_source_columns[:120],
            )
            iflow_via_monitoring_raw_rows = monitoring_payload.get("records", [])
        except Exception as source_error:
            source_errors.setdefault(iflow_source_key, []).append(str(source_error))

    iflow_via_monitoring_rows = _dedupe_rows(iflow_source_key, iflow_via_monitoring_raw_rows)

    correlation_id_values = set()
    correlation_id_columns_detected = set()
    for row in iflow_via_monitoring_rows:
        for key, value in (row or {}).items():
            key_lower = str(key or "").lower()
            token = str(value or "").strip()
            if not token:
                continue
            if "correlation" in key_lower:
                correlation_id_values.add(token)
                correlation_id_columns_detected.add(str(key))

    correlation_search_expression = _explorer_build_or_contains_clause(
        iflow_correlation_columns or iflow_source_columns[:30],
        sorted(correlation_id_values),
        max_terms=EXPLORER_MAX_TERMS_PER_CLAUSE,
        max_pairs=EXPLORER_MAX_FIELD_TERM_PAIRS,
    )
    iflow_via_correlation_raw_rows = []
    if correlation_search_expression:
        iflow_correlation_diagnostics["search_expressions_attempted"].append(correlation_search_expression)
        try:
            correlation_payload = fetch_source_payload(
                client=client,
                source_key=iflow_source_key,
                config=iflow_source_cfg,
                start_date=start_date,
                end_date=end_date,
                limit=max_rows,
                offset=0,
                include_total_count=False,
                search=correlation_search_expression,
                columns=iflow_source_columns[:120],
            )
            iflow_via_correlation_raw_rows = correlation_payload.get("records", [])
        except Exception as source_error:
            source_errors.setdefault(iflow_source_key, []).append(str(source_error))

    iflow_combined_rows = _dedupe_rows(
        iflow_source_key,
        list(iflow_via_monitoring_rows) + list(iflow_via_correlation_raw_rows),
    )

    iflow_source_meta = client._report_source(iflow_source_key)
    iflow_table_reference = str(
        iflow_source_meta.get("table")
        or iflow_source_meta.get("table_name")
        or iflow_source_meta.get("name")
        or SOURCE_CONFIG[iflow_source_key].get("description")
    )

    iflow_correlation_diagnostics.update(
        {
            "processing_events_found": len(processing_events_for_iflow),
            "unique_monitoring_ids_found": len(monitoring_id_values),
            "iflow_logs_retrieved_from_monitoring_ids": len(iflow_via_monitoring_rows),
            "unique_correlation_ids_found": len(correlation_id_values),
            "additional_iflow_logs_retrieved_from_correlation_ids": len(iflow_via_correlation_raw_rows),
            "final_deduplicated_iflow_logs": len(iflow_combined_rows),
            "monitoring_id_columns": sorted(iflow_monitoring_columns),
            "correlation_id_columns": sorted(iflow_correlation_columns),
            "processing_event_monitoring_id_columns_detected": sorted(monitoring_id_columns_detected),
            "iflow_record_correlation_id_columns_detected": sorted(correlation_id_columns_detected),
            "monitoring_ids": sorted(monitoring_id_values),
            "correlation_ids": sorted(correlation_id_values),
            "iflow_tables_queried": [iflow_table_reference],
            "monitoring_id_query_predicates": [monitoring_search_expression] if monitoring_search_expression else [],
            "correlation_id_query_predicates": [correlation_search_expression] if correlation_search_expression else [],
            "verbose_summary": {
                "Processing Events Found": len(processing_events_for_iflow),
                "Unique Monitoring IDs Extracted": sorted(monitoring_id_values),
                "IFlow Table(s) Queried": [iflow_table_reference],
                "Monitoring ID Column Used": sorted(iflow_monitoring_columns),
                "IFlow Records Found Via Monitoring IDs": len(iflow_via_monitoring_rows),
                "Unique Correlation IDs Extracted": sorted(correlation_id_values),
                "Additional IFlow Records Found Via Correlation IDs": len(iflow_via_correlation_raw_rows),
                "Final Deduplicated IFlow Records": len(iflow_combined_rows),
                "Monitoring ID Query Predicates": [monitoring_search_expression] if monitoring_search_expression else [],
                "Correlation ID Query Predicates": [correlation_search_expression] if correlation_search_expression else [],
            },
        }
    )

    source_sections.append(
        {
            "section_key": "iflows",
            "label": "IFlow Logs",
            "source_key": iflow_source_key,
            "count": len(iflow_combined_rows),
            "records": iflow_combined_rows,
        }
    )

    stage_metrics.append(
        {
            "stage": len(stage_metrics) + 1,
            "name": f"related_lookup_{iflow_source_key}",
            "source_key": iflow_source_key,
            "reason_included": "Matched iFlow logs via monitoring_id from Processing Events and expanded via correlation_id from iFlow logs",
            "correlation_key": "processing_events.monitoring_id -> cpi_logs.monitoring_id; then cpi_logs.correlation_id -> cpi_logs.correlation_id",
            "correlation_values": sorted((set(monitoring_id_values) | set(correlation_id_values)))[:50],
            "discovered_records": len(iflow_via_monitoring_raw_rows) + len(iflow_via_correlation_raw_rows),
            "deduplicated_records": len(iflow_combined_rows),
            "search_expression": " OR ".join(
                [expression for expression in [monitoring_search_expression, correlation_search_expression] if expression]
            ),
            "search_expressions_attempted": [
                expression
                for expression in [monitoring_search_expression, correlation_search_expression]
                if expression
            ],
            "enrichment_attempted": bool(monitoring_id_values),
            "errors": source_errors.get(iflow_source_key, []),
        }
    )

    app.logger.info("ICN Search Value: %s", search_value)
    app.logger.info("Normalized ICN Values Evaluated: %s", normalized_icn_values)
    app.logger.info("XSJ Records Found Via ICN Pattern: %s", xsj_xap_icn_pattern_counts.get("xsj-logs", 0))
    app.logger.info("XAP Records Found Via ICN Pattern: %s", xsj_xap_icn_pattern_counts.get("xap-logs", 0))
    app.logger.info("Search Predicate Used: %s", icn_log_details_expression)

    section_order = {
        "sap-b2b-transactions": 0,
        "sap-b2b-processing-events": 1,
        "sap-cpi-logs": 2,
        "xsj-logs": 3,
        "xap-logs": 4,
    }
    source_sections = sorted(source_sections, key=lambda section: section_order.get(section.get("source_key"), 999))

    if source_errors and all(section.get("count", 0) == 0 for section in source_sections):
        raise ExplorerSearchExecutionError(
            "B2B Explorer query execution failed before any matching records could be returned.",
            diagnostics={"stage_metrics": stage_metrics, "source_errors": source_errors},
        )

    timeline = _explorer_build_unified_timeline(
        source_sections,
        correlation_paths_by_source={
            "sap-b2b-transactions": ["icn_exact_or_discovered"],
            "sap-b2b-processing-events": ["doc_id_exact_match"],
            "sap-cpi-logs": ["monitoring_or_correlation_match"],
            "xsj-logs": ["icn_log_details_match"],
            "xap-logs": ["icn_log_details_match"],
        },
    )

    total_events = sum(section.get("count", 0) for section in source_sections)
    explosion_analysis = []
    cumulative = 0
    for stage in stage_metrics:
        cumulative += int(stage.get("deduplicated_records", 0))
        explosion_analysis.append(
            {
                "stage": stage.get("stage"),
                "name": stage.get("name"),
                "discovered_records": stage.get("discovered_records", 0),
                "deduplicated_records": stage.get("deduplicated_records", 0),
                "cumulative_deduplicated_records": cumulative,
                "reason_included": stage.get("reason_included"),
                "correlation_key": stage.get("correlation_key"),
            }
        )

    grouped_results = [
        {
            "source_group": section.get("label"),
            "count": section.get("count"),
            "records": [
                {
                    "event_id": _explorer_record_fingerprint(section.get("source_key"), row),
                    "timestamp": _explorer_timestamp_for_row(section.get("source_key"), row),
                    "source_key": section.get("source_key"),
                    "record": row,
                }
                for row in section.get("records", [])
            ],
        }
        for section in source_sections
    ]

    all_schema_columns = sorted(str(column) for column in tx_columns)
    searched_icn_column_set = set(searched_icn_columns)
    icn_like_schema_columns = sorted(
        {
            str(column)
            for column in tx_columns
            if any(token in str(column).lower() for token in (EXPLORER_ICN_PRIMARY_HINTS + EXPLORER_ICN_DIRECTIONAL_HINTS))
        }
    )

    return {
        "search_type": search_type,
        "search_value": search_value,
        "start_date": start_date,
        "end_date": end_date,
        "total_events": total_events,
        "datasource_sections": source_sections,
        "datasource_groups": grouped_results,
        "timeline": timeline,
        "investigation_stages": stage_metrics,
        "expansion_analysis": explosion_analysis,
        "execution_diagnostics": {
            "source_errors": source_errors,
            "exact_icn_columns": exact_icn_columns,
            "identifier_terms_used": identifier_terms[:200],
            "processing_events": processing_events_diagnostics,
            "iflow_correlation": iflow_correlation_diagnostics,
            "icn_log_details_search": {
                "icn_search_value": search_value,
                "normalized_icn_values_evaluated": normalized_icn_values,
                "canonical_icn_value": canonical_icn_value,
                "xsj_records_found_via_icn_pattern": xsj_xap_icn_pattern_counts.get("xsj-logs", 0),
                "xap_records_found_via_icn_pattern": xsj_xap_icn_pattern_counts.get("xap-logs", 0),
                "search_predicate_used": icn_log_details_expression,
            },
            "icn_field_discovery": {
                "currently_searched_fields": searched_icn_columns,
                "legacy_icn_predicate_fields": icn_legacy_columns,
                "sender_receiver_exact_fields": exact_icn_columns,
                "candidate_reasons_by_field": icn_candidate_meta.get("reasons_by_column", {}),
                "excluded_by_rule_fields": icn_candidate_meta.get("excluded_by_rule", {}),
                "not_currently_searched_legacy_fields": [
                    column for column in icn_legacy_columns if column not in searched_icn_column_set
                ],
                "icn_like_schema_fields_not_currently_searched": [
                    column for column in icn_like_schema_columns if column not in searched_icn_column_set
                ],
                "all_transaction_schema_fields": all_schema_columns,
                "schema_candidate_field_count": len(searched_icn_columns),
            },
        },
        "capabilities": {
            "deterministic_exact_icn_search": True,
            "simple_datasource_sections": True,
            "correlation_visualisation_enabled": False,
        },
        "search_definition": {
            "icn": {
                "description": "Business-level ICN search across schema-discovered interchange/control/reference fields (exact + contains matching).",
                "currently_searched_fields": searched_icn_columns,
                "legacy_sender_receiver_fields": exact_icn_columns,
                "related_lookup_sources": [source_key for source_key, _, _ in related_source_order],
            }
        },
    }


@app.route("/api/b2b-explorer/search", methods=["POST"])
def api_b2b_explorer_search():
    """Run unified B2B Explorer correlation search across configured sources."""
    try:
        payload = request.get_json(silent=True) or {}
        search_type = str(payload.get("search_type") or payload.get("type") or "").strip().lower()
        search_value = str(payload.get("search_value") or payload.get("value") or "").strip()

        if search_type not in EXPLORER_SEARCH_TYPES:
            raise ValueError("search_type must be filename or icn")
        if not search_value:
            raise ValueError("search_value is required")

        start_date, end_date = _explorer_normalize_timeframe(payload)
        result = run_b2b_explorer_search(
            search_type=search_type,
            search_value=search_value,
            start_date=start_date,
            end_date=end_date,
        )

        return jsonify(
            {
                "status": "success",
                "result": result,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except ExplorerSearchExecutionError as error:
        return jsonify(
            {
                "status": "error",
                "error_type": "explorer_execution_error",
                "message": str(error),
                "friendly_message": make_user_friendly_error(error, fallback="B2B Explorer search failed."),
                "diagnostics": error.diagnostics,
                "timestamp": datetime.now().isoformat(),
            }
        ), 400
    except Exception as error:
        return jsonify(
            {
                "status": "error",
                "error_type": "unexpected_error",
                "message": str(error),
                "friendly_message": make_user_friendly_error(error, fallback="B2B Explorer search failed."),
                "timestamp": datetime.now().isoformat(),
            }
        ), 400


@app.before_request
def ensure_background_alarm_scheduler():
    """Ensure the alarm scheduler thread is running for this process."""
    ensure_alarm_scheduler_running()


@app.route("/")
def dashboard():
    """Main dashboard page."""
    return render_template("dashboard.html", initial_widgets=load_saved_widgets())


@app.route("/template-assets/<path:filename>")
def template_asset(filename):
    """Serve template-adjacent assets such as the favicon."""
    return send_from_directory(app.template_folder, filename)


@app.route("/api/dashboard-data")
def api_dashboard_data():
    """Return fast counts and limited latest-row previews for each source in a date range."""
    try:
        start_date, end_date = normalize_request_args()
        searches = {
            source_key: request.args.get(f"search_{source_key}", "").strip() or None
            for source_key in SOURCE_CONFIG
        }
        sources = fetch_all_source_payloads(start_date, end_date, searches=searches)

        total_records = sum(source["count"] for source in sources)

        return jsonify(
            {
                "status": "success",
                "message": "Data retrieved successfully",
                "start_date": start_date,
                "end_date": end_date,
                "total_records": total_records,
                "sources": sources,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify(
            {
                "status": "error",
                "message": str(e),
                "start_date": request.args.get("start_date"),
                "end_date": request.args.get("end_date"),
                "total_records": 0,
                "sources": [],
                "timestamp": datetime.now().isoformat(),
            }
        ), 500


@app.route("/api/health")
def api_health():
    """Health check endpoint."""
    try:
        client = get_dremio_client()
        connection_ok = client.test_connection()

        return jsonify(
            {
                "status": "healthy" if connection_ok else "degraded",
                "data_connection": "connected" if connection_ok else "disconnected",
                "timestamp": datetime.now().isoformat(),
                "row_cache": dashboard_row_cache.stats(),
            }
        )
    except Exception as e:
        return jsonify(
            {
                "status": "unhealthy",
                "error": str(e),
                "timestamp": datetime.now().isoformat(),
            }
        ), 500


def normalize_source_key(source):
    """Map supported source aliases to canonical source keys."""
    if source in {"sap-b2b", "sap-b2b-transactions"}:
        return "sap-b2b-transactions"
    if source in {"sap-events", "sap-b2b-events", "sap-b2b-processing-events"}:
        return "sap-b2b-processing-events"
    if source in {"sap-cpi", "sap-cpi-logs"}:
        return "sap-cpi-logs"
    if source in {"xsj", "xsj-logs"}:
        return "xsj-logs"
    if source in {"xap", "xap-logs"}:
        return "xap-logs"

    return None


def invalid_source_response():
    """Return a consistent invalid-source API response."""
    return jsonify(
        {
            "error": (
                "Invalid source. Use sap-b2b-transactions, "
                "sap-b2b-processing-events, sap-cpi-logs, xsj-logs, or xap-logs"
            )
        }
    ), 400


@app.route("/api/cache-stats")
def api_cache_stats():
    """Return dashboard row-cache diagnostics."""
    return jsonify(
        {
            "status": "success",
            "timestamp": datetime.now().isoformat(),
            "row_cache": dashboard_row_cache.stats(),
        }
    )


@app.route("/api/report-sources")
def api_report_sources():
    """Return data sources that can be used by custom report widgets."""
    try:
        sync_dremio_advanced_sources()
        client = get_dremio_client()
        return jsonify(
            {
                "status": "success",
                "sources": client.get_report_sources_metadata(),
                "report_types": ["table", "metric", "bar", "pie", "line", "trend"],
                "measure_types": ["count", "count_distinct", "sum", "avg", "min", "max"],
                "time_grains": ["minute", "hour", "day", "week", "month"],
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e), "sources": []}), 500


@app.route("/api/filter-assist/metadata")
def api_filter_assist_metadata():
    """Return filter column/operator metadata for IntelliSense-style builders."""
    try:
        source = request.args.get("source", "").strip()
        if not source:
            raise ValueError("source is required")

        partial = request.args.get("partial", "").strip().lower()

        sync_dremio_advanced_sources()
        client = get_dremio_client()
        client._report_source(source)
        columns = client.get_filter_columns_metadata(source)
        if partial:
            columns = [column for column in columns if partial in str(column.get("name") or "").lower()]

        return jsonify(
            {
                "status": "success",
                "source": source,
                "columns": columns,
                "operators": DremioClient.FILTER_SUGGESTION_OPERATORS,
                "logical_operators": DremioClient.FILTER_SUGGESTION_LOGICAL_OPERATORS,
                "syntax_constructs": DremioClient.FILTER_SUGGESTION_SYNTAX_CONSTRUCTS,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/filter-assist/values")
def api_filter_assist_values():
    """Return filter value suggestions for one source column."""
    try:
        source = request.args.get("source", "").strip()
        column = request.args.get("column", "").strip()
        if not source:
            raise ValueError("source is required")
        if not column:
            raise ValueError("column is required")

        partial = request.args.get("partial", "").strip()
        search = request.args.get("search", "").strip() or None
        start_date = request.args.get("start_date", "").strip() or None
        end_date = request.args.get("end_date", "").strip() or None
        limit = parse_positive_int_arg("limit", default=20, minimum=1, maximum=50)

        if search:
            validate_widget_backend_filter(search)

        history_suggestions = filter_history_value_suggestions(source, column, partial=partial, limit=limit * 2)
        sync_dremio_advanced_sources()
        client = get_dremio_client()
        client._report_source(source)
        distinct_suggestions = [
            {
                "value": suggestion.get("value"),
                "frequency": int(suggestion.get("frequency") or 0),
                "origin": "distinct",
            }
            for suggestion in client.get_filter_value_suggestions(
                source_key=source,
                column=column,
                search=search,
                partial=partial,
                limit=limit * 2,
                start_date=start_date,
                end_date=end_date,
            )
        ]
        suggestions = merge_filter_value_suggestions(history_suggestions, distinct_suggestions, limit=limit)

        return jsonify(
            {
                "status": "success",
                "source": source,
                "column": column,
                "suggestions": suggestions,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/filter-assist/validate")
def api_filter_assist_validate():
    """Validate a backend filter expression against one source using the authoritative backend parser."""
    try:
        source = request.args.get("source", "").strip()
        if not source:
            raise ValueError("source is required")

        search = request.args.get("search", "")
        search = str(search or "").strip()

        sync_dremio_advanced_sources()
        client = get_dremio_client()
        source_config = client._report_source(source)
        available_columns = client._report_source_columns(source_config)

        fields = client._search_field_names(search)
        if fields:
            client._validate_report_columns(fields, available_columns, "Backend filter field")

        # Parse/validate with the same parser used by query generation.
        sql_clause = client._search_filter_clause(search) if search else ""

        return jsonify(
            {
                "status": "success",
                "valid": True,
                "source": source,
                "search": search,
                "fields": fields,
                "sql_clause": sql_clause.strip(),
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify(
            {
                "status": "error",
                "valid": False,
                "message": make_user_friendly_error(e),
                "timestamp": datetime.now().isoformat(),
            }
        ), 400


@app.route("/api/report-preview", methods=["POST"])
def api_report_preview():
    """Preview one custom report widget using a controlled Dremio query."""
    try:
        sync_dremio_advanced_sources()
        incoming = request.get_json(silent=True) or {}
        config = normalize_widget_config(incoming)
        resolved_start, resolved_end, timespan = resolve_widget_timespan_range(config)

        widget_type = config.get("type")
        is_table_widget = widget_type == "table"
        effective_config = dict(config)
        max_page_size = 1000

        try:
            page = int(incoming.get("page", 1))
        except (TypeError, ValueError):
            page = 1
        page = max(1, page)

        default_page_size = 200
        if is_table_widget:
            try:
                default_page_size = int(config.get("limit", 200))
            except (TypeError, ValueError):
                default_page_size = 200

        try:
            page_size = int(incoming.get("page_size", default_page_size))
        except (TypeError, ValueError):
            page_size = default_page_size
        page_size = min(max(page_size, 1), max_page_size)

        offset = (page - 1) * page_size if is_table_widget else None
        query_limit = page_size + 1 if is_table_widget else config.get("limit")
        include_total_count = bool(
            is_table_widget
            and str(incoming.get("include_total_count", "false")).strip().lower() in {"1", "true", "yes", "y", "on"}
        )

        client = get_dremio_client()
        total_count = None
        has_more = False
        payload = None
        default_sort_column = "extraction_ts"

        if is_table_widget:
            source_meta = client._report_source(config.get("source"))
            available_columns = client._report_source_columns(source_meta)
            source_config = SOURCE_CONFIG.get(config.get("source"))
            default_sort_column = (
                (source_config or {}).get("cursor_column")
                or source_meta.get("timestamp_column")
                or (available_columns[0] if available_columns else "extraction_ts")
            )
            effective_config = {
                **config,
                "columns": _normalize_table_preview_columns(
                    config.get("columns"),
                    available_columns,
                    default_sort_column,
                ),
                "sort": _normalize_table_preview_sort(
                    config.get("sort"),
                    available_columns,
                    default_sort_column,
                ),
            }

        prefetch_key = (
            _report_prefetch_key(effective_config, resolved_start, resolved_end, page_size)
            if is_table_widget
            else None
        )

        if is_table_widget and page > 1:
            cached_page = _report_page_cache_get(prefetch_key, page)
            if cached_page is not None:
                has_more = bool(cached_page.get("has_more"))
                total_count = cached_page.get("total_count")
                payload = {
                    "columns": cached_page.get("columns", []),
                    "records": cached_page.get("records", []),
                }
                return jsonify(
                    {
                        "status": "success",
                        "config": {
                            **effective_config,
                            "timespan": timespan,
                            "start_date": resolved_start,
                            "end_date": resolved_end,
                        },
                        "timespan": timespan,
                        "start_date": resolved_start,
                        "end_date": resolved_end,
                        "columns": payload["columns"],
                        "records": payload["records"],
                        "row_count": len(payload["records"]),
                        "pagination": {
                            "page": page,
                            "page_size": page_size,
                            "offset": offset,
                            "has_previous": page > 1,
                            "has_more": has_more,
                            "total_count": total_count,
                        },
                        "prefetch": {
                            "active": True,
                            "from_cache": True,
                        },
                        "timestamp": datetime.now().isoformat(),
                    }
                )

        if is_table_widget and effective_config.get("source") in SOURCE_CONFIG:
            source_config = SOURCE_CONFIG[effective_config.get("source")]
            sort_config = effective_config.get("sort") or {}
            sort_fields = sort_config.get("fields") if isinstance(sort_config.get("fields"), list) else []
            primary_sort = sort_fields[0] if sort_fields else sort_config
            sort_column = str((primary_sort or {}).get("column") or default_sort_column).strip()
            sort_direction = str((primary_sort or {}).get("direction") or "desc").strip().lower()

            normalized_sort_column = sort_column.replace('"', "").lower()
            normalized_default_sort_column = str(default_sort_column).replace('"', "").lower()

            if normalized_sort_column == normalized_default_sort_column and sort_direction == "desc":
                source_payload = fetch_source_payload(
                    client,
                    effective_config.get("source"),
                    source_config,
                    resolved_start,
                    resolved_end,
                    limit=query_limit,
                    offset=offset,
                    include_total_count=include_total_count,
                    search=(effective_config.get("search") or "").strip() or None,
                    columns=effective_config.get("columns"),
                )
                if include_total_count:
                    total_count = source_payload.get("count")
                source_records = source_payload.get("records", [])
                if len(source_records) > page_size:
                    has_more = True
                    source_records = source_records[:page_size]
                elif total_count is not None:
                    has_more = (offset + len(source_records)) < int(total_count)
                else:
                    has_more = len(source_records) == page_size

                available_columns = set(source_payload.get("columns") or [])
                selected_columns = [
                    column for column in (effective_config.get("columns") or [default_sort_column])
                    if column in available_columns
                ] or (source_payload.get("columns") or [])

                payload = {
                    "columns": selected_columns,
                    "records": [
                        {column: record.get(column) for column in selected_columns}
                        for record in source_records
                    ],
                }

        if payload is None:
            report_df = client.get_report_data(
                source_key=effective_config.get("source"),
                start_date=resolved_start,
                end_date=resolved_end,
                report_type=widget_type,
                dimension=effective_config.get("dimension"),
                measure=effective_config.get("measure"),
                search=(effective_config.get("search") or "").strip() or None,
                time_grain=effective_config.get("time_grain"),
                trend_series=effective_config.get("trend_series"),
                columns=effective_config.get("columns"),
                sort=effective_config.get("sort"),
                limit=query_limit if is_table_widget else effective_config.get("limit"),
                offset=offset,
                include_total_count=include_total_count,
            )

            total_count, clean_df = extract_embedded_total_count(report_df)
            if is_table_widget and len(clean_df) > page_size:
                has_more = True
                clean_df = clean_df.iloc[:page_size].copy()
            elif is_table_widget and total_count is not None:
                has_more = (offset + len(clean_df)) < int(total_count)
            elif is_table_widget:
                has_more = len(clean_df) == page_size

            payload = dataframe_to_payload(clean_df)

        if is_table_widget:
            _report_page_cache_set(
                prefetch_key,
                page,
                page_size,
                payload.get("columns", []),
                payload.get("records", []),
                has_more,
                total_count=total_count,
            )

        prefetch_info = None
        # Background page prefetch is intentionally disabled by default while table
        # loading performance is benchmarked and optimized on the primary retrieval
        # path. Set REPORT_BACKGROUND_PREFETCH_ENABLED=true to re-enable it for
        # controlled testing, and still allow individual requests to opt out with
        # background_prefetch=false.
        background_prefetch_enabled = str(os.getenv("REPORT_BACKGROUND_PREFETCH_ENABLED", "false")).strip().lower() in {
            "1",
            "true",
            "yes",
            "y",
            "on",
        }
        should_prefetch = bool(
            background_prefetch_enabled
            and is_table_widget
            and page == 1
            and has_more
            and str(incoming.get("background_prefetch", "false")).strip().lower() in {"1", "true", "yes", "y", "on"}
        )
        if should_prefetch:
            prefetch_job = _start_or_reuse_table_prefetch_job(
                config=effective_config,
                start_date=resolved_start,
                end_date=resolved_end,
                page_size=page_size,
                has_more=has_more,
                total_count=total_count,
            )
            if prefetch_job:
                max_cached_page = _report_page_cache_max_page(prefetch_job.get("prefetch_key"))
                fetched_pages = max(
                    int(prefetch_job.get("fetched_pages", 1)),
                    int(max_cached_page or 0),
                )
                total_pages_estimate = prefetch_job.get("total_pages_estimate")
                if total_pages_estimate is None and total_count is not None:
                    total_pages_estimate = max(
                        1,
                        int((int(total_count) + int(page_size) - 1) // int(page_size)),
                    )

                progress_percent = None
                if total_pages_estimate:
                    progress_percent = round(
                        min(100.0, (fetched_pages / max(1, int(total_pages_estimate))) * 100.0),
                        1,
                    )

                prefetch_info = {
                    "active": prefetch_job.get("status") in {"queued", "running"},
                    "job_id": prefetch_job.get("job_id"),
                    "status": prefetch_job.get("status"),
                    "message": prefetch_job.get("message"),
                    "fetched_pages": fetched_pages,
                    "max_cached_page": max_cached_page,
                    "total_pages_estimate": total_pages_estimate,
                    "progress_percent": progress_percent,
                }

        return jsonify(
            {
                "status": "success",
                "config": {
                    **effective_config,
                    "timespan": timespan,
                    "start_date": resolved_start,
                    "end_date": resolved_end,
                },
                "timespan": timespan,
                "start_date": resolved_start,
                "end_date": resolved_end,
                "columns": payload["columns"],
                "records": payload["records"],
                "row_count": len(payload["records"]),
                "pagination": (
                    {
                        "page": page,
                        "page_size": page_size,
                        "offset": offset,
                        "has_previous": page > 1,
                        "has_more": has_more,
                        "total_count": total_count,
                    }
                    if is_table_widget
                    else None
                ),
                "prefetch": prefetch_info,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e), "columns": [], "records": []}), 400


@app.route("/api/report-prefetch-status/<job_id>")
def api_report_prefetch_status(job_id):
    """Return background table-prefetch job status for widget progress UI."""
    _cleanup_report_prefetch_state()

    with report_prefetch_jobs_lock:
        job = report_prefetch_jobs.get(job_id)
        if not job:
            return jsonify({"status": "error", "message": "Prefetch job not found"}), 404

        max_cached_page = _report_page_cache_max_page(job.get("prefetch_key"))
        fetched_pages = max(
            int(job.get("fetched_pages", 1)),
            int(max_cached_page or 0),
        )
        total_pages_estimate = job.get("total_pages_estimate")
        if total_pages_estimate is None and job.get("total_count") is not None:
            page_size = max(1, int(job.get("page_size", 1)))
            total_pages_estimate = max(
                1,
                int((int(job.get("total_count")) + page_size - 1) // page_size),
            )

        progress_percent = None
        if total_pages_estimate:
            progress_percent = round(
                min(100.0, (fetched_pages / max(1, int(total_pages_estimate))) * 100.0),
                1,
            )

        return jsonify(
            {
                "status": "success",
                "job": {
                    "job_id": job.get("job_id"),
                    "state": job.get("status"),
                    "message": job.get("message"),
                    "fetched_pages": fetched_pages,
                    "max_cached_page": max_cached_page,
                    "total_pages_estimate": total_pages_estimate,
                    "progress_percent": progress_percent,
                    "has_more": job.get("has_more"),
                    "total_count": job.get("total_count"),
                    "error": job.get("error"),
                    "updated_at": job.get("updated_at"),
                    "completed_at": job.get("completed_at"),
                },
                "timestamp": datetime.now().isoformat(),
            }
        )


@app.route("/api/report-drilldown", methods=["POST"])
def api_report_drilldown():
    """Return raw rows contributing to one selected trend bucket or category slice/bar."""
    try:
        incoming = request.get_json(silent=True) or {}
        incoming_widget = incoming.get("widget") if isinstance(incoming.get("widget"), dict) else incoming
        point = incoming.get("point") if isinstance(incoming.get("point"), dict) else {}

        widget = normalize_widget_config(incoming_widget)
        widget_type = str(widget.get("type") or "").strip().lower()

        if widget_type not in (TREND_DRILLDOWN_TYPES | CATEGORY_DRILLDOWN_TYPES | METRIC_DRILLDOWN_TYPES):
            raise ValueError("Drill-down is supported for trend, metric, bar, and pie-style widgets only.")

        try:
            page = int(incoming.get("page", 1))
        except (TypeError, ValueError):
            page = 1
        page = max(1, page)

        try:
            page_size = int(incoming.get("page_size", REPORT_DRILLDOWN_DEFAULT_PAGE_SIZE))
        except (TypeError, ValueError):
            page_size = REPORT_DRILLDOWN_DEFAULT_PAGE_SIZE
        page_size = min(max(1, page_size), REPORT_DRILLDOWN_MAX_PAGE_SIZE)
        offset = (page - 1) * page_size

        if widget_type in TREND_DRILLDOWN_TYPES:
            bucket_value = (
                point.get("raw_label")
                or point.get("bucket")
                or point.get("dimension")
                or point.get("selected_period")
            )
            if not bucket_value:
                raise ValueError("Selected trend bucket value is required.")

            time_grain = point.get("time_grain") or widget.get("time_grain") or "day"
            query_start, query_end, normalized_grain = _resolve_drilldown_bucket_window(bucket_value, time_grain)
            query_search = (widget.get("search") or "").strip() or None

            selected_series_name = str(point.get("series") or "").strip()
            if selected_series_name:
                selected_series = next(
                    (
                        series for series in (widget.get("trend_series") or [])
                        if str(series.get("name") or "").strip() == selected_series_name
                    ),
                    None,
                )
                selected_series_search = str((selected_series or {}).get("search") or "").strip()
                if selected_series_search:
                    query_search = (
                        f"({query_search}) AND ({selected_series_search})"
                        if query_search
                        else selected_series_search
                    )

            bucket_payload = {
                "start": query_start,
                "end": query_end,
                "time_grain": normalized_grain,
            }
            point_payload = {
                "raw_label": str(bucket_value),
                "display_label": point.get("display_label") or str(bucket_value),
                "metric_value": point.get("value"),
                **({"series": selected_series_name} if selected_series_name else {}),
            }
        elif widget_type in METRIC_DRILLDOWN_TYPES:
            query_start, query_end, _ = resolve_widget_timespan_range(widget)
            normalized_grain = widget.get("time_grain") or "day"
            query_search = (widget.get("search") or "").strip() or None
            selected_label = (
                point.get("display_label")
                or point.get("raw_label")
                or "All records"
            )
            bucket_payload = {
                "start": query_start,
                "end": query_end,
                "time_grain": normalized_grain,
            }
            point_payload = {
                "raw_label": str(point.get("raw_label") or "__metric_total__"),
                "display_label": str(selected_label),
                "metric_value": point.get("value"),
            }
        else:
            selected_category = (
                point.get("raw_label")
                or point.get("dimension")
                or point.get("selected_category")
            )
            if selected_category is None or str(selected_category).strip() == "":
                raise ValueError("Selected category value is required for chart segment drill-down.")

            query_start, query_end, _ = resolve_widget_timespan_range(widget)
            normalized_grain = widget.get("time_grain") or "day"
            query_search = _build_category_drilldown_search(
                widget.get("search"),
                widget.get("dimension"),
                str(selected_category),
            )
            bucket_payload = {
                "start": query_start,
                "end": query_end,
                "time_grain": normalized_grain,
            }
            point_payload = {
                "raw_label": str(selected_category),
                "display_label": point.get("display_label") or str(selected_category),
                "metric_value": point.get("value"),
            }

        client = get_dremio_client()
        source = client._report_source(widget.get("source"))
        available_columns = client._report_source_columns(source)
        selected_columns = _default_drilldown_columns(available_columns, source["timestamp_column"])

        report_df = client.get_report_data(
            source_key=widget.get("source"),
            start_date=query_start,
            end_date=query_end,
            report_type="table",
            dimension=widget.get("dimension"),
            measure=widget.get("measure"),
            search=query_search,
            time_grain=normalized_grain,
            columns=selected_columns,
            sort={
                "column": source["timestamp_column"],
                "direction": "desc",
            },
            limit=page_size,
            offset=offset,
            include_total_count=(page == 1),
        )

        total_count, clean_df = extract_embedded_total_count(report_df)
        payload = dataframe_to_payload(clean_df)
        if total_count is None:
            metric_value = point.get("value")
            try:
                total_count = max(0, int(metric_value))
            except (TypeError, ValueError):
                total_count = offset + len(payload["records"])

        has_more = (offset + len(payload["records"])) < int(total_count)

        return jsonify(
            {
                "status": "success",
                "widget": {
                    "id": widget.get("id"),
                    "title": widget.get("title"),
                    "type": widget.get("type"),
                    "source": widget.get("source"),
                    "time_grain": normalized_grain,
                },
                "point": point_payload,
                "bucket": bucket_payload,
                "columns": payload["columns"],
                "records": payload["records"],
                "row_count": len(payload["records"]),
                "total_count": int(total_count),
                "pagination": {
                    "page": page,
                    "page_size": page_size,
                    "offset": offset,
                    "has_previous": page > 1,
                    "has_more": has_more,
                },
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify(
            {
                "status": "error",
                "message": make_user_friendly_error(
                    e,
                    fallback="Widget drill-down query failed.",
                    operation="drilldown",
                ),
                "columns": [],
                "records": [],
            }
        ), 400


@app.route("/api/advanced-sources", methods=["GET"])
def api_advanced_sources():
    """Return persisted advanced UNION source definitions."""
    sync_dremio_advanced_sources()
    return jsonify(
        {
            "status": "success",
            "advanced_sources": list_advanced_sources(),
            "timestamp": datetime.now().isoformat(),
        }
    )


@app.route("/api/advanced-sources/validate-sql", methods=["POST"])
def api_validate_advanced_source_sql():
    """Validate/preview a user-authored advanced-source SQL query."""
    try:
        payload = request.get_json(silent=True) or {}
        validation = validate_advanced_source_sql_query(
            sql_query=payload.get("sql_query"),
            lookback_amount=payload.get("lookback_amount", 24),
            lookback_unit=payload.get("lookback_unit", "hour"),
            preview_limit=payload.get("preview_limit", 200),
            requested_timestamp_column=payload.get("timestamp_column"),
        )
        return jsonify(
            {
                "status": "success",
                **validation,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/advanced-sources", methods=["POST"])
def api_create_advanced_source():
    """Create an advanced UNION source definition."""
    try:
        source, _ = upsert_advanced_source(request.get_json(silent=True) or {})
        return jsonify({"status": "success", "advanced_source": source, "timestamp": datetime.now().isoformat()}), 201
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/advanced-sources/<source_id>", methods=["PUT"])
def api_update_advanced_source(source_id):
    """Update an existing advanced UNION source definition."""
    try:
        source, _ = upsert_advanced_source(request.get_json(silent=True) or {}, existing_id=source_id)
        return jsonify({"status": "success", "advanced_source": source, "timestamp": datetime.now().isoformat()})
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/advanced-sources/<source_id>/dependencies", methods=["GET"])
def api_advanced_source_dependencies(source_id):
    """Return widgets currently using one advanced source."""
    normalized_source_id = str(source_id or "").strip()
    dependent_widgets = list_widgets_using_advanced_source(normalized_source_id)

    return jsonify(
        {
            "status": "success",
            "advanced_source_id": normalized_source_id,
            "dependent_widget_count": len(dependent_widgets),
            "dependent_widgets": dependent_widgets,
            "timestamp": datetime.now().isoformat(),
        }
    )


@app.route("/api/advanced-sources/<source_id>", methods=["DELETE"])
def api_delete_advanced_source(source_id):
    """Delete one advanced UNION source definition."""
    normalized_source_id = str(source_id or "").strip()
    dependent_widgets = list_widgets_using_advanced_source(normalized_source_id)

    if dependent_widgets:
        return jsonify(
            {
                "status": "blocked",
                "message": (
                    f"Delete blocked: advanced source '{normalized_source_id}' is currently used by "
                    f"{len(dependent_widgets)} widget(s)."
                ),
                "advanced_source_id": normalized_source_id,
                "dependent_widget_count": len(dependent_widgets),
                "dependent_widgets": dependent_widgets,
                "timestamp": datetime.now().isoformat(),
            }
        ), 409

    deleted = delete_advanced_source(normalized_source_id)
    if not deleted:
        return jsonify({"status": "error", "message": "Advanced source not found"}), 404

    return jsonify({"status": "success", "deleted_id": normalized_source_id, "timestamp": datetime.now().isoformat()})


@app.route("/api/widgets", methods=["GET"])
def api_widgets():
    """Return saved custom report widgets."""
    return jsonify(
        {
            "status": "success",
            "widgets": load_saved_widgets(),
            "timestamp": datetime.now().isoformat(),
        }
    )


@app.route("/api/widgets", methods=["POST"])
def api_create_widget():
    """Create and persist a custom report widget."""
    try:
        widget = normalize_widget_config(request.get_json(silent=True) or {})
        widgets = load_saved_widgets()
        widgets.append(widget)
        save_widgets(widgets)

        return jsonify({"status": "success", "widget": widget, "timestamp": datetime.now().isoformat()}), 201
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/widgets/<widget_id>", methods=["PUT"])
def api_update_widget(widget_id):
    """Update a persisted custom report widget."""
    try:
        widgets = load_saved_widgets()
        existing_widget = next((widget for widget in widgets if widget.get("id") == widget_id), None)
        if not existing_widget:
            return jsonify({"status": "error", "message": "Widget not found"}), 404

        incoming = request.get_json(silent=True) or {}
        merged = {**existing_widget, **incoming, "id": widget_id, "created_at": existing_widget.get("created_at")}
        updated_widget = normalize_widget_config(merged, existing_id=widget_id)
        widgets = [updated_widget if widget.get("id") == widget_id else widget for widget in widgets]
        save_widgets(widgets)

        return jsonify({"status": "success", "widget": updated_widget, "timestamp": datetime.now().isoformat()})
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/widgets/reorder", methods=["POST"])
def api_reorder_widgets():
    """Persist the visual order of custom report widgets."""
    try:
        payload = request.get_json(silent=True) or {}
        ordered_ids = payload.get("ids") or []
        if not isinstance(ordered_ids, list):
            raise ValueError("ids must be a list of widget ids")

        layout_updates = {}
        incoming_widgets = payload.get("widgets") or []
        if isinstance(incoming_widgets, list):
            for incoming_widget in incoming_widgets:
                if not isinstance(incoming_widget, dict):
                    continue

                widget_id = incoming_widget.get("id")
                layout = incoming_widget.get("layout")
                if widget_id and isinstance(layout, dict):
                    layout_updates[widget_id] = layout

        widgets = load_saved_widgets()
        widget_by_id = {widget.get("id"): widget for widget in widgets}
        next_widgets = []
        forced_row_break_ids = set()

        for order, widget_id in enumerate(ordered_ids):
            widget = widget_by_id.pop(widget_id, None)
            if widget:
                if widget_id in layout_updates:
                    incoming_layout = layout_updates[widget_id]
                    if incoming_layout.get("row_break_before"):
                        forced_row_break_ids.add(widget_id)

                    widget["layout"] = {
                        **(widget.get("layout") or {}),
                        **incoming_layout,
                    }

                widget["order"] = order
                widget["updated_at"] = datetime.now().isoformat()
                next_widgets.append(widget)

        for widget in widget_by_id.values():
            widget["order"] = len(next_widgets)
            next_widgets.append(widget)

        next_widgets = normalize_dashboard_widget_layouts(next_widgets, forced_row_break_ids)
        save_widgets(next_widgets)
        return jsonify({"status": "success", "widgets": next_widgets, "timestamp": datetime.now().isoformat()})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 400


@app.route("/api/widgets/<widget_id>", methods=["DELETE"])
def api_delete_widget(widget_id):
    """Delete a persisted custom report widget."""
    widgets = load_saved_widgets()
    next_widgets = [widget for widget in widgets if widget.get("id") != widget_id]

    if len(next_widgets) == len(widgets):
        return jsonify({"status": "error", "message": "Widget not found"}), 404

    save_widgets(next_widgets)
    return jsonify({"status": "success", "deleted_id": widget_id, "timestamp": datetime.now().isoformat()})


@app.route("/api/alarms", methods=["GET"])
def api_alarms():
    """Return saved alarm rules plus scheduler runtime visibility."""
    alarms = load_saved_alarms()
    enabled_count = sum(1 for alarm in alarms if alarm.get("enabled", True))
    alerting_count = sum(
        1 for alarm in alarms
        if normalize_alarm_status(alarm.get("state", {}).get("status")) == "alerting"
    )
    warning_count = sum(
        1 for alarm in alarms
        if normalize_alarm_status(alarm.get("state", {}).get("status")) == "warning"
    )
    error_count = sum(
        1 for alarm in alarms
        if str(alarm.get("state", {}).get("error") or "").strip()
    )
    healthy_count = sum(
        1 for alarm in alarms
        if normalize_alarm_status(alarm.get("state", {}).get("status")) == ALARM_OK_STATE
    )
    thread_alive = bool(alarm_scheduler_thread and alarm_scheduler_thread.is_alive())

    return jsonify(
        {
            "status": "success",
            "alarms": alarms,
            "summary": {
                "total": len(alarms),
                "enabled": enabled_count,
                "active_alerts": alerting_count,
                "warnings": warning_count,
                "healthy_rules": healthy_count,
                "evaluation_errors": error_count,
                # Backwards-compatible aliases for existing UI keys.
                "alerting": alerting_count,
                "error": error_count,
                "pending": warning_count,
            },
            "scheduler": {
                "enabled": ALARM_SCHEDULER_ENABLED,
                "interval_seconds": ALARM_SCHEDULER_INTERVAL_SECONDS,
                "running": thread_alive,
                "last_run": dict(alarm_scheduler_last_run),
            },
            "timestamp": datetime.now().isoformat(),
        }
    )


@app.route("/api/alarms", methods=["POST"])
def api_create_alarm():
    """Create and persist an alarm rule."""
    try:
        alarm = normalize_alarm_config(request.get_json(silent=True) or {})
        alarms = load_saved_alarms()
        alarms.append(alarm)
        save_alarms(alarms)

        return jsonify({"status": "success", "alarm": alarm, "timestamp": datetime.now().isoformat()}), 201
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/alarms/<alarm_id>", methods=["PUT"])
def api_update_alarm(alarm_id):
    """Update a persisted alarm rule."""
    try:
        alarms = load_saved_alarms()
        existing_alarm = next((alarm for alarm in alarms if alarm.get("id") == alarm_id), None)
        if not existing_alarm:
            return jsonify({"status": "error", "message": "Alarm not found"}), 404

        incoming = request.get_json(silent=True) or {}
        merged = {**existing_alarm, **incoming, "id": alarm_id, "created_at": existing_alarm.get("created_at")}
        updated_alarm = normalize_alarm_config(merged, existing_id=alarm_id)
        alarms = [updated_alarm if alarm.get("id") == alarm_id else alarm for alarm in alarms]
        save_alarms(alarms)

        return jsonify({"status": "success", "alarm": updated_alarm, "timestamp": datetime.now().isoformat()})
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/alarms/<alarm_id>", methods=["DELETE"])
def api_delete_alarm(alarm_id):
    """Delete a persisted alarm rule."""
    alarms = load_saved_alarms()
    next_alarms = [alarm for alarm in alarms if alarm.get("id") != alarm_id]

    if len(next_alarms) == len(alarms):
        return jsonify({"status": "error", "message": "Alarm not found"}), 404

    save_alarms(next_alarms)
    return jsonify({"status": "success", "deleted_id": alarm_id, "timestamp": datetime.now().isoformat()})


@app.route("/api/alarms/<alarm_id>/evaluate", methods=["POST"])
def api_evaluate_alarm(alarm_id):
    """Evaluate one alarm immediately."""
    try:
        alarms = load_saved_alarms()
        existing_alarm = next((alarm for alarm in alarms if alarm.get("id") == alarm_id), None)
        if not existing_alarm:
            return jsonify({"status": "error", "message": "Alarm not found"}), 404

        updated_alarm, event = evaluate_alarm_rule(existing_alarm)
        alarms = [updated_alarm if alarm.get("id") == alarm_id else alarm for alarm in alarms]
        save_alarms(alarms)

        return jsonify(
            {
                "status": "success",
                "alarm": updated_alarm,
                "event": event,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 500


@app.route("/api/alarms/evaluate-due", methods=["POST"])
def api_evaluate_due_alarms():
    """Evaluate all enabled alarms whose schedules are due."""
    try:
        result = evaluate_due_alarms_once(trigger="manual")
        return jsonify(
            {
                "status": "success",
                "evaluated_count": result["evaluated_count"],
                "evaluated": result["evaluated"],
                "alarms": result["alarms"],
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 500


@app.route("/api/alarms/scheduler-status", methods=["GET"])
def api_alarm_scheduler_status():
    """Return background alarm scheduler runtime status."""
    thread_alive = bool(alarm_scheduler_thread and alarm_scheduler_thread.is_alive())
    return jsonify(
        {
            "status": "success",
            "scheduler": {
                "enabled": ALARM_SCHEDULER_ENABLED,
                "interval_seconds": ALARM_SCHEDULER_INTERVAL_SECONDS,
                "running": thread_alive,
                "thread_name": alarm_scheduler_thread.name if thread_alive else None,
                "last_run": dict(alarm_scheduler_last_run),
            },
            "timestamp": datetime.now().isoformat(),
        }
    )


@app.route("/api/notification-destinations", methods=["GET"])
def api_notification_destinations():
    """Return notification destination metadata without exposing secrets."""
    config = load_notification_config()
    return jsonify(
        {
            "status": "success",
            "notifications_enabled": env_bool("ALARM_NOTIFICATIONS_ENABLED", default=False),
            "default_email_destination_id": os.getenv("ALARM_DEFAULT_EMAIL_DESTINATION_ID", ""),
            "destinations": [
                safe_notification_destination(destination)
                for destination in config.get("destinations", [])
                if isinstance(destination, dict)
            ],
            "recipient_groups": config.get("recipient_groups", []),
            "timestamp": datetime.now().isoformat(),
        }
    )


@app.route("/api/notification-destinations", methods=["POST"])
def api_create_notification_destination():
    """Create a reusable SMTP/direct-MX notification destination."""
    try:
        incoming = request.get_json(silent=True) or {}
        destination = normalize_notification_destination(incoming)
        config = load_notification_config()
        destinations = config.get("destinations", [])

        if any(existing_destination.get("id") == destination["id"] for existing_destination in destinations):
            raise ValueError(f"Notification destination id already exists: {destination['id']}")

        destinations.append(destination)
        config["destinations"] = destinations
        save_notification_config(config)

        return jsonify(
            {
                "status": "success",
                "destination": safe_notification_destination(destination),
                "timestamp": datetime.now().isoformat(),
            }
        ), 201
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/notification-destinations/<destination_id>", methods=["PUT"])
def api_update_notification_destination(destination_id):
    """Update reusable SMTP destination metadata without returning or resolving secrets."""
    try:
        config = load_notification_config()
        destinations = config.get("destinations", [])
        existing_destination = next(
            (destination for destination in destinations if destination.get("id") == destination_id),
            None,
        )
        if not existing_destination:
            return jsonify({"status": "error", "message": "Notification destination not found"}), 404

        incoming = request.get_json(silent=True) or {}
        requested_destination_id = str(incoming.get("id") or destination_id).strip()
        if not requested_destination_id:
            raise ValueError("Notification destination id is required")

        if requested_destination_id != destination_id and any(
            destination.get("id") == requested_destination_id for destination in destinations
        ):
            raise ValueError(f"Notification destination id already exists: {requested_destination_id}")

        merged = {**existing_destination, **incoming, "id": requested_destination_id}
        if isinstance(existing_destination.get("auth"), dict) or isinstance(incoming.get("auth"), dict):
            merged["auth"] = {
                **(existing_destination.get("auth") if isinstance(existing_destination.get("auth"), dict) else {}),
                **(incoming.get("auth") if isinstance(incoming.get("auth"), dict) else {}),
            }
        if isinstance(existing_destination.get("from"), dict) or isinstance(incoming.get("from"), dict):
            merged["from"] = {
                **(existing_destination.get("from") if isinstance(existing_destination.get("from"), dict) else {}),
                **(incoming.get("from") if isinstance(incoming.get("from"), dict) else {}),
            }
        if isinstance(existing_destination.get("tls"), dict) or isinstance(incoming.get("tls"), dict):
            merged["tls"] = {
                **(existing_destination.get("tls") if isinstance(existing_destination.get("tls"), dict) else {}),
                **(incoming.get("tls") if isinstance(incoming.get("tls"), dict) else {}),
            }

        updated_destination = normalize_notification_destination(merged, existing_id=requested_destination_id)
        config["destinations"] = [
            updated_destination if destination.get("id") == destination_id else destination
            for destination in destinations
        ]
        save_notification_config(config)

        renamed_alarm_count = 0
        if requested_destination_id != destination_id:
            alarms = load_saved_alarms()
            for alarm in alarms:
                channels = alarm.get("notifications", {}).get("channels", [])
                for channel in channels:
                    if channel.get("type") == "email" and channel.get("destination_id") == destination_id:
                        channel["destination_id"] = requested_destination_id
                        renamed_alarm_count += 1

            if renamed_alarm_count:
                save_alarms(alarms)

        return jsonify(
            {
                "status": "success",
                "destination": safe_notification_destination(updated_destination),
                "renamed_from": destination_id if requested_destination_id != destination_id else None,
                "updated_alarm_references": renamed_alarm_count,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/notification-destinations/<destination_id>", methods=["DELETE"])
def api_delete_notification_destination(destination_id):
    """Delete a reusable notification destination and remove alarm references to it."""
    try:
        config = load_notification_config()
        destinations = config.get("destinations", [])
        existing_destination = next(
            (destination for destination in destinations if destination.get("id") == destination_id),
            None,
        )
        if not existing_destination:
            return jsonify({"status": "error", "message": "Notification destination not found"}), 404

        config["destinations"] = [
            destination for destination in destinations
            if destination.get("id") != destination_id
        ]
        save_notification_config(config)

        removed_alarm_channels = 0
        alarms = load_saved_alarms()
        for alarm in alarms:
            notifications = alarm.get("notifications") if isinstance(alarm.get("notifications"), dict) else {}
            channels = notifications.get("channels") if isinstance(notifications.get("channels"), list) else []
            next_channels = [
                channel for channel in channels
                if not (
                    isinstance(channel, dict)
                    and channel.get("type") == "email"
                    and channel.get("destination_id") == destination_id
                )
            ]
            removed_alarm_channels += len(channels) - len(next_channels)
            notifications["channels"] = next_channels
            alarm["notifications"] = notifications

        if removed_alarm_channels:
            save_alarms(alarms)

        return jsonify(
            {
                "status": "success",
                "deleted_id": destination_id,
                "removed_alarm_channels": removed_alarm_channels,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/notification-recipient-groups/<group_id>", methods=["PUT"])
def api_update_notification_recipient_group(group_id):
    """Update reusable recipient group metadata."""
    try:
        config = load_notification_config()
        groups = config.get("recipient_groups", [])
        existing_group = next((group for group in groups if group.get("id") == group_id), None)
        if not existing_group:
            return jsonify({"status": "error", "message": "Recipient group not found"}), 404

        incoming = request.get_json(silent=True) or {}
        updated_group = normalize_recipient_group({**existing_group, **incoming, "id": group_id}, existing_id=group_id)
        config["recipient_groups"] = [
            updated_group if group.get("id") == group_id else group
            for group in groups
        ]
        save_notification_config(config)

        return jsonify(
            {
                "status": "success",
                "recipient_group": updated_group,
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/notification-destinations/<destination_id>/test-email", methods=["POST"])
def api_test_notification_destination_email(destination_id):
    """Send a controlled test email through one configured SMTP destination."""
    try:
        payload = request.get_json(silent=True) or {}
        config = load_notification_config()
        destination = notification_destinations_by_id(config).get(destination_id)
        if not destination:
            return jsonify({"status": "error", "message": "Notification destination not found"}), 404

        channel = {
            "type": "email",
            "destination_id": destination_id,
            "to": normalize_email_list(payload.get("to")),
            "cc": normalize_email_list(payload.get("cc")),
            "bcc": normalize_email_list(payload.get("bcc")),
            "to_groups": payload.get("to_groups") if isinstance(payload.get("to_groups"), list) else [],
            "notify_on": ["alerting"],
        }

        if not channel["to"] and not channel["to_groups"]:
            groups = config.get("recipient_groups") or []
            if groups and isinstance(groups[0], dict) and groups[0].get("id"):
                channel["to_groups"] = [groups[0]["id"]]

        recipients = resolve_email_channel_recipients(channel, destination, config=config)
        subject = str(payload.get("subject") or "B2B Insight Hub alarm email test").strip()[:200]
        body = str(payload.get("body") or "").strip() or (
            "This is a test email from the B2B Insight Hub alarm notification system.\n"
            f"Destination: {destination_id}\n"
            f"Timestamp: {datetime.now().isoformat()}\n"
        )
        send_email_notification(destination, recipients, subject, body)

        return jsonify(
            {
                "status": "success",
                "message": "Test email sent",
                "destination_id": destination_id,
                "to": recipients.get("to", []),
                "cc": recipients.get("cc", []),
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e)}), 400


@app.route("/api/alarm-events", methods=["GET"])
def api_alarm_events():
    """Return alarm lifecycle events with pagination support."""
    try:
        page_size = parse_positive_int_arg("page_size", default=25, minimum=1, maximum=200)
        page = parse_positive_int_arg("page", default=1, minimum=1, maximum=1000000)
        limit = parse_positive_int_arg("limit", default=0, minimum=0, maximum=1000)
        alarm_id = request.args.get("alarm_id", "").strip()

        events = load_alarm_events()
        if alarm_id:
            events = [event for event in events if event.get("alarm_id") == alarm_id]

        # Newest-first order for UI display.
        ordered_events = list(reversed(events))

        # Optional backwards-compatible cap for callers that still pass ?limit=...
        if limit > 0:
            ordered_events = ordered_events[:limit]

        total_count = len(ordered_events)
        offset = (page - 1) * page_size
        paged_events = ordered_events[offset: offset + page_size]

        return jsonify(
            {
                "status": "success",
                "events": paged_events,
                "pagination": {
                    "page": page,
                    "page_size": page_size,
                    "total_count": total_count,
                    "has_previous": page > 1,
                    "has_more": (offset + len(paged_events)) < total_count,
                },
                "timestamp": datetime.now().isoformat(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": make_user_friendly_error(e), "events": []}), 400


@app.route("/api/source-count/<source>")
def api_source_count(source):
    """Return only the count for one source/date/search so date-range previews do not wait on counts."""
    source_key = normalize_source_key(source)
    if not source_key:
        return invalid_source_response()

    try:
        start_date, end_date = normalize_request_args()
        search = normalize_search_arg()
        cached_total_count = dashboard_row_cache.get_total_count(source_key, start_date, end_date, search)
        count_cache_hit = cached_total_count is not None

        if count_cache_hit:
            total_count = cached_total_count
        else:
            client = get_dremio_client()
            config = SOURCE_CONFIG[source_key]
            count_method = getattr(client, config["count_method"])
            total_count = count_method(start_date=start_date, end_date=end_date, search=search)
            dashboard_row_cache.update_total_count(source_key, start_date, end_date, search, total_count)

        return jsonify(
            {
                "status": "success",
                "source": source_key,
                "start_date": start_date,
                "end_date": end_date,
                "search": search or "",
                "total_count": total_count,
                "count_cache_hit": count_cache_hit,
                "dremio_query_executed": not count_cache_hit,
                "timestamp": datetime.now().isoformat(),
                "row_cache": dashboard_row_cache.stats(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": str(e), "source": source_key}), 500


@app.route("/api/source-data/<source>")
def api_source_data(source):
    """Return a bounded page of rows for one source, reusing recently pulled rows when possible."""
    source_key = normalize_source_key(source)
    if not source_key:
        return invalid_source_response()

    try:
        start_date, end_date = normalize_request_args()
        limit = parse_positive_int_arg("limit", default=500, minimum=1, maximum=10000)
        offset = parse_non_negative_int_arg("offset", default=0)
        search = normalize_search_arg()
        include_total_count = parse_bool_arg("include_total_count", default=False)
        cursor_ts = request.args.get("cursor_ts", "").strip() or None

        client = get_dremio_client()
        config = SOURCE_CONFIG[source_key]
        cursor_column = config.get("cursor_column")
        cached_payload = dashboard_row_cache.get_payload(
            source_key,
            config,
            start_date,
            end_date,
            search,
            limit,
            offset,
            cursor_ts,
            cursor_column,
            require_total_count=include_total_count,
        )

        dremio_query_executed = False
        count_query_executed = False
        fetched_with_total_count = False

        if cached_payload is not None:
            payload = cached_payload
        else:
            dremio_query_executed = True
            payload = fetch_source_payload(
                client,
                source_key,
                config,
                start_date,
                end_date,
                limit=limit,
                offset=offset,
                include_total_count=include_total_count,
                search=search,
                cursor_ts=cursor_ts,
            )

        payload_count = payload.get("count")
        total_count = payload_count if (include_total_count or cached_payload is not None) else None

        if include_total_count and not payload["records"] and offset == 0:
            cached_total_count = dashboard_row_cache.get_total_count(source_key, start_date, end_date, search)
            if cached_total_count is not None:
                total_count = cached_total_count
            else:
                count_method = getattr(client, config["count_method"])
                total_count = count_method(start_date=start_date, end_date=end_date, search=search)
                count_query_executed = True

        returned_count = len(payload["records"])
        next_offset = offset + returned_count
        next_cursor_ts = get_next_cursor_ts(payload["records"], cursor_column)
        has_more = next_offset < total_count if total_count is not None else returned_count == limit

        if cached_payload is None:
            dashboard_row_cache.store_payload(
                source_key,
                start_date,
                end_date,
                search,
                payload,
                limit,
                offset,
                cursor_ts,
                cursor_column,
                total_count=total_count,
                has_more=has_more,
            )

        return jsonify(
            {
                "status": "success",
                "source": source_key,
                "start_date": start_date,
                "end_date": end_date,
                "offset": offset,
                "limit": limit,
                "cursor_ts": cursor_ts,
                "next_offset": next_offset,
                "next_cursor_ts": next_cursor_ts,
                "search": search or "",
                "returned_count": returned_count,
                "total_count": total_count,
                "has_more": has_more,
                "row_cache_hit": cached_payload is not None,
                "dremio_query_executed": dremio_query_executed,
                "count_query_executed": count_query_executed,
                "columns": payload["columns"],
                "records": payload["records"],
                "timestamp": datetime.now().isoformat(),
                "row_cache": dashboard_row_cache.stats(),
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "message": str(e), "source": source_key}), 500


@app.route("/api/raw-data/<source>")
def api_raw_data(source):
    """Get raw records from a specific SAP source for a date range."""
    source_key = normalize_source_key(source)
    if not source_key:
        return invalid_source_response()

    try:
        start_date, end_date = normalize_request_args()
        search = normalize_search_arg()
        client = get_dremio_client()
        payload = fetch_source_payload(
            client,
            source_key,
            SOURCE_CONFIG[source_key],
            start_date,
            end_date,
            search=search,
        )

        return jsonify(
            {
                "source": source_key,
                "start_date": start_date,
                "end_date": end_date,
                "count": payload["count"],
                "columns": payload["columns"],
                "data": payload["records"],
            }
        )
    except Exception as e:
        return jsonify({"error": str(e)}), 500


sync_dremio_advanced_sources()


if __name__ == "__main__":
    sync_dremio_advanced_sources()
    ensure_alarm_scheduler_running()
    app.run(host="0.0.0.0", port=5000, debug=os.getenv("FLASK_ENV") == "development")
