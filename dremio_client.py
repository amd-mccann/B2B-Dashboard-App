"""
Dremio client module.

Provides a small abstraction around the Dremio SQL API so backend
implementation details are not exposed to the Flask app or end users.
"""

import json
import os
import re
import threading
import time
from datetime import datetime, timedelta

import pandas as pd
import requests
import urllib3
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter

# Load environment variables
load_dotenv()


class DremioClient:
    _shared_query_cache = {}
    _shared_query_cache_lock = threading.Lock()

    REPORT_SOURCE_CONFIG = {
        "sap-b2b-transactions": {
            "label": "SAP Integration Suite - B2B Transactions",
            "description": 'B2B scenario transactions from optima.sap."cpi_b2b_vw"',
            "schema": "sap",
            "view": "cpi_b2b_vw",
            "timestamp_column": "started_at",
        },
        "sap-b2b-processing-events": {
            "label": "SAP Integration Suite - Processing Events",
            "description": 'Document processing events from optima.sap."cpi_b2b_processing_events_vw"',
            "schema": "sap",
            "view": "cpi_b2b_processing_events_vw",
            "timestamp_column": "event_date",
        },
        "sap-cpi-logs": {
            "label": "SAP Integration Suite - IFlow Logs",
            "description": 'SAP Integration Suite iFlow logs from optima.sap."cpi_logs_vw"',
            "schema": "sap",
            "view": "cpi_logs_vw",
            "timestamp_column": "log_start_ts",
        },
        "xsj-logs": {
            "label": "Eprod XSJ Logs",
            "description": 'Legacy XSJ logs from optima.b2b."xsj_logs_vw"',
            "schema": "b2b",
            "view": "xsj_logs_vw",
            "timestamp_column": "log_ts",
        },
        "xap-logs": {
            "label": "Eprod XAP Logs",
            "description": 'Legacy XAP logs from optima.b2b."xap_logs_vw"',
            "schema": "b2b",
            "view": "xap_logs_vw",
            "timestamp_column": "log_ts",
        },
    }

    ADVANCED_SOURCE_CONFIG = {}

    REPORT_TIME_GRAINS = {
        "minute": "MINUTE",
        "hour": "HOUR",
        "day": "DAY",
        "week": "WEEK",
        "month": "MONTH",
    }

    REPORT_MEASURES = {"count", "count_distinct", "sum", "avg", "min", "max"}
    REPORT_TYPES = {"table", "metric", "bar", "pie", "trend"}
    FILTER_SUGGESTION_OPERATORS = [
        "=",
        "!=",
        ">",
        "<",
        ">=",
        "<=",
        "LIKE",
        "NOT LIKE",
        "CONTAINS",
        "NOT CONTAINS",
        "STARTS WITH",
        "ENDS WITH",
        "IN",
        "NOT IN",
        "IS NULL",
        "IS NOT NULL",
        "BETWEEN",
    ]
    FILTER_SUGGESTION_LOGICAL_OPERATORS = ["AND", "OR", "NOT"]
    FILTER_SUGGESTION_SYNTAX_CONSTRUCTS = ["(", ")", "IN (...)", "NOT IN (...)", "BETWEEN ... AND ..."]

    @classmethod
    def set_advanced_source_config(cls, config_by_key):
        """Replace in-memory advanced-source definitions used for report queries."""
        cls.ADVANCED_SOURCE_CONFIG = {
            str(source_key): dict(source_config)
            for source_key, source_config in (config_by_key or {}).items()
            if source_key
        }

    def __init__(self):
        self.host = os.getenv("DREMIO_HOST", "").rstrip("/")
        self.token = os.getenv("DREMIO_TOKEN", "")
        # Request timeout for individual HTTP calls to Dremio.
        self.timeout = max(5, int(os.getenv("DREMIO_TIMEOUT", 30)))
        # Overall timeout for async SQL jobs to reach COMPLETED.
        # Keep this separate from per-request timeout so long-running queries
        # can continue polling without premature failure.
        self.job_timeout = max(
            self.timeout,
            int(os.getenv("DREMIO_JOB_TIMEOUT", os.getenv("DREMIO_JOB_TIMEOUT_SECONDS", 120))),
        )

        self.headers = {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        }

        # Reuse HTTP connections between Dremio API calls. This avoids paying a
        # new TCP/TLS setup cost for every poll/results page and helps parallel pulls.
        self.session = requests.Session()
        self.session.headers.update(self.headers)
        adapter = HTTPAdapter(
            pool_connections=int(os.getenv("DREMIO_HTTP_POOL_CONNECTIONS", 10)),
            pool_maxsize=int(os.getenv("DREMIO_HTTP_POOL_MAXSIZE", 10)),
        )
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)

        # Short-lived in-process query cache for repeated dashboard pulls over
        # the same date range. Set DREMIO_QUERY_CACHE_SECONDS=0 to disable.
        self.cache_seconds = int(os.getenv("DREMIO_QUERY_CACHE_SECONDS", 300))
        self.cache_max_entries = int(os.getenv("DREMIO_QUERY_CACHE_MAX_ENTRIES", 32))
        self._query_cache = DremioClient._shared_query_cache
        self._query_cache_lock = DremioClient._shared_query_cache_lock

        self.verify_ssl = self._resolve_tls_verify()
        if self.verify_ssl is False:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    def _resolve_tls_verify(self):
        """
        Return the TLS verification setting for requests.

        Best practice is to keep certificate verification enabled. For internal
        Dremio endpoints that use a private corporate CA, configure
        DREMIO_CA_BUNDLE with a PEM file containing the trusted CA chain.
        """
        ca_bundle = os.getenv("DREMIO_CA_BUNDLE", "").strip()
        if ca_bundle:
            if not os.path.isfile(ca_bundle):
                raise RuntimeError(f"DREMIO_CA_BUNDLE points to a file that does not exist: {ca_bundle}")
            return ca_bundle

        verify_ssl = os.getenv("DREMIO_VERIFY_SSL", "true").strip().lower()
        return verify_ssl not in {"0", "false", "no", "off"}

    def _dataframe_from_result(self, data):
        """Convert a SQL/result payload to a DataFrame."""
        rows = data.get("rows", [])
        schema = data.get("schema", [])
        schema_columns = [field["name"] for field in schema or [] if field.get("name")]

        if not rows:
            return pd.DataFrame(columns=schema_columns)

        df = pd.DataFrame(rows)

        # Result rows are usually dictionaries already. If they are lists,
        # apply column names from the schema.
        if schema_columns and not isinstance(rows[0], dict):
            df.columns = schema_columns

        return df

    def _poll_job(self, job_id):
        """Poll a Dremio query job until completion or failure."""
        url = f"{self.host}/api/v3/job/{job_id}"
        deadline = time.time() + self.job_timeout
        poll_seconds = max(0.05, float(os.getenv("DREMIO_POLL_SECONDS", 0.15)))

        while time.time() < deadline:
            response = self.session.get(
                url,
                verify=self.verify_ssl,
                timeout=self.timeout,
            )
            response.raise_for_status()

            data = response.json()
            state = data.get("jobState") or data.get("state")

            if state == "COMPLETED":
                return data

            if state in {"FAILED", "CANCELED", "CANCELLED"}:
                error_message = (
                    data.get("errorMessage")
                    or data.get("failureInfo", {}).get("message")
                    or str(data)
                )
                raise RuntimeError(f"Dremio query job {job_id} ended with state {state}: {error_message}")

            time.sleep(poll_seconds)

        raise TimeoutError(f"Dremio query job {job_id} did not complete within {self.job_timeout} seconds")

    def _fetch_job_results(self, job_id):
        """Fetch rows for a completed Dremio query job."""
        rows = []
        schema = None
        offset = 0
        # Dremio's job-results API rejects overly large page limits on this
        # cluster. Keep the default/cap at 500 so result retrieval does not fail
        # with HTTP 400 after the SQL job itself completes.
        page_size = min(max(1, int(os.getenv("DREMIO_RESULTS_PAGE_SIZE", 500))), 500)

        while True:
            url = f"{self.host}/api/v3/job/{job_id}/results?offset={offset}&limit={page_size}"
            response = self.session.get(
                url,
                verify=self.verify_ssl,
                timeout=self.timeout,
            )
            response.raise_for_status()

            data = response.json()
            if schema is None:
                schema = data.get("schema")

            page_rows = data.get("rows", [])
            rows.extend(page_rows)

            if len(page_rows) < page_size:
                break

            offset += page_size

        return self._dataframe_from_result({"rows": rows, "schema": schema or []})

    def _get_cached_query_result(self, query):
        """Return a cached query result copy when it is still fresh."""
        if self.cache_seconds <= 0:
            return None

        now = time.time()
        with self._query_cache_lock:
            cached = self._query_cache.get(query)
            if not cached:
                return None

            cached_at, cached_df = cached
            if now - cached_at > self.cache_seconds:
                self._query_cache.pop(query, None)
                return None

            return cached_df.copy()

    def _cache_query_result(self, query, df):
        """Store a query result copy in the bounded in-process cache."""
        if self.cache_seconds <= 0:
            return

        with self._query_cache_lock:
            if len(self._query_cache) >= self.cache_max_entries:
                oldest_query = min(
                    self._query_cache,
                    key=lambda cached_query: self._query_cache[cached_query][0],
                )
                self._query_cache.pop(oldest_query, None)

            self._query_cache[query] = (time.time(), df.copy())

    def execute_query(self, query):
        """Execute a SQL query against the configured Dremio instance and return all results as a DataFrame."""
        cached_result = self._get_cached_query_result(query)
        if cached_result is not None:
            return cached_result

        try:
            if not self.host:
                raise RuntimeError("DREMIO_HOST is not configured")

            url = f"{self.host}/api/v3/sql"

            payload = {"sql": query}

            response = self.session.post(
                url,
                json=payload,
                verify=self.verify_ssl,
                timeout=self.timeout,
            )
            if not response.ok:
                error_details = response.text
                try:
                    error_payload = response.json()
                    error_details = (
                        error_payload.get("errorMessage")
                        or error_payload.get("message")
                        or error_payload.get("moreInfo")
                        or json.dumps(error_payload)
                    )
                except Exception:
                    error_details = response.text

                raise RuntimeError(
                    f"Dremio SQL request failed (HTTP {response.status_code}): {error_details}"
                )

            data = response.json()

            # Some endpoints can return rows immediately.
            if "rows" in data:
                result = self._dataframe_from_result(data)
                self._cache_query_result(query, result)
                return result

            # Other endpoints return a job id first, then results are fetched
            # from /api/v3/job/{id}/results after the job completes.
            job_id = data.get("id")
            if not job_id:
                raise RuntimeError(f"SQL response did not include rows or a job id: {data}")

            self._poll_job(job_id)
            result = self._fetch_job_results(job_id)
            self._cache_query_result(query, result)
            return result

        except requests.exceptions.Timeout as e:
            raise TimeoutError(f"Query timed out after {self.timeout} seconds.") from e
        except RuntimeError:
            raise
        except requests.exceptions.RequestException as e:
            raise RuntimeError(f"Error executing query: {e}") from e
        except Exception as e:
            raise RuntimeError(f"Error processing results: {e}") from e

    def _start_timestamp_literal(self, days_back):
        """Return a TIMESTAMP literal string for N days ago."""
        return (datetime.now() - timedelta(days=days_back)).strftime("%Y-%m-%d 00:00:00")

    def _derive_status(self, row):
        """Infer a dashboard status from the log level/details schema."""
        log_level = str(row.get("log_level", "")).upper()
        details = str(row.get("log_details", "")).upper()

        if log_level in {"ERROR", "ERR", "FATAL", "CRITICAL"}:
            return "FAILED"

        failure_terms = ("ERROR", "FAILED", "FAILURE", "EXCEPTION", "TIMEOUT", "DENIED", "REFUSED")
        if any(term in details for term in failure_terms):
            return "FAILED"

        success_terms = ("SUCCESS", "SUCCESSFUL", "COMPLETED", "RETRIEVED", "RECEIVED", "SENT", "TRANSFERRED")
        if any(term in details for term in success_terms):
            return "SUCCESS"

        return "INFO"

    def _derive_partner(self, log_details):
        """Extract the partner/site identifier embedded in log_details."""
        details = str(log_details or "")

        patterns = [
            r"Partner:\s*([^)|\s]+)",
            r"\|site=([^|\s)]+)",
            r"Site:\s*([^|\s)]+)",
        ]

        for pattern in patterns:
            match = re.search(pattern, details, flags=re.IGNORECASE)
            if match:
                return match.group(1).strip()

        return "Unknown"

    def _derive_error_type(self, row):
        """Group failed records into coarse error categories for the dashboard."""
        details = str(row.get("log_details", "")).upper()
        log_level = str(row.get("log_level", "")).upper()

        if "TIMEOUT" in details:
            return "Timeout"
        if "AUTH" in details or "DENIED" in details or "PERMISSION" in details:
            return "Authentication/Permission"
        if "CONNECT" in details or "CONNECTION" in details or "REFUSED" in details:
            return "Connection"
        if "FILE" in details:
            return "File"
        if log_level in {"ERROR", "ERR", "FATAL", "CRITICAL"}:
            return log_level.title()

        return "Other"

    def _normalize_logs(self, df):
        """Add dashboard-friendly fields to rows returned by log views."""
        if df.empty:
            return df

        normalized = df.copy()

        defaults = {
            "log_ts": None,
            "host_machine": "",
            "user_name": "",
            "process_name": "",
            "log_level": "",
            "log_details": "",
            "source_file": "",
            "access_group": "",
            "extraction_ts": None,
            "source_system": "Unknown",
        }
        for column, default in defaults.items():
            if column not in normalized.columns:
                normalized[column] = default

        normalized["timestamp"] = pd.to_datetime(normalized["log_ts"], errors="coerce")
        normalized["status"] = normalized.apply(self._derive_status, axis=1)
        normalized["partner_name"] = normalized["log_details"].apply(self._derive_partner)
        normalized["partner_id"] = normalized["partner_name"]
        normalized["error_type"] = normalized.apply(self._derive_error_type, axis=1)
        normalized["file_size"] = 0

        return normalized

    def _get_logs(self, view_name, days_back=7):
        """Get all normalized log rows from a log view."""
        start_timestamp = self._start_timestamp_literal(days_back)

        query = f"""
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
            'Legacy B2B' AS source_system
        FROM optima.b2b."{view_name}"
        WHERE log_ts >= TIMESTAMP '{start_timestamp}'
        ORDER BY log_ts DESC
        """
        return self._normalize_logs(self.execute_query(query))

    def get_xsj_logs(self, days_back=7):
        """Get XSJ logs data from the last N days."""
        return self._get_logs("xsj_logs_vw", days_back=days_back)

    def get_xap_logs(self, days_back=7):
        """Get XAP logs data from the last N days."""
        return self._get_logs("xap_logs_vw", days_back=days_back)

    def _positive_limit(self, limit):
        """Return a safe positive integer SQL LIMIT."""
        return max(1, int(limit))

    def _search_tokens(self, search):
        """Tokenize a small Splunk-like search expression into safe parser tokens."""
        tokens = []
        index = 0
        token_re = re.compile(
            r"""
            \s*(
                (?P<string>"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')
                |(?P<op>>=|<=|!=|=|>|<|~)
                |(?P<lparen>\()
                |(?P<rparen>\))
                |(?P<comma>,)
                |(?P<number>-?\d+(?:\.\d+)?)
                |(?P<word>[A-Za-z_][A-Za-z0-9_]*)
            )
            """,
            re.VERBOSE,
        )

        while index < len(search):
            match = token_re.match(search, index)
            if not match:
                raise ValueError(
                    "Search contains unsupported syntax. Use expressions like "
                    'status = "COMPLETED" AND partner_name ~ "acme".'
                )

            index = match.end()
            if match.group("string") is not None:
                tokens.append(("STRING", match.group("string")))
            elif match.group("op") is not None:
                tokens.append(("OP", match.group("op")))
            elif match.group("lparen") is not None:
                tokens.append(("LPAREN", match.group("lparen")))
            elif match.group("rparen") is not None:
                tokens.append(("RPAREN", match.group("rparen")))
            elif match.group("comma") is not None:
                tokens.append(("COMMA", match.group("comma")))
            elif match.group("number") is not None:
                tokens.append(("NUMBER", match.group("number")))
            elif match.group("word") is not None:
                word = match.group("word")
                upper_word = word.upper()
                if upper_word in {
                    "AND",
                    "OR",
                    "LIKE",
                    "CONTAINS",
                    "IN",
                    "IS",
                    "NOT",
                    "BETWEEN",
                    "STARTS",
                    "ENDS",
                    "WITH",
                }:
                    tokens.append((upper_word, word))
                elif upper_word in {"NULL", "TRUE", "FALSE"}:
                    tokens.append(("LITERAL", upper_word))
                else:
                    tokens.append(("IDENT", word))

        tokens.append(("EOF", ""))
        return tokens

    def _quote_identifier(self, identifier):
        """Return a quoted SQL identifier after strict identifier validation."""
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier or ""):
            raise ValueError(f"Invalid search field name: {identifier}")

        return f'"{identifier}"'

    def _sql_string_literal(self, value):
        """Return a single-quoted SQL string literal."""
        return "'" + value.replace("\\'", "'").replace('\\"', '"').replace("'", "''") + "'"

    def _parse_search_value(self, tokens, index):
        """Parse a comparison value and return SQL plus null metadata."""
        token_type, token_value = tokens[index]

        if token_type == "STRING":
            raw_value = token_value[1:-1]
            return self._sql_string_literal(raw_value), False, index + 1

        if token_type == "NUMBER":
            return token_value, False, index + 1

        if token_type == "LITERAL":
            if token_value == "NULL":
                return "NULL", True, index + 1
            if token_value in {"TRUE", "FALSE"}:
                return token_value, False, index + 1

        if token_type == "IDENT":
            return self._sql_string_literal(token_value), False, index + 1

        raise ValueError("Search comparison is missing a value")

    def _parse_search_factor(self, tokens, index):
        """Parse a parenthesized expression or field comparison."""
        token_type, token_value = tokens[index]

        if token_type == "LPAREN":
            expression, index = self._parse_search_or(tokens, index + 1)
            if tokens[index][0] != "RPAREN":
                raise ValueError("Search expression has an unmatched opening parenthesis")
            return f"({expression})", index + 1

        if token_type != "IDENT":
            raise ValueError("Search comparisons must start with a field name")

        column_sql = self._quote_identifier(token_value)
        op_type, op_value = tokens[index + 1]
        next_index = index + 2

        if op_type == "IS":
            is_not = tokens[next_index][0] == "NOT"
            if is_not:
                next_index += 1
            if tokens[next_index][0] != "LITERAL" or tokens[next_index][1] != "NULL":
                raise ValueError("IS comparisons only support NULL (IS NULL / IS NOT NULL)")
            return (f"{column_sql} IS NOT NULL" if is_not else f"{column_sql} IS NULL"), next_index + 1

        if op_type == "NOT" and tokens[next_index][0] in {"LIKE", "IN", "CONTAINS"}:
            op_type = f"NOT_{tokens[next_index][0]}"
            op_value = f"NOT {tokens[next_index][1]}"
            next_index += 1

        if op_type in {"STARTS", "ENDS"} and tokens[next_index][0] == "WITH":
            op_type = f"{op_type}_WITH"
            op_value = f"{op_value} {tokens[next_index][1]}"
            next_index += 1

        if op_type == "BETWEEN":
            first_value_sql, first_is_null, next_index = self._parse_search_value(tokens, next_index)
            if first_is_null:
                raise ValueError("BETWEEN does not support NULL")
            if tokens[next_index][0] != "AND":
                raise ValueError("BETWEEN requires AND (e.g. duration BETWEEN 10 AND 60)")
            second_value_sql, second_is_null, next_index = self._parse_search_value(tokens, next_index + 1)
            if second_is_null:
                raise ValueError("BETWEEN does not support NULL")
            return f"{column_sql} BETWEEN {first_value_sql} AND {second_value_sql}", next_index

        if op_type in {"IN", "NOT_IN"}:
            if tokens[next_index][0] != "LPAREN":
                raise ValueError("IN/NOT IN requires a parenthesized list")
            next_index += 1
            values_sql = []
            while True:
                value_sql, is_null, next_index = self._parse_search_value(tokens, next_index)
                if is_null:
                    raise ValueError("IN/NOT IN does not support NULL in value lists")
                values_sql.append(value_sql)
                if tokens[next_index][0] == "COMMA":
                    next_index += 1
                    continue
                break
            if tokens[next_index][0] != "RPAREN":
                raise ValueError("IN/NOT IN list must end with )")
            if not values_sql:
                raise ValueError("IN/NOT IN requires at least one value")
            operator_sql = "NOT IN" if op_type == "NOT_IN" else "IN"
            return f"{column_sql} {operator_sql} ({', '.join(values_sql)})", next_index + 1

        if op_type not in {"OP", "LIKE", "CONTAINS", "NOT_LIKE", "NOT_CONTAINS", "STARTS_WITH", "ENDS_WITH"}:
            raise ValueError("Search comparison is missing an operator")

        value_sql, is_null, next_index = self._parse_search_value(tokens, next_index)

        if is_null:
            if op_value == "=":
                return f"{column_sql} IS NULL", next_index
            if op_value == "!=":
                return f"{column_sql} IS NOT NULL", next_index
            raise ValueError("NULL can only be used with = or !=")

        upper_op = op_value.upper()
        pattern_value = value_sql[1:-1] if value_sql.startswith("'") and value_sql.endswith("'") else value_sql
        if upper_op == "CONTAINS" or op_value == "~":
            return f"CAST({column_sql} AS VARCHAR) LIKE {self._sql_string_literal('%' + pattern_value + '%')}", next_index
        if upper_op == "NOT CONTAINS":
            return f"CAST({column_sql} AS VARCHAR) NOT LIKE {self._sql_string_literal('%' + pattern_value + '%')}", next_index
        if upper_op == "STARTS WITH":
            return f"CAST({column_sql} AS VARCHAR) LIKE {self._sql_string_literal(pattern_value + '%')}", next_index
        if upper_op == "ENDS WITH":
            return f"CAST({column_sql} AS VARCHAR) LIKE {self._sql_string_literal('%' + pattern_value)}", next_index
        if upper_op == "LIKE":
            return f"CAST({column_sql} AS VARCHAR) LIKE {value_sql}", next_index
        if upper_op == "NOT LIKE":
            return f"CAST({column_sql} AS VARCHAR) NOT LIKE {value_sql}", next_index
        if op_value in {"=", "!=", ">", ">=", "<", "<="}:
            return f"{column_sql} {op_value} {value_sql}", next_index

        raise ValueError(f"Unsupported search operator: {op_value}")

    def _parse_search_and(self, tokens, index):
        """Parse AND expressions, including Splunk-style implicit AND between comparisons."""
        expression, index = self._parse_search_factor(tokens, index)

        while True:
            next_type = tokens[index][0]
            if next_type == "AND":
                rhs, index = self._parse_search_factor(tokens, index + 1)
                expression = f"({expression} AND {rhs})"
            elif next_type in {"IDENT", "LPAREN"}:
                rhs, index = self._parse_search_factor(tokens, index)
                expression = f"({expression} AND {rhs})"
            else:
                break

        return expression, index

    def _parse_search_or(self, tokens, index):
        """Parse OR expressions."""
        expression, index = self._parse_search_and(tokens, index)

        while tokens[index][0] == "OR":
            rhs, index = self._parse_search_and(tokens, index + 1)
            expression = f"({expression} OR {rhs})"

        return expression, index

    def _search_filter_clause(self, search):
        """Convert a safe Splunk-like search string into an SQL AND clause."""
        if not search or not str(search).strip():
            return ""

        tokens = self._search_tokens(str(search).strip())
        expression, index = self._parse_search_or(tokens, 0)

        if tokens[index][0] != "EOF":
            raise ValueError("Search expression contains unexpected trailing syntax")

        return f"\n        AND ({expression})"

    def _cursor_filter_clause(self, timestamp_column, cursor_ts):
        """Return a keyset-pagination clause for the next page after a timestamp cursor."""
        if not cursor_ts:
            return ""

        parsed_cursor = pd.to_datetime(cursor_ts, errors="coerce")
        if pd.isna(parsed_cursor):
            raise ValueError("cursor_ts must be a valid timestamp")

        cursor_literal = parsed_cursor.strftime("%Y-%m-%d %H:%M:%S")
        return f"\n        AND {timestamp_column} < TIMESTAMP '{cursor_literal}'"

    def _count_range(self, schema_name, view_name, timestamp_column, start_date, end_date, search=None):
        """Count rows in a source view for an explicit date range."""
        start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
        search_clause = self._search_filter_clause(search)

        query = f"""
        SELECT COUNT(*) AS row_count
        FROM optima.{schema_name}."{view_name}"
        WHERE {timestamp_column} BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'
        {search_clause}
        """
        result = self.execute_query(query)
        if result.empty or "row_count" not in result.columns:
            return 0

        return int(result.iloc[0]["row_count"] or 0)

    def _report_source(self, source_key):
        """Return a configured report source or raise a safe validation error."""
        source = self.REPORT_SOURCE_CONFIG.get(source_key)
        if source:
            return {
                **source,
                "key": source_key,
                "source_category": "physical",
                "is_advanced": False,
            }

        advanced_source = self.ADVANCED_SOURCE_CONFIG.get(source_key)
        if advanced_source:
            advanced_type = str(advanced_source.get("advanced_type") or advanced_source.get("type") or "union").strip().lower()
            return {
                **advanced_source,
                "key": source_key,
                "source_category": f"advanced_{advanced_type}",
                "is_advanced": True,
            }

        raise ValueError(f"Unsupported report source: {source_key}")

    def _advanced_source_table_sql(self, source):
        """Return SQL for one advanced source."""
        source_type = str(source.get("advanced_type") or source.get("type") or "").strip().lower()

        if source_type == "sql_query":
            sql_query = str(source.get("sql_query") or "").strip()
            if not sql_query:
                raise ValueError("Advanced SQL source is missing sql_query")
            return f"(\n{sql_query}\n)"

        if source_type != "union":
            raise ValueError(f"Unsupported advanced source type: {source_type or 'unknown'}")

        left_source = self._report_source(source.get("left_source_key"))
        right_source = self._report_source(source.get("right_source_key"))

        if left_source.get("is_advanced") or right_source.get("is_advanced"):
            raise ValueError("Nested advanced sources are not supported in UNION definitions")

        union_columns = [str(column).strip() for column in (source.get("columns") or []) if str(column).strip()]
        if not union_columns:
            raise ValueError("Advanced UNION source requires at least one shared column")

        left_columns = self._report_source_columns(left_source)
        right_columns = self._report_source_columns(right_source)
        self._validate_report_columns(union_columns, left_columns, "Advanced UNION left source column")
        self._validate_report_columns(union_columns, right_columns, "Advanced UNION right source column")

        selected_columns_sql = ",\n                ".join(
            f"{self._report_column_sql(column)} AS {self._quote_identifier(column)}"
            for column in union_columns
        )
        left_table_sql = self._report_source_table_sql(left_source)
        right_table_sql = self._report_source_table_sql(right_source)

        return f"""
        (
            SELECT
                {selected_columns_sql},
                1 AS "__union_source_rank"
            FROM {left_table_sql}
            UNION ALL
            SELECT
                {selected_columns_sql},
                2 AS "__union_source_rank"
            FROM {right_table_sql}
        )
        """

    def _report_source_table_sql(self, source):
        """Return the SQL FROM expression for a physical or advanced report source."""
        if source.get("is_advanced"):
            return self._advanced_source_table_sql(source)

        return f'optima.{source["schema"]}."{source["view"]}"'

    def _report_column_sql(self, column, *, allow_star=False):
        """Return a quoted report column after strict identifier validation."""
        if allow_star and column == "*":
            return "*"

        return self._quote_identifier(column)

    def _report_source_columns(self, source):
        """Return source column names using metadata-only discovery."""
        if source.get("is_advanced"):
            columns = [str(column).strip() for column in (source.get("columns") or []) if str(column).strip()]
            return list(dict.fromkeys(columns))

        result = self.execute_query(f"SELECT * FROM {self._report_source_table_sql(source)} WHERE 1 = 0")
        return list(result.columns)

    def _validate_report_columns(self, columns, available_columns, context):
        """Raise a friendly validation error when report fields are not in the selected source."""
        if not available_columns:
            return

        available = set(available_columns)
        invalid_columns = [
            column
            for column in columns
            if column and column != "*" and column not in available
        ]

        if invalid_columns:
            invalid_list = ", ".join(f'"{column}"' for column in invalid_columns[:5])
            raise ValueError(
                f"{context} {invalid_list} {'is' if len(invalid_columns) == 1 else 'are'} not available "
                "for the selected data source. Re-select fields after changing the widget source."
            )

    def _report_sort_columns(self, sort):
        """Return the explicit table sort columns requested by a widget config."""
        sort = sort or {}
        sort_fields = sort.get("fields") or sort.get("sorts") or sort.get("order_by") or []
        columns = []

        if isinstance(sort_fields, dict):
            sort_fields = [sort_fields]

        if isinstance(sort_fields, list):
            columns.extend(
                str(sort_field.get("column") or "").strip()
                for sort_field in sort_fields
                if isinstance(sort_field, dict)
            )

        legacy_column = str(sort.get("column") or "").strip()
        if legacy_column:
            columns.append(legacy_column)

        return [column for column in columns if column]

    def _search_field_names(self, search):
        """Return field names used on the left side of backend-filter comparisons."""
        if not search or not str(search).strip():
            return []

        try:
            tokens = self._search_tokens(str(search).strip())
        except ValueError:
            return []

        field_names = []
        for index, (token_type, token_value) in enumerate(tokens[:-1]):
            if token_type != "IDENT":
                continue

            next_type = tokens[index + 1][0]
            if next_type in {"OP", "LIKE", "CONTAINS", "IN", "IS", "BETWEEN", "STARTS", "ENDS"}:
                field_names.append(token_value)
                continue

            if next_type == "NOT" and tokens[index + 2][0] in {"LIKE", "IN", "CONTAINS"}:
                field_names.append(token_value)

        return field_names

    def _report_measure_sql(self, measure):
        """Return a safe aggregate expression for a report measure config."""
        measure = measure or {}
        measure_type = str(measure.get("type", "count")).strip().lower()
        column = str(measure.get("column", "*")).strip() or "*"

        if measure_type not in self.REPORT_MEASURES:
            raise ValueError(f"Unsupported report measure type: {measure_type}")

        if measure_type == "count":
            column_sql = self._report_column_sql(column, allow_star=True)
            return f"COUNT({column_sql})"

        if column == "*":
            raise ValueError(f"{measure_type} requires a specific column")

        column_sql = self._report_column_sql(column)

        if measure_type == "count_distinct":
            return f"COUNT(DISTINCT {column_sql})"
        if measure_type == "sum":
            return f"SUM({column_sql})"
        if measure_type == "avg":
            return f"AVG({column_sql})"
        if measure_type == "min":
            return f"MIN({column_sql})"
        if measure_type == "max":
            return f"MAX({column_sql})"

        raise ValueError(f"Unsupported report measure type: {measure_type}")

    def _report_limit(self, limit, default=100, maximum=1000):
        """Return a bounded SQL LIMIT value for report queries."""
        try:
            parsed_limit = int(limit if limit is not None else default)
        except (TypeError, ValueError):
            raise ValueError("limit must be a valid integer")

        return min(max(parsed_limit, 1), maximum)

    def _report_sort_direction(self, direction, default="DESC"):
        """Return a validated report sort direction."""
        normalized = str(direction or default).strip().upper()
        if normalized not in {"ASC", "DESC"}:
            raise ValueError("sort direction must be ASC or DESC")

        return normalized

    def _report_table_order_parts(self, sort, default_column, table_alias=None):
        """Return normalized table ORDER BY fragments supporting one or more sort fields."""
        sort = sort or {}
        sort_fields = sort.get("fields") or sort.get("sorts") or sort.get("order_by") or []

        if isinstance(sort_fields, dict):
            sort_fields = [sort_fields]

        order_parts = []
        seen_columns = set()

        if isinstance(sort_fields, list):
            for sort_field in sort_fields[:5]:
                if not isinstance(sort_field, dict):
                    continue

                column = str(sort_field.get("column") or "").strip()
                if not column or column in seen_columns:
                    continue

                seen_columns.add(column)
                column_sql = self._report_column_sql(column)
                if table_alias:
                    column_sql = f'{self._quote_identifier(table_alias)}.{column_sql}'
                direction_sql = self._report_sort_direction(sort_field.get("direction"), default="DESC")
                order_parts.append(f"{column_sql} {direction_sql}")

        if order_parts:
            return order_parts

        legacy_column = str(sort.get("column") or default_column).strip()
        legacy_direction = self._report_sort_direction(sort.get("direction"), default="DESC")
        legacy_column_sql = self._report_column_sql(legacy_column)
        if table_alias:
            legacy_column_sql = f'{self._quote_identifier(table_alias)}.{legacy_column_sql}'
        return [f"{legacy_column_sql} {legacy_direction}"]

    def _report_table_order_by_clause(self, sort, default_column):
        """Return a table report ORDER BY clause supporting one or more sort fields."""
        order_parts = self._report_table_order_parts(sort, default_column)
        return "ORDER BY " + ", ".join(order_parts)

    def _report_where_clause(self, source, start_date, end_date, search=None):
        """Return the shared report WHERE clause for source/date/search filters."""
        start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
        timestamp_column = self._quote_identifier(source["timestamp_column"])
        search_clause = self._search_filter_clause(search)

        return f"""
        WHERE {timestamp_column} BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'
        {search_clause}
        """

    def _report_source_column_types(self, source):
        """Return report source column SQL data types when discoverable."""
        if source.get("is_advanced"):
            # Keep advanced UNION sources lightweight and non-blocking for metadata.
            return {column: "unknown" for column in self._report_source_columns(source)}

        try:
            schema_name = str(source.get("schema") or "").strip()
            view_name = str(source.get("view") or "").strip()
            if not schema_name or not view_name:
                return {}

            schema_candidates = [f"optima.{schema_name}", schema_name]
            schema_match_sql = " OR ".join(
                f'TABLE_SCHEMA = {self._sql_string_literal(candidate)}'
                for candidate in schema_candidates
            )
            query = f"""
            SELECT
                COLUMN_NAME AS "column_name",
                DATA_TYPE AS "data_type"
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE ({schema_match_sql})
              AND TABLE_NAME = {self._sql_string_literal(view_name)}
            """
            result = self.execute_query(query)
            if result.empty:
                return {}

            type_lookup = {}
            for _, row in result.iterrows():
                column_name = str(row.get("column_name") or "").strip()
                if not column_name:
                    continue
                type_lookup[column_name] = str(row.get("data_type") or "").strip().lower() or "unknown"

            return type_lookup
        except Exception:
            return {}

    def get_filter_columns_metadata(self, source_key):
        """Return filterable source columns with optional inferred data types."""
        source = self._report_source(source_key)
        columns = self._report_source_columns(source)
        type_lookup = self._report_source_column_types(source)

        return [
            {
                "name": column,
                "data_type": type_lookup.get(column, "unknown"),
                "is_timestamp": column == source.get("timestamp_column"),
            }
            for column in columns
        ]

    def get_filter_value_suggestions(
        self,
        source_key,
        column,
        search=None,
        partial=None,
        limit=20,
        start_date=None,
        end_date=None,
    ):
        """Return distinct value suggestions for one source column."""
        source = self._report_source(source_key)
        available_columns = self._report_source_columns(source)
        self._validate_report_columns([column], available_columns, "Filter suggestion field")

        table_sql = self._report_source_table_sql(source)
        column_sql = self._report_column_sql(column)
        safe_limit = self._report_limit(limit, default=20, maximum=50)
        search_clause = self._search_filter_clause(search)
        where_clauses = [
            f"{column_sql} IS NOT NULL",
            f"TRIM(CAST({column_sql} AS VARCHAR)) <> ''",
        ]

        if start_date and end_date:
            start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
            timestamp_column_sql = self._report_column_sql(source["timestamp_column"])
            where_clauses.append(
                f"{timestamp_column_sql} BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'"
            )

        if partial:
            where_clauses.append(
                f"LOWER(CAST({column_sql} AS VARCHAR)) LIKE {self._sql_string_literal('%' + str(partial).lower() + '%')}"
            )

        where_sql = "\n            AND ".join(where_clauses)

        query = f"""
        SELECT
            CAST({column_sql} AS VARCHAR) AS "value",
            COUNT(*) AS "frequency"
        FROM {table_sql}
        WHERE {where_sql}
        {search_clause}
        GROUP BY CAST({column_sql} AS VARCHAR)
        ORDER BY "frequency" DESC, "value" ASC
        LIMIT {safe_limit}
        """
        result = self.execute_query(query)
        if result.empty:
            return []

        suggestions = []
        for _, row in result.iterrows():
            value = str(row.get("value") or "").strip()
            if not value:
                continue
            suggestions.append(
                {
                    "value": value,
                    "frequency": int(row.get("frequency") or 0),
                }
            )

        return suggestions

    def get_report_sources_metadata(self):
        """Return reportable source metadata (physical + advanced sources)."""
        sources = []

        for source_key in self.REPORT_SOURCE_CONFIG:
            source = self._report_source(source_key)
            columns = []
            column_types = {}
            try:
                columns = self._report_source_columns(source)
                column_types = self._report_source_column_types(source)
            except Exception:
                columns = []
                column_types = {}

            sources.append(
                {
                    "key": source_key,
                    "label": source["label"],
                    "description": source["description"],
                    "schema": source.get("schema"),
                    "view": source.get("view"),
                    "default_time_column": source["timestamp_column"],
                    "columns": columns,
                    "column_types": column_types,
                    "is_advanced": False,
                    "source_category": "physical",
                }
            )

        for source_key in self.ADVANCED_SOURCE_CONFIG:
            source = self._report_source(source_key)
            columns = []
            column_types = {}
            try:
                columns = self._report_source_columns(source)
                column_types = self._report_source_column_types(source)
            except Exception:
                columns = []
                column_types = {}

            advanced_type = str(source.get("advanced_type") or source.get("type") or "union").lower()
            sources.append(
                {
                    "key": source_key,
                    "label": source.get("label") or source_key,
                    "description": source.get("description") or f"Advanced source ({advanced_type}): {source_key}",
                    "schema": "advanced",
                    "view": source_key,
                    "default_time_column": source.get("timestamp_column") or (columns[0] if columns else ""),
                    "columns": columns,
                    "column_types": column_types,
                    "is_advanced": True,
                    "source_category": f"advanced_{advanced_type}",
                    "advanced_type": advanced_type,
                    "left_source_key": source.get("left_source_key"),
                    "right_source_key": source.get("right_source_key"),
                }
            )

        return sources

    def get_report_data(
        self,
        source_key,
        start_date,
        end_date,
        report_type,
        dimension=None,
        measure=None,
        search=None,
        time_grain=None,
        trend_mode=None,
        split_by=None,
        trend_series=None,
        columns=None,
        sort=None,
        limit=None,
        offset=None,
        include_total_count=False,
    ):
        """Execute a controlled report query and return report-ready rows."""
        source = self._report_source(source_key)
        normalized_type = str(report_type or "").strip().lower()
        if normalized_type not in self.REPORT_TYPES:
            raise ValueError(f"Unsupported report type: {report_type}")

        table_sql = self._report_source_table_sql(source)
        available_columns = self._report_source_columns(source)
        self._validate_report_columns([source["timestamp_column"]], available_columns, "The source timestamp field")
        self._validate_report_columns(self._search_field_names(search), available_columns, "Backend filter field")
        where_clause = self._report_where_clause(source, start_date, end_date, search=search)
        sort = sort or {}

        if normalized_type == "table":
            selected_columns = columns or []
            if not selected_columns:
                selected_columns = [source["timestamp_column"]]

            self._validate_report_columns(selected_columns, available_columns, "Table column")
            self._validate_report_columns(self._report_sort_columns(sort), available_columns, "Row sort field")

            selected_sql = ",\n            ".join(
                f"{self._report_column_sql(column)} AS {self._quote_identifier(column)}"
                for column in selected_columns
            )
            order_by_clause = self._report_table_order_by_clause(sort, source["timestamp_column"])
            safe_offset = max(0, int(offset or 0))
            offset_clause = f"\n            OFFSET {safe_offset}" if safe_offset else ""

            table_limit = self._report_limit(limit)

            if source.get("is_advanced") and str(source.get("advanced_type") or "").strip().lower() == "union":
                expanded_limit = max(1, safe_offset + table_limit)
                left_quota = (expanded_limit + 1) // 2
                right_quota = expanded_limit // 2
                partition_order_parts = self._report_table_order_parts(sort, source["timestamp_column"])
                partition_order_sql = ", ".join(partition_order_parts)
                final_order_parts = self._report_table_order_parts(sort, source["timestamp_column"], table_alias="ordered_union")
                final_order_sql = ", ".join(final_order_parts)
                final_selected_sql = ",\n            ".join(
                    f'ordered_union.{self._quote_identifier(column)} AS {self._quote_identifier(column)}'
                    for column in selected_columns
                )
                total_count_cte_sql = (
                    ',\n        total_count_cte AS (\n            SELECT COUNT(*) AS "__total_count"\n            FROM filtered_union\n        )'
                    if include_total_count
                    else ""
                )
                total_count_select_sql = (
                    ',\n            total_count_cte."__total_count" AS __total_count'
                    if include_total_count
                    else ""
                )
                total_count_join_sql = "\n        CROSS JOIN total_count_cte" if include_total_count else ""

                query = f"""
                WITH filtered_union AS (
                    SELECT *
                    FROM {table_sql}
                    {where_clause}
                ),
                ranked_union AS (
                    SELECT
                        filtered_union.*,
                        ROW_NUMBER() OVER (
                            PARTITION BY "__union_source_rank"
                            ORDER BY {partition_order_sql}
                        ) AS "__source_row_num"
                    FROM filtered_union
                ),
                primary_rows AS (
                    SELECT *
                    FROM ranked_union
                    WHERE
                        ("__union_source_rank" = 1 AND "__source_row_num" <= {left_quota})
                        OR ("__union_source_rank" = 2 AND "__source_row_num" <= {right_quota})
                ),
                balanced_pick_count AS (
                    SELECT COUNT(*) AS "selected_count"
                    FROM primary_rows
                ),
                top_up_ranked AS (
                    SELECT
                        ranked_union.*,
                        ROW_NUMBER() OVER (
                            ORDER BY "__source_row_num" ASC, "__union_source_rank" ASC
                        ) AS "__top_up_row_num"
                    FROM ranked_union
                    WHERE
                        ("__union_source_rank" = 1 AND "__source_row_num" > {left_quota})
                        OR ("__union_source_rank" = 2 AND "__source_row_num" > {right_quota})
                ),
                top_up_rows AS (
                    SELECT *
                    FROM top_up_ranked
                    WHERE "__top_up_row_num" <= (
                        CASE
                            WHEN {expanded_limit} > (SELECT "selected_count" FROM balanced_pick_count)
                            THEN {expanded_limit} - (SELECT "selected_count" FROM balanced_pick_count)
                            ELSE 0
                        END
                    )
                ),
                balanced_union AS (
                    SELECT * FROM primary_rows
                    UNION ALL
                    SELECT * FROM top_up_rows
                ),
                ordered_union AS (
                    SELECT *
                    FROM balanced_union
                    ORDER BY {final_order_sql}
                    LIMIT {expanded_limit}
                ){total_count_cte_sql}
                SELECT
                    {final_selected_sql}{total_count_select_sql}
                FROM ordered_union{total_count_join_sql}
                ORDER BY {final_order_sql}
                LIMIT {table_limit}{offset_clause}
                """
                return self.execute_query(query)

            total_count_sql = ",\n                COUNT(*) OVER() AS __total_count" if include_total_count else ""
            query = f"""
            SELECT
                {selected_sql}{total_count_sql}
            FROM {table_sql}
            {where_clause}
            {order_by_clause}
            LIMIT {table_limit}{offset_clause}
            """
            return self.execute_query(query)

        measure = measure or {}
        measure_type = str(measure.get("type", "count")).strip().lower()
        measure_column = str(measure.get("column", "*")).strip() or "*"
        if measure_type != "count":
            self._validate_report_columns([measure_column], available_columns, "Measure column")

        measure_sql = self._report_measure_sql(measure)

        if normalized_type == "metric":
            query = f"""
            SELECT
                {measure_sql} AS "value"
            FROM {table_sql}
            {where_clause}
            """
            return self.execute_query(query)

        if normalized_type == "trend":
            grain = self.REPORT_TIME_GRAINS.get(str(time_grain or "day").strip().lower())
            if not grain:
                supported_grains = ", ".join(self.REPORT_TIME_GRAINS.keys())
                raise ValueError(f"time_grain must be one of: {supported_grains}")

            dimension_column = dimension or source["timestamp_column"]
            self._validate_report_columns([dimension_column], available_columns, "Trend time field")
            dimension_sql = f"DATE_TRUNC('{grain}', {self._report_column_sql(dimension_column)})"
            sort_direction = self._report_sort_direction(sort.get("direction"), default="ASC")

            trend_limit = None
            if limit is not None:
                try:
                    trend_limit = int(limit)
                except (TypeError, ValueError):
                    raise ValueError("Maximum time buckets must be a valid integer")
                if trend_limit < 1:
                    raise ValueError("Maximum time buckets must be greater than zero")

            normalized_trend_mode = str(trend_mode or "single_series").strip().lower()
            if normalized_trend_mode == "stacked_by_category":
                split_column = str(split_by or "").strip()
                if not split_column:
                    raise ValueError("Stacked trend requires a split-by field")
                self._validate_report_columns([split_column], available_columns, "Stacked trend split-by field")
                split_sql = self._report_column_sql(split_column)

                limit_clause = f"\n            LIMIT {trend_limit}" if trend_limit else ""
                query = f"""
                SELECT
                    {dimension_sql} AS "dimension",
                    CAST({split_sql} AS VARCHAR) AS "series",
                    {measure_sql} AS "value"
                FROM {table_sql}
                {where_clause}
                GROUP BY {dimension_sql}, CAST({split_sql} AS VARCHAR)
                ORDER BY "dimension" {sort_direction}, "series" ASC{limit_clause}
                """
                return self.execute_query(query)

            normalized_trend_series = []
            if isinstance(trend_series, list):
                for index, raw_series in enumerate(trend_series):
                    if not isinstance(raw_series, dict):
                        continue

                    series_name = str(
                        raw_series.get("name")
                        or raw_series.get("display_name")
                        or f"Series {index + 1}"
                    ).strip()
                    if not series_name:
                        series_name = f"Series {index + 1}"

                    series_search = str(raw_series.get("search") or "").strip()
                    self._validate_report_columns(
                        self._search_field_names(series_search),
                        available_columns,
                        "Trend series filter field",
                    )
                    series_search_clause = self._search_filter_clause(series_search)
                    series_name_sql = self._sql_string_literal(series_name)

                    normalized_trend_series.append(
                        {
                            "name": series_name,
                            "search_clause": series_search_clause,
                            "name_sql": series_name_sql,
                        }
                    )

            if normalized_trend_series:
                series_queries = "\n                UNION ALL\n                ".join(
                    f"""
                    SELECT
                        {dimension_sql} AS "dimension",
                        {series['name_sql']} AS "series",
                        {measure_sql} AS "value"
                    FROM {table_sql}
                    {where_clause}
                    {series['search_clause']}
                    GROUP BY {dimension_sql}
                    """
                    for series in normalized_trend_series
                )

                if trend_limit:
                    query = f"""
                    WITH series_data AS (
                        {series_queries}
                    ),
                    limited_dimensions AS (
                        SELECT "dimension"
                        FROM (
                            SELECT DISTINCT "dimension"
                            FROM series_data
                        ) dimensions
                        ORDER BY "dimension" {sort_direction}
                        LIMIT {trend_limit}
                    )
                    SELECT
                        series_data."dimension",
                        series_data."series",
                        series_data."value"
                    FROM series_data
                    INNER JOIN limited_dimensions
                        ON series_data."dimension" = limited_dimensions."dimension"
                    ORDER BY series_data."dimension" {sort_direction}, series_data."series" ASC
                    """
                else:
                    query = f"""
                    WITH series_data AS (
                        {series_queries}
                    )
                    SELECT
                        "dimension",
                        "series",
                        "value"
                    FROM series_data
                    ORDER BY "dimension" {sort_direction}, "series" ASC
                    """

                return self.execute_query(query)

            limit_clause = f"\n            LIMIT {trend_limit}" if trend_limit else ""
            query = f"""
            SELECT
                {dimension_sql} AS "dimension",
                {measure_sql} AS "value"
            FROM {table_sql}
            {where_clause}
            GROUP BY {dimension_sql}
            ORDER BY "dimension" {sort_direction}{limit_clause}
            """
            return self.execute_query(query)

        if not dimension:
            raise ValueError(f"{normalized_type} reports require a dimension column")

        self._validate_report_columns([dimension], available_columns, "Chart category field")
        dimension_sql = self._report_column_sql(dimension)
        sort_column = str(sort.get("column") or "value").strip().lower()
        sort_direction = self._report_sort_direction(sort.get("direction"), default="DESC")
        if sort_column == "dimension":
            order_sql = '"dimension"'
        elif sort_column == "value":
            order_sql = '"value"'
        else:
            raise ValueError("Grouped report sort column must be dimension or value")

        grouped_limit = self._report_limit(limit)
        query = f"""
        SELECT
            {dimension_sql} AS "dimension",
            {measure_sql} AS "value"
        FROM {table_sql}
        {where_clause}
        GROUP BY {dimension_sql}
        ORDER BY {order_sql} {sort_direction}
        LIMIT {grouped_limit}
        """
        return self.execute_query(query)

    def _offset_clause(self, offset):
        """Return a safe SQL OFFSET clause."""
        if offset is None:
            return ""

        safe_offset = max(0, int(offset))
        return f"OFFSET {safe_offset}" if safe_offset else ""

    def _total_count_column(self, include_total_count):
        """Return a window-count select expression when a query should include its total row count."""
        return ", COUNT(*) OVER() AS __total_count" if include_total_count else ""

    def _select_columns_sql(self, columns=None, include_total_count=False):
        """Return a safe SELECT list for range queries.

        Keeping table widgets to their selected columns avoids the large SELECT *
        payload that was slowing first-page rendering for wider/high-volume views.
        """
        selected_columns = []
        seen_columns = set()

        for column in columns or []:
            column = str(column or "").strip()
            if not column or column in seen_columns:
                continue

            self._quote_identifier(column)
            selected_columns.append(column)
            seen_columns.add(column)

        if selected_columns:
            select_sql = ",\n            ".join(
                f"{self._quote_identifier(column)} AS {self._quote_identifier(column)}"
                for column in selected_columns
            )
        else:
            select_sql = "*"

        return f"{select_sql}{self._total_count_column(include_total_count)}"

    def _get_logs_range(
        self,
        view_name,
        source_system,
        start_date,
        end_date,
        limit=None,
        offset=None,
        include_total_count=False,
        search=None,
        cursor_ts=None,
        columns=None,
    ):
        """Get normalized log rows from a log view for an explicit date range."""
        start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
        limit_clause = f"LIMIT {self._positive_limit(limit)}" if limit else ""
        cursor_clause = self._cursor_filter_clause("log_ts", cursor_ts)
        offset_clause = self._offset_clause(offset) if limit and not cursor_ts else ""
        search_clause = self._search_filter_clause(search)

        query = f"""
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
            '{source_system}' AS source_system
            {self._total_count_column(include_total_count)}
        FROM optima.b2b."{view_name}"
        WHERE log_ts BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'
        {cursor_clause}
        {search_clause}
        ORDER BY log_ts DESC
        {limit_clause}
        {offset_clause}
        """
        normalized = self._normalize_logs(self.execute_query(query))
        if "error_type" in normalized.columns:
            normalized = normalized.drop(columns=["error_type"])
        return normalized

    def get_xsj_logs_range(
        self,
        start_date,
        end_date,
        limit=None,
        offset=None,
        include_total_count=False,
        search=None,
        cursor_ts=None,
        columns=None,
    ):
        """Get XSJ logs data for an explicit date range."""
        return self._get_logs_range(
            "xsj_logs_vw",
            "XSJ",
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            offset=offset,
            include_total_count=include_total_count,
            search=search,
            cursor_ts=cursor_ts,
            columns=columns,
        )

    def count_xsj_logs_range(self, start_date, end_date, search=None):
        """Count XSJ logs for an explicit date range."""
        return self._count_range("b2b", "xsj_logs_vw", "log_ts", start_date, end_date, search=search)

    def get_xap_logs_range(
        self,
        start_date,
        end_date,
        limit=None,
        offset=None,
        include_total_count=False,
        search=None,
        cursor_ts=None,
        columns=None,
    ):
        """Get XAP logs data for an explicit date range."""
        return self._get_logs_range(
            "xap_logs_vw",
            "XAP",
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            offset=offset,
            include_total_count=include_total_count,
            search=search,
            cursor_ts=cursor_ts,
            columns=columns,
        )

    def count_xap_logs_range(self, start_date, end_date, search=None):
        """Count XAP logs for an explicit date range."""
        return self._count_range("b2b", "xap_logs_vw", "log_ts", start_date, end_date, search=search)

    def get_sap_b2b_transactions(self, days_back=7):
        """Get all SAP Integration Suite B2B scenario transaction rows."""
        start_timestamp = self._start_timestamp_literal(days_back)

        query = f"""
        SELECT *
        FROM optima.sap."cpi_b2b_vw"
        WHERE started_at >= TIMESTAMP '{start_timestamp}'
        ORDER BY started_at DESC
        """
        return self.execute_query(query)

    def get_sap_b2b_processing_events(self, days_back=7):
        """Get all SAP Integration Suite processing events for B2B documents."""
        start_timestamp = self._start_timestamp_literal(days_back)

        query = f"""
        SELECT *
        FROM optima.sap."cpi_b2b_processing_events_vw"
        WHERE event_date >= TIMESTAMP '{start_timestamp}'
        ORDER BY event_date DESC
        """
        return self.execute_query(query)

    def _date_range_timestamp_literals(self, start_date, end_date):
        """Return inclusive start/end TIMESTAMP literal strings for date or datetime values."""
        start = pd.to_datetime(start_date, errors="coerce")
        end = pd.to_datetime(end_date, errors="coerce")

        if pd.isna(start) or pd.isna(end):
            raise ValueError("start_date and end_date must be valid dates or timestamps")

        if end < start:
            raise ValueError("end_date must be on or after start_date")

        start_has_time = any(token in str(start_date or "") for token in (" ", "T", ":"))
        end_has_time = any(token in str(end_date or "") for token in (" ", "T", ":"))

        start_timestamp = start.strftime("%Y-%m-%d %H:%M:%S") if start_has_time else start.strftime("%Y-%m-%d 00:00:00")
        end_timestamp = end.strftime("%Y-%m-%d %H:%M:%S") if end_has_time else end.strftime("%Y-%m-%d 23:59:59")

        return start_timestamp, end_timestamp

    def get_sap_b2b_transactions_range(
        self,
        start_date,
        end_date,
        limit=None,
        offset=None,
        include_total_count=False,
        search=None,
        cursor_ts=None,
        columns=None,
    ):
        """Get SAP Integration Suite B2B scenario transactions for an explicit date range."""
        start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
        limit_clause = f"LIMIT {self._positive_limit(limit)}" if limit else ""
        cursor_clause = self._cursor_filter_clause("started_at", cursor_ts)
        offset_clause = self._offset_clause(offset) if limit and not cursor_ts else ""
        search_clause = self._search_filter_clause(search)

        select_sql = self._select_columns_sql(columns, include_total_count=include_total_count)

        query = f"""
        SELECT {select_sql}
        FROM optima.sap."cpi_b2b_vw"
        WHERE started_at BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'
        {cursor_clause}
        {search_clause}
        ORDER BY started_at DESC
        {limit_clause}
        {offset_clause}
        """
        return self.execute_query(query)

    def count_sap_b2b_transactions_range(self, start_date, end_date, search=None):
        """Count SAP Integration Suite B2B scenario transactions for an explicit date range."""
        return self._count_range("sap", "cpi_b2b_vw", "started_at", start_date, end_date, search=search)

    def get_sap_b2b_processing_events_range(
        self,
        start_date,
        end_date,
        limit=None,
        offset=None,
        include_total_count=False,
        search=None,
        cursor_ts=None,
        columns=None,
    ):
        """Get SAP Integration Suite processing events for B2B documents."""
        start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
        limit_clause = f"LIMIT {self._positive_limit(limit)}" if limit else ""
        cursor_clause = self._cursor_filter_clause("event_date", cursor_ts)
        offset_clause = self._offset_clause(offset) if limit and not cursor_ts else ""
        search_clause = self._search_filter_clause(search)

        select_sql = self._select_columns_sql(columns, include_total_count=include_total_count)

        query = f"""
        SELECT {select_sql}
        FROM optima.sap."cpi_b2b_processing_events_vw"
        WHERE event_date BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'
        {cursor_clause}
        {search_clause}
        ORDER BY event_date DESC
        {limit_clause}
        {offset_clause}
        """
        return self.execute_query(query)

    def count_sap_b2b_processing_events_range(self, start_date, end_date, search=None):
        """Count SAP Integration Suite processing events for B2B documents."""
        return self._count_range(
            "sap",
            "cpi_b2b_processing_events_vw",
            "event_date",
            start_date,
            end_date,
            search=search,
        )

    def get_sap_cpi_b2b_logs_range(
        self,
        start_date,
        end_date,
        limit=None,
        offset=None,
        include_total_count=False,
        search=None,
        cursor_ts=None,
        columns=None,
    ):
        """Get raw SAP CPI logs for an explicit date range without implicit client-side row filtering."""
        start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
        limit_clause = f"LIMIT {self._positive_limit(limit)}" if limit else ""
        cursor_clause = self._cursor_filter_clause("log_start_ts", cursor_ts)
        offset_clause = self._offset_clause(offset) if limit and not cursor_ts else ""
        search_clause = self._search_filter_clause(search)

        select_sql = self._select_columns_sql(columns, include_total_count=include_total_count)

        query = f"""
        SELECT {select_sql}
        FROM optima.sap."cpi_logs_vw"
        WHERE log_start_ts BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'
        {cursor_clause}
        {search_clause}
        ORDER BY log_start_ts DESC
        {limit_clause}
        {offset_clause}
        """
        return self.execute_query(query)

    def count_sap_cpi_b2b_logs_range(self, start_date, end_date, search=None):
        """Count raw SAP CPI logs for an explicit date range."""
        return self._count_range("sap", "cpi_logs_vw", "log_start_ts", start_date, end_date, search=search)

    def _first_existing_column(self, df, candidates):
        """Return the first candidate column that exists in a DataFrame, case-insensitively."""
        column_lookup = {column.lower(): column for column in df.columns}

        for candidate in candidates:
            existing = column_lookup.get(candidate.lower())
            if existing:
                return existing

        return None

    def _filter_sap_cpi_b2b_rows(self, df):
        """Keep SAP CPI log rows where an iFlow or package-like field starts with B2B."""
        if df.empty:
            return df

        prefix_columns = [
            column
            for column in df.columns
            if any(
                token in column.lower()
                for token in ("iflow", "i_flow", "integration_flow", "flow", "package", "artifact")
            )
        ]

        if not prefix_columns:
            return df

        b2b_mask = pd.Series(False, index=df.index)
        for column in prefix_columns:
            normalized_values = df[column].astype(str).str.strip().str.lower()
            b2b_mask = b2b_mask | normalized_values.str.startswith("b2b", na=False)

        return df[b2b_mask].copy()

    def _normalize_sap_cpi_logs(self, df):
        """Map SAP CPI log view columns into the common dashboard log schema."""
        if df.empty:
            return df

        filtered = self._filter_sap_cpi_b2b_rows(df)
        if filtered.empty:
            return self._normalize_logs(filtered)

        timestamp_column = self._first_existing_column(
            filtered,
            ["log_ts", "log_timestamp", "timestamp", "event_ts", "event_timestamp", "created_at", "extraction_ts"],
        )
        process_column = self._first_existing_column(
            filtered,
            [
                "iflow_name",
                "iFlowName",
                "integration_flow_name",
                "integrationFlowName",
                "flow_name",
                "package_name",
                "package",
                "artifact_name",
            ],
        )
        level_column = self._first_existing_column(
            filtered,
            ["log_level", "level", "severity", "status", "message_status"],
        )
        details_column = self._first_existing_column(
            filtered,
            ["log_message", "message", "log_details", "details", "error_message", "exception_message"],
        )
        extraction_column = self._first_existing_column(filtered, ["extraction_ts", "extraction_timestamp"])

        normalized = pd.DataFrame(index=filtered.index)
        normalized["log_ts"] = filtered[timestamp_column] if timestamp_column else None
        normalized["host_machine"] = ""
        normalized["user_name"] = ""
        normalized["process_name"] = filtered[process_column] if process_column else "Unknown SAP CPI iFlow"
        normalized["log_level"] = filtered[level_column] if level_column else ""
        normalized["log_details"] = (
            filtered[details_column].fillna("").astype(str)
            if details_column
            else filtered.apply(lambda row: " | ".join(row.dropna().map(str)), axis=1)
        )
        normalized["source_file"] = ""
        normalized["access_group"] = ""
        normalized["extraction_ts"] = filtered[extraction_column] if extraction_column else None
        normalized["source_system"] = "SAP Integration Suite"

        return self._normalize_logs(normalized)

    def get_sap_cpi_b2b_logs(self, days_back=7):
        """Get all SAP Integration Suite CPI logs for B2B-prefixed reporting iFlows or packages."""
        start_timestamp = self._start_timestamp_literal(days_back)

        query = f"""
        SELECT *
        FROM optima.sap."cpi_logs_vw"
        WHERE log_start_ts >= TIMESTAMP '{start_timestamp}'
        ORDER BY log_start_ts DESC
        """
        return self._normalize_sap_cpi_logs(self.execute_query(query))

    def _combined_logs(self, days_back=7):
        """Fetch and combine all normalized legacy and SAP Integration Suite logs for dashboard aggregations."""
        frames = [
            self._get_logs("xsj_logs_vw", days_back=days_back),
            self._get_logs("xap_logs_vw", days_back=days_back),
            self.get_sap_cpi_b2b_logs(days_back=days_back),
        ]

        frames = [frame for frame in frames if not frame.empty]
        if not frames:
            return pd.DataFrame()

        return pd.concat(frames, ignore_index=True)

    def get_transfer_summary(self, days_back=7):
        """Get summary statistics for file-transfer-related log activity."""
        logs = self._combined_logs(days_back=days_back)

        if logs.empty:
            return pd.DataFrame(
                columns=[
                    "transfer_date",
                    "total_transfers",
                    "successful_transfers",
                    "failed_transfers",
                    "avg_file_size",
                ]
            )

        logs = logs.dropna(subset=["timestamp"]).copy()
        logs["transfer_date"] = logs["timestamp"].dt.date.astype(str)

        summary = (
            logs.groupby("transfer_date")
            .agg(
                total_transfers=("status", "size"),
                successful_transfers=("status", lambda values: int((values == "SUCCESS").sum())),
                failed_transfers=("status", lambda values: int((values == "FAILED").sum())),
                avg_file_size=("file_size", "mean"),
            )
            .reset_index()
            .sort_values("transfer_date", ascending=False)
        )

        return summary

    def get_partner_activity(self, days_back=30):
        """Get activity by trading partner/site from log details."""
        logs = self._combined_logs(days_back=days_back)

        if logs.empty:
            return pd.DataFrame(
                columns=[
                    "partner_id",
                    "partner_name",
                    "total_transfers",
                    "successful_transfers",
                    "failed_transfers",
                    "success_rate",
                ]
            )

        partner_activity = (
            logs.groupby(["partner_id", "partner_name"])
            .agg(
                total_transfers=("status", "size"),
                successful_transfers=("status", lambda values: int((values == "SUCCESS").sum())),
                failed_transfers=("status", lambda values: int((values == "FAILED").sum())),
            )
            .reset_index()
        )
        partner_activity["success_rate"] = (
            partner_activity["successful_transfers"] * 100.0 / partner_activity["total_transfers"]
        ).round(2)

        return partner_activity.sort_values("total_transfers", ascending=False).head(20)

    def get_error_trends(self, days_back=7):
        """Get error trends over time from failed log records."""
        logs = self._combined_logs(days_back=days_back)

        if logs.empty:
            return pd.DataFrame(columns=["error_date", "error_type", "error_count"])

        errors = logs[logs["status"] == "FAILED"].dropna(subset=["timestamp"]).copy()
        if errors.empty:
            return pd.DataFrame(columns=["error_date", "error_type", "error_count"])

        errors["error_date"] = errors["timestamp"].dt.date.astype(str)

        return (
            errors.groupby(["error_date", "error_type"])
            .size()
            .reset_index(name="error_count")
            .sort_values(["error_date", "error_count"], ascending=[False, False])
        )

    SMART_QUERY_MODES = {"union", "join"}
    SMART_QUERY_JOIN_TYPES = {
        "inner": "INNER JOIN",
        "left": "LEFT JOIN",
        "left_join": "LEFT JOIN",
    }
    SMART_QUERY_VALUE_OPERATORS = {
        "=",
        "!=",
        ">",
        ">=",
        "<",
        "<=",
        "contains",
        "not_contains",
        "starts_with",
        "ends_with",
    }
    SMART_QUERY_NULL_OPERATORS = {"is_null", "is_not_null"}
    SMART_QUERY_FIELD_OPERATORS = {"=", "!=", "contains", "left_contains_right", "right_contains_left"}
    SMART_QUERY_TIME_UNITS = {
        "minute": "MINUTE",
        "minutes": "MINUTE",
        "hour": "HOUR",
        "hours": "HOUR",
        "day": "DAY",
        "days": "DAY",
    }

    def get_smart_query_sources_metadata(self):
        """Return source metadata for the standalone smart-query lab."""
        return {
            "sources": self.get_report_sources_metadata(),
            "modes": ["union", "join"],
            "join_types": ["inner", "left"],
            "filter_operators": sorted(self.SMART_QUERY_VALUE_OPERATORS | self.SMART_QUERY_NULL_OPERATORS),
            "field_join_operators": sorted(self.SMART_QUERY_FIELD_OPERATORS),
            "time_units": ["minute", "hour", "day"],
            "max_sources": int(os.getenv("SMART_QUERY_MAX_SOURCES", 5)),
            "max_limit": int(os.getenv("SMART_QUERY_MAX_LIMIT", 1000)),
        }

    def _smart_query_alias(self, alias):
        """Validate and return a safe SQL alias."""
        alias = str(alias or "").strip()
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", alias):
            raise ValueError(f"Invalid smart query alias: {alias or '<blank>'}")
        return alias

    def _smart_query_limit(self, limit):
        """Return a bounded smart-query result limit."""
        maximum = int(os.getenv("SMART_QUERY_MAX_LIMIT", 1000))
        try:
            parsed_limit = int(limit if limit is not None else 200)
        except (TypeError, ValueError):
            raise ValueError("Smart query limit must be a valid integer")

        return min(max(parsed_limit, 1), maximum)

    def _smart_query_source_entries(self, definition):
        """Validate smart-query sources and return resolved metadata entries."""
        raw_sources = definition.get("sources") or []
        if not isinstance(raw_sources, list) or not raw_sources:
            raise ValueError("Smart query must include at least one source")

        max_sources = int(os.getenv("SMART_QUERY_MAX_SOURCES", 5))
        if len(raw_sources) > max_sources:
            raise ValueError(f"Smart query can include at most {max_sources} sources")

        entries = []
        aliases = set()

        for index, raw_source in enumerate(raw_sources):
            if not isinstance(raw_source, dict):
                raise ValueError("Each smart query source must be an object")

            alias = self._smart_query_alias(raw_source.get("alias") or f"s{index + 1}")
            if alias in aliases:
                raise ValueError(f"Smart query source alias must be unique: {alias}")
            aliases.add(alias)

            source_key = raw_source.get("source")
            source = self._report_source(source_key)
            available_columns = self._report_source_columns(source)
            self._validate_report_columns([source["timestamp_column"]], available_columns, "The source timestamp field")

            entries.append(
                {
                    "alias": alias,
                    "source_key": source_key,
                    "source": source,
                    "available_columns": available_columns,
                    "config": raw_source,
                }
            )

        return entries

    def _smart_source_by_alias(self, entries):
        return {entry["alias"]: entry for entry in entries}

    def _smart_field_ref(self, alias, field):
        return f"{self._quote_identifier(alias)}.{self._quote_identifier(field)}"

    def _smart_value_sql(self, value):
        """Return a SQL literal for a user-provided smart-query filter value."""
        if value is None:
            return "NULL"

        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"

        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return str(value)

        raw_value = str(value)
        parsed_number = re.fullmatch(r"-?\d+(?:\.\d+)?", raw_value.strip())
        if parsed_number:
            return raw_value.strip()

        return self._sql_string_literal(raw_value)

    def _smart_value_filter_sql(self, field_sql, operator, value):
        """Compile a field-to-value smart-query filter."""
        operator = str(operator or "").strip().lower()

        if operator in self.SMART_QUERY_NULL_OPERATORS:
            return f"{field_sql} IS NULL" if operator == "is_null" else f"{field_sql} IS NOT NULL"

        if operator not in self.SMART_QUERY_VALUE_OPERATORS:
            raise ValueError(f"Unsupported smart query filter operator: {operator}")

        value_sql = self._smart_value_sql(value)

        if operator == "contains":
            return f"CAST({field_sql} AS VARCHAR) LIKE {self._sql_string_literal('%' + str(value or '') + '%')}"
        if operator == "not_contains":
            return f"CAST({field_sql} AS VARCHAR) NOT LIKE {self._sql_string_literal('%' + str(value or '') + '%')}"
        if operator == "starts_with":
            return f"CAST({field_sql} AS VARCHAR) LIKE {self._sql_string_literal(str(value or '') + '%')}"
        if operator == "ends_with":
            return f"CAST({field_sql} AS VARCHAR) LIKE {self._sql_string_literal('%' + str(value or ''))}"

        return f"{field_sql} {operator} {value_sql}"

    def _smart_field_condition_sql(self, left_sql, operator, right_sql):
        """Compile a field-to-field smart-query join condition."""
        operator = str(operator or "=").strip().lower()
        if operator not in self.SMART_QUERY_FIELD_OPERATORS:
            raise ValueError(f"Unsupported smart query join operator: {operator}")

        if operator in {"=", "!="}:
            return f"{left_sql} {operator} {right_sql}"
        if operator in {"contains", "left_contains_right"}:
            return f"CAST({left_sql} AS VARCHAR) LIKE CONCAT('%', CAST({right_sql} AS VARCHAR), '%')"
        if operator == "right_contains_left":
            return f"CAST({right_sql} AS VARCHAR) LIKE CONCAT('%', CAST({left_sql} AS VARCHAR), '%')"

        raise ValueError(f"Unsupported smart query join operator: {operator}")

    def _smart_time_window_condition_sql(self, left_alias, right_alias, condition):
        """Compile a bounded timestamp-window smart-query join condition."""
        left_field = str(condition.get("left_field") or "").strip()
        right_field = str(condition.get("right_field") or "").strip()
        if not left_field or not right_field:
            raise ValueError("Time-window join conditions require left_field and right_field")

        amount = condition.get("amount", 1)
        try:
            amount = min(max(int(amount), 1), 365)
        except (TypeError, ValueError):
            raise ValueError("Time-window amount must be a valid integer")

        unit = str(condition.get("unit") or "hour").strip().lower()
        unit_sql = self.SMART_QUERY_TIME_UNITS.get(unit)
        if not unit_sql:
            raise ValueError("Time-window unit must be minute, hour, or day")

        direction = str(condition.get("direction") or "within").strip().lower()
        left_sql = self._smart_field_ref(left_alias, left_field)
        right_sql = self._smart_field_ref(right_alias, right_field)

        if direction == "right_after_left":
            return (
                f"{right_sql} >= {left_sql} AND "
                f"{right_sql} <= {left_sql} + INTERVAL '{amount}' {unit_sql}"
            )

        if direction == "right_before_left":
            return (
                f"{right_sql} <= {left_sql} AND "
                f"{right_sql} >= {left_sql} - INTERVAL '{amount}' {unit_sql}"
            )

        if direction == "within":
            return (
                f"{right_sql} BETWEEN {left_sql} - INTERVAL '{amount}' {unit_sql} "
                f"AND {left_sql} + INTERVAL '{amount}' {unit_sql}"
            )

        raise ValueError("Time-window direction must be within, right_after_left, or right_before_left")

    def _smart_source_subquery_sql(self, entry, start_date, end_date):
        """Return a source subquery with an enforced timestamp range."""
        start_timestamp, end_timestamp = self._date_range_timestamp_literals(start_date, end_date)
        source = entry["source"]
        timestamp_column = self._quote_identifier(source["timestamp_column"])
        table_sql = self._report_source_table_sql(source)

        return f"""
            SELECT *
            FROM {table_sql}
            WHERE {timestamp_column} BETWEEN TIMESTAMP '{start_timestamp}' AND TIMESTAMP '{end_timestamp}'
        """

    def _compile_smart_union_query(self, definition, entries, start_date, end_date):
        """Compile a union/timeline smart query from validated structured config."""
        output_fields = []
        for entry in entries:
            field_map = entry["config"].get("field_map") or {}
            if not isinstance(field_map, dict) or not field_map:
                raise ValueError("Union mode requires each source to define a field_map")

            source_fields = [field for field in field_map.values() if field]
            self._validate_report_columns(source_fields, entry["available_columns"], "Union source field")

            for output_field in field_map:
                output_field = str(output_field or "").strip()
                if not output_field:
                    continue
                self._quote_identifier(output_field)
                if output_field not in output_fields:
                    output_fields.append(output_field)

        if not output_fields:
            raise ValueError("Union mode requires at least one mapped output field")

        union_selects = []
        for entry in entries:
            field_map = entry["config"].get("field_map") or {}
            selected_parts = [
                f"{self._sql_string_literal(entry['source_key'])} AS \"__source\"",
                f"{self._sql_string_literal(entry['alias'])} AS \"__source_alias\"",
            ]

            for output_field in output_fields:
                source_field = field_map.get(output_field)
                if source_field:
                    selected_parts.append(
                        f"{self._quote_identifier(source_field)} AS {self._quote_identifier(output_field)}"
                    )
                else:
                    selected_parts.append(f"CAST(NULL AS VARCHAR) AS {self._quote_identifier(output_field)}")

            selected_sql = ",\n                ".join(selected_parts)
            source_subquery = self._smart_source_subquery_sql(entry, start_date, end_date)
            union_selects.append(
                f"""
            SELECT
                {selected_sql}
            FROM (
                {source_subquery}
            ) {self._quote_identifier(entry["alias"])}
                """
            )

        filters = definition.get("filters") or []
        filter_sql_parts = []
        if filters:
            if not isinstance(filters, list):
                raise ValueError("Smart query filters must be a list")

            available_output_fields = set(output_fields) | {"__source", "__source_alias"}
            for raw_filter in filters:
                if not isinstance(raw_filter, dict):
                    raise ValueError("Each smart query filter must be an object")

                field = str(raw_filter.get("field") or "").strip()
                if field not in available_output_fields:
                    raise ValueError(f"Union filter field is not available: {field}")

                field_sql = f"smart_union.{self._quote_identifier(field)}"
                filter_sql_parts.append(
                    self._smart_value_filter_sql(field_sql, raw_filter.get("operator"), raw_filter.get("value"))
                )

        where_clause = f"WHERE {' AND '.join(filter_sql_parts)}" if filter_sql_parts else ""

        sort = definition.get("sort") or {}
        sort_field = str(sort.get("field") or ("event_time" if "event_time" in output_fields else output_fields[0])).strip()
        if sort_field not in set(output_fields) | {"__source", "__source_alias"}:
            raise ValueError(f"Union sort field is not available: {sort_field}")

        sort_direction = self._report_sort_direction(sort.get("direction"), default="ASC")
        safe_limit = self._smart_query_limit(definition.get("limit"))

        return f"""
        SELECT *
        FROM (
            {' UNION ALL '.join(union_selects)}
        ) smart_union
        {where_clause}
        ORDER BY smart_union.{self._quote_identifier(sort_field)} {sort_direction}
        LIMIT {safe_limit}
        """

    def _compile_smart_join_query(self, definition, entries, start_date, end_date):
        """Compile a two-source join smart query from validated structured config."""
        if len(entries) != 2:
            raise ValueError("Join mode currently supports exactly two sources")

        entries_by_alias = self._smart_source_by_alias(entries)
        join = definition.get("join") or {}
        if not isinstance(join, dict):
            raise ValueError("Join mode requires a join object")

        left_alias = self._smart_query_alias(join.get("left_alias") or entries[0]["alias"])
        right_alias = self._smart_query_alias(join.get("right_alias") or entries[1]["alias"])
        if left_alias not in entries_by_alias or right_alias not in entries_by_alias or left_alias == right_alias:
            raise ValueError("Join must reference two different configured source aliases")

        join_sql = self.SMART_QUERY_JOIN_TYPES.get(str(join.get("type") or "inner").strip().lower())
        if not join_sql:
            raise ValueError("Join type must be inner or left")

        left_entry = entries_by_alias[left_alias]
        right_entry = entries_by_alias[right_alias]
        conditions = join.get("conditions") or []
        if not isinstance(conditions, list) or not conditions:
            raise ValueError("Join mode requires at least one join condition")

        condition_sql_parts = []
        for condition in conditions:
            if not isinstance(condition, dict):
                raise ValueError("Each join condition must be an object")

            if condition.get("type") == "time_window":
                self._validate_report_columns([condition.get("left_field")], left_entry["available_columns"], "Left time-window field")
                self._validate_report_columns([condition.get("right_field")], right_entry["available_columns"], "Right time-window field")
                condition_sql_parts.append(self._smart_time_window_condition_sql(left_alias, right_alias, condition))
                continue

            left_field = str(condition.get("left_field") or "").strip()
            right_field = str(condition.get("right_field") or "").strip()
            if not left_field or not right_field:
                raise ValueError("Field join conditions require left_field and right_field")

            self._validate_report_columns([left_field], left_entry["available_columns"], "Left join field")
            self._validate_report_columns([right_field], right_entry["available_columns"], "Right join field")
            condition_sql_parts.append(
                self._smart_field_condition_sql(
                    self._smart_field_ref(left_alias, left_field),
                    condition.get("operator", "="),
                    self._smart_field_ref(right_alias, right_field),
                )
            )

        select = definition.get("select") or []
        if not isinstance(select, list) or not select:
            raise ValueError("Join mode requires at least one selected output field")

        select_sql_parts = []
        used_labels = set()
        for selected in select[:50]:
            if not isinstance(selected, dict):
                raise ValueError("Each selected field must be an object")

            alias = self._smart_query_alias(selected.get("source"))
            if alias not in entries_by_alias:
                raise ValueError(f"Selected field references an unknown source alias: {alias}")

            field = str(selected.get("field") or "").strip()
            entry = entries_by_alias[alias]
            self._validate_report_columns([field], entry["available_columns"], "Selected output field")

            label = str(selected.get("label") or f"{alias}_{field}").strip()
            self._quote_identifier(label)
            if label in used_labels:
                raise ValueError(f"Selected output labels must be unique: {label}")
            used_labels.add(label)

            select_sql_parts.append(f"{self._smart_field_ref(alias, field)} AS {self._quote_identifier(label)}")

        filters = definition.get("filters") or []
        where_sql_parts = []
        if filters:
            if not isinstance(filters, list):
                raise ValueError("Smart query filters must be a list")

            for raw_filter in filters:
                if not isinstance(raw_filter, dict):
                    raise ValueError("Each smart query filter must be an object")

                alias = self._smart_query_alias(raw_filter.get("source"))
                if alias not in entries_by_alias:
                    raise ValueError(f"Filter references an unknown source alias: {alias}")

                field = str(raw_filter.get("field") or "").strip()
                entry = entries_by_alias[alias]
                self._validate_report_columns([field], entry["available_columns"], "Filter field")
                where_sql_parts.append(
                    self._smart_value_filter_sql(
                        self._smart_field_ref(alias, field),
                        raw_filter.get("operator"),
                        raw_filter.get("value"),
                    )
                )

        left_subquery = self._smart_source_subquery_sql(left_entry, start_date, end_date)
        right_subquery = self._smart_source_subquery_sql(right_entry, start_date, end_date)
        where_clause = f"WHERE {' AND '.join(where_sql_parts)}" if where_sql_parts else ""

        sort = definition.get("sort") or {}
        order_by_clause = ""
        sort_source = sort.get("source")
        sort_field = sort.get("field")
        if sort_source and sort_field:
            sort_alias = self._smart_query_alias(sort_source)
            if sort_alias not in entries_by_alias:
                raise ValueError(f"Sort references an unknown source alias: {sort_alias}")
            self._validate_report_columns([sort_field], entries_by_alias[sort_alias]["available_columns"], "Sort field")
            sort_direction = self._report_sort_direction(sort.get("direction"), default="DESC")
            order_by_clause = f"ORDER BY {self._smart_field_ref(sort_alias, sort_field)} {sort_direction}"

        safe_limit = self._smart_query_limit(definition.get("limit"))
        selected_sql = ",\n            ".join(select_sql_parts)

        return f"""
        SELECT
            {selected_sql}
        FROM (
            {left_subquery}
        ) {self._quote_identifier(left_alias)}
        {join_sql} (
            {right_subquery}
        ) {self._quote_identifier(right_alias)}
            ON {' AND '.join(condition_sql_parts)}
        {where_clause}
        {order_by_clause}
        LIMIT {safe_limit}
        """

    def compile_smart_query(self, definition, start_date, end_date):
        """Validate and compile a standalone smart-query definition into Dremio SQL."""
        if not isinstance(definition, dict):
            raise ValueError("Smart query definition must be a JSON object")

        mode = str(definition.get("mode") or "union").strip().lower()
        if mode not in self.SMART_QUERY_MODES:
            raise ValueError("Smart query mode must be union or join")

        entries = self._smart_query_source_entries(definition)
        if mode == "union":
            return self._compile_smart_union_query(definition, entries, start_date, end_date)

        return self._compile_smart_join_query(definition, entries, start_date, end_date)

    def validate_smart_query_definition(self, definition, start_date, end_date):
        """Validate a smart-query definition without executing it."""
        query = self.compile_smart_query(definition, start_date, end_date)
        return {"valid": True, "sql": query}

    def get_smart_query_data(self, definition, start_date, end_date):
        """Execute a standalone smart-query definition and return result rows."""
        query = self.compile_smart_query(definition, start_date, end_date)
        return self.execute_query(query)

    def test_connection(self):
        """Test the Dremio connection."""
        try:
            query = "SELECT 1 as test"
            result = self.execute_query(query)
            return not result.empty and str(result.iloc[0]["test"]) == "1"
        except Exception as e:
            print(f"Connection test failed: {e}")
            return False


# Singleton instance
_dremio_client = None


def get_dremio_client():
    """Get or create the Dremio client instance."""
    global _dremio_client
    if _dremio_client is None:
        _dremio_client = DremioClient()
    return _dremio_client
