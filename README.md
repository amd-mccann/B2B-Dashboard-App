# B2B Insight Hub

A Flask-based dashboard for inspecting SAP Integration Suite B2B data exposed through Dremio. The application provides date-range previews, raw source browsing, custom report widgets, alarms, and optional email notifications.

## Features

- Web dashboard for SAP B2B operational data
- Dremio-backed data access
- Date-range filtering and backend search expressions
- Source previews and paginated source data APIs
- Custom dashboard widgets persisted to JSON
- Alarm rules for threshold, grouped threshold, no-data, and freshness checks
- Alarm lifecycle event history
- Optional SMTP or direct MX email notifications
- In-memory dashboard row cache for faster repeated source-data requests
- Health and cache diagnostic endpoints

## Data Sources

The dashboard currently supports these source keys:

| Source key | Description |
| --- | --- |
| `sap-b2b-transactions` | B2B scenario transactions from `optima.sap."cpi_b2b_vw"` |
| `sap-b2b-processing-events` | Document processing events from `optima.sap."cpi_b2b_processing_events_vw"` |
| `sap-cpi-logs` | B2B-prefixed SAP CPI iFlow/package/artifact logs from `optima.sap."cpi_logs_vw"` |
| `xsj-logs` | Legacy XSJ logs from `optima.b2b."xsj_logs_vw"` |
| `xap-logs` | Legacy XAP logs from `optima.b2b."xap_logs_vw"` |

Some endpoints also accept aliases such as `sap-b2b`, `sap-events`, `sap-cpi`, `xsj`, and `xap`.

## Project Structure

```text
.
├── app.py                                      # Flask application and API routes
├── dremio_client.py                            # Dremio API/query client
├── requirements.txt                            # Python dependencies
├── .env.example                                # Example environment configuration
├── dashboard_widgets.json                      # Persisted custom widgets
├── dashboard_alarms.json                       # Persisted alarm rules
├── dashboard_alarm_events.json                 # Persisted alarm lifecycle events
├── dashboard_notification_destinations.json    # Notification destinations and groups
├── templates/
│   └── dashboard.html                          # Main dashboard UI
└── static/                                     # Static assets, if present
```

## Requirements

- Python 3.9+
- Access to a Dremio instance
- A Dremio personal access token or compatible API token
- Network access from this app to the configured Dremio host

Python dependencies are listed in `requirements.txt`:

```text
Flask
requests
python-dotenv
pandas
pyarrow
```

## Setup

### 1. Create and activate a virtual environment

On Windows Command Prompt:

```cmd
python -m venv .venv
.venv\Scripts\activate
```

On PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 2. Install dependencies

```cmd
pip install -r requirements.txt
```

### 3. Configure environment variables

Copy `.env.example` to `.env`:

```cmd
copy .env.example .env
```

Update `.env` with your Dremio connection details:

```env
DREMIO_HOST=https://your-dremio.example.com:9047
DREMIO_TOKEN=your-dremio-token-here
DREMIO_TIMEOUT=30
DREMIO_VERIFY_SSL=true
DREMIO_CA_BUNDLE=
```

For internal/private certificate authorities, keep TLS verification enabled and set `DREMIO_CA_BUNDLE` to a PEM bundle path.

For local development only, you can disable TLS verification:

```env
DREMIO_VERIFY_SSL=false
```

## Running the App

Start the Flask application:

```cmd
python app.py
```

The app runs on:

```text
http://localhost:5000
```

By default, `app.py` binds to `0.0.0.0` on port `5000`.

Debug mode is enabled when:

```env
FLASK_ENV=development
```

## Configuration

### Dremio

| Variable | Default/example | Description |
| --- | --- | --- |
| `DREMIO_HOST` | `https://your-dremio.example.com:9047` | Base URL for Dremio |
| `DREMIO_TOKEN` | `your-dremio-token-here` | Dremio API token |
| `DREMIO_TIMEOUT` | `30` | Request/query timeout |
| `DREMIO_VERIFY_SSL` | `true` | Whether HTTPS certificates are verified |
| `DREMIO_CA_BUNDLE` | empty | Optional custom CA bundle path |
| `DREMIO_RESULTS_PAGE_SIZE` | `500` | Page size for Dremio result retrieval |
| `DREMIO_QUERY_CACHE_SECONDS` | `300` | Query cache TTL |
| `DREMIO_QUERY_CACHE_MAX_ENTRIES` | `32` | Max Dremio query-cache entries |
| `DREMIO_HTTP_POOL_CONNECTIONS` | `10` | HTTP connection pool count |
| `DREMIO_HTTP_POOL_MAXSIZE` | `10` | HTTP connection pool max size |

### Flask

| Variable | Default/example | Description |
| --- | --- | --- |
| `FLASK_ENV` | `development` | Flask environment |
| `SECRET_KEY` | `your-secret-key-here` | Flask secret key |

### Dashboard

| Variable | Default/example | Description |
| --- | --- | --- |
| `DASHBOARD_PULL_WORKERS` | `2` | Parallel workers for source preview loading |
| `DASHBOARD_PREVIEW_ROWS` | `100` | Preview row limit per source |
| `DASHBOARD_ROW_CACHE_SECONDS` | `300` | Row-cache TTL |
| `DASHBOARD_ROW_CACHE_MAX_ENTRIES` | `128` | Max row-cache entries |
| `DASHBOARD_ROW_CACHE_MAX_ROWS_PER_ENTRY` | `500000` | Max cached rows per entry |
| `REFRESH_INTERVAL` | `300` | Dashboard refresh interval, if used by the frontend |

### Alarm Notifications

| Variable | Default/example | Description |
| --- | --- | --- |
| `ALARM_NOTIFICATIONS_ENABLED` | `false` | Enables email dispatch for alarm events |
| `ALARM_DEFAULT_EMAIL_DESTINATION_ID` | `company-smtp` | Default email destination ID |
| `SMTP_COMPANY_USERNAME` | `b2b-insight-hub-alerts@company.com` | SMTP username referenced by notification config |
| `SMTP_COMPANY_PASSWORD` | `your-smtp-password-or-app-secret` | SMTP password/app secret |
| `SMTP_COMPANY_CA_BUNDLE` | empty | Optional SMTP TLS CA bundle |

Secrets should be kept in `.env` or a deployment secret store, not in JSON configuration files.

## API Overview

### Dashboard and Health

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/` | Main dashboard page |
| `GET` | `/api/health` | Health check and Dremio connection status |
| `GET` | `/api/cache-stats` | Dashboard row-cache diagnostics |
| `GET` | `/api/dashboard-data` | Date-range source previews and total record count |

Example:

```text
GET /api/dashboard-data?start_date=2026-01-01&end_date=2026-01-02
```

### Source Data

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/api/source-count/<source>` | Count rows for one source/date/filter |
| `GET` | `/api/source-data/<source>` | Paginated source rows |
| `GET` | `/api/raw-data/<source>` | Raw records for a source/date/filter |

Common query parameters:

| Parameter | Description |
| --- | --- |
| `start_date` | Start date in `YYYY-MM-DD` format |
| `end_date` | End date in `YYYY-MM-DD` format |
| `search` | Optional backend filter expression |
| `limit` | Row limit |
| `offset` | Offset for pagination |
| `include_total_count` | Whether to include total count |
| `cursor_ts` | Timestamp cursor for keyset pagination |

Example:

```text
GET /api/source-data/sap-b2b-transactions?start_date=2026-01-01&end_date=2026-01-02&limit=500
```

### Report Widgets

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/api/report-sources` | Metadata for report widget sources |
| `POST` | `/api/report-preview` | Preview a custom report widget |
| `GET` | `/api/widgets` | List saved widgets |
| `POST` | `/api/widgets` | Create a widget |
| `PUT` | `/api/widgets/<widget_id>` | Update a widget |
| `DELETE` | `/api/widgets/<widget_id>` | Delete a widget |
| `POST` | `/api/widgets/reorder` | Persist widget order/layout |

Supported report/widget types include:

- `table`
- `metric`
- `bar`
- `pie`
- `line`
- `trend`

Supported measure types include:

- `count`
- `count_distinct`
- `sum`
- `avg`
- `min`
- `max`

### Alarms

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/api/alarms` | List saved alarm rules and summary |
| `POST` | `/api/alarms` | Create an alarm rule |
| `PUT` | `/api/alarms/<alarm_id>` | Update an alarm rule |
| `DELETE` | `/api/alarms/<alarm_id>` | Delete an alarm rule |
| `POST` | `/api/alarms/<alarm_id>/evaluate` | Evaluate one alarm immediately |
| `POST` | `/api/alarms/evaluate-due` | Evaluate all enabled alarms that are due |
| `GET` | `/api/alarm-events` | List alarm lifecycle events |

Supported alarm rule types:

- `threshold_count`
- `grouped_threshold_count`
- `no_data`
- `freshness`

Supported alarm severities:

- `info`
- `warning`
- `critical`

### Notification Destinations

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/api/notification-destinations` | List notification destinations and recipient groups |
| `PUT` | `/api/notification-destinations/<destination_id>` | Update notification destination metadata |
| `DELETE` | `/api/notification-destinations/<destination_id>` | Delete a notification destination |
| `PUT` | `/api/notification-recipient-groups/<group_id>` | Update a recipient group |
| `POST` | `/api/notification-destinations/<destination_id>/test-email` | Send a controlled test email |

## Backend Filter Expressions

Several endpoints and widgets accept a `search` value. Filters are validated and converted into controlled Dremio SQL by `dremio_client.py`.

Example filter shown by the application:

```text
status = "FAILED" AND sender_trading_partner_name ~ "acme"
```

Use field names supported by the selected source. For custom widgets, prefer source metadata from:

```text
GET /api/report-sources
```

## Local JSON Persistence

The app persists dashboard configuration and operational state in local JSON files:

- `dashboard_widgets.json`
- `dashboard_alarms.json`
- `dashboard_alarm_events.json`
- `dashboard_notification_destinations.json`

These files are suitable for local development and lightweight deployments. For multi-instance or high-availability deployments, consider replacing local JSON persistence with shared durable storage.

## Security Notes

- Do not commit `.env` files containing real secrets.
- Keep SMTP and Dremio credentials in environment variables or a secret manager.
- Keep `DREMIO_VERIFY_SSL=true` in production.
- Use `DREMIO_CA_BUNDLE` for private/internal certificate authorities.
- Review notification destination `allowed_domains` to restrict outbound alert recipients.
- Change `SECRET_KEY` from the example value before deploying.

## Development Tips

Check health:

```cmd
curl http://localhost:5000/api/health
```

Check cache stats:

```cmd
curl http://localhost:5000/api/cache-stats
```

Fetch source metadata for widgets:

```cmd
curl http://localhost:5000/api/report-sources
```

Run the app in development mode:

```cmd
set FLASK_ENV=development
python app.py
```

## Troubleshooting

### Dremio connection is disconnected

- Confirm `DREMIO_HOST` is correct and reachable.
- Confirm `DREMIO_TOKEN` is valid.
- Check TLS settings and `DREMIO_CA_BUNDLE`.
- Verify your network/VPN access to Dremio.

### Queries time out

- Use a shorter date range.
- Lower `limit`.
- Add a more specific backend filter.
- Increase `DREMIO_TIMEOUT` if appropriate.

### Widget query fails due to fields

- Use `/api/report-sources` to confirm available fields.
- Choose fields from the dashboard dropdowns where possible.
- Check backend filter field names and syntax.

### Email notifications do not send

- Confirm `ALARM_NOTIFICATIONS_ENABLED=true`.
- Confirm the alarm has an enabled email notification channel.
- Confirm the destination ID exists in `dashboard_notification_destinations.json`.
- Confirm SMTP username/password environment variables are set.
- Use the test-email endpoint to validate the destination.

## License

No license file is currently included in this repository.
