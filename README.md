# 🔭 dqwatch

**Data quality checks for people who'd rather not write a pipeline.**

[![tests](https://github.com/j2jun/dqwatch/actions/workflows/test.yml/badge.svg)](https://github.com/j2jun/dqwatch/actions/workflows/test.yml)

You know the spreadsheet. The one the whole team edits, that feeds a report, that someone
"fixed" last Tuesday by typing `N/A` into the amount column. By the time anyone notices,
the report has been wrong for a week.

dqwatch watches that data for you. Point it at a source once, click together the rules your
data should follow, and walk away. Every time new data shows up, dqwatch pulls it in, checks it,
and tells you the moment something looks off. No SQL, no YAML, no Python.

## 🛡️ The one promise: checks never break the job

Most data quality tools make you choose between strict (bad data stops the pipeline) and
useless (nobody sees the warnings). dqwatch takes a third path:

> **Your data always lands. Problems always get reported. Neither one gets in the way of the other.**

A failing check, a check that crashes, an email server that's down, an AI assistant that's
offline: each one is recorded and reported, and none of them can stop, slow, or roll back a load.
Every step after the data commits is best-effort by design, and there's a test for each way it
could go wrong.

## ✨ What you can do with it

- **Hook up a source in two clicks.** Three kinds are supported:
  - a folder you drop CSVs into
  - a CSV link, such as a published Google Sheet
  - live weather data from the Open-Meteo API

  After that, new and changed data is picked up automatically.
- **Build checks by pointing and clicking**, for example:
  - "email looks like an email"
  - "amount is between 0 and 10,000"
  - "no duplicate order IDs"
  - "at least 100 rows per load"
  - "data is fresher than 24 hours"
- **Ask the built-in AI assistant** questions like "what's a key column?" or "why did this fail?".
  It can also look at your data and suggest checks. Nothing gets added until you click **Add**.
- **Get an email when a check *starts* failing.** You get one email per new problem, not one per
  run. Or set a check to *warn* and it only shows on the dashboard.
- **Keep messy data.** A value that doesn't fit its column is stored as empty, and the original
  is kept in `_raw`. Rows with no ID wait in a "Needs attention" list. Nothing is silently
  thrown away.

## 🚀 Try it

```bash
git clone https://github.com/j2jun/dqwatch && cd dqwatch
cp .env.example .env                                  # optional: email + AI settings
docker compose up -d --build
docker compose exec ollama ollama pull llama3.2:3b    # one-time, a few GB, for the AI chat
```

| Open | What's there |
|---|---|
| http://localhost:8000 | 🔭 dqwatch: sources, checks, dashboard, assistant |
| http://localhost:3000 | ⚙️ Dagster: every run, with logs |

Your data lives in `./data`. To feed a folder source, drop CSVs into
`./data/inbox/<folder name>/` and they're picked up within a minute.

### 🎬 The two-minute demo

1. **Add a source**, then choose *A folder I drop CSV files into*. Upload a CSV with one
   obviously broken email in it. Confirm the columns and pick *Update by key*.
2. On the source page, add the check **pattern · email** and set it to *Email me*.
3. Wait about a minute ☕. Dagster shows a **green** run, because both rows landed. dqwatch shows
   the email check **failing**, with the broken row right there as evidence.
4. Add **Weather data** for latitude `40.7`, longitude `-74.0`, with key column `time`.
   You get a week of hourly forecast rows, refreshed on a schedule.
5. Click **Suggest checks** and see what the assistant proposes.

## 🧩 How it works

```
             sensor (every 30 s, one run per source per schedule slot)
                │
   Dagster ─► ingest_and_check job ─► fetch ─► stage ─► load ──commit──► checks ─► alert
                                       │        │                     │          │
                               folder / URL /   cast to schema,       rules      email on
                               Open-Meteo       keep bad values       compiled   pass → fail
                                                in _raw, set aside    to SQL     (error only)
                                                rows with no key
   Web app (FastAPI + HTMX) ─► setup wizard, rule builder, dashboard, AI chat
```

| Piece | Tech | Why |
|---|---|---|
| Orchestration | **Dagster** | One generic job. A sensor reads sources from SQLite, so a new source needs no new code. |
| Your data | **DuckDB** | One fast analytical table per source. Only Dagster writes, one run at a time (DuckDB has a single writer). |
| Metadata | **SQLite** | Sources, rules (plain JSON you can read), runs, and check history. The web app only touches this. |
| Checks | **own engine** | Each rule compiles to SQL. Column names are always quoted and values always bound. |
| AI | **any OpenAI-compatible API** | Ollama by default: free and fully local. Switch to the Groq or Gemini free tier with one setting. |
| Alerts | **SMTP** | Optional. A Gmail app password works fine. |

**Write modes**, picked per source:
- 🔑 **Update by key** (default): rows with the same ID are updated and new ones are added.
- ➕ **Append**: duplicate rows are skipped, so a sheet that re-sends everything doesn't double up.
- 🔄 **Replace**: the newest file becomes the whole table.

## 🛠️ Hacking on it

```bash
python3.12 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q          # 116 tests, fully offline: no real LLM, email, or network calls
```

Run it without Docker:

```bash
export DQ_META=data/meta.sqlite DQ_DATA=data/data.duckdb DQ_INBOX=data/inbox DAGSTER_HOME=$PWD/.dagster
mkdir -p data/inbox .dagster && cp dagster.yaml .dagster/
.venv/bin/uvicorn dqwatch.web.app:app --port 8000 &
.venv/bin/dagster dev -m dqwatch.orchestration -p 3000
```

## ⚠️ Know before you deploy

dqwatch is built as a **local, single-user tool**, and it has no login. That's fine on your
laptop, but read this before putting it anywhere else:

- **Link sources can reach your network.** A CSV link fetches whatever address you give it,
  including addresses on your own network. That's handy locally. Before a public deployment, add
  authentication and block private and loopback addresses.
- **It only listens to this machine.**
  - Ports are bound to `127.0.0.1`.
  - The app only answers to the host names in `DQ_ALLOWED_HOSTS`, which blocks DNS rebinding.
  - Form posts from other sites are refused.
- **Downloads are capped** at 50 MB and 30 seconds, and API sources are limited to
  `api.open-meteo.com`.
- **Runs go one at a time**, because DuckDB allows only one writer. If you need more throughput,
  give each source its own DuckDB file.
- **A hosted AI sees your samples.** If you switch the assistant to a hosted provider, sample rows
  are sent to that provider, and the chat panel tells you so.
- **The first AI answer can be slow** while Ollama loads the model. The assistant waits up to
  2 minutes.
