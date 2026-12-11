# SkyPulse: setup and demo guide

This guide takes you from an empty laptop to recording the demo video. Follow the steps in order.

**Time needed:** about 1 hour the first time.
- 20–30 min to install the tools and build the images.
- After that, let the platform run for **at least 1 hour** before recording, so the Gold tables and charts have content.

Commands in grey boxes go into **Git Bash** on Windows (not PowerShell or CMD), or into the Terminal on a Mac.

---

## 1. Install the tools (once)

### Windows

1. **Docker Desktop:** https://www.docker.com/products/docker-desktop/
   - Install with the default **WSL 2** option and restart the computer if asked.
   - Start Docker Desktop and wait until it says *Engine running*.
2. **Give Docker enough memory: about 20 GB.** The platform runs about 36 containers.
   - Press Win+R and type `%UserProfile%`. In that folder, create a file named `.wslconfig` containing:
     ```
     [wsl2]
     memory=20GB
     ```
   - Open PowerShell and run `wsl --shutdown`, then start Docker Desktop again.
   - If your laptop has only 16 GB of RAM, use `memory=12GB` and close other applications while the demo runs.
3. **Git for Windows** (includes Git Bash): https://git-scm.com/download/win. Default options are fine.

### Mac

1. **Docker Desktop:** https://www.docker.com/products/docker-desktop/
2. In Docker Desktop, open **Settings → Resources → Memory** and set it to about 20 GB.
3. **Git** is usually already installed. Check with `git --version`.

---

## 2. Get the code (once)

1. Accept the GitHub invitation to `DouaeEssalhi/skypulse`. It arrives by email, or appears at https://github.com/notifications.
2. Open **Git Bash** in the folder where you want the project, for example your Desktop: right-click → *Open Git Bash here*.

**Windows only:** keep the scripts' line endings intact (otherwise you get `bash\r: No such file or directory` later):

```bash
git config --global core.autocrlf false
```

Clone the repository:

```bash
git clone https://github.com/DouaeEssalhi/skypulse.git
```

```bash
cd skypulse
```

If you already cloned it earlier, update it instead:

```bash
git pull
```

---

## 3. Configure (once)

Create your configuration file:

```bash
cp .env.example .env
```

Open `.env` in a text editor (Notepad or VS Code) and change these lines:

| Setting | Value | Why |
|---|---|---|
| `POLLER_MODE` | `live` | real aircraft from OpenSky (the default `simulate` uses fake data) |
| `OPENSKY_CLIENT_ID`, `OPENSKY_CLIENT_SECRET` | the API client credentials. Ask Douae, privately, not in a group chat or the repo; or create your own free account at https://opensky-network.org and create an *API client* | 4000 requests/day instead of 400 |
| `POLL_INTERVAL_SECONDS` | `90` with credentials, `240` without | stays within the daily request budget |

**Windows only:** Windows sometimes reserves port 8083, which Kafka Connect needs. Check from PowerShell:

```
netsh interface ipv4 show excludedportrange protocol=tcp
```

If 8083 falls inside one of the listed ranges, set `CONNECT_HOST_PORT=18083` in `.env`.

> **Never commit `.env` to GitHub.** It holds the OpenSky secret; `.gitignore` already excludes it.

---

## 4. Start everything (one command)

```bash
./skypulse.sh up
```

The first time, this builds the images (about 15–20 min), then starts the containers, waits for data to flow end to end, runs dbt once, and checks everything.

**Success looks like this:**

```
ok connectors registered (platform-init)
ok poller writing to PostgreSQL
ok first CDC events committed to Iceberg Bronze
ok dbt Silver + Gold built and tested (skypulse_medallion run succeeded)
Result: 21 passed, 0 failed
```

The output ends with the list of web pages.

Later starts are much faster (no build), and the data is kept:

```bash
./skypulse.sh up
```

Check the state at any time:

```bash
./skypulse.sh status
```

---

## 5. Check each part in the browser

| What | URL | Login | What you should see |
|---|---|---|---|
| **Airflow** | http://localhost:8088 | admin / admin | 4 DAGs starting with `skypulse_`; `skypulse_medallion` runs green every 15 min |
| **Trino** | http://localhost:8080 | type any user name | **3 active nodes** (1 coordinator, 2 workers) and a list of finished queries; many of them are dbt's |
| **Grafana** | http://localhost:3000 | admin / admin | *SkyPulse platform* dashboard: brokers 3, standbys 2, MinIO nodes 3, all targets UP |
| **Kafka UI** | http://localhost:8085 | none | 3 brokers; `skypulse.public.*` topics with 6 partitions |
| **MinIO** | http://localhost:9001 | `minioadmin` / `minioadmin123` (see `.env`) | `warehouse` bucket with `bronze/`, `silver/`, `gold/` folders full of `.parquet` files |
| Prometheus | http://localhost:9090/alerts | none | 11 rules, none firing |
| Dashboard (extra) | http://localhost:8501 | none | map of aircraft; Morocco highlighted |

Run a Trino query yourself (the "analytics over different periods" requirement):

```bash
docker compose exec -T trino trino --output-format ALIGNED < queries/01_analytics_periods.sql
```

---

## 6. Rehearse, then record the demo

1. Let the platform run in live mode for **at least 1 hour**.
2. Rehearse once with the guided demo. It prints the date, time and computer name before each scene (the assignment requires this) and waits for Enter between steps:
   ```bash
   ./skypulse.sh demo
   ```
   Start at a specific scene, for example scene 6:
   ```bash
   ./skypulse.sh demo 6
   ```
3. Scenes and who presents them (details in `docs/video-script.md`):

| # | Scene | Who | Also show in the browser |
|---|---|---|---|
| 1 | Platform overview | Both | architecture diagram in the README |
| 2 | Live ingestion: OpenSky → PostgreSQL | Douae | |
| 3 | PostgreSQL replication + CDC slot | Douae | Grafana, section 2 |
| 4 | Kafka topics, schemas, connectors | Douae | Kafka UI |
| 5 | Iceberg sink, exactly-once commits | Douae | |
| 6 | Fault tolerance (automated test) + observability | Douae | Grafana next to the terminal |
| 7 | Storage: Parquet on MinIO | Oumaima | MinIO console |
| 8 | Medallion: dbt on Trino, Airflow | Oumaima | Airflow: `skypulse_medallion` graph and a dbt log |
| 9 | Trino and analytics over periods | Oumaima | Trino UI (3 nodes, query list) |
| 10 | Tests and wrap-up | Both | |

4. **Recording:**
   - Use full screen at 1080p, a large terminal font (16 pt or more) and a headset microphone.
   - Free recorder: **OBS Studio** (https://obsproject.com). On Windows, *Win+Alt+R* (Xbox Game Bar) also works, but only for one window.
   - Keep it **between 10 and 15 minutes.** Cut waiting times in editing.
   - Scene 6 runs a ~3-minute failure test (Kafka broker + Connect worker). Narrate what Grafana shows while it runs.
5. Upload to YouTube as **Unlisted**, and send Douae the link for the report.

---

## 7. Stop

Stop the platform but keep the data:

```bash
./skypulse.sh down
```

Stop and **delete all data** (clean restart):

```bash
./skypulse.sh down --wipe
```

---

## 8. If something goes wrong

| Symptom | Fix |
|---|---|
| `docker: command not found` / `Cannot connect to the Docker daemon` | Start Docker Desktop and wait for *Engine running* |
| A container exits with code **137**, or the laptop freezes | Not enough memory: raise it (step 1), close other applications |
| `bash\r: No such file or directory` | Line-ending problem: delete the folder, run `git config --global core.autocrlf false`, clone again |
| `port is already allocated` / `bind: ... 8083` | Set `CONNECT_HOST_PORT=18083` in `.env` (step 3), then `./skypulse.sh up` again |
| Another port is busy (5432, 8080, 3000...) | Stop the program using it (often a local PostgreSQL or another project's containers): `docker ps` lists running containers |
| `./skypulse.sh up` stops at "waiting for connectors" | Look at `./skypulse.sh logs connect1`. Often just slow on first start: run `./skypulse.sh up` again |
| Poller logs `rate limit reached` | OpenSky credits are used up for today. Raise `POLL_INTERVAL_SECONDS`, or use recorded data (next row) |
| The OpenSky API is down on recording day | Ask Douae for her `data/raw` folder (zip). Put it in `skypulse/data/raw`, set `POLLER_MODE=replay` and `REPLAY_SPEED=1` in `.env`, then run `docker compose up -d --force-recreate poller`. This is real recorded traffic |
| A scene shows empty Gold tables | Gold appears after the first dbt run and fills over time: wait at least 1 hour in live mode |
| Anything else | Copy the last ~30 lines of the output and send them to Douae |
