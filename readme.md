# Distant Training Uploader - Architecture & Quirks Documentation

## 1. Core Architecture: The Sync-Async Bridge
The application is split between a synchronous graphical interface (PyQt6) and a purely asynchronous network backend (`asyncssh` + `asyncio`).
*   **The GUI (`gui.py`):** Runs in the main synchronous thread. It is completely insulated from network logic.
*   **The Backend (`backend.py`):** When the user clicks "Start", the GUI calls `backend.start_upload()`. This function acts as a bridge, firing up an isolated `asyncio` event loop using `asyncio.run()`.
*   **Concurrency Model:** We do **not** use OS-level threading (`ThreadPoolExecutor`) anymore. Instead, the backend populates an `asyncio.Queue` and spawns a pool of lightweight, asynchronous worker tasks (`asyncio.gather`). Each worker pulls from the queue independently.

## 2. Network Resilience & "The Quirks"
This tool connects to Vast.ai and similar cloud providers. These hosts often feature aggressive firewalls, non-standard ports, and highly congested TCP buffers. The backend is engineered around several specific "quirks."

### Quirk A: The Windows SSH Agent Blindspot
*   **The Problem:** On Windows, `asyncssh` often fails to communicate with the native SSH agent, resulting in silent "Permission Denied" errors when attempting to connect to key-only servers (like Vast.ai) without explicitly defining a key path.
*   **The Fix:** In `_connect_ssh()`, the engine physically scrapes the `~/.ssh/` directory for standard key names (`id_rsa`, `id_ed25519`, etc.) and forces them into the `client_keys` parameter. 

### Quirk B: TCP Buffer Jamming (Keepalive Suicide)
*   **The Problem:** Standard SSH keepalive pings (`SSH_KEEPALIVE_INTERVAL`) are designed to keep idle connections alive. However, when blasting massive image datasets across high-latency routes, the TCP buffers fill up completely. Keepalive packets get stuck behind megabytes of data, causing the library to assume the server is dead and sever the connection (a false-positive timeout).
*   **The Fix:** Native keepalives are hard-disabled (`SSH_KEEPALIVE_INTERVAL = 0`).

### Quirk C: The Native Async Sniper Watchdog
*   **The Problem:** Because we disabled keepalives, a truly dead connection (where the server drops off the internet) might cause `asyncssh` to wait infinitely for an acknowledgment that will never arrive, permanently freezing the worker task.
*   **The Fix:** A localized, asynchronous "Sniper Task" runs alongside every file transfer. The `progress_handler` constantly updates a `last_activity` timestamp. If 20 seconds (`SFTP_DATA_TIMEOUT`) pass with *zero* bytes transferred, the Sniper executes `conn.abort()`. This brutally detonates the TCP socket at the OS level, forcing an immediate `ConnectionLost` exception and triggering our retry loop.

### Quirk D: Dropped Final ACKs (Smart Verification)
*   **The Problem:** A file transfer might reach 100% locally and fully transfer to the remote RAM. But if the connection drops while the remote server is flushing RAM to Disk, the final acknowledgment packet (`SFTP_CLOSE`) is lost. The script assumes the file failed and restarts a 100% finished file from 0%.
*   **The Fix:** **Smart Verification**. When a worker catches an exception and retries (`attempt > 0`), the *very first thing* it does is ping the remote server (`active_sftp.stat`). If the remote file exists and its size perfectly matches the local file, the worker realizes it was a silent success, updates the timestamps, marks it `DONE`, and moves to the next file without re-uploading.

## 3. The Upload Lifecycle
When `start_upload()` is triggered, the engine follows this exact sequence:

1.  **The Armored Pre-Flight Check:**
    *   A single Master Connection is established.
    *   It reads the remote directories (`scandir`) to extract `attr.attrs.size` and `attr.attrs.mtime`. 
    *   It compares these against local files. Matches are instantly marked `SKIPPED` and excluded from the queue.
    *   *Resilience:* Wrapped in a 5-attempt retry loop. If it hard-fails, it explicitly sends an `'ERROR'` to the GUI to prevent "silent aborts."
2.  **Worker Deployment:**
    *   `concurrent_uploads` (default 12) asynchronous workers are spawned.
    *   Each worker establishes its *own* independent SSH connection and SFTP client.
3.  **Task Execution & The Shield:**
    *   Worker pulls a file from the queue.
    *   The `connection_sniper` is armed.
    *   Upload begins via `active_sftp.put()`.
    *   Progress is emitted to the GUI via a 4-parameter callback `(src, dst, transferred, total)`. GUI updates are throttled to `GUI_UPDATE_INTERVAL` (0.5s) to prevent PyQt6 event loop crashes.
4.  **Error Handling & The Global Kill Switch:**
    *   If a file fails, the worker cleans up its dead socket, sleeps for `RETRY_COOLDOWN` (1.0s), and retries up to `MAX_FILE_RETRIES` (10) times.
    *   If any worker fails, it increments a global `consecutive_failures` counter.
    *   If `consecutive_failures` hits the `GLOBAL_KILL_THRESHOLD` (15), it implies the host is completely offline or the IP is banned. All workers immediately abort their loops to prevent infinite spamming.

## 4. Tuning the Engine (Global Variables)
All aggression and network logic is controlled via variables at the top of `backend.py`. 
*   `SSH_CONNECT_TIMEOUT (15.0)`: Time allowed for initial cryptographic handshakes.
*   `SFTP_DATA_TIMEOUT (20.0)`: The Sniper limit. Max time allowed without data movement.
*   `MAX_FILE_RETRIES (10)`: Max attempts per specific file.
*   `GLOBAL_KILL_THRESHOLD (15)`: The total consecutive failures across *all* threads required to abort the run.