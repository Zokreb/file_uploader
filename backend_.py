"""
Distant Training Uploader - Backend Engine

Description:
This module handles the core logic for the Distant Training Uploader. It parses 
OneTrainer JSON files, constructs upload queues, manages independent worker threads 
with persistent SFTP tunnels for continuous concurrency, and handles remote file 
caching and path mirroring.

It features aggressive network management: brutal socket termination for zombie threads, 
a "turnstile" connection lock to prevent bottlenecking, and a global kill switch.
Paramiko's internal logger is suppressed to prevent console spam during timeouts.

*New*: Master connection resilience prevents pre-flight parsing from crashing the UI, 
and an ultimate shield wraps the worker threads to catch stray OS exceptions.
"""

import os
import json
import yaml
import time
import paramiko
import threading
import socket
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

# Mute Paramiko's noisy background threads so they don't spam the console when we force-kill them
logging.getLogger("paramiko").setLevel(logging.CRITICAL)

# ==============================================================================
# ADVANCED NETWORK CONFIGURATION & TIMEOUTS
# ==============================================================================

# 1. SSH_BANNER_TIMEOUT (Float: Seconds)
# Called in: _get_thread_sftp() via create_ssh_client()
# Purpose: The maximum time a worker thread will wait for the remote server to send its initial SSH greeting.
# Effect: Keeps threads from freezing forever if the server's SSH daemon is unresponsive.
SSH_BANNER_TIMEOUT = 5.0

# 2. SSH_TURNSTILE_DELAY (Float: Seconds)
# Called in: create_ssh_client()
# Purpose: The forced pause between parallel threads attempting to handshake with the server.
# Effect: Prevents the remote server from banning your IP for DDoS-like connection spam when 12 threads start simultaneously.
SSH_TURNSTILE_DELAY = 0.5

# 3. TEST_CONN_TIMEOUT (Float: Seconds)
# Called in: test_connection()
# Purpose: Timeout specifically for the GUI's "Check Connection" button.
# Effect: Ensures the user doesn't have to wait long to find out if their credentials are wrong or the server is down.
TEST_CONN_TIMEOUT = 10.0

# 4. MASTER_PARSE_TIMEOUT (Float: Seconds)
# Called in: start_upload()
# Purpose: Timeout for the initial master connection that scans the remote folders to skip existing files.
# Effect: Given extra breathing room because retrieving massive directory lists (listdir_attr) can take longer than a normal ping.
MASTER_PARSE_TIMEOUT = 15.0

# 5. SFTP_DATA_TIMEOUT (Float: Seconds)
# Called in: _transfer_file() (Right before sftp.put)
# Purpose: The aggressive "Watchdog". Maximum time allowed between bytes transferring or waiting for a final file CLOSE acknowledgment.
# Effect: Slices off zombie threads. If a thread stalls for this many seconds, it is brutally killed so it can restart.
SFTP_DATA_TIMEOUT = 8.0

# 6. SFTP_UTIME_TIMEOUT (Float: Seconds)
# Called in: _transfer_file() (Right before sftp.utime)
# Purpose: Timeout specifically for syncing the file's modification timestamp after the upload finishes.
# Effect: Prevents a 100% finished file from being falsely flagged as an error just because the timestamp sync lagged.
SFTP_UTIME_TIMEOUT = 5.0

# 7. MAX_FILE_RETRIES (Integer)
# Called in: _process_task()
# Purpose: The absolute maximum number of times a single file will attempt to upload before failing permanently.
# Effect: Allows persistence through heavily saturated networks, ensuring dropped packets don't ruin an overnight run.
MAX_FILE_RETRIES = 10

# 8. RETRY_COOLDOWN (Float: Seconds)
# Called in: _process_task() (Inside the except block)
# Purpose: The breather time a thread takes after being brutally killed before trying to rebuild its SSH tunnel.
# Effect: Prevents the script from hammering a struggling server with immediate reconnection requests.
RETRY_COOLDOWN = 1.0

# 9. GLOBAL_KILL_THRESHOLD (Integer)
# Called in: _process_task()
# Purpose: The maximum number of consecutive file failures allowed across ALL threads combined.
# Effect: The global emergency brake. If this number is reached without a single file succeeding, it aborts the entire program to prevent endless spam on a dead connection.
GLOBAL_KILL_THRESHOLD = 15

# 10. GUI_UPDATE_INTERVAL (Float: Seconds)
# Called in: sftp_callback() inside _transfer_file()
# Purpose: How often the backend sends speed and percentage updates to the GUI.
# Effect: Prevents the PyQt6 interface from choking and lagging by only processing visual updates twice a second.
GUI_UPDATE_INTERVAL = 0.5

# ==============================================================================
# CORE BACKEND LOGIC
# ==============================================================================

class UploadBackend:
    def __init__(self, yaml_config_path, json_config_path, upload_progress_callback=None):
        self.yaml_config_path = yaml_config_path
        self.json_config_path = json_config_path
        self.upload_progress_callback = upload_progress_callback
        self.config = self._load_yaml()
        self.upload_queue = []
        self.is_running = False
        
        self.connect_lock = threading.Lock() 
        self.thread_local = threading.local() 
        
        self.consecutive_failures = 0
        self.failure_lock = threading.Lock()

    def _load_yaml(self):
        default_config = {
            'host': '', 'port': 22, 'user': '', 
            'remote_dir': '/workspace/training_data',
            'concurrent_uploads': 2, 
            'whitelist': ['.jpg', '.png', '.webp', '.txt']
        }
        if os.path.exists(self.yaml_config_path):
            with open(self.yaml_config_path, 'r') as f:
                return yaml.safe_load(f) or default_config
        return default_config

    def parse_queue(self, progress_callback=None):
        self.upload_queue = []
        if not os.path.exists(self.json_config_path):
            return
        
        with open(self.json_config_path, 'r') as f:
            data = json.load(f)

        concepts = data.get('concepts', [])
        enabled_concepts = [c for c in concepts if c.get('enabled', False)]
        total = len(enabled_concepts)
        
        whitelist = tuple(self.config.get('whitelist', ['.jpg', '.png', '.webp', '.txt']))
        
        for i, concept in enumerate(enabled_concepts):
            concept_name = concept.get('name', 'Unnamed')
            original_path = concept.get('path', '')
            
            resolved_path = original_path
            is_valid = False
            error_msg = None
            
            if os.path.isdir(original_path):
                is_valid = True
            elif os.name == 'nt' and original_path.startswith('/mnt/'):
                parts = original_path.split('/')
                if len(parts) >= 3:
                    drive_letter = parts[2].upper()
                    converted = f"{drive_letter}:\\" + "\\".join(parts[3:])
                    if os.path.isdir(converted):
                        resolved_path = converted
                        is_valid = True
            
            files = []
            file_sizes = {} 
            if not is_valid:
                error_msg = "Invalid folder location"
            else:
                try:
                    for f_name in os.listdir(resolved_path):
                        file_path = os.path.join(resolved_path, f_name)
                        if os.path.isfile(file_path) and f_name.lower().endswith(whitelist):
                            files.append(f_name)
                            file_sizes[f_name] = os.path.getsize(file_path)
                            
                    if not files:
                        error_msg = "No whitelisted files found"
                except Exception as e:
                    error_msg = str(e)
                    is_valid = False

            self.upload_queue.append({
                'name': concept_name,
                'local_dir': resolved_path,
                'original_path': original_path,
                'files': files,
                'file_sizes': file_sizes,
                'is_valid': is_valid,
                'error': error_msg
            })
            
            if progress_callback and total > 0:
                percent = int(((i + 1) / total) * 100)
                progress_callback(percent)

    def create_ssh_client(self, timeout=SSH_BANNER_TIMEOUT):
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        
        with self.connect_lock:
            time.sleep(SSH_TURNSTILE_DELAY)
            
        client.connect(
            hostname=self.config['host'],
            port=self.config['port'],
            username=self.config['user'],
            look_for_keys=True,
            timeout=timeout,
            auth_timeout=timeout,
            banner_timeout=timeout
        )
        return client

    def _get_thread_sftp(self):
        if not hasattr(self.thread_local, 'ssh') or not hasattr(self.thread_local, 'sftp'):
            self.thread_local.ssh = self.create_ssh_client(timeout=SSH_BANNER_TIMEOUT)
            self.thread_local.sftp = self.thread_local.ssh.open_sftp()
        return self.thread_local.sftp

    def _cleanup_thread_sftp(self):
        if hasattr(self.thread_local, 'ssh'):
            try:
                transport = self.thread_local.ssh.get_transport()
                if transport and transport.sock:
                    transport.sock.close() 
            except:
                pass
            
            try: self.thread_local.ssh.close()
            except: pass
            
            del self.thread_local.ssh
            
        if hasattr(self.thread_local, 'sftp'):
            try: self.thread_local.sftp.close()
            except: pass
            del self.thread_local.sftp

    def _mkdir_p(self, sftp, remote_directory):
        if remote_directory == '/':
            return
            
        dirs = remote_directory.replace('\\', '/').split('/')
        current_dir = ''
        
        for d in dirs:
            if not d:
                continue
            current_dir += f"/{d}"
            try:
                sftp.stat(current_dir)
            except IOError:
                try:
                    sftp.mkdir(current_dir)
                except IOError:
                    pass

    def _get_mirrored_remote_path(self, original_path):
        clean_path = original_path.replace('\\', '/')
        if clean_path.startswith('/mnt/'):
            return clean_path.lstrip('/')
            
        if len(clean_path) > 1 and clean_path[1] == ':':
            drive_letter = clean_path[0].lower()
            rest_of_path = clean_path[2:].lstrip('/')
            return f"mnt/{drive_letter}/{rest_of_path}"
            
        return clean_path.replace(':', '').lstrip('/')

    def test_connection(self):
        try:
            ssh = self.create_ssh_client(timeout=TEST_CONN_TIMEOUT)
            sftp = ssh.open_sftp()
            
            remote_dir = self.config.get('remote_dir', '/workspace/training_data')
            self._mkdir_p(sftp, remote_dir)

            dummy_file = f"{remote_dir}/.upload_test_{int(time.time())}"
            try:
                with sftp.open(dummy_file, 'w') as f:
                    f.write("Write permission test.")
                sftp.remove(dummy_file)
            except IOError as e:
                sftp.close()
                ssh.close()
                return False, f"Connected, but write permission denied: {e}"

            sftp.close()
            ssh.close()
            return True, "Connection established and folder is writable!"
        except Exception as e:
            return False, f"Connection failed: {str(e)}"

    def _transfer_file(self, sftp, local_path, remote_path, file_name, concept_name, attempt):
        sftp.get_channel().settimeout(SFTP_DATA_TIMEOUT)
        
        last_ui_time = time.time()
        last_transferred = 0
        
        def sftp_callback(transferred, total):
            if not self.is_running:
                raise Exception("Upload Cancelled")
                
            nonlocal last_ui_time, last_transferred
            current_time = time.time()
            delta_ui = current_time - last_ui_time
            
            if delta_ui >= GUI_UPDATE_INTERVAL or transferred == total:
                speed = (transferred - last_transferred) / delta_ui if delta_ui > 0 else 0.0
                percent = int((transferred / total) * 100) if total > 0 else 0
                
                if self.upload_progress_callback:
                    self.upload_progress_callback('UPLOADING', concept_name, file_name, percent, speed, attempt)
                
                last_ui_time = current_time
                last_transferred = transferred

        sftp.put(local_path, remote_path, callback=sftp_callback)
        
        try:
            local_mtime = int(os.path.getmtime(local_path))
            local_atime = int(os.path.getatime(local_path))
            sftp.get_channel().settimeout(SFTP_UTIME_TIMEOUT)
            sftp.utime(remote_path, (local_atime, local_mtime))
        except Exception:
            pass
            
        if self.upload_progress_callback:
            self.upload_progress_callback('DONE', concept_name, file_name, 100, 0.0, attempt)

    def _process_task(self, local_path, remote_path, file_name, concept_name):
        try: # The Ultimate Shield: Catches OS errors like FileNotFoundError so they don't crash the UI
            if not self.is_running:
                return False

            local_size = os.path.getsize(local_path)

            for attempt in range(MAX_FILE_RETRIES): 
                if not self.is_running:
                    return False

                with self.failure_lock:
                    if self.consecutive_failures >= GLOBAL_KILL_THRESHOLD:
                        self.is_running = False 
                        return False
                
                try:
                    if self.upload_progress_callback:
                        self.upload_progress_callback('CONNECTING', concept_name, file_name, 0, 0.0, attempt)
                        
                    sftp = self._get_thread_sftp()

                    # --- SMART VERIFICATION ---
                    if attempt > 0:
                        try:
                            sftp.get_channel().settimeout(5.0)
                            remote_attr = sftp.stat(remote_path)
                            
                            if remote_attr.st_size == local_size:
                                try:
                                    local_mtime = int(os.path.getmtime(local_path))
                                    local_atime = int(os.path.getatime(local_path))
                                    sftp.utime(remote_path, (local_atime, local_mtime))
                                except Exception:
                                    pass 
                                    
                                if self.upload_progress_callback:
                                    self.upload_progress_callback('DONE', concept_name, file_name, 100, 0.0, attempt)
                                
                                with self.failure_lock:
                                    self.consecutive_failures = 0
                                return True
                        except Exception:
                            pass 

                    self._transfer_file(sftp, local_path, remote_path, file_name, concept_name, attempt)
                    
                    with self.failure_lock:
                        self.consecutive_failures = 0
                    return True
                    
                except Exception as e:
                    err_msg = str(e)
                    if err_msg == "Upload Cancelled":
                        if self.upload_progress_callback:
                            self.upload_progress_callback('CANCELLED', concept_name, file_name, 0, 0.0, attempt)
                        return False
                    
                    if 'time' in err_msg.lower() or 'stall' in err_msg.lower() or 'socket' in err_msg.lower():
                        status_flag = 'STALLED'
                    else:
                        status_flag = 'RESTARTING'
                        
                    if self.upload_progress_callback:
                        self.upload_progress_callback(status_flag, concept_name, file_name, 0, 0.0, attempt)
                    
                    self._cleanup_thread_sftp()
                    
                    if attempt == MAX_FILE_RETRIES - 1: 
                        with self.failure_lock:
                            self.consecutive_failures += 1 
                            
                        if self.upload_progress_callback:
                            self.upload_progress_callback('ERROR', concept_name, file_name, 0, 0.0, attempt)
                        return False
                    
                    time.sleep(RETRY_COOLDOWN) 

            return False
            
        except Exception:
            # Fallback catch-all to guarantee thread isolation
            if self.upload_progress_callback:
                self.upload_progress_callback('ERROR', concept_name, file_name, 0, 0.0, 0)
            return False

    def start_upload(self, active_queue=None):
        if active_queue is None:
            active_queue = self.upload_queue
            
        self.consecutive_failures = 0 
        remote_base_dir = self.config.get('remote_dir', '/workspace/training_data').rstrip('/')
        self.is_running = True
        
        tasks = []
        master_ssh = None
        master_sftp = None

        def get_master():
            nonlocal master_ssh, master_sftp
            if not master_sftp:
                master_ssh = self.create_ssh_client(timeout=MASTER_PARSE_TIMEOUT)
                master_sftp = master_ssh.open_sftp()
            return master_sftp

        def close_master():
            nonlocal master_ssh, master_sftp
            if master_sftp:
                try: master_sftp.close()
                except: pass
            if master_ssh:
                try: master_ssh.close()
                except: pass
            master_sftp = None
            master_ssh = None

        for concept in active_queue:
            if not self.is_running:
                break
            
            if not concept['is_valid'] or concept.get('error'):
                continue
            
            clean_subpath = self._get_mirrored_remote_path(concept['original_path'])
            concept_remote_dir = f"{remote_base_dir}/{clean_subpath}"
            
            remote_cache = {}
            
            # Pre-flight resilience: safely attempt to parse the directory
            for attempt in range(5):
                if not self.is_running:
                    break
                try:
                    sftp = get_master()
                    if attempt == 0:
                        self._mkdir_p(sftp, remote_base_dir)
                    self._mkdir_p(sftp, concept_remote_dir)

                    try:
                        for attr in sftp.listdir_attr(concept_remote_dir):
                            remote_cache[attr.filename] = {'size': attr.st_size, 'mtime': attr.st_mtime}
                    except IOError:
                        pass # Directory is empty or just created
                        
                    break # Success! Break out of retry loop
                except Exception:
                    close_master() # Brutally sever the dead connection and try again
                    time.sleep(1)

            for file_name in concept['files']:
                local_path = os.path.join(concept['local_dir'], file_name)
                remote_path = f"{concept_remote_dir}/{file_name}"
                
                try:
                    local_size = os.path.getsize(local_path)
                    local_mtime = int(os.path.getmtime(local_path))
                    
                    if file_name in remote_cache:
                        r_size = remote_cache[file_name]['size']
                        r_mtime = remote_cache[file_name]['mtime']
                        
                        if r_size == local_size and r_mtime >= local_mtime:
                            if self.upload_progress_callback:
                                self.upload_progress_callback('SKIPPED', concept['name'], file_name, 100, 0.0, 0)
                            continue
                except OSError:
                    continue # Ignore files that disappeared locally during the scan

                tasks.append((local_path, remote_path, file_name, concept['name']))

        close_master() # Ensure the master connection is gracefully freed before spawning workers

        if not self.is_running or not tasks:
            self.is_running = False
            return

        max_workers = self.config.get('concurrent_uploads', 2)
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = []
            for t in tasks:
                if not self.is_running:
                    break
                futures.append(executor.submit(self._process_task, *t))
            
            for future in as_completed(futures):
                try:
                    future.result() # Safe extraction due to our Ultimate Shield
                except Exception:
                    pass

        self.is_running = False

    def stop_upload(self):
        self.is_running = False