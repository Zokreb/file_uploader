"""
Distant Training Uploader - Backend Engine v3.0

Refactored for strict event-based cancellation, decoupled producer/consumer 
queues, and absolute time tracking.
"""

import os
import json
import yaml
import time
import asyncio
import asyncssh
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional

logging.getLogger("asyncssh").setLevel(logging.CRITICAL)

SSH_CONNECT_TIMEOUT = 15.0
SSH_KEEPALIVE_INTERVAL = 0
TEST_CONN_TIMEOUT = 10.0
SFTP_DATA_TIMEOUT = 20.0
MAX_FILE_RETRIES = 10
RETRY_COOLDOWN = 1.0
GLOBAL_KILL_THRESHOLD = 15
GUI_UPDATE_INTERVAL = 0.5

@dataclass
class ConceptTask:
    name: str
    local_dir: str
    original_path: str
    files: List[str]
    file_sizes: Dict[str, int]
    is_valid: bool
    error: Optional[str] = None

class UploadBackend:
    def __init__(self, yaml_config_path, json_config_path, upload_progress_callback=None):
        self.yaml_config_path = yaml_config_path
        self.json_config_path = json_config_path
        self.upload_progress_callback = upload_progress_callback
        self.config = self._load_yaml()
        
        self.upload_queue: List[ConceptTask] = []
        self.stop_event = asyncio.Event()
        
        self.consecutive_failures = 0
        self.failure_lock = asyncio.Lock()

    def _load_yaml(self):
        default_config = {
            'host': '', 'port': 22, 'user': '', 
            'remote_dir': '/workspace/training_data',
            'concurrent_uploads': 12, 
            'whitelist': ['.jpg', '.png', '.webp', '.txt']
        }
        if os.path.exists(self.yaml_config_path):
            with open(self.yaml_config_path, 'r') as f:
                return yaml.safe_load(f) or default_config
        return default_config

    def parse_queue(self, progress_callback=None):
        """Scans local directories using fast os.scandir and builds ConceptTasks."""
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
                    for f_entry in os.scandir(resolved_path):
                        if f_entry.is_file() and f_entry.name.lower().endswith(whitelist):
                            files.append(f_entry.name)
                            file_sizes[f_entry.name] = f_entry.stat().st_size
                            
                    if not files:
                        error_msg = "No whitelisted files found"
                except Exception as e:
                    error_msg = str(e)
                    is_valid = False

            self.upload_queue.append(ConceptTask(
                name=concept_name,
                local_dir=resolved_path,
                original_path=original_path,
                files=files,
                file_sizes=file_sizes,
                is_valid=is_valid,
                error=error_msg
            ))
            
            if progress_callback and total > 0:
                progress_callback(int(((i + 1) / total) * 100))

    async def _connect_ssh(self, timeout=SSH_CONNECT_TIMEOUT):
        default_keys = []
        ssh_dir = os.path.expanduser('~/.ssh')
        if os.path.exists(ssh_dir):
            for key_name in ['id_rsa', 'id_ed25519', 'id_ecdsa', 'id_dsa']:
                key_path = os.path.join(ssh_dir, key_name)
                if os.path.exists(key_path):
                    default_keys.append(key_path)

        return await asyncssh.connect(
            host=self.config['host'],
            port=self.config['port'],
            username=self.config['user'],
            known_hosts=None, 
            client_keys=default_keys if default_keys else None,
            login_timeout=timeout,
            keepalive_interval=SSH_KEEPALIVE_INTERVAL
        )

    async def _async_test_connection(self):
        try:
            async with await self._connect_ssh(timeout=TEST_CONN_TIMEOUT) as conn:
                async with conn.start_sftp_client() as sftp:
                    remote_dir = self.config.get('remote_dir', '/workspace/training_data')
                    await sftp.makedirs(remote_dir, exist_ok=True)
                    
                    dummy_file = f"{remote_dir}/.upload_test_{int(time.time())}"
                    async with sftp.open(dummy_file, 'w') as f:
                        await f.write("Write permission test.")
                    await sftp.remove(dummy_file)
            return True, "Connection established and folder is writable!"
        except Exception as e:
            return False, f"Connection failed: {str(e)}"

    def test_connection(self):
        return asyncio.run(self._async_test_connection())

    def _get_mirrored_remote_path(self, original_path):
        clean_path = original_path.replace('\\', '/')
        if clean_path.startswith('/mnt/'):
            return clean_path.lstrip('/')
        if len(clean_path) > 1 and clean_path[1] == ':':
            drive_letter = clean_path[0].lower()
            rest_of_path = clean_path[2:].lstrip('/')
            return f"mnt/{drive_letter}/{rest_of_path}"
        return clean_path.replace(':', '').lstrip('/')

    async def _producer_loop(self, active_queue, task_queue):
        """Scans remote concepts and feeds files directly to workers to prevent startup stall."""
        remote_base_dir = self.config.get('remote_dir', '/workspace/training_data').rstrip('/')
        
        try:
            async with await self._connect_ssh() as master_conn:
                async with master_conn.start_sftp_client() as master_sftp:
                    await master_sftp.makedirs(remote_base_dir, exist_ok=True)

                    for concept in active_queue:
                        if self.stop_event.is_set():
                            break
                        if not concept.is_valid or concept.error:
                            continue
                        
                        clean_subpath = self._get_mirrored_remote_path(concept.original_path)
                        concept_remote_dir = f"{remote_base_dir}/{clean_subpath}"
                        await master_sftp.makedirs(concept_remote_dir, exist_ok=True)

                        remote_cache = {}
                        try:
                            async for attr in master_sftp.scandir(concept_remote_dir):
                                remote_cache[attr.filename] = {'size': attr.attrs.size, 'mtime': attr.attrs.mtime}
                        except Exception:
                            pass 

                        for file_name in concept.files:
                            local_path = os.path.join(concept.local_dir, file_name)
                            remote_path = f"{concept_remote_dir}/{file_name}"
                            local_size = concept.file_sizes.get(file_name, 0)
                            
                            try:
                                local_mtime = int(os.path.getmtime(local_path))
                                if file_name in remote_cache:
                                    r_size = remote_cache[file_name]['size']
                                    r_mtime = remote_cache[file_name]['mtime']
                                    if r_size == local_size and r_mtime >= local_mtime:
                                        if self.upload_progress_callback:
                                            self.upload_progress_callback('SKIPPED', concept.name, file_name, 100, 0.0, 0)
                                        continue
                            except OSError:
                                continue 

                            await task_queue.put((local_path, remote_path, file_name, concept.name, local_size))
        except Exception as e:
            if self.upload_progress_callback:
                self.upload_progress_callback('ERROR', 'Master Connection', f"Producer failed: {str(e)}", 0, 0.0, 0)
        finally:
            await task_queue.put(None) 

    async def _worker_loop(self, queue):
        conn = None
        sftp = None

        async def get_sftp():
            nonlocal conn, sftp
            if not conn or not sftp:
                conn = await self._connect_ssh()
                sftp = await conn.start_sftp_client()
            return sftp

        async def cleanup_sftp():
            nonlocal conn, sftp
            if sftp:
                sftp.exit()
                sftp = None
            if conn:
                conn.close()
                await conn.wait_closed()
                conn = None

        while not self.stop_event.is_set():
            try:
                task = await queue.get()
                if task is None: 
                    await queue.put(None)
                    break
                
                local_path, remote_path, file_name, concept_name, local_size = task
            except asyncio.CancelledError:
                break

            for attempt in range(MAX_FILE_RETRIES):
                if self.stop_event.is_set():
                    break

                async with self.failure_lock:
                    if self.consecutive_failures >= GLOBAL_KILL_THRESHOLD:
                        self.stop_event.set()
                        break

                try:
                    if self.upload_progress_callback:
                        self.upload_progress_callback('CONNECTING', concept_name, file_name, 0, 0.0, attempt)
                        
                    active_sftp = await get_sftp()

                    if attempt > 0:
                        try:
                            remote_attr = await asyncio.wait_for(active_sftp.stat(remote_path), timeout=5.0)
                            if remote_attr.size == local_size:
                                if self.upload_progress_callback:
                                    self.upload_progress_callback('DONE', concept_name, file_name, 100, 0.0, attempt)
                                async with self.failure_lock:
                                    self.consecutive_failures = 0
                                break 
                        except Exception:
                            pass 

                    last_ui_time = time.monotonic()
                    last_transferred = 0
                    transfer_state = {'last_activity': time.monotonic(), 'running': True}
                    
                    def progress_handler(src, dst, transferred, total):
                        if self.stop_event.is_set():
                            raise Exception("Upload Cancelled")
                            
                        transfer_state['last_activity'] = time.monotonic()
                            
                        nonlocal last_ui_time, last_transferred
                        current_time = time.monotonic()
                        delta_ui = current_time - last_ui_time
                        
                        if delta_ui >= GUI_UPDATE_INTERVAL or transferred == total:
                            speed = (transferred - last_transferred) / delta_ui if delta_ui > 0 else 0.0
                            percent = int((transferred / total) * 100) if total > 0 else 0
                            if self.upload_progress_callback:
                                self.upload_progress_callback('UPLOADING', concept_name, file_name, percent, speed, attempt)
                            last_ui_time = current_time
                            last_transferred = transferred

                    async def connection_sniper():
                        while transfer_state['running']:
                            await asyncio.sleep(1.0)
                            if time.monotonic() - transfer_state['last_activity'] > SFTP_DATA_TIMEOUT:
                                if conn:
                                    try: conn.abort() 
                                    except Exception:
                                        try: conn.close()
                                        except Exception: pass
                                break

                    sniper_task = asyncio.create_task(connection_sniper())

                    try:
                        # Zombie Code removed: preserve=True handles the mtime/atime sync natively
                        await active_sftp.put(local_path, remote_path, preserve=True, progress_handler=progress_handler)
                        transfer_state['last_activity'] = time.monotonic()
                            
                        if self.upload_progress_callback:
                            self.upload_progress_callback('DONE', concept_name, file_name, 100, 0.0, attempt)

                        async with self.failure_lock:
                            self.consecutive_failures = 0
                        break

                    finally:
                        transfer_state['running'] = False
                        sniper_task.cancel()

                except Exception as e:
                    err_msg = str(e)
                    if err_msg == "Upload Cancelled":
                        if self.upload_progress_callback:
                            self.upload_progress_callback('CANCELLED', concept_name, file_name, 0, 0.0, attempt)
                        break
                    
                    status_flag = 'STALLED' if 'timeout' in err_msg.lower() or 'connection' in err_msg.lower() else 'RESTARTING'
                    if self.upload_progress_callback:
                        self.upload_progress_callback(status_flag, concept_name, file_name, 0, 0.0, attempt)
                    
                    await cleanup_sftp()
                    
                    if attempt == MAX_FILE_RETRIES - 1: 
                        async with self.failure_lock:
                            self.consecutive_failures += 1 
                        if self.upload_progress_callback:
                            self.upload_progress_callback('ERROR', concept_name, file_name, 0, 0.0, attempt)
                        break
                    await asyncio.sleep(RETRY_COOLDOWN) 

        await cleanup_sftp()

    async def _async_start_upload(self, active_queue):
        self.consecutive_failures = 0 
        self.stop_event.clear()
        
        task_queue = asyncio.Queue()
        
        producer = asyncio.create_task(self._producer_loop(active_queue, task_queue))
        
        max_workers = self.config.get('concurrent_uploads', 12)
        workers = [self._worker_loop(task_queue) for _ in range(max_workers)]
        
        await asyncio.gather(producer, *workers, return_exceptions=True)
        
        if self.stop_event.is_set():
            return "CANCELLED"
        elif self.consecutive_failures >= GLOBAL_KILL_THRESHOLD:
            return "FAILED"
        return "COMPLETED"

    def start_upload(self, active_queue=None):
        if active_queue is None:
            active_queue = self.upload_queue
        return asyncio.run(self._async_start_upload(active_queue))

    def stop_upload(self):
        self.stop_event.set()