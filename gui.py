import sys
import os
import yaml
from PyQt6.QtWidgets import (QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout, 
                             QFormLayout, QPushButton, QTreeWidget, QTreeWidgetItem, 
                             QLabel, QLineEdit, QSpinBox, QFileDialog, QMessageBox, QProgressBar,
                             QSplitter)
from PyQt6.QtCore import QThread, pyqtSignal, Qt, QTimer
import pyqtgraph as pg
from backend import UploadBackend

class ConnectionWorker(QThread):
    result_signal = pyqtSignal(bool, str)

    def __init__(self, backend):
        super().__init__()
        self.backend = backend

    def run(self):
        success, msg = self.backend.test_connection()
        self.result_signal.emit(success, msg)

class ParseWorker(QThread):
    progress_signal = pyqtSignal(int)
    finished_signal = pyqtSignal()

    def __init__(self, backend):
        super().__init__()
        self.backend = backend

    def run(self):
        self.backend.parse_queue(progress_callback=self.progress_signal.emit)
        self.finished_signal.emit()

class UploadWorker(QThread):
    progress_signal = pyqtSignal(str, str, str, int, float, int) 
    error_signal = pyqtSignal(str)       
    finished_signal = pyqtSignal(str)       

    def __init__(self, backend, active_queue):
        super().__init__()
        self.backend = backend
        self.active_queue = active_queue
        self.backend.upload_progress_callback = self.emit_progress

    def emit_progress(self, status, concept, file_name, percent, speed, attempt):
        self.progress_signal.emit(status, concept, file_name, percent, float(speed), int(attempt))

    def run(self):
        try:
            result = self.backend.start_upload(self.active_queue)
            self.finished_signal.emit(result)
        except Exception as e:
            self.error_signal.emit(str(e))
            self.finished_signal.emit("FAILED")

    def stop(self):
        self.backend.stop_upload()

class MainWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Distant Training Uploader - Command Center")
        self.setGeometry(100, 100, 1100, 750)
        self.setAcceptDrops(True) 
        
        self.yaml_path = 'config.yml'
        self.backend = None
        self.upload_worker = None
        self.conn_worker = None
        self.parse_worker = None
        self.all_selected = True 
        
        self.tree_items = {}
        self.file_bars = {}       
        self.concept_state = {}   
        self.active_speeds = {} 
        self.task_states = {} 
        self.upload_errors = [] 

        self.chart_history_len = 60
        self.time_data = list(range(-self.chart_history_len, 1))
        self.speed_data = [0.0] * (self.chart_history_len + 1)
        self.active_data = [0] * (self.chart_history_len + 1)
        self.stalled_data = [0] * (self.chart_history_len + 1)
        self.peak_speed = 0.0

        self.central_widget = QWidget()
        self.setCentralWidget(self.central_widget)
        self.main_layout = QVBoxLayout(self.central_widget)
        self.main_layout.setContentsMargins(5, 5, 5, 5)
        
        self.setup_ui()
        self.load_settings()

        self.chart_timer = QTimer()
        self.chart_timer.timeout.connect(self.update_chart)
        self.chart_timer.start(1000)

    def dragEnterEvent(self, event):
        if event.mimeData().hasUrls():
            urls = event.mimeData().urls()
            if urls and urls[0].toLocalFile().endswith('.json'):
                event.acceptProposedAction()

    def dropEvent(self, event):
        urls = event.mimeData().urls()
        if urls:
            file_path = urls[0].toLocalFile()
            self.input_json.setText(file_path)
            self.parse_preview()

    def format_size(self, size_bytes):
        if size_bytes < 1024:
            return f"{size_bytes} B"
        elif size_bytes < 1024 * 1024:
            return f"{size_bytes / 1024:.1f} KB"
        elif size_bytes < 1024 * 1024 * 1024:
            return f"{size_bytes / (1024 * 1024):.1f} MB"
        else:
            return f"{size_bytes / (1024 * 1024 * 1024):.1f} GB"

    def setup_ui(self):
        master_splitter = QSplitter(Qt.Orientation.Vertical)
        top_splitter = QSplitter(Qt.Orientation.Horizontal)
        
        config_widget = QWidget()
        config_layout = QVBoxLayout(config_widget)
        config_layout.setContentsMargins(0, 0, 10, 0)

        form_layout = QFormLayout()
        self.input_host = QLineEdit()
        form_layout.addRow("Host Address:", self.input_host)
        
        self.input_port = QSpinBox()
        self.input_port.setRange(1, 65535)
        self.input_port.setValue(22)
        form_layout.addRow("Port:", self.input_port)

        self.input_user = QLineEdit()
        form_layout.addRow("Username:", self.input_user)
        
        self.input_remote_dir = QLineEdit()
        form_layout.addRow("Remote Directory:", self.input_remote_dir)
        
        self.input_concurrent = QSpinBox()
        self.input_concurrent.setRange(1, 40)
        self.input_concurrent.setValue(12)
        form_layout.addRow("Concurrent Uploads:", self.input_concurrent)

        self.input_whitelist = QLineEdit()
        form_layout.addRow("File Whitelist:", self.input_whitelist)

        json_layout = QHBoxLayout()
        self.input_json = QLineEdit()
        self.input_json.setPlaceholderText("Drag config.json here...")
        self.btn_browse = QPushButton("Browse...")
        self.btn_browse.clicked.connect(self.browse_json)
        json_layout.addWidget(self.input_json)
        json_layout.addWidget(self.btn_browse)
        form_layout.addRow("JSON Config:", json_layout)

        config_layout.addLayout(form_layout)

        btn_layout = QHBoxLayout()
        self.btn_save = QPushButton("Save Config")
        self.btn_save.clicked.connect(self.save_settings)
        btn_layout.addWidget(self.btn_save)

        self.btn_check_conn = QPushButton("Check Connection")
        self.btn_check_conn.clicked.connect(self.check_connection)
        btn_layout.addWidget(self.btn_check_conn)

        self.btn_parse = QPushButton("Parse Preview")
        self.btn_parse.clicked.connect(self.parse_preview)
        btn_layout.addWidget(self.btn_parse)
        config_layout.addLayout(btn_layout)

        action_layout = QHBoxLayout()
        self.btn_start = QPushButton("Start Upload")
        self.btn_start.setEnabled(False) 
        self.btn_start.clicked.connect(self.start_upload)
        action_layout.addWidget(self.btn_start)

        self.btn_stop = QPushButton("Stop Upload")
        self.btn_stop.setEnabled(False)
        self.btn_stop.clicked.connect(self.stop_upload)
        action_layout.addWidget(self.btn_stop)
        config_layout.addLayout(action_layout)

        status_layout = QHBoxLayout()
        self.label_status = QLabel("Awaiting configuration...")
        status_layout.addWidget(self.label_status)
        
        self.btn_toggle = QPushButton("Deselect All")
        self.btn_toggle.setEnabled(False) 
        self.btn_toggle.clicked.connect(self.toggle_all)
        status_layout.addWidget(self.btn_toggle)
        config_layout.addLayout(status_layout)

        top_splitter.addWidget(config_widget)

        monitor_widget = QWidget()
        monitor_layout = QVBoxLayout(monitor_widget)
        monitor_layout.setContentsMargins(10, 0, 0, 0)

        stats_layout = QHBoxLayout()
        self.lbl_curr_speed = QLabel("Current: 0.00 MB/s")
        self.lbl_peak_speed = QLabel("Peak: 0.00 MB/s")
        self.lbl_curr_speed.setStyleSheet("font-size: 14px; font-weight: bold; color: #4CAF50;")
        self.lbl_peak_speed.setStyleSheet("font-size: 14px; color: #888;")
        stats_layout.addWidget(self.lbl_curr_speed)
        stats_layout.addWidget(self.lbl_peak_speed)
        stats_layout.addStretch()
        monitor_layout.addLayout(stats_layout)

        pg.setConfigOptions(antialias=True)
        
        self.speed_plot = pg.PlotWidget(title="Upload Bandwidth (MB/s)")
        self.speed_plot.showGrid(x=True, y=True, alpha=0.3)
        self.speed_plot.setYRange(0, 10) 
        self.speed_line = self.speed_plot.plot(
            self.time_data, self.speed_data, 
            pen=pg.mkPen(color=(76, 175, 80), width=2), 
            fillLevel=0, 
            brush=(76, 175, 80, 50)
        )
        monitor_layout.addWidget(self.speed_plot)

        self.thread_plot = pg.PlotWidget(title="Task Health")
        self.thread_plot.showGrid(x=True, y=True, alpha=0.3)
        self.thread_plot.addLegend(offset=(10, 10))
        self.thread_plot.setYRange(0, 5) 
        
        self.active_line = self.thread_plot.plot(
            self.time_data, self.active_data, 
            name="Active Transfers", 
            pen=pg.mkPen(color=(33, 150, 243), width=2)
        )
        self.stalled_line = self.thread_plot.plot(
            self.time_data, self.stalled_data, 
            name="Stalled/Restarting", 
            pen=pg.mkPen(color=(244, 67, 54), width=2, style=Qt.PenStyle.DotLine)
        )
        monitor_layout.addWidget(self.thread_plot)

        top_splitter.addWidget(monitor_widget)
        top_splitter.setStretchFactor(0, 4)
        top_splitter.setStretchFactor(1, 6)
        master_splitter.addWidget(top_splitter)

        bottom_widget = QWidget()
        bottom_layout = QVBoxLayout(bottom_widget)
        bottom_layout.setContentsMargins(0, 10, 0, 0) 

        self.parse_bar = QProgressBar()
        self.parse_bar.setValue(0)
        self.parse_bar.setTextVisible(False)
        bottom_layout.addWidget(self.parse_bar)

        self.tree = QTreeWidget()
        self.tree.setHeaderLabels(["Concept / File", "Size", "Progress", "State", "Speed", "Retries"])
        self.tree.setColumnWidth(0, 260)
        self.tree.setColumnWidth(1, 80)
        self.tree.setColumnWidth(2, 170)
        self.tree.setColumnWidth(3, 110)
        self.tree.setColumnWidth(4, 90)
        self.tree.setColumnWidth(5, 70)
        bottom_layout.addWidget(self.tree)

        master_splitter.addWidget(bottom_widget)
        master_splitter.setStretchFactor(0, 1) 
        master_splitter.setStretchFactor(1, 9) 

        self.main_layout.addWidget(master_splitter)

    def update_chart(self):
        total_speed_bytes = sum(self.active_speeds.values())
        total_speed_mb = total_speed_bytes / (1024 * 1024)
        
        if total_speed_mb > self.peak_speed:
            self.peak_speed = total_speed_mb
            self.lbl_peak_speed.setText(f"Peak: {self.peak_speed:.2f} MB/s")
            
        self.lbl_curr_speed.setText(f"Current: {total_speed_mb:.2f} MB/s")

        max_graph_speed = max(10.0, self.peak_speed * 1.2)
        self.speed_plot.setYRange(0, max_graph_speed)

        active_count = sum(1 for s in self.task_states.values() if s in ['CONNECTING', 'UPLOADING'])
        stalled_count = sum(1 for s in self.task_states.values() if s in ['STALLED', 'RESTARTING'])

        max_threads = max(5, self.input_concurrent.value() + 2)
        self.thread_plot.setYRange(0, max_threads)

        self.speed_data.pop(0)
        self.speed_data.append(total_speed_mb)
        
        self.active_data.pop(0)
        self.active_data.append(active_count)
        
        self.stalled_data.pop(0)
        self.stalled_data.append(stalled_count)

        self.speed_line.setData(self.time_data, self.speed_data)
        self.active_line.setData(self.time_data, self.active_data)
        self.stalled_line.setData(self.time_data, self.stalled_data)

    def browse_json(self):
        file_name, _ = QFileDialog.getOpenFileName(self, "Select JSON Configuration", "", "JSON Files (*.json);;All Files (*)")
        if file_name:
            self.input_json.setText(file_name)
            self.parse_preview()

    def load_settings(self):
        if os.path.exists(self.yaml_path):
            with open(self.yaml_path, 'r') as f:
                config = yaml.safe_load(f) or {}
                self.input_host.setText(config.get('host', ''))
                self.input_port.setValue(config.get('port', 22))
                self.input_user.setText(config.get('user', 'root'))
                self.input_remote_dir.setText(config.get('remote_dir', '/workspace/training_data'))
                self.input_concurrent.setValue(config.get('concurrent_uploads', 12))
                self.input_json.setText(config.get('json_path', ''))
                
                whitelist = config.get('whitelist', ['.jpg', '.png', '.webp', '.txt'])
                self.input_whitelist.setText(", ".join([ext.strip('.') for ext in whitelist]))

    def save_settings(self):
        whitelist_raw = self.input_whitelist.text().split(',')
        whitelist = [f".{ext.strip()}" for ext in whitelist_raw if ext.strip()]

        config = {
            'host': self.input_host.text().strip(),
            'port': self.input_port.value(),
            'user': self.input_user.text().strip(),
            'remote_dir': self.input_remote_dir.text().strip(),
            'concurrent_uploads': self.input_concurrent.value(),
            'whitelist': whitelist,
            'json_path': self.input_json.text().strip()
        }
        with open(self.yaml_path, 'w') as f:
            yaml.dump(config, f)
            
        self.label_status.setText("Configuration saved to config.yml")
        
        if not self.backend:
            self.backend = UploadBackend(self.yaml_path, self.input_json.text().strip())
        else:
            self.backend.config = self.backend._load_yaml()

    def check_connection(self):
        self.save_settings()
        self.btn_check_conn.setEnabled(False)
        self.label_status.setText("Checking connection and folder permissions...")
        
        self.conn_worker = ConnectionWorker(self.backend)
        self.conn_worker.result_signal.connect(self.on_connection_tested)
        self.conn_worker.start()
        
    def on_connection_tested(self, success, message):
        self.btn_check_conn.setEnabled(True)
        if success:
            self.label_status.setStyleSheet("color: green; font-weight: bold;")
        else:
            self.label_status.setStyleSheet("color: red; font-weight: bold;")
            
        self.label_status.setText(message)
        QTimer.singleShot(5000, lambda: self.label_status.setStyleSheet(""))

    def update_parse_progress(self, percent):
        self.parse_bar.setValue(percent)

    def parse_preview(self):
        json_path = self.input_json.text().strip()
        if not os.path.exists(json_path):
            QMessageBox.warning(self, "Error", "JSON file not found! Please provide a valid config.")
            return

        self.save_settings() 
        self.backend = UploadBackend(self.yaml_path, json_path)
        
        self.tree.clear()
        self.tree_items.clear()
        self.file_bars.clear()
        self.concept_state.clear()
        self.task_states.clear()
        
        self.parse_bar.setValue(0)
        self.parse_bar.setTextVisible(True)
        self.label_status.setText("Parsing folders in background...")
        self.btn_toggle.setEnabled(False)
        self.btn_start.setEnabled(False)
        
        self.parse_worker = ParseWorker(self.backend)
        self.parse_worker.progress_signal.connect(self.update_parse_progress)
        self.parse_worker.finished_signal.connect(self.on_parse_finished)
        self.parse_worker.start()

    def on_parse_finished(self):
        if not self.backend.upload_queue:
            self.label_status.setText("No enabled concepts found in JSON.")
            self.parse_bar.setTextVisible(False)
            return

        total_files = 0
        valid_concepts = 0
        
        for concept in self.backend.upload_queue:
            total_size_bytes = sum(concept.file_sizes.values())
            formatted_total_size = self.format_size(total_size_bytes) if concept.is_valid else ""

            if not concept.is_valid:
                concept_text = f"[{concept.name}] - Invalid folder location: {concept.original_path}"
            elif concept.error:
                concept_text = f"[{concept.name}] - ERROR: {concept.error}"
            else:
                concept_text = f"[{concept.name}] - {len(concept.files)} files"

            concept_item = QTreeWidgetItem(self.tree, [concept_text, formatted_total_size, "", "", "", ""])
            
            if not concept.is_valid or concept.error:
                concept_item.setFlags(concept_item.flags() & ~Qt.ItemFlag.ItemIsUserCheckable)
                concept_item.setCheckState(0, Qt.CheckState.Unchecked)
            else:
                concept_item.setFlags(concept_item.flags() | Qt.ItemFlag.ItemIsUserCheckable)
                concept_item.setCheckState(0, Qt.CheckState.Checked)
                valid_concepts += 1
                
                concept_bar = QProgressBar()
                concept_bar.setValue(0)
                self.tree.setItemWidget(concept_item, 2, concept_bar)
                
                self.concept_state[concept.name] = {
                    'bar': concept_bar,
                    'total_files': len(concept.files),
                    'files': {f: 0 for f in concept.files}
                }

                for file_name in concept.files:
                    file_size_bytes = concept.file_sizes.get(file_name, 0)
                    formatted_size = self.format_size(file_size_bytes)
                    
                    file_item = QTreeWidgetItem(concept_item, [file_name, formatted_size, "", "Queued", "", "0/10"])
                    
                    file_bar = QProgressBar()
                    file_bar.setValue(0)
                    self.tree.setItemWidget(file_item, 2, file_bar)
                    
                    self.tree_items[(concept.name, file_name)] = file_item
                    self.file_bars[(concept.name, file_name)] = file_bar
                    self.task_states[(concept.name, file_name)] = "QUEUED"
                    total_files += 1
                
        self.tree.collapseAll()
        self.parse_bar.setTextVisible(False)
        self.label_status.setText(f"Preview Ready. {valid_concepts} valid concepts, {total_files} files queued.")
        
        if valid_concepts > 0:
            self.btn_start.setEnabled(True)
            self.btn_toggle.setEnabled(True)
            self.all_selected = True
            self.btn_toggle.setText("Deselect All")

    def toggle_all(self):
        self.all_selected = not self.all_selected
        new_state = Qt.CheckState.Checked if self.all_selected else Qt.CheckState.Unchecked
        
        for index in range(self.tree.topLevelItemCount()):
            item = self.tree.topLevelItem(index)
            if item.flags() & Qt.ItemFlag.ItemIsUserCheckable:
                item.setCheckState(0, new_state)
                
        if self.all_selected:
            self.btn_toggle.setText("Deselect All")
        else:
            self.btn_toggle.setText("Select All")

    def start_upload(self):
        if not self.backend:
            return

        self.save_settings()

        filtered_queue = []
        for index in range(self.tree.topLevelItemCount()):
            item = self.tree.topLevelItem(index)
            concept = self.backend.upload_queue[index]
            
            if item.checkState(0) == Qt.CheckState.Checked:
                filtered_queue.append(concept)
            else:
                for file_name in concept.files:
                    tree_item = self.tree_items.get((concept.name, file_name))
                    if tree_item:
                        tree_item.setText(3, "Omitted")

        if not filtered_queue:
            QMessageBox.warning(self, "No Selection", "You unchecked all concepts. Nothing to upload.")
            return

        self.active_speeds.clear()
        self.upload_errors.clear()
        self.peak_speed = 0.0
        self.speed_data = [0.0] * (self.chart_history_len + 1)
        self.active_data = [0] * (self.chart_history_len + 1)
        self.stalled_data = [0] * (self.chart_history_len + 1)
            
        self.btn_start.setEnabled(False)
        self.btn_stop.setEnabled(True)
        self.btn_parse.setEnabled(False)
        self.btn_toggle.setEnabled(False)
        self.btn_check_conn.setEnabled(False)
        self.label_status.setText("Connecting and starting upload...")
        
        self.upload_worker = UploadWorker(self.backend, filtered_queue)
        self.upload_worker.progress_signal.connect(self.update_progress)
        self.upload_worker.error_signal.connect(self.show_upload_error)
        self.upload_worker.finished_signal.connect(self.upload_finished)
        self.upload_worker.start()

    def stop_upload(self):
        self.btn_stop.setEnabled(False)
        self.label_status.setText("Cancelling... Waiting for current tasks to exit.")
        if self.upload_worker:
            self.upload_worker.stop()

    def show_upload_error(self, error_msg):
        QMessageBox.critical(self, "Fatal Thread Error", f"The background process crashed:\n\n{error_msg}")

    def upload_finished(self, final_status):
        self.btn_start.setEnabled(True)
        self.btn_stop.setEnabled(False)
        self.btn_parse.setEnabled(True)
        self.btn_toggle.setEnabled(True)
        self.btn_check_conn.setEnabled(True)
        self.active_speeds.clear()
        
        for k in self.task_states.keys():
            if self.task_states[k] not in ['DONE', 'SKIPPED', 'ERROR', 'CANCELLED']:
                self.task_states[k] = 'QUEUED'
        
        if final_status == "CANCELLED":
            self.label_status.setText("Upload process aborted by user.")
        elif final_status == "FAILED":
            self.label_status.setText("Upload process failed due to network instability.")
        else:
            self.label_status.setText("Upload process completed successfully.")
            
        if self.upload_errors:
            err_msg = "\n".join(self.upload_errors[:10])
            if len(self.upload_errors) > 10:
                err_msg += f"\n...and {len(self.upload_errors) - 10} more."
            QMessageBox.warning(self, "Completed with Errors", f"The following files failed to upload:\n\n{err_msg}")

    def update_progress(self, status, concept, file_name, percent, speed, attempt):
        self.task_states[(concept, file_name)] = status
        
        if status in ['DONE', 'SKIPPED', 'ERROR', 'CANCELLED', 'STALLED', 'RESTARTING']:
            self.active_speeds.pop((concept, file_name), None)
        else:
            self.active_speeds[(concept, file_name)] = speed
            
        if status == 'ERROR':
            self.upload_errors.append(f"[{concept}] -> {file_name}")
            
        tree_item = self.tree_items.get((concept, file_name))
        file_bar = self.file_bars.get((concept, file_name))
        
        if tree_item and file_bar:
            retry_str = f"{attempt}/10"
            tree_item.setData(3, Qt.ItemDataRole.ForegroundRole, None) 
            
            if status == 'DONE':
                file_bar.setValue(100)
                tree_item.setText(3, "Finished")
                tree_item.setText(4, "")
                tree_item.setText(5, retry_str)
                tree_item.setForeground(3, Qt.GlobalColor.darkGreen)
                self.concept_state[concept]['files'][file_name] = 100
                
            elif status == 'SKIPPED':
                file_bar.setValue(100)
                tree_item.setText(3, "Skipped")
                tree_item.setText(4, "")
                tree_item.setText(5, "-")
                tree_item.setForeground(3, Qt.GlobalColor.darkGreen)
                self.concept_state[concept]['files'][file_name] = 100
                
            elif status == 'CANCELLED':
                tree_item.setText(3, "Stopped")
                tree_item.setText(4, "")
                tree_item.setForeground(3, Qt.GlobalColor.gray)
                
            elif status == 'ERROR':
                tree_item.setText(3, "Failed")
                tree_item.setText(4, "")
                tree_item.setText(5, retry_str)
                tree_item.setForeground(3, Qt.GlobalColor.red)
                
            elif status == 'STALLED' or status == 'RESTARTING':
                tree_item.setText(3, "Stalled" if status == 'STALLED' else "Restarting")
                tree_item.setText(4, "0.0 KB/s")
                tree_item.setText(5, retry_str)
                tree_item.setForeground(3, Qt.GlobalColor.darkYellow)
                
            elif status == 'CONNECTING':
                tree_item.setText(3, "Connecting...")
                tree_item.setText(4, "")
                tree_item.setText(5, retry_str)
                
            elif status == 'UPLOADING':
                file_bar.setValue(percent)
                self.concept_state[concept]['files'][file_name] = percent
                
                if speed > 1024 * 1024:
                    indiv_speed_str = f"{speed / (1024*1024):.2f} MB/s"
                else:
                    indiv_speed_str = f"{speed / 1024:.2f} KB/s"
                    
                tree_item.setText(3, "Uploading")
                tree_item.setText(4, indiv_speed_str)
                tree_item.setText(5, retry_str)
                tree_item.setForeground(3, Qt.GlobalColor.blue)

        c_state = self.concept_state.get(concept)
        if c_state and c_state['total_files'] > 0:
            total_percent = sum(c_state['files'].values()) / c_state['total_files']
            c_state['bar'].setValue(int(total_percent))

if __name__ == '__main__':
    app = QApplication(sys.argv)
    window = MainWindow()
    window.show()
    sys.exit(app.exec())