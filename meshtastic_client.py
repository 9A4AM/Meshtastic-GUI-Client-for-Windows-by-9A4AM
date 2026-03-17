"""
Meshtastic Client V2.6.4 by 9A4AM
- Compatible with Meshtastic API v1.x and v2.x
- Online/offline node status with icons and colors
- Online < 6h, Recent < 24h, Offline > 24h
- Private messages, group chat, broadcast
- Map with live status
- Auto-reconnect and retry logic
- Send queue for TCP connection stability
- Unread messages with counter
- Quick reply by clicking a message
- Quote Reply - shows the original message before sending
- ESC key returns to All filter
- Dark theme
"""
import sys, time, json, os, re
from queue import Queue, Empty
from PyQt5.QtWidgets import *
from PyQt5.QtCore import QThread, pyqtSignal, QUrl, QTimer, Qt
from PyQt5.QtGui import QPalette, QColor, QFont, QIcon, QPixmap, QPainter, QTextCursor, QKeyEvent
from PyQt5.QtWebEngineWidgets import QWebEngineView
from PyQt5.QtMultimedia import QSoundEffect
import logging
import warnings

CONFIG_FILE = "meshtastic_config.json"
MESSAGES_FILE = "messages.json"

logging.getLogger().setLevel(logging.CRITICAL)
logging.getLogger('meshtastic').setLevel(logging.CRITICAL)
warnings.filterwarnings('ignore')

MESHTASTIC_VERSION = None
BROADCAST_NUM = 4294967295

try:
    import meshtastic
    try:
        from meshtastic import BROADCAST_NUM as MESH_BROADCAST
        BROADCAST_NUM = MESH_BROADCAST
    except:
        pass

    try:
        from meshtastic.serial_interface import SerialInterface
        from meshtastic.tcp_interface import TCPInterface
        MESHTASTIC_VERSION = 2
        print("✅ Meshtastic API v2.x detected")
    except ImportError:
        from meshtastic.serial_interface import SerialInterface
        from meshtastic.tcp_interface import TCPInterface
        MESHTASTIC_VERSION = 1
        print("✅ Meshtastic API v1.x detected")

    try:
        from pubsub import pub
        PUBSUB_AVAILABLE = True
        print("✅ pubsub available")
    except ImportError:
        PUBSUB_AVAILABLE = False
        print("⚠️ pubsub is not available, I am using the old callback system")

except ImportError as e:
    print(f"❌ Error importing meshtastic: {e}")
    print("Run: pip install --upgrade meshtastic")
    SerialInterface = None
    TCPInterface = None
    PUBSUB_AVAILABLE = False


class MeshtasticWorker(QThread):
    nodes_updated = pyqtSignal(object)
    message_received = pyqtSignal(object)
    connected = pyqtSignal(str)
    disconnected = pyqtSignal()
    error = pyqtSignal(str)
    queue_size_changed = pyqtSignal(int)

    def __init__(self, conn_type, address, reconnect_delay=5):
        super().__init__()
        self.conn_type = conn_type
        self.address = address
        self.reconnect_delay = reconnect_delay
        self._running = True
        self.interface = None
        self._last_messages = set()
        self._connected_once = False
        self._connection_healthy = False
        self._send_queue = Queue()

    def run(self):
        while self._running:
            try:
                self._connect_interface()
                self._connection_healthy = True
                self.connected.emit(self.conn_type)
                self._connected_once = True
                self._loop()
            except Exception as e:
                self._connection_healthy = False
                self.error.emit(str(e))
                print(f"❌ Worker run exception: {e}")
            if self._running:
                self.disconnected.emit()
                print(f"⏳ Reconnecting u {self.reconnect_delay}s...")
                time.sleep(self.reconnect_delay)

    def stop(self):
        self._running = False
        self._connection_healthy = False

        if PUBSUB_AVAILABLE:
            try:
                pub.unsubscribe(self._on_receive_pubsub, "meshtastic.receive")
            except:
                pass

        if self.interface:
            try:
                self.interface.close()
            except:
                pass
        self.wait(2000)

    def _connect_interface(self):
        t = (self.conn_type or '').lower()
        print(f"🔌 Connecting to: {t} - {self.address}")

        try:
            if t.startswith('s') and SerialInterface is not None:
                print(f"📡 Serial connection: {self.address}")
                if MESHTASTIC_VERSION == 2:
                    self.interface = SerialInterface(devPath=self.address)
                else:
                    self.interface = SerialInterface(self.address)

            elif t.startswith('w') and TCPInterface is not None:
                print(f"📡 TCP connection: {self.address}")
                if MESHTASTIC_VERSION == 2:
                    try:
                        self.interface = TCPInterface(
                            hostname=self.address,
                            connectTimeout=10.0,
                            noProto=False
                        )
                    except TypeError:
                        self.interface = TCPInterface(hostname=self.address)
                else:
                    self.interface = TCPInterface(self.address)
            else:
                raise ValueError('Unsupported connection type')

            if t.startswith('w'):
                print("⏳ Waiting for TCP init (10s)...")
                time.sleep(10)
            else:
                time.sleep(3)

            if not hasattr(self.interface, 'nodes'):
                raise ConnectionError("Interface not properly initialized")

            self._setup_message_callback()
            self._connection_healthy = True
            print("✅ Interface connected i callback set")

        except Exception as e:
            self._connection_healthy = False
            print(f"❌ Connection error: {e}")
            raise

    def _setup_message_callback(self):
        if PUBSUB_AVAILABLE and MESHTASTIC_VERSION >= 2:
            print("🔔 Using pubsub callback sistem")
            try:
                pub.subscribe(self._on_receive_pubsub, "meshtastic.receive")
                print("✅ Subscribed on meshtastic.receive")
            except Exception as e:
                print(f"⚠️ pubsub subscribe error: {e}")
                self._setup_legacy_callback()
        else:
            self._setup_legacy_callback()

    def _setup_legacy_callback(self):
        print("🔔 Using legacy callback system")
        try:
            if hasattr(self.interface, 'onReceive'):
                original = self.interface.onReceive \
                    if callable(self.interface.onReceive) else None

                def wrapper(packet):
                    self._on_receive_legacy(packet)
                    if original and callable(original):
                        try:
                            original(packet)
                        except:
                            pass

                self.interface.onReceive = wrapper
                print("✅ Legacy onReceive callback set")
        except Exception as e:
            print(f"⚠️ Legacy callback error: {e}")

    def _on_receive_pubsub(self, packet, interface):
        self._process_packet(packet)

    def _on_receive_legacy(self, packet):
        self._process_packet(packet)

    def _process_packet(self, packet):
        try:
            pkt_id = None
            if hasattr(packet, 'id'):
                pkt_id = packet.id
            elif isinstance(packet, dict) and 'id' in packet:
                pkt_id = packet['id']

            if pkt_id and pkt_id in self._last_messages:
                return

            if pkt_id:
                self._last_messages.add(pkt_id)
                if len(self._last_messages) > 1000:
                    self._last_messages = set(
                        list(self._last_messages)[-1000:]
                    )

            packet_dict = self._packet_to_dict(packet)

            if packet_dict:
                self.message_received.emit(packet_dict)

        except Exception as e:
            print(f"❌ _process_packet error: {e}")

    def _packet_to_dict(self, packet):
        try:
            result = {}

            if isinstance(packet, dict):
                return packet

            if hasattr(packet, 'fromId'):
                result['from'] = packet.fromId
            elif hasattr(packet, 'from'):
                result['from'] = getattr(packet, 'from')

            if hasattr(packet, 'toId'):
                result['to'] = packet.toId
            elif hasattr(packet, 'to'):
                result['to'] = getattr(packet, 'to')

            if hasattr(packet, 'channel'):
                result['channel'] = packet.channel

            if hasattr(packet, 'id'):
                result['id'] = packet.id

            if hasattr(packet, 'decoded'):
                decoded = packet.decoded

                if hasattr(decoded, 'portnum') and decoded.portnum == 1:
                    if hasattr(decoded, 'payload'):
                        try:
                            result['text'] = decoded.payload.decode('utf-8')
                        except:
                            result['text'] = str(decoded.payload)
                elif hasattr(decoded, 'text'):
                    result['text'] = decoded.text

                result['decoded'] = {'text': result.get('text', '')}

            return result if result else None

        except Exception as e:
            print(f"⚠️ _packet_to_dict error: {e}")
            return None

    def _loop(self):
        consecutive_errors = 0
        max_errors = 5
        last_node_update = 0

        while self._running and consecutive_errors < max_errors:
            try:
                if not self.interface or not self._connection_healthy:
                    break

                try:
                    msg = self._send_queue.get(timeout=0.1)
                    self._send_text_internal(
                        msg['text'],
                        msg.get('dest'),
                        msg.get('channel', 0)
                    )
                    self.queue_size_changed.emit(self._send_queue.qsize())
                    time.sleep(1)
                except Empty:
                    pass

                current_time = time.time()
                if current_time - last_node_update >= 2:
                    nodes = {}
                    if hasattr(self.interface, 'nodes'):
                        nodes = self.interface.nodes or {}

                    if nodes:
                        self.nodes_updated.emit(nodes)
                        consecutive_errors = 0
                        last_node_update = current_time
                    else:
                        consecutive_errors += 1

                time.sleep(0.5)

            except (ConnectionAbortedError, OSError, BrokenPipeError) as e:
                print(f"❌ Connection error in loop: {e}")
                self._connection_healthy = False
                raise
            except Exception as e:
                consecutive_errors += 1
                if consecutive_errors >= max_errors:
                    self._connection_healthy = False
                    raise
                time.sleep(2)

    def send_text(self, text, dest=None, channel=0):
        try:
            self._send_queue.put({
                'text': text,
                'dest': dest,
                'channel': channel,
                'timestamp': time.time()
            })
            queue_size = self._send_queue.qsize()
            self.queue_size_changed.emit(queue_size)
            print(f"📬 Message added to queue (size: {queue_size})")
        except Exception as e:
            print(f"❌ Queue error: {e}")
            self.error.emit(f'Queue error: {e}')

    def _send_text_internal(self, text, dest=None, channel=0):
        max_retries = 3
        retry_delay = 2

        for attempt in range(max_retries):
            try:
                if not self.interface or not self._connection_healthy:
                    raise RuntimeError('Not connected or connection unhealthy')

                print(f"📤 Sending (attempt {attempt+1}/{max_retries})")

                if dest is None or dest == "All":
                    dest = BROADCAST_NUM

                if hasattr(self.interface, 'sendText'):
                    try:
                        if MESHTASTIC_VERSION >= 2:
                            self.interface.sendText(
                                text=text,
                                destinationId=dest,
                                wantAck=False,
                                channelIndex=channel
                            )
                        else:
                            if dest != BROADCAST_NUM:
                                self.interface.sendText(
                                    text,
                                    destinationId=dest,
                                    channelIndex=channel,
                                    wantAck=False
                                )
                            else:
                                self.interface.sendText(
                                    text,
                                    channelIndex=channel
                                )

                        print(f"✅ Message sent")
                        return

                    except TypeError as e:
                        print(f"⚠️ TypeError, try legacy format: {e}")
                        self.interface.sendText(text)
                        return

                else:
                    raise RuntimeError('sendText metod not available')

            except (ConnectionAbortedError, OSError, BrokenPipeError) as e:
                print(f"❌ Connection error while sending "
                      f"(Attempt {attempt+1}): {e}")
                self._connection_healthy = False

                if attempt < max_retries - 1:
                    print(f"⏳ Wait {retry_delay}s before retry...")
                    time.sleep(retry_delay)
                    try:
                        print("🔄 Attempt reconnect...")
                        self._connect_interface()
                    except Exception as reconnect_error:
                        print(f"❌ Reconnect failed: {reconnect_error}")
                else:
                    self.error.emit(
                        f'Send failed after {max_retries} attempts: {e}'
                    )
                    raise

            except Exception as e:
                print(f"❌ Send error (attempt {attempt+1}): {e}")

                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    self.error.emit(f'Send error: {e}')
                    raise


class ChatInput(QWidget):
    """Custom widget sa quote reply UI i ESC handling"""
    escape_pressed = pyqtSignal()
    message_sent = pyqtSignal(str)

    def __init__(self, parent=None):
        super().__init__(parent)
        layout = QVBoxLayout()
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(2)

        # Quote box (hide by  default)
        self.quote_box = QWidget()
        self.quote_box.setStyleSheet('''
            background-color: #1e2d3d;
            border-left: 4px solid #4282da;
            border-radius: 4px;
            padding: 6px 8px;
            margin: 2px 0px;
        ''')

        self.quote_label = QLabel("")
        self.quote_label.setWordWrap(True)
        self.quote_label.setStyleSheet(
            "color: #b0c4de; font-size: 11px; font-style: italic;"
        )

        quote_layout = QHBoxLayout()
        quote_layout.addWidget(self.quote_label)

        self.quote_close_btn = QPushButton("✕")
        self.quote_close_btn.setFixedSize(24, 24)
        self.quote_close_btn.setStyleSheet('''
            QPushButton {
                background-color: #ff5555;
                color: white;
                border: none;
                border-radius: 12px;
                font-weight: bold;
            }
            QPushButton:hover { background-color: #ff6666; }
        ''')
        self.quote_close_btn.clicked.connect(self.clear_quote)
        quote_layout.addWidget(self.quote_close_btn)
        self.quote_box.setLayout(quote_layout)
        self.quote_box.hide()

        # Input line
        self.input_line = QLineEdit()
        self.input_line.setPlaceholderText(
            "Enter message... (Double click for quote, hit ESC for back to All)"
        )
        self.input_line.returnPressed.connect(self.send)

        # Send button
        self.send_btn = QPushButton("Send")
        self.send_btn.setMaximumWidth(80)
        self.send_btn.clicked.connect(self.send)

        inp_layout = QHBoxLayout()
        inp_layout.addWidget(self.input_line)
        inp_layout.addWidget(self.send_btn)

        layout.addWidget(self.quote_box)
        layout.addLayout(inp_layout)
        self.setLayout(layout)

    def send(self):
        txt = self.input_line.text().strip()
        if txt:
            self.message_sent.emit(txt)
            self.input_line.clear()
            self.clear_quote()

    def clear_quote(self):
        self.quote_box.hide()
        self.quote_label.setText("")

    def show_quote(self, sender_name, original_text):
        """Prikaži quote box sa sadržajem poruke"""
        if len(original_text) > 150:
            original_text = original_text[:150] + "..."
        self.quote_label.setText(
            f'↩️ <b>@{sender_name}:</b> '
            f'<span style="color:#ccc;">{original_text}</span>'
        )
        self.quote_box.show()

    def focusInEvent(self, event):
        super().focusInEvent(event)
        self.input_line.setFocus()

    def keyPressEvent(self, event):
        if event.key() == Qt.Key_Escape:
            self.escape_pressed.emit()
            self.clear_quote()
            self.input_line.clear()
        elif event.key() == Qt.Key_Return and not event.modifiers():
            self.send()
        else:
            super().keyPressEvent(event)

    def get_input(self):
        return self.input_line.text()

    def set_focus(self):
        self.input_line.setFocus()


class DestComboBox(QComboBox):
    popup_opened = pyqtSignal()
    popup_closed = pyqtSignal()

    def showPopup(self):
        self.popup_opened.emit()
        super().showPopup()

    def hidePopup(self):
        super().hidePopup()
        self.popup_closed.emit()

class MeshtasticClient(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle('Meshtastic Client V2.6.4 by 9A4AM')
        self.resize(1100, 760)
        self.worker = None
        self.nodes = {}
        self.node_name_map = {}
        self.node_id_map = {}
        self.channels = []
        self.last_dest_selection = 'All'
        self.messages = []
        self.unread_count = 0
        self.last_read_index = 0
        self.dest_combo_open = False

        if SerialInterface is None:
            QMessageBox.critical(
                self,
                'Error',
                'Meshtastic Python library not installed!\n\n'
                'Run:\npip install --upgrade meshtastic\n\n'
                'or:\npip install meshtastic==1.3.0  (for old version)'
            )

        icon_path = os.path.join(os.path.dirname(__file__), "icon.png")
        try:
            self.setWindowIcon(QIcon(icon_path))
        except Exception:
            pass

        self.msg_sound = QSoundEffect()
        try:
            self.msg_sound.setSource(QUrl.fromLocalFile("notify.wav"))
            self.msg_sound.setVolume(0.5)
        except Exception:
            pass

        self._create_status_icons()
        self._setup_dark_theme()
        self._load_config()
        self._setup_ui()
        self.refresh_chat_view()

        self.channel_timer = QTimer(self)
        self.channel_timer.timeout.connect(self.update_channel_list)
        self.channel_timer.start(5000)

        self.status_refresh_timer = QTimer(self)
        self.status_refresh_timer.timeout.connect(self.refresh_node_status)
        self.status_refresh_timer.start(60000)

    def _create_status_icons(self):
        self.icon_online = self._create_circle_icon(QColor(0, 255, 0))
        self.icon_recent = self._create_circle_icon(QColor(255, 165, 0))
        self.icon_offline = self._create_circle_icon(QColor(128, 128, 128))

    def _create_circle_icon(self, color):
        pixmap = QPixmap(16, 16)
        pixmap.fill(Qt.transparent)
        painter = QPainter(pixmap)
        painter.setRenderHint(QPainter.Antialiasing)
        painter.setBrush(color)
        painter.setPen(Qt.NoPen)
        painter.drawEllipse(2, 2, 12, 12)
        painter.end()
        return QIcon(pixmap)

    def _get_node_status(self, last_seen_timestamp):
        if not last_seen_timestamp:
            return 'offline', self.icon_offline

        now = time.time()
        elapsed = now - last_seen_timestamp

        if elapsed < 21600:      # < 6 sati
            return 'online', self.icon_online
        elif elapsed < 86400:    # < 24 sata
            return 'recent', self.icon_recent
        else:                    # > 24 sata
            return 'offline', self.icon_offline

    def _format_last_seen(self, timestamp):
        if not timestamp:
            return "never"

        elapsed = time.time() - timestamp

        if elapsed < 60:
            return f"{int(elapsed)}s ago"
        elif elapsed < 3600:
            return f"{int(elapsed/60)}m ago"
        elif elapsed < 86400:
            return f"{int(elapsed/3600)}h ago"
        else:
            return f"{int(elapsed/86400)}d ago"

    def _setup_dark_theme(self):
        app = QApplication.instance()
        app.setStyle('Fusion')
        palette = QPalette()
        palette.setColor(QPalette.Window, QColor(45, 45, 45))
        palette.setColor(QPalette.WindowText, QColor(230, 230, 230))
        palette.setColor(QPalette.Base, QColor(30, 30, 30))
        palette.setColor(QPalette.AlternateBase, QColor(45, 45, 45))
        palette.setColor(QPalette.ToolTipBase, QColor(255, 255, 255))
        palette.setColor(QPalette.ToolTipText, QColor(230, 230, 230))
        palette.setColor(QPalette.Text, QColor(230, 230, 230))
        palette.setColor(QPalette.Button, QColor(45, 45, 45))
        palette.setColor(QPalette.ButtonText, QColor(230, 230, 230))
        palette.setColor(QPalette.Highlight, QColor(42, 130, 218))
        palette.setColor(QPalette.HighlightedText, QColor(0, 0, 0))
        app.setPalette(palette)
        app.setFont(QFont('Segoe UI', 12))

    def _load_config(self):
        self.last_connection = {'type': 'Serial', 'addr': ''}
        if os.path.exists(CONFIG_FILE):
            try:
                with open(CONFIG_FILE, 'r') as f:
                    self.last_connection = json.load(f)
            except Exception:
                pass

        if os.path.exists(MESSAGES_FILE):
            try:
                with open(MESSAGES_FILE, 'r', encoding='utf-8') as f:
                    loaded = json.load(f)
                    if isinstance(loaded, list) and loaded:
                        if isinstance(loaded[0], dict):
                            self.messages = loaded
                        else:
                            self.messages = [
                                {
                                    "ts": time.time(),
                                    "from": None,
                                    "to": None,
                                    "channel": None,
                                    "text": str(s),
                                    "line": str(s)
                                }
                                for s in loaded
                            ]
            except Exception:
                self.messages = []

        self.last_read_index = len(self.messages)

    def _setup_ui(self):
        # Connection panel
        top = QWidget()
        top_layout = QHBoxLayout(top)

        self.type_combo = QComboBox()
        self.type_combo.addItems(['Serial', 'WiFi'])
        self.type_combo.setCurrentText(
            self.last_connection.get('type', 'Serial')
        )

        self.addr_edit = QLineEdit()
        self.addr_edit.setText(self.last_connection.get('addr', ''))
        self.addr_edit.setPlaceholderText('COM3 or 192.168.1.100')

        self.connect_btn = QPushButton('Connect')
        self.disconnect_btn = QPushButton('Disconnect')
        self.disconnect_btn.setEnabled(False)

        top_layout.addWidget(QLabel('Connection:'))
        top_layout.addWidget(self.type_combo)
        top_layout.addWidget(self.addr_edit)
        top_layout.addWidget(self.connect_btn)
        top_layout.addWidget(self.disconnect_btn)

        self.queue_label = QLabel('Queue: 0')
        self.queue_label.setStyleSheet('color: #888; font-size: 10px;')
        top_layout.addWidget(self.queue_label)

        api_label = QLabel(f'API: v{MESHTASTIC_VERSION or "N/A"}')
        api_label.setStyleSheet('color: #888; font-size: 10px;')
        top_layout.addWidget(api_label)

        # Tabs
        self.tabs = QTabWidget()

        # Nodes tab
        self.nodes_view = QTextEdit()
        self.nodes_view.setReadOnly(True)
        self.nodes_view.setFont(QFont('Consolas', 10))
        nodes_tab = QWidget()
        nlayout = QVBoxLayout(nodes_tab)
        nlayout.addWidget(QLabel('📡 Meshtastic Nodes'))
        nlayout.addWidget(self.nodes_view)

        # Chat tab
        self.chat_view = QTextEdit()
        self.chat_view.setReadOnly(True)
        self.chat_view.setFont(QFont('Consolas', 10))
        self.chat_view.setTextInteractionFlags(
            Qt.TextSelectableByMouse | Qt.TextSelectableByKeyboard
        )
        self.chat_view.mouseDoubleClickEvent = self.on_message_double_click

        self.dest_combo = DestComboBox()
        self.dest_combo.addItem('All')
        self.dest_combo.popup_opened.connect(self._on_dest_combo_opened)
        self.dest_combo.popup_closed.connect(self._on_dest_combo_closed)

        self.channel_combo = QComboBox()
        self.channel_combo.addItem('Default (0)', 0)

        # Custom input sa quote supportom
        self.chat_input = ChatInput()
        self.chat_input.message_sent.connect(self.send_message)
        self.chat_input.escape_pressed.connect(self.on_escape_pressed)

        self.send_btn = QPushButton('Send')
        self.send_btn.clicked.connect(self.chat_input.send)

        ctab = QWidget()
        chat_layout = QVBoxLayout(ctab)


        chat_header = QHBoxLayout()
        chat_header.addWidget(QLabel('💬 Chat'))

        self.unread_label = QLabel('')
        self.unread_label.setStyleSheet(
            'color: #ff6600; font-weight: bold; font-size: 14px;'
        )
        chat_header.addWidget(self.unread_label)
        chat_header.addStretch()

        self.mark_read_btn = QPushButton('✓ Mark All Read')
        self.mark_read_btn.setStyleSheet(
            'background-color: #555; color: #0f0;'
        )
        self.mark_read_btn.clicked.connect(self.mark_all_read)
        chat_header.addWidget(self.mark_read_btn)

        self.clear_history_btn = QPushButton('🗑️ Clear History')
        self.clear_history_btn.setStyleSheet(
            'background-color: #555; color: #ff5555;'
        )
        self.clear_history_btn.clicked.connect(self.clear_history)
        chat_header.addWidget(self.clear_history_btn)

        chat_layout.addLayout(chat_header)
        chat_layout.addWidget(self.chat_view)

        opts = QHBoxLayout()
        opts.addWidget(QLabel('To:'))
        opts.addWidget(self.dest_combo)
        opts.addWidget(QLabel('Channel:'))
        opts.addWidget(self.channel_combo)
        chat_layout.addLayout(opts)

        inp = QHBoxLayout()
        inp.addWidget(self.chat_input)
        chat_layout.addLayout(inp)

        # Map tab
        self.web = QWebEngineView()
        self.web.setHtml(self._leaflet_html())
        map_tab = QWidget()
        mlayout = QVBoxLayout(map_tab)
        mlayout.addWidget(QLabel('🗺️ Node Map'))
        mlayout.addWidget(self.web)

        self.tabs.addTab(nodes_tab, 'Nodes')
        self.tabs.addTab(ctab, 'Chat')
        self.tabs.addTab(map_tab, 'Map')

        # Status bar
        self.status_label = QLabel('🔴 Disconnected')
        self.status_label.setFont(QFont('Segoe UI', 10, QFont.Bold))
        status_layout = QHBoxLayout()
        status_layout.addWidget(self.status_label)
        status_layout.addStretch()

        legend = QLabel(
            'Legend: 🟢 Online (<6h) | 🟠 Recent (<24h) | ⚫ Offline (>24h)'
        )
        legend.setStyleSheet('color: #888; font-size: 9px;')
        status_layout.addWidget(legend)

        # Main layout
        main = QWidget()
        layout = QVBoxLayout(main)
        layout.addWidget(top)
        layout.addWidget(self.tabs)
        layout.addLayout(status_layout)
        self.setCentralWidget(main)

        # Signals
        self.connect_btn.clicked.connect(self.start_connection)
        self.disconnect_btn.clicked.connect(self.stop_connection)
        self.tabs.currentChanged.connect(self.on_tab_changed)
        self.dest_combo.currentIndexChanged.connect(self.refresh_chat_view)

    def on_escape_pressed(self):
        print("ESC detected - return to All")
        self.dest_combo.setCurrentIndex(0)
        self.chat_input.clear_quote()

    def on_message_double_click(self, event):

        cursor = self.chat_view.cursorForPosition(event.pos())
        cursor.select(QTextCursor.LineUnderCursor)
        line = cursor.selectedText()

        print(f"Click on line detected: {line}")

        try:
            clean_line = line
            if line.startswith('[') and '] [' in line:
                clean_line = line.split('] ', 1)[1] if '] ' in line else line

            if clean_line.startswith('[All]'):
                parts = clean_line.split(']')[1].split(':')
                if len(parts) >= 2:
                    sender = parts[0].strip()
                    original_text = ':'.join(parts[1:]).strip()

                    self.dest_combo.setCurrentIndex(0)
                    self.chat_input.show_quote(sender, original_text)
                    self.chat_input.set_focus()

            elif clean_line.startswith('[Private]'):
                parts = clean_line.split(']')[1].split('→')
                if len(parts) >= 2:
                    sender_part = parts[0].strip()
                    original_text = (
                        ':'.join(parts[1].split(':')[1:]).strip()
                        if ':' in parts[1] else ""
                    )

                    sender_found = False
                    for i in range(self.dest_combo.count()):
                        item_text = self.dest_combo.itemText(i)
                        item_name = item_text.split('(')[0].strip()
                        if (sender_part in item_name or
                                item_name in sender_part):
                            self.dest_combo.setCurrentIndex(i)
                            sender_found = True
                            break

                    if not sender_found:
                        self.dest_combo.setCurrentIndex(0)

                    self.chat_input.show_quote(sender_part, original_text)
                    self.chat_input.set_focus()

            elif clean_line.startswith('You →') or line.startswith('└─'):
                parts = clean_line.split(':')
                if len(parts) >= 2:
                    original_text = ':'.join(parts[1:]).strip()
                    original_text = original_text.replace(' ✅', '').strip()
                    self.chat_input.show_quote('You', original_text)
                    self.chat_input.set_focus()

        except Exception as e:
            print(f"⚠️ Parse error: {e}")

    def _on_dest_combo_opened(self):
        self.dest_combo_open = True
        print("📋 dest_combo opened - refresh blocked")

    def _on_dest_combo_closed(self):
        self.dest_combo_open = False
        print("📋 dest_combo closed - refresh allowed")

    def mark_all_read(self):
        self.last_read_index = len(self.messages)
        self.unread_count = 0
        self.update_unread_badge()
        print(f"✅ All messages marked as read")

    def update_unread_badge(self):
        if self.unread_count > 0:
            self.unread_label.setText(f'🔔 {self.unread_count} new')
            self.tabs.setTabText(1, f'Chat ({self.unread_count})')
        else:
            self.unread_label.setText('')
            self.tabs.setTabText(1, 'Chat')

    def _leaflet_html(self):
        return '''
<!DOCTYPE html>
<html><head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Meshtastic Map</title>
<link rel="stylesheet"
    href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
<style>
    html,body,#map{height:100%;margin:0;padding:0;}
    .leaflet-popup-content{font-size:13px;}
    .status-online{color:#00ff00;font-weight:bold;}
    .status-recent{color:#ffa500;font-weight:bold;}
    .status-offline{color:#808080;}
</style>
</head><body><div id="map"></div>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script>
var map=L.map('map').setView([45.8,16.0],6);
L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',
    {maxZoom:19}).addTo(map);
var markers={};

var iconOnline = L.divIcon({
    className: 'custom-marker',
    html: '<div style="background-color:#00ff00;width:18px;height:18px;'
        + 'border-radius:50%;border:3px solid white;'
        + 'box-shadow:0 0 5px rgba(0,0,0,0.5);"></div>',
    iconSize: [24, 24], iconAnchor: [12, 12]
});
var iconRecent = L.divIcon({
    className: 'custom-marker',
    html: '<div style="background-color:#ffa500;width:18px;height:18px;'
        + 'border-radius:50%;border:3px solid white;'
        + 'box-shadow:0 0 5px rgba(0,0,0,0.5);"></div>',
    iconSize: [24, 24], iconAnchor: [12, 12]
});
var iconOffline = L.divIcon({
    className: 'custom-marker',
    html: '<div style="background-color:#808080;width:18px;height:18px;'
        + 'border-radius:50%;border:3px solid white;'
        + 'box-shadow:0 0 5px rgba(0,0,0,0.5);"></div>',
    iconSize: [24, 24], iconAnchor: [12, 12]
});

function updateNodes(nodes){
    try{
        var seen={};
        nodes.forEach(function(n){
            if(n.lat!=null && n.lon!=null){
                seen[n.id]=true;

                var icon = iconOffline;
                var statusClass = 'status-offline';
                var statusText = '⚫ Offline';

                if(n.status === 'online'){
                    icon = iconOnline;
                    statusClass = 'status-online';
                    statusText = '🟢 Online';
                } else if(n.status === 'recent'){
                    icon = iconRecent;
                    statusClass = 'status-recent';
                    statusText = '🟠 Recently seen';
                }

                var popup = '<b style="font-size:14px;">'+n.name+'</b><br/>'
                    +'<span style="color:#888;font-size:11px;">'
                    +n.id+'</span><br/>'
                    +'<span class="'+statusClass
                    +'" style="font-size:12px;">'+statusText+'</span><br/>'
                    +'<span style="font-size:11px;">Last seen: '
                    +n.lastSeen+'</span>';

                if(markers[n.id]){
                    markers[n.id].setLatLng([n.lat,n.lon]);
                    markers[n.id].setPopupContent(popup);
                    markers[n.id].setIcon(icon);
                } else {
                    markers[n.id]=L.marker([n.lat,n.lon], {icon: icon})
                        .addTo(map).bindPopup(popup);
                }
            }
        });
        for(var k in markers){
            if(!seen[k]){
                map.removeLayer(markers[k]);
                delete markers[k];
            }
        }
    }catch(e){console.error(e)}
}
window.updateNodes=updateNodes;
</script></body></html>'''

    def start_connection(self):
        conn = self.type_combo.currentText()
        addr = self.addr_edit.text().strip()

        if not addr:
            QMessageBox.warning(self, 'Error', 'Input address!')
            return

        self.last_connection = {'type': conn, 'addr': addr}
        try:
            with open(CONFIG_FILE, 'w') as f:
                json.dump(self.last_connection, f)
        except Exception:
            pass

        self.worker = MeshtasticWorker(conn, addr)
        self.worker.connected.connect(self.on_connected)
        self.worker.disconnected.connect(self.on_disconnected)
        self.worker.nodes_updated.connect(self.on_nodes)
        self.worker.message_received.connect(self.on_message)
        self.worker.error.connect(self.on_error)
        self.worker.queue_size_changed.connect(self.on_queue_size_changed)
        self.worker.start()

        self.status_label.setText('🟡 Connecting...')
        self.status_label.setStyleSheet('color: #ffff00;')
        self.connect_btn.setEnabled(False)
        self.disconnect_btn.setEnabled(True)

    def stop_connection(self):
        if self.worker:
            self.worker.stop()
            self.worker = None
        self.status_label.setText('🔴 Disconnected')
        self.status_label.setStyleSheet('color: #ff0000;')
        self.connect_btn.setEnabled(True)
        self.disconnect_btn.setEnabled(False)
        self.queue_label.setText('Queue: 0')

    def on_connected(self, conn):
        self.status_label.setText(f'🟢 Connected via {conn}')
        self.status_label.setStyleSheet('color: #00ff00;')
        self.update_channel_list()

    def on_disconnected(self):
        self.status_label.setText('🔴 Disconnected — retrying...')
        self.status_label.setStyleSheet('color: #ff6600;')

    def on_error(self, msg):
        self.status_label.setText('⚠️ ' + str(msg)[:50])
        self.status_label.setStyleSheet('color: #ffa500;')

        if 'failed after' in msg.lower() or 'not connected' in msg.lower():
            QMessageBox.warning(
                self,
                'Connection Error',
                f'{msg}\n\nReconnecting automatically...'
            )

    def on_queue_size_changed(self, size):
        self.queue_label.setText(f'Queue: {size}')
        if size > 0:
            self.queue_label.setStyleSheet(
                'color: #ffa500; font-size: 10px; font-weight: bold;'
            )
        else:
            self.queue_label.setStyleSheet('color: #888; font-size: 10px;')

    def update_channel_list(self):
        self.channel_combo.clear()
        self.channel_combo.addItem("Default (0)", 0)

        try:
            if (self.worker and self.worker.interface and
                    hasattr(self.worker.interface, "channels")):
                channels = self.worker.interface.channels
                for i, ch in enumerate(channels):
                    try:
                        ch_name = None
                        if hasattr(ch, 'settings') and ch.settings:
                            ch_name = getattr(ch.settings, 'name', None)
                        elif isinstance(ch, dict):
                            ch_name = ch.get('settings', {}).get('name')

                        if ch_name and ch_name.strip():
                            self.channel_combo.addItem(
                                f"{ch_name} ({i})", i
                            )
                    except Exception:
                        continue
        except Exception as e:
            print(f"⚠️ Channel list error: {e}")

    def refresh_node_status(self):
        if self.nodes:
            self.on_nodes(self.nodes)

    def on_nodes(self, nodes):


        if self.dest_combo_open:
            print("⏭️ on_nodes skipped - dropdown is opened")
            self.nodes = nodes or {}  # spremi za kasnije
            return


        self.nodes = nodes or {}
        self.node_name_map = {}
        self.node_id_map = {}
        text_lines = []

        self.dest_combo.blockSignals(True)
        current_dest = self.dest_combo.currentText()
        self.dest_combo.clear()
        self.dest_combo.addItem('All', None)

        if (self.worker and self.worker.interface and
                hasattr(self.worker.interface, "channels")):
            try:
                for i, ch in enumerate(self.worker.interface.channels):
                    ch_name = None
                    if hasattr(ch, 'settings') and ch.settings:
                        ch_name = getattr(ch.settings, 'name', None)
                    elif isinstance(ch, dict):
                        ch_name = ch.get('settings', {}).get('name')

                    if ch_name and ch_name.strip():
                        self.dest_combo.addItem(f"#{ch_name}")
            except Exception as e:
                print(f"⚠️ Error adding channel: {e}")

        seen_for_map = []
        online_count = 0
        recent_count = 0
        offline_count = 0

        def sort_key(item):
            ndata = item[1]
            last_seen = (ndata.get('lastHeard') or
                         ndata.get('lastSeen') or 0)
            elapsed = (time.time() - last_seen
                       if last_seen else float('inf'))

            if elapsed < 21600:
                priority = 0
            elif elapsed < 86400:
                priority = 1
            else:
                priority = 2

            return (priority, -last_seen)

        sorted_nodes = sorted(self.nodes.items(), key=sort_key)

        for nid, ndata in sorted_nodes:
            try:
                user = ndata.get('user', {})

                name = (user.get('longName') or
                        user.get('shortName') or str(nid))
                name = str(name) if name else "Unknown"

                short = user.get('shortName', '')
                short = str(short) if short else ""

                hw = user.get('hwModel', '')
                hw = str(hw) if hw else ""

                node_num = ndata.get('num') or nid

                last_seen = ndata.get('lastHeard') or ndata.get('lastSeen')
                if isinstance(last_seen, (int, float)):
                    last_seen_ts = last_seen
                    last_seen_str = time.strftime(
                        '%Y-%m-%d %H:%M:%S',
                        time.localtime(last_seen)
                    )
                else:
                    last_seen_ts = None
                    last_seen_str = str(last_seen) if last_seen else "never"

                status, icon = self._get_node_status(last_seen_ts)
                time_ago = self._format_last_seen(last_seen_ts)

                if status == 'online':
                    online_count += 1
                    status_symbol = "🟢"
                elif status == 'recent':
                    recent_count += 1
                    status_symbol = "🟠"
                else:
                    offline_count += 1
                    status_symbol = "⚫"

                lat = ndata.get('position', {}).get('latitude')
                lon = ndata.get('position', {}).get('longitude')

                id_display = (f"!{node_num:08x}"
                              if isinstance(node_num, int)
                              else str(nid))

                name_display = name[:20].ljust(20)
                time_display = time_ago.ljust(10)
                short_display = short[:4].ljust(4)
                hw_display = hw[:15].ljust(15)

                text_lines.append(
                    f'{status_symbol} {name_display} | {time_display} | '
                    f'{short_display} | HW: {hw_display} | {id_display}'
                )

                self.node_name_map[name] = node_num
                self.node_id_map[node_num] = name

                display_text = f"{name} ({time_ago})"
                self.dest_combo.addItem(icon, display_text, node_num)

                if lat and lon:
                    try:
                        seen_for_map.append({
                            'id': id_display,
                            'name': name,
                            'lat': float(lat),
                            'lon': float(lon),
                            'lastSeen': last_seen_str,
                            'status': status
                        })
                    except:
                        pass

            except Exception as e:
                print(f"⚠️ Node processing error: {e}")

        total = online_count + recent_count + offline_count
        status_text = (
            f'🟢 Connected — Total: {total} '
            f'(🟢 {online_count} | 🟠 {recent_count} | ⚫ {offline_count})'
        )

        if self.worker and hasattr(self.worker, '_send_queue'):
            queue_size = self.worker._send_queue.qsize()
            if queue_size > 0:
                status_text += f' | 📬 Queue: {queue_size}'

        self.status_label.setText(status_text)
        self.nodes_view.setPlainText(
            '\n'.join(text_lines) if text_lines else '<no nodes>'
        )

        idx = -1
        for i in range(self.dest_combo.count()):
            item_text = self.dest_combo.itemText(i)
            item_name = (item_text.split('(')[0].strip()
                         if '(' in item_text else item_text)
            current_name = (current_dest.split('(')[0].strip()
                            if '(' in current_dest else current_dest)
            if item_name == current_name:
                idx = i
                break

        self.dest_combo.setCurrentIndex(idx if idx >= 0 else 0)
        self.dest_combo.blockSignals(False)

        try:
            js = f'updateNodes({json.dumps(seen_for_map)})'
            self.web.page().runJavaScript(js)
        except Exception as e:
            print(f'⚠️ Map update error: {e}')

    def clear_history(self):
        """Briše sve poruke iz memorije i datoteke"""
        reply = QMessageBox.question(
            self,
            'Delete history',
            'Delete all messeage?',
            QMessageBox.Yes | QMessageBox.No,
            QMessageBox.No
        )

        if reply == QMessageBox.Yes:
            self.messages = []
            self.unread_count = 0
            self.last_read_index = 0
            self.chat_view.clear()
            self.update_unread_badge()

            try:
                if os.path.exists(MESSAGES_FILE):
                    os.remove(MESSAGES_FILE)
                print("✅ History deleted")
            except Exception as e:
                print(f"❌ Delete error: {e}")

    def on_message(self, msg):
        try:
            sender_id = msg.get('from')
            dest_id = msg.get('to')
            ch_idx = msg.get('channel', 0)
            text = msg.get('text') or msg.get('decoded', {}).get('text')

            if not text:
                return


            def get_name(node_id):
                if not node_id:
                    return "Unknown"


                if node_id in self.node_id_map:
                    return self.node_id_map[node_id]


                if node_id in self.nodes:
                    ndata = self.nodes[node_id]
                    user = ndata.get('user', {})
                    name = (user.get('longName') or
                            user.get('shortName') or None)
                    if name:
                        return str(name)


                for nid, ndata in self.nodes.items():
                    if ndata.get('num') == node_id:
                        user = ndata.get('user', {})
                        name = (user.get('longName') or
                                user.get('shortName') or None)
                        if name:
                            return str(name)

                if isinstance(node_id, int):
                    return f"!{node_id:08x}"
                return str(node_id)

            sender_name = get_name(sender_id)

            # Timestamp
            ts_str = time.strftime('%d-%m-%y %H:%M')

            if not dest_id or dest_id == BROADCAST_NUM:
                line = f"[{ts_str}] [All] {sender_name}: {text}"
            else:
                dest_name = get_name(dest_id)
                line = f"[{ts_str}] [Private] {sender_name} → {dest_name}: {text}"

            msg_struct = {
                "ts": time.time(),
                "from": sender_id,
                "to": dest_id,
                "channel": ch_idx,
                "text": text,
                "line": line
            }

            self.append_message(msg_struct)

            if self.tabs.currentIndex() != 1:
                self.unread_count += 1
                self.update_unread_badge()

            try:
                self.msg_sound.play()
            except:
                pass

        except Exception as e:
            print(f"❌ on_message error: {e}")

    def should_show_message(self, m):
        if not isinstance(m, dict):
            return True

        current_dest = self.dest_combo.currentText()
        if current_dest == 'All':
            return True

        dest_node_id = self.dest_combo.currentData()
        if dest_node_id:
            msg_from = m.get("from")
            msg_to = m.get("to")
            if msg_from == dest_node_id or msg_to == dest_node_id:
                return True

        return False

    def refresh_chat_view(self):
        self.chat_view.clear()
        for m in self.messages:
            if self.should_show_message(m):
                line = m.get("line") or m.get("text") or str(m)
                self.chat_view.append(line)

    def send_message(self, response_text=None):
        """Šalje poruku sa quote reply podrškom"""
        txt = response_text if response_text else self.chat_input.get_input()
        if not txt:
            return

        dest_name = self.dest_combo.currentText()
        dest_name_clean = (dest_name.split('(')[0].strip()
                           if '(' in dest_name else dest_name)
        dest_id = self.dest_combo.currentData()
        ch_index = self.channel_combo.currentData() or 0

        # Timestamp
        ts_str = time.strftime('%d-%m-%y %H:%M')


        final_text = txt
        display_line = f'[{ts_str}] You → {dest_name_clean}: {txt} ✅'

        if (self.chat_input.quote_box.isVisible() and
                self.chat_input.quote_label.text()):

            quote_html = self.chat_input.quote_label.text()
            clean_quote = re.sub(r'<[^>]+>', '', quote_html).strip()
            clean_quote = clean_quote.replace('↩️ ', '').strip()

            # Format poruke sa quote
            final_text = f">> {clean_quote}\n{txt}"

            # Prikaz u chatu sa vizualnim quote
            display_line = (
                f'┌─ {clean_quote}\n'
                f'└─ [{ts_str}] You → {dest_name_clean}: {txt} ✅'
            )

        print(f"🚀 Sending: dest={dest_name_clean} "
              f"(ID={dest_id}), channel={ch_index}")

        try:
            self.worker.send_text(final_text, dest=dest_id, channel=ch_index)

            self.append_message({
                "ts": time.time(),
                "from": "You",
                "to": dest_id,
                "channel": ch_index,
                "text": final_text,
                "line": display_line
            })

        except Exception as e:
            print(f"❌ Send failed: {e}")
            self.append_message({
                "ts": time.time(),
                "from": "System",
                "to": None,
                "channel": None,
                "text": str(e),
                "line": f"[Error] {e}"
            })

        self.chat_input.clear_quote()
        self.chat_input.input_line.clear()

    def append_message(self, m):
        try:
            self.messages.append(m)

            with open(MESSAGES_FILE, 'w', encoding='utf-8') as f:
                json.dump(
                    self.messages[-2000:], f,
                    indent=2, ensure_ascii=False
                )

            if self.should_show_message(m):
                line = m.get("line") or m.get("text") or str(m)
                self.chat_view.append(line)

        except Exception as e:
            print(f"❌ append_message error: {e}")

    def on_tab_changed(self, index):
        if index == 1:  # Chat tab
            self.mark_all_read()
            self.chat_input.clear_quote()

    def closeEvent(self, event):
        try:
            self.stop_connection()
        except:
            pass
        super().closeEvent(event)


if __name__ == '__main__':
    app = QApplication(sys.argv)

    if SerialInterface is None:
        msg = QMessageBox()
        msg.setIcon(QMessageBox.Critical)
        msg.setWindowTitle('Meshtastic Client - Error')
        msg.setText('Meshtastic Python library not installed!')
        msg.setInformativeText(
            'Run in terminal:\n\n'
            'pip install --upgrade meshtastic\n'
            'pip install pypubsub\n\n'
            'Restart app.'
        )
        msg.exec_()
        sys.exit(1)

    win = MeshtasticClient()
    win.show()
    sys.exit(app.exec_())