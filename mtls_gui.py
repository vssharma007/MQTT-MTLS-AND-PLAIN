import sys
import ssl
import uuid
import datetime
from PyQt6.QtCore import Qt, pyqtSignal, QObject
from PyQt6.QtGui import QColor, QFont
from PyQt6.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QGridLayout, QLabel, QLineEdit, QPushButton, QTextEdit, QComboBox,
    QGroupBox, QSpinBox, QListWidget, QListWidgetItem, QMessageBox,
    QSplitter, QStatusBar, QCheckBox, QFileDialog
)

import paho.mqtt.client as mqtt


# ----------------------------------------------------------------------
# A small QObject bridge so MQTT's background-thread callbacks can safely
# emit Qt signals, which are then handled on the GUI thread.
# ----------------------------------------------------------------------
class MqttBridge(QObject):
    connected = pyqtSignal(bool, str)          # success, message
    disconnected = pyqtSignal(str)             # reason
    message_received = pyqtSignal(str, str, int)   # topic, payload, qos
    log_event = pyqtSignal(str, str)           # kind ("info"/"error"), text


class MqttClientWrapper:
    """Wraps paho-mqtt client and forwards events through MqttBridge signals."""

    def __init__(self, bridge: MqttBridge):
        self.bridge = bridge
        self.client: mqtt.Client | None = None
        self.subscriptions: set[str] = set()
        self.connected = False

    def build_client(self, client_id: str):
        self.client = mqtt.Client(
            client_id=client_id,
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        )
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

    def connect(self, host: str, port: int, username: str, password: str, client_id: str,
                use_tls: bool = False, ca_certs: str = "", certfile: str = "",
                keyfile: str = "", insecure: bool = False):
        self.build_client(client_id)
        if username:
            self.client.username_pw_set(username, password or None)

        if use_tls:
            try:
                self.client.tls_set(
                    ca_certs=ca_certs or None,      # None -> use system default CA store
                    certfile=certfile or None,       # for client-certificate auth (mutual TLS)
                    keyfile=keyfile or None,
                    cert_reqs=ssl.CERT_NONE if insecure else ssl.CERT_REQUIRED,
                    tls_version=ssl.PROTOCOL_TLS_CLIENT,
                )
                if insecure:
                    # Skips hostname verification too - only for self-signed/test certs.
                    self.client.tls_insecure_set(True)
                self.bridge.log_event.emit("info", "TLS configured for this connection.")
            except Exception as exc:
                self.bridge.connected.emit(False, f"TLS setup failed: {exc}")
                return

        try:
            self.client.connect_async(host, port, keepalive=60)
            self.client.loop_start()
        except Exception as exc:
            self.bridge.connected.emit(False, str(exc))

    def disconnect(self):
        if self.client:
            self.client.loop_stop()
            self.client.disconnect()

    def publish(self, topic: str, payload: str, qos: int, retain: bool):
        if not self.client or not self.connected:
            self.bridge.log_event.emit("error", "Cannot publish: not connected.")
            return
        result = self.client.publish(topic, payload, qos=qos, retain=retain)
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            self.bridge.log_event.emit("pub", f"[PUBLISH] topic='{topic}' qos={qos} payload='{payload}'")
        else:
            self.bridge.log_event.emit("error", f"Publish failed (rc={result.rc}) for topic '{topic}'")

    def subscribe(self, topic: str, qos: int):
        if not self.client or not self.connected:
            self.bridge.log_event.emit("error", "Cannot subscribe: not connected.")
            return
        result, _ = self.client.subscribe(topic, qos=qos)
        if result == mqtt.MQTT_ERR_SUCCESS:
            self.subscriptions.add(topic)
            self.bridge.log_event.emit("info", f"[SUBSCRIBE] topic='{topic}' qos={qos}")
        else:
            self.bridge.log_event.emit("error", f"Subscribe failed (rc={result}) for topic '{topic}'")

    def unsubscribe(self, topic: str):
        if not self.client or not self.connected:
            return
        self.client.unsubscribe(topic)
        self.subscriptions.discard(topic)
        self.bridge.log_event.emit("info", f"[UNSUBSCRIBE] topic='{topic}'")

    # -------------------- paho callbacks (run on network thread) --------------------
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            self.connected = True
            self.bridge.connected.emit(True, "Connected successfully.")
        else:
            self.connected = False
            self.bridge.connected.emit(False, f"Connection failed: {reason_code}")

    def _on_disconnect(self, client, userdata, flags, reason_code, properties=None):
        self.connected = False
        self.bridge.disconnected.emit(str(reason_code))

    def _on_message(self, client, userdata, msg):
        payload = msg.payload.decode("utf-8", errors="replace")
        self.bridge.message_received.emit(msg.topic, payload, msg.qos)


class MqttGuiWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("MQTT Publish / Subscribe Client")
        self.resize(950, 650)

        self.bridge = MqttBridge()
        self.mqtt = MqttClientWrapper(self.bridge)

        self._build_ui()
        self._wire_signals()

    # ------------------------------------------------------------------ UI
    def _build_ui(self):
        central = QWidget()
        self.setCentralWidget(central)
        root = QVBoxLayout(central)

        # ---- Connection group ----
        conn_group = QGroupBox("Broker Connection")
        conn_layout = QGridLayout(conn_group)

        self.host_input = QLineEdit("broker.hivemq.com")
        self.port_input = QSpinBox()
        self.port_input.setRange(1, 65535)
        self.port_input.setValue(1883)
        self.client_id_input = QLineEdit(f"pyqt6-client-{uuid.uuid4().hex[:8]}")
        self.username_input = QLineEdit()
        self.password_input = QLineEdit()
        self.password_input.setEchoMode(QLineEdit.EchoMode.Password)

        conn_layout.addWidget(QLabel("Host:"), 0, 0)
        conn_layout.addWidget(self.host_input, 0, 1)
        conn_layout.addWidget(QLabel("Port:"), 0, 2)
        conn_layout.addWidget(self.port_input, 0, 3)
        conn_layout.addWidget(QLabel("Client ID:"), 1, 0)
        conn_layout.addWidget(self.client_id_input, 1, 1)
        conn_layout.addWidget(QLabel("Username:"), 1, 2)
        conn_layout.addWidget(self.username_input, 1, 3)
        conn_layout.addWidget(QLabel("Password:"), 2, 0)
        conn_layout.addWidget(self.password_input, 2, 1)

        self.connect_btn = QPushButton("Connect")
        self.disconnect_btn = QPushButton("Disconnect")
        self.disconnect_btn.setEnabled(False)
        conn_layout.addWidget(self.connect_btn, 2, 2)
        conn_layout.addWidget(self.disconnect_btn, 2, 3)

        # ---- TLS sub-section ----
        self.tls_checkbox = QCheckBox("Use TLS/SSL (secure connection)")
        conn_layout.addWidget(self.tls_checkbox, 3, 0, 1, 4)

        self.ca_cert_input = QLineEdit()
        self.ca_cert_input.setPlaceholderText("Leave blank to use system default CA store")
        self.ca_cert_browse_btn = QPushButton("Browse...")
        conn_layout.addWidget(QLabel("CA Certificate:"), 4, 0)
        conn_layout.addWidget(self.ca_cert_input, 4, 1, 1, 2)
        conn_layout.addWidget(self.ca_cert_browse_btn, 4, 3)

        self.client_cert_input = QLineEdit()
        self.client_cert_input.setPlaceholderText("Optional - for mutual TLS (client cert auth)")
        self.client_cert_browse_btn = QPushButton("Browse...")
        conn_layout.addWidget(QLabel("Client Cert:"), 5, 0)
        conn_layout.addWidget(self.client_cert_input, 5, 1, 1, 2)
        conn_layout.addWidget(self.client_cert_browse_btn, 5, 3)

        self.client_key_input = QLineEdit()
        self.client_key_input.setPlaceholderText("Optional - private key matching client cert")
        self.client_key_browse_btn = QPushButton("Browse...")
        conn_layout.addWidget(QLabel("Client Key:"), 6, 0)
        conn_layout.addWidget(self.client_key_input, 6, 1, 1, 2)
        conn_layout.addWidget(self.client_key_browse_btn, 6, 3)

        self.tls_insecure_checkbox = QCheckBox(
            "Allow self-signed / skip certificate verification (insecure - testing only)"
        )
        conn_layout.addWidget(self.tls_insecure_checkbox, 7, 0, 1, 4)

        # TLS fields start disabled until the checkbox is ticked.
        self._set_tls_fields_enabled(False)
        self.tls_checkbox.toggled.connect(self._set_tls_fields_enabled)
        self.tls_checkbox.toggled.connect(self._auto_toggle_tls_port)

        root.addWidget(conn_group)

        # ---- Publish / Subscribe side-by-side ----
        pubsub_layout = QHBoxLayout()

        # Publish group
        pub_group = QGroupBox("Publish")
        pub_layout = QGridLayout(pub_group)
        self.pub_topic_input = QLineEdit("test/topic")
        self.pub_message_input = QLineEdit("Hello MQTT!")
        self.pub_qos_combo = QComboBox()
        self.pub_qos_combo.addItems(["0", "1", "2"])
        self.pub_retain_combo = QComboBox()
        self.pub_retain_combo.addItems(["No", "Yes"])
        self.publish_btn = QPushButton("Publish")
        self.publish_btn.setEnabled(False)

        pub_layout.addWidget(QLabel("Topic:"), 0, 0)
        pub_layout.addWidget(self.pub_topic_input, 0, 1, 1, 3)
        pub_layout.addWidget(QLabel("Message:"), 1, 0)
        pub_layout.addWidget(self.pub_message_input, 1, 1, 1, 3)
        pub_layout.addWidget(QLabel("QoS:"), 2, 0)
        pub_layout.addWidget(self.pub_qos_combo, 2, 1)
        pub_layout.addWidget(QLabel("Retain:"), 2, 2)
        pub_layout.addWidget(self.pub_retain_combo, 2, 3)
        pub_layout.addWidget(self.publish_btn, 3, 0, 1, 4)

        # Subscribe group
        sub_group = QGroupBox("Subscribe")
        sub_layout = QGridLayout(sub_group)
        self.sub_topic_input = QLineEdit("test/topic")
        self.sub_qos_combo = QComboBox()
        self.sub_qos_combo.addItems(["0", "1", "2"])
        self.subscribe_btn = QPushButton("Subscribe")
        self.subscribe_btn.setEnabled(False)
        self.unsubscribe_btn = QPushButton("Unsubscribe")
        self.unsubscribe_btn.setEnabled(False)
        self.sub_list = QListWidget()

        sub_layout.addWidget(QLabel("Topic:"), 0, 0)
        sub_layout.addWidget(self.sub_topic_input, 0, 1, 1, 2)
        sub_layout.addWidget(QLabel("QoS:"), 1, 0)
        sub_layout.addWidget(self.sub_qos_combo, 1, 1)
        sub_layout.addWidget(self.subscribe_btn, 2, 0)
        sub_layout.addWidget(self.unsubscribe_btn, 2, 1)
        sub_layout.addWidget(QLabel("Active subscriptions:"), 3, 0, 1, 2)
        sub_layout.addWidget(self.sub_list, 4, 0, 1, 3)

        pubsub_layout.addWidget(pub_group)
        pubsub_layout.addWidget(sub_group)
        root.addLayout(pubsub_layout)

        # ---- Live log / data transmission view ----
        log_group = QGroupBox("Data Transmission Log")
        log_layout = QVBoxLayout(log_group)

        log_toolbar = QHBoxLayout()
        self.clear_log_btn = QPushButton("Clear Log")
        log_toolbar.addWidget(self.clear_log_btn)
        log_toolbar.addStretch()
        log_layout.addLayout(log_toolbar)

        self.log_view = QTextEdit()
        self.log_view.setReadOnly(True)
        self.log_view.setFont(QFont("Consolas", 10))
        log_layout.addWidget(self.log_view)

        root.addWidget(log_group, stretch=1)

        self.status = QStatusBar()
        self.setStatusBar(self.status)
        self.status.showMessage("Disconnected")

    def _wire_signals(self):
        self.connect_btn.clicked.connect(self.handle_connect)
        self.disconnect_btn.clicked.connect(self.handle_disconnect)
        self.publish_btn.clicked.connect(self.handle_publish)
        self.subscribe_btn.clicked.connect(self.handle_subscribe)
        self.unsubscribe_btn.clicked.connect(self.handle_unsubscribe)
        self.clear_log_btn.clicked.connect(self.log_view.clear)

        self.ca_cert_browse_btn.clicked.connect(lambda: self._browse_file(self.ca_cert_input))
        self.client_cert_browse_btn.clicked.connect(lambda: self._browse_file(self.client_cert_input))
        self.client_key_browse_btn.clicked.connect(lambda: self._browse_file(self.client_key_input))

        self.bridge.connected.connect(self.on_connected)
        self.bridge.disconnected.connect(self.on_disconnected)
        self.bridge.message_received.connect(self.on_message_received)
        self.bridge.log_event.connect(self.append_log)

    # ------------------------------------------------------------ TLS helpers
    def _set_tls_fields_enabled(self, enabled: bool):
        for widget in (
            self.ca_cert_input, self.ca_cert_browse_btn,
            self.client_cert_input, self.client_cert_browse_btn,
            self.client_key_input, self.client_key_browse_btn,
            self.tls_insecure_checkbox,
        ):
            widget.setEnabled(enabled)

    def _auto_toggle_tls_port(self, checked: bool):
        # Nudge the port to the conventional TLS port only if the user hasn't
        # already customized it away from the two well-known defaults.
        current = self.port_input.value()
        if checked and current == 1883:
            self.port_input.setValue(8883)
        elif not checked and current == 8883:
            self.port_input.setValue(1883)

    def _browse_file(self, target_input: QLineEdit):
        path, _ = QFileDialog.getOpenFileName(self, "Select certificate/key file")
        if path:
            target_input.setText(path)

    # ------------------------------------------------------------ actions
    def handle_connect(self):
        host = self.host_input.text().strip()
        port = self.port_input.value()
        client_id = self.client_id_input.text().strip() or f"pyqt6-client-{uuid.uuid4().hex[:8]}"
        username = self.username_input.text().strip()
        password = self.password_input.text()

        use_tls = self.tls_checkbox.isChecked()
        ca_certs = self.ca_cert_input.text().strip()
        certfile = self.client_cert_input.text().strip()
        keyfile = self.client_key_input.text().strip()
        insecure = self.tls_insecure_checkbox.isChecked()

        if not host:
            QMessageBox.warning(self, "Missing host", "Please enter a broker host.")
            return

        if (certfile and not keyfile) or (keyfile and not certfile):
            QMessageBox.warning(
                self, "Incomplete client certificate",
                "For mutual TLS, both Client Cert and Client Key must be provided together."
            )
            return

        self.append_log("info", f"Connecting to {host}:{port} {'(TLS)' if use_tls else ''} ...")
        self.connect_btn.setEnabled(False)
        self.mqtt.connect(
            host, port, username, password, client_id,
            use_tls=use_tls, ca_certs=ca_certs, certfile=certfile,
            keyfile=keyfile, insecure=insecure,
        )

    def handle_disconnect(self):
        self.mqtt.disconnect()

    def handle_publish(self):
        topic = self.pub_topic_input.text().strip()
        message = self.pub_message_input.text()
        qos = int(self.pub_qos_combo.currentText())
        retain = self.pub_retain_combo.currentText() == "Yes"

        if not topic:
            QMessageBox.warning(self, "Missing topic", "Please enter a topic to publish to.")
            return

        self.mqtt.publish(topic, message, qos, retain)

    def handle_subscribe(self):
        topic = self.sub_topic_input.text().strip()
        qos = int(self.sub_qos_combo.currentText())

        if not topic:
            QMessageBox.warning(self, "Missing topic", "Please enter a topic to subscribe to.")
            return
        if topic in self.mqtt.subscriptions:
            QMessageBox.information(self, "Already subscribed", f"Already subscribed to '{topic}'.")
            return

        self.mqtt.subscribe(topic, qos)
        self.sub_list.addItem(QListWidgetItem(topic))

    def handle_unsubscribe(self):
        selected = self.sub_list.currentItem()
        if not selected:
            QMessageBox.information(self, "No selection", "Select a subscription to remove.")
            return
        topic = selected.text()
        self.mqtt.unsubscribe(topic)
        self.sub_list.takeItem(self.sub_list.row(selected))

    # ------------------------------------------------------------ signal handlers
    def on_connected(self, success: bool, message: str):
        self.connect_btn.setEnabled(not success)
        self.disconnect_btn.setEnabled(success)
        self.publish_btn.setEnabled(success)
        self.subscribe_btn.setEnabled(success)
        self.unsubscribe_btn.setEnabled(success)
        self.status.showMessage("Connected" if success else "Connection failed")
        self.append_log("info" if success else "error", message)

        # Re-subscribe to any topics that were active before a reconnect
        if success:
            for topic in list(self.mqtt.subscriptions):
                self.mqtt.client.subscribe(topic)

    def on_disconnected(self, reason: str):
        self.connect_btn.setEnabled(True)
        self.disconnect_btn.setEnabled(False)
        self.publish_btn.setEnabled(False)
        self.subscribe_btn.setEnabled(False)
        self.unsubscribe_btn.setEnabled(False)
        self.status.showMessage("Disconnected")
        self.append_log("info", f"Disconnected (reason={reason})")

    def on_message_received(self, topic: str, payload: str, qos: int):
        self.append_log("sub", f"[RECEIVED]  topic='{topic}' qos={qos} payload='{payload}'")

    def append_log(self, kind: str, text: str):
        timestamp = datetime.datetime.now().strftime("%H:%M:%S")
        color = {
            "info": "#5b8def",
            "error": "#e05c5c",
            "pub": "#2e9e5b",
            "sub": "#c98a2b",
        }.get(kind, "#333333")

        self.log_view.append(
            f'<span style="color:{color};">[{timestamp}] {text}</span>'
        )

    def closeEvent(self, event):
        try:
            self.mqtt.disconnect()
        except Exception:
            pass
        event.accept()


def main():
    app = QApplication(sys.argv)
    window = MqttGuiWindow()
    window.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()