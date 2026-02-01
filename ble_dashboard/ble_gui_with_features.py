"""
ble_gui_with_features.py

Extended Flask + Socket.IO GUI for BLE simulator with:
 - Geographic map showing node placement (Leaflet)
 - Topic publish rates (msgs/sec by topic) — heatmap-like bar chart
 - Broker abstraction with failover + queue depth sparkline + reconnect wave visualization + duplicate suppression
 - Per-client state (sleep / awake / connected)
 - Standard run controls (start/pause/step)
 - Panels: delivery ratio, end-to-end latency, duplicates, energy
 - Export CSV of packet logs & stats

NOTE: Put this file in the same directory as ble_sim.py.
"""
import time
import threading
import json
import csv
import io
import random
from collections import deque, defaultdict
from flask import Flask, render_template_string, send_file, Response
from flask_socketio import SocketIO, emit
import logging

# Important: this GUI expects ble_sim to provide BLESimulator, BLECentral, BLEPeripheral, BLEState classes.
import ble_sim

app = Flask(__name__)
app.config['SECRET_KEY'] = 'ble-gui-secret'
socketio = SocketIO(app, async_mode='eventlet')

# Logging -> push to UI
LOG_BUFFER = []
LOG_BUFFER_MAX = 1000
logger = logging.getLogger()
logger.setLevel(logging.INFO)

class WebUILogHandler(logging.Handler):
    def emit(self, record):
        msg = self.format(record)
        entry = {'ts': time.time(), 'msg': msg}
        LOG_BUFFER.append(entry)
        if len(LOG_BUFFER) > LOG_BUFFER_MAX:
            LOG_BUFFER.pop(0)
        try:
            socketio.emit('log_entry', entry)
        except Exception:
            pass

webui_handler = WebUILogHandler()
webui_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s: %(message)s'))
logger.addHandler(webui_handler)


# Start the simulator
SIM = ble_sim.BLESimulator()

# Create two example devices if none exist
central = ble_sim.BLECentral("C1:23:45:67:89:AB")
peripheral = ble_sim.BLEPeripheral("P1:23:45:67:89:AB")
# Optionally assign geographic coords on the device if not present (lat, lon)
def ensure_geo(dev, lat_base=37.7749, lon_base=-122.4194):
    if not hasattr(dev, 'lat') or not hasattr(dev, 'lon'):
        # Small jitter around a base coord
        dev.lat = lat_base + (random.random()-0.5)*0.02
        dev.lon = lon_base + (random.random()-0.5)*0.02

ensure_geo(central)
ensure_geo(peripheral)

SIM.add_device(central)
SIM.add_device(peripheral)
SIM.start_simulation()

# ----- GUI-side instrumentation and broker model -----
PACKET_ID_COUNTER = 0
PACKET_LOG = []  # entries: dict with id, topic, src, dst, send_ts, deliver_ts, broker, duplicate, size, latency
PACKET_LOG_MAX = 20000

# per-topic rolling counts for msgs/sec (sliding window)
TOPIC_WINDOW_SEC = 10
topic_events = defaultdict(deque)  # topic -> deque of timestamps

# per-device power state maintained by GUI if ble_sim lacks it
CLIENT_POWER_STATE = {}  # addr -> 'awake'|'sleep'

# broker abstraction: two brokers A/B, one active
class Broker:
    def __init__(self, name, per_forward_latency_ms=20):
        self.name = name
        self.queues = defaultdict(deque)  # dst_addr -> deque of packet dicts
        self.lock = threading.Lock()
        self.active = True
        self.per_forward_latency_ms = per_forward_latency_ms
        # dedupe store: packet_id -> True (recently forwarded)
        self.dedup = {}
        self.dedup_ttl = 30.0  # seconds

    def enqueue(self, packet):
        with self.lock:
            self.queues[packet['dst']].append(packet)

    def queue_depth(self, addr=None):
        with self.lock:
            if addr:
                return len(self.queues.get(addr, []))
            return sum(len(q) for q in self.queues.values())

    def forward_loop(self):
        """Continuously forward packets from queues when active. Runs in background thread."""
        while True:
            if not self.active:
                time.sleep(0.05)
                # cleanup dedup entries older than ttl
                self._cleanup_dedup()
                continue
            # Simple round-robin dequeue across non-empty queues
            with self.lock:
                targets = [k for k, q in self.queues.items() if q]
            if not targets:
                time.sleep(0.02)
                self._cleanup_dedup()
                continue
            for dst in targets:
                with self.lock:
                    if not self.queues[dst]:
                        continue
                    pkt = self.queues[dst].popleft()
                # dedupe: avoid forwarding the same packet_id more than once
                pid = pkt['id']
                now = time.time()
                if pid in self.dedup:
                    # Already forwarded very recently -> mark duplicate suppressed
                    pkt['suppressed'] = True
                    pkt['suppressed_ts'] = now
                    # record suppression in PACKET_LOG
                    log_packet_delivery(pkt, delivered=False, suppressed=True, broker=self.name)
                    # continue without delivering
                else:
                    # simulate broker forwarding latency
                    time.sleep(self.per_forward_latency_ms / 1000.0)
                    pkt['broker_forward_ts'] = time.time()
                    self.dedup[pid] = time.time()
                    log_packet_delivery(pkt, delivered=True, broker=self.name)
            self._cleanup_dedup()

    def _cleanup_dedup(self):
        now = time.time()
        to_del = [k for k, t in self.dedup.items() if now - t > self.dedup_ttl]
        for k in to_del:
            del self.dedup[k]

# Two brokers
BROKER_A = Broker('A', per_forward_latency_ms=20)
BROKER_B = Broker('B', per_forward_latency_ms=60)
ACTIVE_BROKER = BROKER_A  # start with A
BROKERS = {'A': BROKER_A, 'B': BROKER_B}

# start broker forward loops
for b in BROKERS.values():
    t = threading.Thread(target=b.forward_loop, daemon=True)
    t.start()


def log_message(msg):
    logger.info(msg)


def log_packet_send(pkt):
    """Record packet send event (when device.send_data is called)"""
    global PACKET_LOG, PACKET_ID_COUNTER
    PACKET_ID_COUNTER += 1
    pid = PACKET_ID_COUNTER
    pkt_entry = {
        'id': pid,
        'topic': pkt.get('topic', 'default'),
        'src': pkt['src'],
        'dst': pkt['dst'],
        'size': len(pkt.get('payload', b'')) if isinstance(pkt.get('payload', b''), (bytes, bytearray)) else pkt.get('size', 0),
        'send_ts': time.time(),
        'broker': None,
        'delivered': False,
        'suppressed': False,
        'deliver_ts': None,
        'latency_ms': None
    }
    PACKET_LOG.append(pkt_entry)
    if len(PACKET_LOG) > PACKET_LOG_MAX:
        PACKET_LOG.pop(0)
    # update topic events
    topic = pkt_entry['topic']
    topic_events[topic].append(pkt_entry['send_ts'])
    # trim topic events
    cutoff = time.time() - TOPIC_WINDOW_SEC
    while topic_events[topic] and topic_events[topic][0] < cutoff:
        topic_events[topic].popleft()
    return pid

def log_packet_delivery(pkt_record, delivered=False, suppressed=False, broker=None):
    """Called by broker when it forwards or suppresses a packet.
       pkt_record may be the minimal dict with id etc, or the original entry if available."""
    pid = pkt_record['id']
    now = time.time()
    # find PACKET_LOG entry by id
    for e in reversed(PACKET_LOG):
        if e['id'] == pid:
            if delivered:
                e['delivered'] = True
                e['deliver_ts'] = now
                e['broker'] = broker
                e['latency_ms'] = (e['deliver_ts'] - e['send_ts']) * 1000.0
            if suppressed:
                e['suppressed'] = True
                e['broker'] = broker
            return
    # if not found, add new entry
    entry = {
        'id': pid,
        'topic': pkt_record.get('topic', 'default'),
        'src': pkt_record.get('src'),
        'dst': pkt_record.get('dst'),
        'size': len(pkt_record.get('payload', b'')) if isinstance(pkt_record.get('payload', b''), (bytes, bytearray)) else pkt_record.get('size', 0),
        'send_ts': pkt_record.get('send_ts', now),
        'delivered': delivered,
        'suppressed': suppressed,
        'broker': broker,
        'deliver_ts': now if delivered else None,
        'latency_ms': (now - pkt_record.get('send_ts', now)) * 1000.0 if delivered else None
    }
    PACKET_LOG.append(entry)


# Monkeypatch device send_data to route through GUI broker & logging
def wrap_device_send(dev):
    # store original if exists
    orig_send = getattr(dev, 'send_data', None)
    if getattr(dev, '_gui_wrapped_send', False):
        return  # already wrapped
    def wrapped_send(payload, dst_addr, topic='default', **kwargs):
        # create minimal packet record
        pkt = {'payload': payload, 'src': getattr(dev, 'address', getattr(dev, 'addr', None)), 'dst': dst_addr, 'topic': topic}
        pid = log_packet_send(pkt)
        pkt['id'] = pid
        # enqueue into active broker abstraction so UI can model broker behavior
        ACTIVE_BROKER.enqueue(pkt)
        # call original send to keep simulator behavior (if orig exists)
        try:
            if orig_send:
                # call original with same args if it accepts topic; otherwise pass payload, dst_addr
                try:
                    return orig_send(payload, dst_addr, topic=topic, **kwargs)
                except TypeError:
                    return orig_send(payload, dst_addr)
        except Exception as e:
            log_message(f"wrapped_send orig_send error: {e}")
    # attach and mark
    setattr(dev, 'send_data', wrapped_send)
    setattr(dev, '_gui_wrapped_send', True)

# Wrap existing devices
for dev in list(SIM.devices.values()):
    wrap_device_send(dev)

# ensure that new devices added later are wrapped
_original_add_device = getattr(SIM, 'add_device', None)
def add_device_and_wrap(dev):
    if _original_add_device:
        _original_add_device(dev)
    else:
        SIM.devices[dev.address] = dev
    ensure_geo(dev)
    wrap_device_send(dev)
    # initialize power state
    CLIENT_POWER_STATE[dev.address] = 'awake'
SIM.add_device = add_device_and_wrap

# small helper used in original script to quickly connect and send traffic
def quick_connect_and_traffic():
    try:
        peripheral.start_advertising()
        time.sleep(0.05)
        central.start_scanning()
        time.sleep(0.05)
        central.connect_to_device(peripheral.address)
        peripheral.accept_connection(central.address)
        for i in range(5):
            # send with topic 'demo'
            central.send_data(f"Message {i}".encode(), peripheral.address, topic='demo')
            time.sleep(0.05)
    except Exception as e:
        log_message(f"quick_connect error: {e}")

threading.Thread(target=quick_connect_and_traffic, daemon=True).start()

# ----- Stats gathering / UI snapshot building -----
def gather_sim_stats():
    """
    Returns structured snapshot used for UI:
    - devices: list with address, state, power_state, lat/lon, stats (sent/recv/retrans), pending_acks
    - edges: connected edges
    - broker info: queue depths, active broker name
    - topic rates: msgs/sec per topic (window)
    - global panels: delivery ratio, latency, duplicates, total energy
    """
    all_stats = getattr(SIM, 'get_all_stats', lambda: {})()
    devices = []
    total_sent = 0
    total_recv = 0
    total_retrans = 0
    total_energy = 0.0
    for addr, dev in SIM.devices.items():
        try:
            pending_acks = list(getattr(dev, 'pending_acks', {}).keys()) if hasattr(dev, 'pending_acks') else []
            connected_peer = getattr(dev, 'connected_peer', None)
            state = getattr(dev, 'state').value if getattr(dev, 'state', None) else 'unknown'
            phy = getattr(dev, 'phy_params', None)
            tx_q = getattr(dev, 'tx_queue', None)
            rx_q = getattr(dev, 'rx_queue', None)
            stats = all_stats.get(addr, {}) if isinstance(all_stats, dict) else {}
        except Exception:
            pending_acks = []
            connected_peer = None
            state = 'unknown'
            stats = {}
        # ensure power state
        pstate = CLIENT_POWER_STATE.get(addr, 'awake')
        # geo
        lat = getattr(SIM.devices[addr], 'lat', None)
        lon = getattr(SIM.devices[addr], 'lon', None)
        device_info = {
            'address': addr,
            'state': state,
            'connected_peer': connected_peer,
            'pending_acks': pending_acks,
            'stats': {
                'packets_sent': stats.get('packets_sent', 0),
                'packets_received': stats.get('packets_received', 0),
                'packets_retransmitted': stats.get('packets_retransmitted', 0)
            },
            'power_state': pstate,
            'lat': lat,
            'lon': lon
        }
        total_sent += device_info['stats']['packets_sent']
        total_recv += device_info['stats']['packets_received']
        total_retrans += device_info['stats']['packets_retransmitted']
        # energy: check dev.energy_tracker or stats; fallback to 0
        e = 0.0
        if hasattr(dev, 'energy_tracker'):
            try:
                e = getattr(dev, 'energy_tracker').total_energy_uj
            except Exception:
                e = 0.0
        else:
            e = stats.get('total_energy_uj', 0.0)
        total_energy += e
        devices.append(device_info)

    # edges (connected pairs)
    edges = []
    for d in devices:
        if d['connected_peer']:
            edges.append({'from': d['address'], 'to': d['connected_peer']})

    # broker summary
    brokers_summary = {}
    for name, b in BROKERS.items():
        brokers_summary[name] = {
            'queue_depth': b.queue_depth(),
            'per_dst_depth': {dst: len(q) for dst, q in b.queues.items()},
            'active': (b is ACTIVE_BROKER)
        }

    # topic rates (msgs/sec) approximate
    topic_rates = {}
    now = time.time()
    for topic, dq in topic_events.items():
        # keep only recent events
        while dq and dq[0] < now - TOPIC_WINDOW_SEC:
            dq.popleft()
        # rate = count / window
        topic_rates[topic] = len(dq) / float(TOPIC_WINDOW_SEC)

    # panels: delivery ratio, latency, duplicates
    total_attempts = len(PACKET_LOG)
    delivered = sum(1 for p in PACKET_LOG if p.get('delivered'))
    suppressed = sum(1 for p in PACKET_LOG if p.get('suppressed'))
    duplicates = sum(1 for p in PACKET_LOG if p.get('duplicate', False))
    avg_latency_ms = (sum(p['latency_ms'] for p in PACKET_LOG if p.get('latency_ms')) / (delivered or 1))

    panels = {
        'delivery_ratio': delivered / (total_attempts or 1),
        'total_attempts': total_attempts,
        'delivered': delivered,
        'suppressed': suppressed,
        'duplicates': duplicates,
        'avg_latency_ms': avg_latency_ms,
        'total_energy_uj': total_energy
    }

    return {
        'devices': devices,
        'edges': edges,
        'brokers': brokers_summary,
        'active_broker': 'A' if ACTIVE_BROKER is BROKER_A else 'B',
        'topic_rates': topic_rates,
        'panels': panels,
        'timestamp': time.time()
    }

# Background emitter
def stats_emitter():
    while True:
        snapshot = gather_sim_stats()
        socketio.emit('sim_snapshot', snapshot)
        time.sleep(0.5)
socketio.start_background_task(target=stats_emitter)

# ----- HTTP endpoints for exports -----
@app.route('/export/packets.csv')
def export_packets_csv():
    # stream PACKET_LOG as CSV
    si = io.StringIO()
    writer = csv.writer(si)
    header = ['id', 'topic', 'src', 'dst', 'send_ts', 'deliver_ts', 'latency_ms', 'delivered', 'suppressed', 'broker', 'size']
    writer.writerow(header)
    for p in PACKET_LOG:
        writer.writerow([
            p.get('id'),
            p.get('topic'),
            p.get('src'),
            p.get('dst'),
            p.get('send_ts'),
            p.get('deliver_ts'),
            p.get('latency_ms'),
            p.get('delivered'),
            p.get('suppressed'),
            p.get('broker'),
            p.get('size'),
        ])
    output = si.getvalue().encode()
    return Response(output, mimetype='text/csv', headers={"Content-disposition": "attachment; filename=packets.csv"})

@app.route('/export/stats.json')
def export_stats_json():
    snapshot = gather_sim_stats()
    return snapshot

# ----- Socket handlers for UI controls -----
@socketio.on('send_sample_packet')
def handle_send_sample():
    try:
        devices = list(SIM.devices.values())
        if len(devices) >= 2:
            src = devices[0]
            dst = devices[1]
            # send sample packet through existing (wrapped) send_data
            try:
                src.send_data(b'UI_SAMPLE', dst.address, topic='ui_sample')
                emit('log_entry', {'ts': time.time(), 'msg': f'UI: Sent sample packet from {src.address} to {dst.address}'}, broadcast=True)
            except Exception as e:
                emit('log_entry', {'ts': time.time(), 'msg': f'UI error sending sample: {e}'}, broadcast=True)
            # immediate snapshot
            snapshot = gather_sim_stats()
            socketio.emit('sim_snapshot', snapshot)
        else:
            emit('log_entry', {'ts': time.time(), 'msg': 'UI: Not enough devices in simulator'}, broadcast=True)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error send_sample: {e}'}, broadcast=True)

@socketio.on('reset_stats')
def handle_reset_stats():
    try:
        # clear PACKET_LOG and topic events
        PACKET_LOG.clear()
        topic_events.clear()
        for name, b in BROKERS.items():
            with b.lock:
                b.queues.clear()
                b.dedup.clear()
        # reset device stats if ble_sim supports it
        for dev in SIM.devices.values():
            if hasattr(dev, 'stats'):
                dev.stats = {k: 0 for k in dev.stats.keys()}
            if hasattr(dev, 'energy_tracker'):
                dev.energy_tracker = ble_sim.BLEEnergyTracker(getattr(dev, 'phy_params', None))
        emit('log_entry', {'ts': time.time(), 'msg': 'UI: Reset stats for all devices'}, broadcast=True)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error reset_stats: {e}'}, broadcast=True)

@socketio.on('toggle_broker')
def handle_toggle_broker(data):
    """Switch active broker A/B or simulate failover"""
    global ACTIVE_BROKER
    try:
        target = data.get('target')  # 'A' or 'B' or 'failover'
        if target == 'failover':
            # switch active broker to the other one
            ACTIVE_BROKER = BROKER_B if ACTIVE_BROKER is BROKER_A else BROKER_A
            emit('log_entry', {'ts': time.time(), 'msg': f'UI: Broker failover executed -> active broker {ACTIVE_BROKER.name}'}, broadcast=True)
            # visual reconnection wave: tell clients to animate reconnect
            socketio.emit('broker_failover', {'active': ACTIVE_BROKER.name})
        elif target in BROKERS:
            ACTIVE_BROKER = BROKERS[target]
            emit('log_entry', {'ts': time.time(), 'msg': f'UI: Switched active broker to {target}'}, broadcast=True)
            socketio.emit('broker_failover', {'active': ACTIVE_BROKER.name})
        else:
            emit('log_entry', {'ts': time.time(), 'msg': f'UI: Unknown broker target {target}'}, broadcast=True)
        # immediate snapshot
        snapshot = gather_sim_stats()
        socketio.emit('sim_snapshot', snapshot)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error toggle_broker: {e}'}, broadcast=True)

@socketio.on('set_client_power')
def handle_set_client_power(data):
    """Set a client's power state (sleep/awake)"""
    try:
        addr = data['addr']
        state = data['state']
        CLIENT_POWER_STATE[addr] = state
        emit('log_entry', {'ts': time.time(), 'msg': f'UI: Set power {addr} -> {state}'}, broadcast=True)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error set_client_power: {e}'}, broadcast=True)

@socketio.on('pause_simulation')
def handle_pause_simulation():
    try:
        # naive: stop brokers (not simulator threads)
        for b in BROKERS.values():
            b.active = False
        emit('log_entry', {'ts': time.time(), 'msg': 'UI: Paused brokers (simulation still running in ble_sim)'}, broadcast=True)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error pause_sim: {e}'}, broadcast=True)

@socketio.on('resume_simulation')
def handle_resume_simulation():
    try:
        for b in BROKERS.values():
            b.active = True
        emit('log_entry', {'ts': time.time(), 'msg': 'UI: Resumed brokers'}, broadcast=True)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error resume_sim: {e}'}, broadcast=True)

# ----- Index and front-end template -----
INDEX_HTML = """
<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <title>BLE Simulator GUI — Extended</title>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.7.2/socket.io.min.js"></script>
    <script src="https://unpkg.com/vis-network@9.1.2/standalone/umd/vis-network.min.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"/>
    <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
    <style>
      body { font-family: Arial, sans-serif; margin: 8px; background: #f7f9fc; color: #222; }
      #top { display:flex; gap:12px; }
      #map { width: 45%; height: 380px; border-radius:8px; background: white; padding:8px; box-shadow: 0 2px 6px rgba(0,0,0,0.08); }
      #graph { width: 30%; height: 380px; border-radius:8px; background: white; padding:8px; box-shadow: 0 2px 6px rgba(0,0,0,0.08); }
      #right { width: 22%; display:flex; flex-direction:column; gap:12px; }
      .card { background: white; padding:8px; border-radius:8px; box-shadow: 0 2px 6px rgba(0,0,0,0.06); }
      #device-list { max-height: 180px; overflow:auto; font-size:14px; }
      #log { max-height: 160px; overflow:auto; font-family: monospace; font-size:12px; background:#0b1220; color:#dfeffb; padding:8px; border-radius:6px; }
      canvas { width:100% !important; height:140px !important; }
      .small { font-size:12px; color:#666; }
      .btn { padding:6px 8px; border-radius:6px; margin-right:6px; cursor:pointer; border:1px solid #ccc; background:#fff; }
      .btn-danger { background:#ffecec; border-color:#ff9a9a; }
      .sparkline { height:40px; }
    </style>
  </head>
  <body>
    <h2>BLE Simulator — Extended GUI</h2>
    <div id="top">
      <div id="map" class="card">
        <h4>Geographic Node Map</h4>
        <div id="leafletmap" style="width:100%; height:300px;"></div>
      </div>
      <div id="graph" class="card">
        <h4>Network Graph</h4>
        <div id="network"></div>
      </div>
      <div id="right">
        <div class="card">
          <h4>Broker Controls</h4>
          <div>
            <button id="btn-failover" class="btn btn-danger">Failover Broker</button>
            <button id="btn-switch-a" class="btn">Use Broker A</button>
            <button id="btn-switch-b" class="btn">Use Broker B</button>
          </div>
          <div class="small" style="margin-top:6px">Active broker: <span id="active-broker">A</span></div>
          <div style="margin-top:6px">Queue depth: <span id="broker-queue-depth">0</span></div>
          <canvas id="brokerSpark" class="sparkline"></canvas>
        </div>

        <div class="card">
          <h4>Topic Rates (msgs/sec)</h4>
          <canvas id="topicChart"></canvas>
        </div>
      </div>
    </div>

    <div style="margin-top:12px; display:flex; gap:12px;">
      <div style="flex:1" class="card">
        <h4>Metrics Panels</h4>
        <div style="display:flex; gap:12px; align-items:center;">
          <div><b>Delivery Ratio</b><div id="panel-delivery">-</div></div>
          <div><b>Avg Latency (ms)</b><div id="panel-latency">-</div></div>
          <div><b>Duplicates</b><div id="panel-dups">-</div></div>
          <div><b>Energy (μJ)</b><div id="panel-energy">-</div></div>
        </div>

        <div style="margin-top:8px;">
          <h4>Device List</h4>
          <div id="device-list"></div>
        </div>
      </div>

      <div style="width:320px" class="card">
        <h4>Live Log & Controls</h4>
        <div id="log"></div>
        <div style="margin-top:8px;">
          <button id="btn-send-sample" class="btn">Send Sample Packet</button>
          <button id="btn-reset-stats" class="btn">Reset Stats</button>
          <button id="btn-pause" class="btn">Pause Brokers</button>
          <button id="btn-resume" class="btn">Resume Brokers</button>
          <a href="/export/packets.csv" class="btn" style="text-decoration:none;">Export Packets CSV</a>
          <a href="/export/stats.json" class="btn" style="text-decoration:none;">Export Snapshot (JSON)</a>
        </div>
      </div>
    </div>

    <script>
      const socket = io();

      // Leaflet map init
      const map = L.map('leafletmap', {zoomControl: true}).setView([37.7749, -122.4194], 13);
      L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', { attribution: '© OpenStreetMap contributors' }).addTo(map);
      const markers = {}; // addr -> marker

      // Vis network setup
      const nodes = new vis.DataSet([]);
      const edges = new vis.DataSet([]);
      const container = document.getElementById('network');
      const data = { nodes: nodes, edges: edges };
      const options = { physics: { stabilization: true }, layout: { improvedLayout: true } };
      const network = new vis.Network(container, data, options);

      // Charts
      const topicCtx = document.getElementById('topicChart').getContext('2d');
      const topicChart = new Chart(topicCtx, {
        type: 'bar',
        data: { labels: [], datasets: [{ label: 'msgs/sec', data: [] }]},
        options: { animation:false, responsive:true, maintainAspectRatio:false, scales:{ y:{ beginAtZero:true } } }
      });

      const brokerSparkCtx = document.getElementById('brokerSpark').getContext('2d');
      const brokerSpark = new Chart(brokerSparkCtx, {
        type: 'line',
        data: { labels: [], datasets: [{ label: 'broker_queue_depth', data:[], tension:0.3 }]},
        options: { animation:false, responsive:true, maintainAspectRatio:false, scales:{ x:{ display:false }, y:{ display:false } }, elements:{ point:{ radius:0 }} }
      });

      const historyLimit = 60;

      function pushSeries(chart, label, val) {
        const ts = new Date().toLocaleTimeString();
        chart.data.labels.push(ts);
        if (chart.data.labels.length > historyLimit) chart.data.labels.shift();
        chart.data.datasets[0].data.push(val);
        if (chart.data.datasets[0].data.length > historyLimit) chart.data.datasets[0].data.shift();
        chart.update('none');
      }

      function renderDeviceList(devices) {
        const el = document.getElementById('device-list');
        el.innerHTML = '';
        devices.forEach(d => {
          const div = document.createElement('div');
          div.style.padding = '6px 4px';
          div.style.borderBottom = '1px solid #eee';
          div.innerHTML = `<b>${d.address}</b> — <i>${d.state}</i><br/>
                           peer: ${d.connected_peer || '-'} | pending_acks: ${d.pending_acks.length}<br/>
                           sent: ${d.stats.packets_sent || 0} recv: ${d.stats.packets_received || 0} retrans: ${d.stats.packets_retransmitted || 0}<br/>
                           power: <select data-addr="${d.address}" class="power-select">
                             <option value="awake"${d.power_state==='awake'?' selected':''}>awake</option>
                             <option value="sleep"${d.power_state==='sleep'?' selected':''}>sleep</option>
                           </select>`;
          el.appendChild(div);
        });
        // hook power selects
        Array.from(document.getElementsByClassName('power-select')).forEach(s => {
          s.onchange = (ev) => {
            const addr = ev.target.dataset.addr;
            const st = ev.target.value;
            socket.emit('set_client_power', {addr: addr, state: st});
          };
        });
      }

      socket.on('sim_snapshot', (snapshot) => {
        // update map markers
        snapshot.devices.forEach(d => {
          if (d.lat && d.lon) {
            if (!markers[d.address]) {
              const m = L.circleMarker([d.lat, d.lon], {radius:8, color: d.power_state==='sleep' ? '#999' : '#3388ff'}).addTo(map);
              m.bindPopup(`<b>${d.address}</b><br/>${d.state}<br/>power:${d.power_state}`);
              markers[d.address] = m;
            } else {
              markers[d.address].setLatLng([d.lat, d.lon]);
              markers[d.address].setStyle({color: d.power_state==='sleep' ? '#999' : '#3388ff'});
              markers[d.address].setPopupContent(`<b>${d.address}</b><br/>${d.state}<br/>power:${d.power_state}`);
            }
          }
        });

        // vis nodes
        const existing = new Set(nodes.getIds());
        snapshot.devices.forEach(d => {
          if (!existing.has(d.address)) {
            nodes.add({ id: d.address, label: d.address, title: d.address });
          } else {
            nodes.update({ id: d.address, label: d.address });
          }
        });
        existing.forEach(id => {
          if (!snapshot.devices.find(d => d.address === id)) nodes.remove({ id });
        });

        // edges
        edges.clear();
        (snapshot.edges || []).forEach((e, i) => {
          edges.add({ id: i, from: e.from, to: e.to, arrows: 'to' });
        });

        // topic rates chart
        const topics = Object.keys(snapshot.topic_rates || {});
        const rates = topics.map(t => snapshot.topic_rates[t]);
        topicChart.data.labels = topics;
        topicChart.data.datasets[0].data = rates;
        topicChart.update('none');

        // broker spark
        const active = snapshot.active_broker || 'A';
        document.getElementById('active-broker').textContent = active;
        const qdepth = (snapshot.brokers && snapshot.brokers[active]) ? snapshot.brokers[active].queue_depth : 0;
        document.getElementById('broker-queue-depth').textContent = qdepth;
        pushSeries(brokerSpark, 'queue', qdepth);

        // panels
        document.getElementById('panel-delivery').textContent = (snapshot.panels.delivery_ratio||0).toFixed(3);
        document.getElementById('panel-latency').textContent = (snapshot.panels.avg_latency_ms||0).toFixed(1);
        document.getElementById('panel-dups').textContent = snapshot.panels.duplicates || 0;
        document.getElementById('panel-energy').textContent = (snapshot.panels.total_energy_uj||0).toFixed(1);

        renderDeviceList(snapshot.devices);
      });

      socket.on('log_entry', (entry) => {
        const log = document.getElementById('log');
        const line = document.createElement('div');
        line.textContent = `[${new Date(entry.ts*1000).toLocaleTimeString()}] ${entry.msg}`;
        log.appendChild(line);
        log.scrollTop = log.scrollHeight;
      });

      socket.on('broker_failover', (data) => {
        // quick visual reconnection wave: pulse nodes (change color briefly)
        const active = data.active;
        // animate vis nodes briefly
        nodes.forEach(n => {
          nodes.update({ id: n.id, color: { background: '#fffbcc' }});
        });
        setTimeout(() => {
          nodes.forEach(n => {
            nodes.update({ id: n.id, color: { background: undefined }});
          });
        }, 800);
      });

      // Buttons
      document.getElementById('btn-send-sample').onclick = () => { socket.emit('send_sample_packet'); };
      document.getElementById('btn-reset-stats').onclick = () => { socket.emit('reset_stats'); };
      document.getElementById('btn-failover').onclick = () => { socket.emit('toggle_broker', {target: 'failover'}); };
      document.getElementById('btn-switch-a').onclick = () => { socket.emit('toggle_broker', {target: 'A'}); };
      document.getElementById('btn-switch-b').onclick = () => { socket.emit('toggle_broker', {target: 'B'}); };
      document.getElementById('btn-pause').onclick = () => { socket.emit('pause_simulation'); };
      document.getElementById('btn-resume').onclick = () => { socket.emit('resume_simulation'); };

    </script>
  </body>
</html>
"""

@app.route('/')
def index():
    return render_template_string(INDEX_HTML)


if __name__ == '__main__':
    print("Starting Extended Flask BLE GUI on http://127.0.0.1:5050")
    socketio.run(app, host='127.0.0.1', port=5050, allow_unsafe_werkzeug=True, debug=True)
