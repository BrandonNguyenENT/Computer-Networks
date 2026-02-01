"""
Flask GUI for the BLE simulator

"""
import time
import threading
import json
from flask import Flask, render_template_string
from flask_socketio import SocketIO, emit
import logging


# Try to import the simulator module you pasted. Ensure it is named ble_sim.py in the same folder.
import ble_sim


# Setup Flask + Socket.IO
app = Flask(__name__)
app.config['SECRET_KEY'] = 'ble-gui-secret'
socketio = SocketIO(app, async_mode='eventlet')  # eventlet recommended for Flask-SocketIO


# Simple in-memory log buffer
LOG_BUFFER = []
LOG_BUFFER_MAX = 500


# Hook logger to push to the web UI
logger = logging.getLogger()
logger.setLevel(logging.INFO)




class WebUILogHandler(logging.Handler):
    def emit(self, record):
        msg = self.format(record)
        entry = {'ts': time.time(), 'msg': msg}
        LOG_BUFFER.append(entry)
        if len(LOG_BUFFER) > LOG_BUFFER_MAX:
            LOG_BUFFER.pop(0)
        # broadcast to clients
        try:
            socketio.emit('log_entry', entry)
        except Exception:
            pass




webui_handler = WebUILogHandler()
webui_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s: %(message)s'))
logger.addHandler(webui_handler)




# Create and start the simulator
SIM = ble_sim.BLESimulator()


# If you want example devices created automatically, uncomment these lines.
central = ble_sim.BLECentral("C1:23:45:67:89:AB")
peripheral = ble_sim.BLEPeripheral("P1:23:45:67:89:AB")
SIM.add_device(central)
SIM.add_device(peripheral)
SIM.start_simulation()


# small helper to mirror what your __main__ test did (establish connection & send packets)
def quick_connect_and_traffic():
    peripheral.start_advertising()
    time.sleep(0.1)
    central.start_scanning()
    time.sleep(0.1)
    central.connect_to_device(peripheral.address)
    peripheral.accept_connection(central.address)
    for i in range(5):
        central.send_data(f"Message {i}".encode(), peripheral.address)
        time.sleep(0.05)




# Start a background thread performing the quick test once at server start (non-blocking)
threading.Thread(target=quick_connect_and_traffic, daemon=True).start()




def gather_sim_stats():
    """Collects a structured snapshot of simulator state to send to clients"""
    all_stats = SIM.get_all_stats()
    devices = []
    for addr, dev in SIM.devices.items():
        # Build a small summary, extracting common attributes safely
        try:
            pending_acks = list(getattr(dev, 'pending_acks', {}).keys())
            connected_peer = getattr(dev, 'connected_peer', None)
            state = getattr(dev, 'state').value if getattr(dev, 'state', None) else 'unknown'
            phy = getattr(dev, 'phy_params', None)
            tx_q = getattr(dev, 'tx_queue', None)
            rx_q = getattr(dev, 'rx_queue', None)
            stats = all_stats.get(addr, {})
        except Exception:
            pending_acks = []
            connected_peer = None
            state = 'unknown'
            stats = {}


        device_info = {
            'address': addr,
            'state': state,
            'connected_peer': connected_peer,
            'pending_acks': pending_acks,
            'stats': stats
        }
        devices.append(device_info)
    # Build edges for graph visualization (connected pairs)
    edges = []
    for d in devices:
        if d['connected_peer']:
            edges.append({'from': d['address'], 'to': d['connected_peer']})
    return {'devices': devices, 'edges': edges, 'timestamp': time.time()}




# Background task to emit stats periodically
def stats_emitter():
    while True:
        snapshot = gather_sim_stats()
        socketio.emit('sim_snapshot', snapshot)
        time.sleep(0.5)




socketio.start_background_task(target=stats_emitter)




# Simple page template using vis.js for graph and Chart.js for charts
INDEX_HTML = """
<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <title>BLE Simulator GUI</title>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.7.2/socket.io.min.js"
            integrity="sha512-..." crossorigin="anonymous" referrerpolicy="no-referrer"></script>
    <script src="https://unpkg.com/vis-network@9.1.2/standalone/umd/vis-network.min.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
      body { font-family: Arial, sans-serif; margin: 8px; background: #f7f9fc; color: #222; }
      #top { display:flex; gap:12px; }
      #graph { width: 60%; height: 400px; border-radius:8px; background: white; padding:8px; box-shadow: 0 2px 6px rgba(0,0,0,0.08); }
      #right { width: 38%; display:flex; flex-direction:column; gap:12px; }
      .card { background: white; padding:8px; border-radius:8px; box-shadow: 0 2px 6px rgba(0,0,0,0.06); }
      #device-list { max-height: 200px; overflow:auto; font-size:14px; }
      #log { max-height: 180px; overflow:auto; font-family: monospace; font-size:12px; background:#0b1220; color:#dfeffb; padding:8px; border-radius:6px; }
      canvas { width:100% !important; height:180px !important; }
    </style>
  </head>
  <body>
    <h2>BLE Simulator — Live GUI</h2>
    <div id="top">
      <div id="graph" class="card">
        <h4>Network Graph</h4>
        <div id="network"></div>
      </div>
      <div id="right">
        <div class="card">
          <h4>Device List</h4>
          <div id="device-list"></div>
        </div>
        <div class="card">
          <h4>Packets Sent / Received</h4>
          <canvas id="packetsChart"></canvas>
        </div>
        <div class="card">
          <h4>Energy (total energy μJ)</h4>
          <canvas id="energyChart"></canvas>
        </div>
      </div>
    </div>


    <div style="margin-top:12px; display:flex; gap:12px;">
      <div style="flex:1" class="card">
        <h4>Live Log</h4>
        <div id="log"></div>
      </div>
      <div style="width:240px" class="card">
        <h4>Controls</h4>
        <button id="btn-send-sample">Send Sample Packet</button>
        <button id="btn-reset-stats">Reset Stats</button>
      </div>
    </div>


    <script>
      const socket = io();


      // Vis network setup
      const nodes = new vis.DataSet([]);
      const edges = new vis.DataSet([]);
      const container = document.getElementById('network');
      const data = { nodes: nodes, edges: edges };
      const options = { physics: { stabilization: true }, layout: { improvedLayout: true } };
      const network = new vis.Network(container, data, options);


      // Charts
      const packetsCtx = document.getElementById('packetsChart').getContext('2d');
      const energyCtx = document.getElementById('energyChart').getContext('2d');


      const packetsChart = new Chart(packetsCtx, {
        type: 'line',
        data: { labels: [], datasets: [
          { label: 'packets_sent_total', data: [], tension:0.3 },
          { label: 'packets_received_total', data: [], tension:0.3 }
        ]},
        options: { animation:false, responsive:true, maintainAspectRatio:false, scales:{ x:{ display:false } } }
      });


      const energyChart = new Chart(energyCtx, {
        type: 'line',
        data: { labels: [], datasets: [{ label:'total_energy_μJ', data:[], tension:0.3 }]},
        options: { animation:false, responsive:true, maintainAspectRatio:false, scales:{ x:{ display:false } } }
      });


      // Keep a short history
      const historyLimit = 60;


      function updateCharts(totalSent, totalRecv, totalEnergy) {
        const ts = new Date().toLocaleTimeString();
        function push(ds, val) {
          ds.data.push(val);
          if (ds.data.length > historyLimit) ds.data.shift();
        }
        packetsChart.data.labels.push(ts);
        if (packetsChart.data.labels.length > historyLimit) packetsChart.data.labels.shift();
        push(packetsChart.data.datasets[0], totalSent);
        push(packetsChart.data.datasets[1], totalRecv);
        packetsChart.update('none');


        energyChart.data.labels.push(ts);
        if (energyChart.data.labels.length > historyLimit) energyChart.data.labels.shift();
        push(energyChart.data.datasets[0], totalEnergy);
        energyChart.update('none');
      }


      // Update device list UI
      function renderDeviceList(devices) {
        const el = document.getElementById('device-list');
        el.innerHTML = '';
        devices.forEach(d => {
          const div = document.createElement('div');
          div.style.padding = '6px 4px';
          div.style.borderBottom = '1px solid #eee';
          div.innerHTML = `<b>${d.address}</b> — <i>${d.state}</i><br/>
                           peer: ${d.connected_peer || '-'} | pending_acks: ${d.pending_acks.length}<br/>
                           sent: ${d.stats.packets_sent || 0} recv: ${d.stats.packets_received || 0} retrans: ${d.stats.packets_retransmitted || 0}`;
          el.appendChild(div);
        });
      }


      // Receive snapshots
      socket.on('sim_snapshot', (snapshot) => {
        const devices = snapshot.devices || [];
        // Update graph nodes
        const existing = new Set(nodes.getIds());
        devices.forEach(d => {
          if (!existing.has(d.address)) {
            nodes.add({ id: d.address, label: d.address, title: d.address });
          } else {
            nodes.update({ id: d.address, label: d.address });
          }
        });
        // Remove nodes that disappeared
        existing.forEach(id => {
          if (!devices.find(d => d.address === id)) nodes.remove({ id });
        });


        // Edges
        edges.clear();
        (snapshot.edges || []).forEach((e, i) => {
          edges.add({ id: i, from: e.from, to: e.to, arrows: 'to' });
        });


        // Summarize totals for charts
        let totalSent = 0, totalRecv = 0, totalEnergy = 0;
        devices.forEach(d => {
          totalSent += (d.stats.packets_sent || 0);
          totalRecv += (d.stats.packets_received || 0);
          totalEnergy += (d.stats.total_energy_uj || 0);
        });
        updateCharts(totalSent, totalRecv, totalEnergy);
        renderDeviceList(devices);
      });


      // Live log entries
      socket.on('log_entry', (entry) => {
        const log = document.getElementById('log');
        const line = document.createElement('div');
        line.textContent = `[${new Date(entry.ts*1000).toLocaleTimeString()}] ${entry.msg}`;
        log.appendChild(line);
        log.scrollTop = log.scrollHeight;
      });


      // Controls
      document.getElementById('btn-send-sample').onclick = () => {
        socket.emit('send_sample_packet');
      };
      document.getElementById('btn-reset-stats').onclick = () => {
        socket.emit('reset_stats');
      };
    </script>
  </body>
</html>
"""


@app.route('/')
def index():
    return render_template_string(INDEX_HTML)




# Socket handlers for UI controls
@socketio.on('send_sample_packet')
def handle_send_sample():
    try:
        devices = list(SIM.devices.values())
        if len(devices) >= 2:
            src = devices[0]
            dst = devices[1]
            if getattr(src, 'state', None) == ble_sim.BLEState.CONNECTED and src.connected_peer == dst.address:
                # Send the sample packet
                src.send_data(b'UI_SAMPLE', dst.address)

                # Immediately gather snapshot and emit to update charts
                snapshot = gather_sim_stats()
                socketio.emit('sim_snapshot', snapshot)

                # Log
                emit('log_entry', {'ts': time.time(),
                                   'msg': f'UI: Sent sample packet from {src.address} to {dst.address}'},
                     broadcast=True)
            else:
                emit('log_entry', {'ts': time.time(),
                                   'msg': 'UI: Devices not connected; cannot send sample'},
                     broadcast=True)
        else:
            emit('log_entry', {'ts': time.time(),
                               'msg': 'UI: Not enough devices in simulator'},
                 broadcast=True)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error send_sample: {e}'}, broadcast=True)


@socketio.on('reset_stats')
def handle_reset_stats():
    try:
        for dev in SIM.devices.values():
            # Zero the stats in place if attributes exist
            if hasattr(dev, 'stats'):
                dev.stats = {k: 0 for k in dev.stats.keys()}
            # reset energy tracker
            if hasattr(dev, 'energy_tracker'):
                dev.energy_tracker = ble_sim.BLEEnergyTracker(dev.phy_params)
        emit('log_entry', {'ts': time.time(), 'msg': 'UI: Reset stats for all devices'}, broadcast=True)
    except Exception as e:
        emit('log_entry', {'ts': time.time(), 'msg': f'UI error reset_stats: {e}'}, broadcast=True)




if __name__ == '__main__':
    # Start Flask app (eventlet)
    print("Starting Flask BLE GUI on http://127.0.0.1:5050")
    socketio.run(app, host='127.0.0.1', port=5050, allow_unsafe_werkzeug=True, debug=True)
