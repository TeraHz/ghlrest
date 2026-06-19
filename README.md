# GHL Profilux WebSocket Client & REST API

A modular, asynchronous Python client and structured RESTful API server for the **GHL Profilux** aquarium controller. It connects to the Profilux device via WebSockets, parses status messages, and provides:

1. A premium, color-coded **CLI Status Dashboard** in the terminal.
2. A resource-oriented **JSON REST API** designed for easy metrics collection (e.g., using Telegraf) and visualization in Grafana.

---

## Features

- **Robust Dashboard**: Displays sensors, level controls, dosing pumps, switch channels, custom timers, 1-10V ballast ports, digital inputs, flow sensors, and pump groups.
- **Fast Status Polling**: Connects and resolves full system queries under 1.5 seconds by handling instant NAK rejection on unconfigured slots.
- **Structured REST API**: Individual resource endpoints to query probe sensors, switches, dosing pumps, and other components by ID, as well as a unified snapshot.
- **Complete Test Coverage**: Verified using a standard-library `unittest` suite running against an offline Mock GHL Client.
- **No Heavy Dependencies**: Standard library HTTP server with only the `websockets` library required for client communication.

---

## Installation

1. **Clone the repository**:
   ```bash
   git clone https://github.com/yourusername/ghlws.git
   cd ghlws
   ```

2. **Create and activate a virtual environment** (optional but recommended):
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

3. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

---

## Usage

The tool operates in two modes: **CLI Dashboard** mode (default) and **REST API Server** mode.

### 1. Configuration
Copy the configuration template and enter your device credentials:
```bash
cp config.json.example config.json
```
Edit `config.json` with your controller's IP, username, and password.

### 2. CLI Status Dashboard
Run a one-shot terminal status update:
```bash
python src/ws_client.py
```
*Note: If `config.json` is not present, parameters must be passed as arguments: `python src/ws_client.py --uri <device-ip> --username <user> --password <pass>`.*

### 2. REST API Server Mode
Start the REST API server to listen on a local port:
```bash
python src/ws_client.py --serve --port 8080 --host 0.0.0.0
```

Once running, you can curl the HTTP server for structured metrics:
```bash
curl http://localhost:8080/api/status
```

---

## REST API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/api/status` | Unified JSON snapshot of all active GHL components |
| `GET` | `/api/sensors` | List of all configured probe sensors |
| `GET` | `/api/sensors/<id>` | Probe details (e.g. Temp/pH values, KH Director dKH) |
| `GET` | `/api/switches` | List of all 64 switch channels |
| `GET` | `/api/switches/<id>` | Details and current state of a specific switch channel |
| `GET` | `/api/dosing-pumps` | List of all 32 dosing pumps |
| `GET` | `/api/dosing-pumps/<id>` | Flow rate, capacity, level details, and active status |
| `GET` | `/api/level-controls` | List of all level control circuits |
| `GET` | `/api/level-controls/<id>` | Mode, sensor mappings, alarms, and status |
| `GET` | `/api/level-sensors` | Direct states of the 32 level sensor inputs |
| `GET` | `/api/level-sensors/<id>` | Tripped status of a specific level sensor |
| `GET` | `/api/timers` | List of all 32 custom timers |
| `GET` | `/api/timers/<id>` | Settings/properties for a custom timer |
| `GET` | `/api/1-10v-interfaces` | List of all 1-10V interfaces (L-Ports) |
| `GET` | `/api/1-10v-interfaces/<id>` | Current voltage, percentage, and function mappings |
| `GET` | `/api/digital-inputs` | List of all digital inputs |
| `GET` | `/api/digital-inputs/<id>` | Active/tripped state of a digital input |
| `GET` | `/api/flow-sensors` | List of all flow sensors |
| `GET` | `/api/flow-sensors/<id>` | Current flow rate (l/h) and nominal size |
| `GET` | `/api/pump-groups` | List of all configured pump groups |
| `GET` | `/api/pump-groups/<id>` | Current mode/wave program index for a group |

---

## Running Tests

Verify the server and client routing offline:
```bash
PYTHONPATH=src python -m unittest tests/test_api.py
```

---

## License

This project is licensed under the GNU General Public License v3 - see the [LICENSE](LICENSE) file for details.
