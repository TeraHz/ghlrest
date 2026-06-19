import asyncio
import websockets
import base64
import argparse
import os
import json
from datetime import datetime
from typing import Dict, List, Tuple, Optional

# --- GHL Protocol Serialization & Helpers ---

def build_frame(payload_str: str, client_to_device: bool = True) -> bytes:
    """Wraps a payload string in a GHL binary frame with checksum."""
    dest_src = [0x50, 0x92] if client_to_device else [0x92, 0x50]
    header = bytes([0x01] + dest_src + [0xe3, 0x02])
    body = payload_str.encode('ascii')
    footer = bytes([0x03])
    packet_so_far = header + body + footer
    checksum = sum(packet_so_far) & 0xff
    return packet_so_far + bytes([checksum, 0x04])

def parse_frame(frame: bytes) -> str:
    """Parses a GHL binary frame and extracts the ASCII payload without checksum validation."""
    if len(frame) < 9:
        raise ValueError("Frame too short")
    if frame[0] != 0x01:
        raise ValueError("Invalid SOH")
    etx_idx = frame.find(b'\x03', 5)
    if etx_idx == -1:
        raise ValueError("ETX not found")
        
    payload = frame[5:etx_idx]
    return payload.decode('ascii', errors='replace')

def serialize_code(code: int) -> str:
    """Serializes an integer code into the GHL prefix format."""
    chars = []
    temp = code
    while temp > 0:
        nibble = temp & 0x0f
        chars.append(chr(nibble + 64))
        temp >>= 4
    return "".join(chars) if chars else "@"

def decode_payload(payload_str: str) -> Tuple[int, List[int]]:
    """Decodes a GHL Connect response payload into a status byte and list of raw nibbles."""
    if not payload_str:
        return 0, []
    
    first_char = payload_str[0]
    if ord(first_char) >= 64:
        # First character is shifted by 64 (Status byte)
        status = ord(first_char) - 64
        data_part = payload_str[1:]
    else:
        # No status byte present
        status = 0
        data_part = payload_str
        
    nibbles = [ord(c) - 48 for c in data_part]
    return status, nibbles

def decode_le_val(nibbles: List[int]) -> int:
    """Decodes little-endian nibbles into an integer value."""
    val = 0
    for i, n in enumerate(nibbles):
        val |= (n << (4 * i))
    return val

def decode_string(nibbles: List[int]) -> str:
    """Combines pairs of 4-bit nibbles into ASCII characters."""
    bytes_list = []
    for i in range(0, len(nibbles), 2):
        if i + 1 < len(nibbles):
            b = (nibbles[i + 1] << 4) | nibbles[i]
            if 0 <= b <= 255:
                bytes_list.append(b)
    while bytes_list and bytes_list[-1] == 0:
        bytes_list.pop()
    try:
        return bytes(bytes_list).decode('ascii', errors='replace')
    except Exception:
        return ""

# --- Switch Plug Functions (SPF) ---
SPF_FUNCTIONS = {
    0: "Illumination",
    1: "Timer",
    2: "Control Down (Decrease)",
    3: "Control Up (Increase)",
    4: "Control Up 2",
    5: "Control Alarm",
    6: "Level: Fill Water",
    7: "Pump",
    8: "Level: Drain Water",
    9: "Programmable Logic",
    10: "Variable Illumination",
    11: "PTC (Cooler)",
    12: "Digital Input",
    13: "Maintenance",
    14: "Filter",
    15: "Level: Fill Water (AWC only)",
    16: "Level: Fill Water (ATO only)",
    17: "Dosing Pump",
    18: "Level: Water Change",
    19: "Magnetic Stirrer",
    24: "Rainy Days",
    25: "Thunderstorm",
    26: "KH-Value Control Up (Increase)",
    27: "KH-Value Control Down (Decrease)",
    28: "General Alarm",
    29: "Always On",
    30: "Always Off",
    31: "Thunder"
}

# --- Level Control Operation Modes ---
LEVEL_OP_MODES = {
    0: "Not active",
    1: "Auto top off (ATO)",
    2: "Min-max-control",
    3: "Water change (AWC)",
    4: "Leakage detection",
    5: "ATO & water change",
    6: "ATO with 2 sensors",
    7: "Return pump"
}

# --- GHL Client Implementation ---

class GHLClient:
    def __init__(self, uri: str, username: str, password: str):
        self.uri = f"ws://{uri.split('://')[-1]}" if "://" in uri else f"ws://{uri}/ws"
        if not self.uri.endswith("/ws"):
            self.uri += "/ws" if self.uri.endswith("/") else "/ws"
            
        self.username = username
        self.password = password
        self.ws = None
        self.pending_requests: Dict[str, asyncio.Future] = {}
        self.reader_task: Optional[asyncio.Task] = None

    async def connect(self):
        auth_str = f"{self.username}:{self.password}"
        auth_encoded = base64.b64encode(auth_str.encode()).decode()
        headers = {"Authorization": f"Basic {auth_encoded}"}
        self.ws = await websockets.connect(self.uri, additional_headers=headers, open_timeout=10)
        
        # Drain any initial welcome messages first
        try:
            while True:
                await asyncio.wait_for(self.ws.recv(), timeout=0.2)
        except asyncio.TimeoutError:
            pass
            
        # Start the reader loop task only after draining is complete
        self.reader_task = asyncio.create_task(self._reader_loop())

    async def _reader_loop(self):
        try:
            while True:
                response = await self.ws.recv()
                try:
                    payload = parse_frame(response)
                except ValueError:
                    continue
                
                # Check for ACK
                if payload == '\x06':
                    for prefix, future in list(self.pending_requests.items()):
                        if not future.done():
                            future.set_result(payload)
                            del self.pending_requests[prefix]
                            break
                    continue

                # Check for NAK (Negative Acknowledge)
                if payload.startswith('\x15'):
                    for prefix, future in list(self.pending_requests.items()):
                        if not future.done():
                            future.set_result("")
                            del self.pending_requests[prefix]
                            break
                    continue

                # Match by longest prefix first
                matched = False
                sorted_prefixes = sorted(self.pending_requests.keys(), key=len, reverse=True)
                for prefix in sorted_prefixes:
                    if payload.startswith(prefix):
                        future = self.pending_requests[prefix]
                        if not future.done():
                            future.set_result(payload[len(prefix):])
                            del self.pending_requests[prefix]
                            matched = True
                            break
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            pass
        except Exception as e:
            for future in self.pending_requests.values():
                if not future.done():
                    future.set_exception(e)

    async def query_code(self, code: int, is_string: bool = False, timeout: float = 3.0) -> Tuple[int, int, str]:
        """Queries a code on the device. Returns (status, decoded_int_val, decoded_str_val)."""
        prefix = serialize_code(code)
        query = prefix + "\x05"
        
        future = asyncio.get_running_loop().create_future()
        self.pending_requests[prefix] = future
        
        await self.ws.send(build_frame(query))
        resp_payload = await asyncio.wait_for(future, timeout)
        
        status, nibbles = decode_payload(resp_payload)
        val = decode_le_val(nibbles)
        string_val = decode_string(nibbles)
        return status, val, string_val

    async def send_cmd(self, cmd: str, timeout: float = 3.0) -> str:
        """Sends a custom command string and awaits the raw response payload (minus prefix)."""
        prefix = cmd.replace('\x05', '')
        future = asyncio.get_running_loop().create_future()
        self.pending_requests[prefix] = future
        
        await self.ws.send(build_frame(cmd))
        return await asyncio.wait_for(future, timeout)

    async def close(self):
        if self.reader_task:
            self.reader_task.cancel()
        if self.ws:
            await self.ws.close()

# --- Formatting Helpers ---

def make_progress_bar(percent: float, length: int = 15) -> str:
    """Creates a visual progress bar for levels/capacities."""
    percent = max(0.0, min(100.0, percent))
    filled_len = int(round(length * percent / 100))
    bar = "█" * filled_len + "░" * (length - filled_len)
    
    # Harmony color for progress
    if percent > 50:
        color = "\033[1;32m"  # Green
    elif percent > 20:
        color = "\033[1;33m"  # Yellow
    else:
        color = "\033[1;31m"  # Red
    return f"{color}[{bar}]\033[0m {percent:.1f}%"

# --- Modular Data Gathering Helpers ---

async def get_sensors(client: GHLClient) -> List[dict]:
    sensor_types = {
        1: "Temperature",
        2: "pH",
        3: "Redox",
        4: "Cond F",
        5: "Cond S (Salinity)",
        7: "Humidity",
        8: "AirTemp",
        9: "Oxygen",
        10: "Voltage",
        11: "Cond B",
        40: "KH Director"
    }
    active_sensors = []
    # Poll up to 32 slots
    for slot in range(32):
        type_code = 25 + slot * 26
        try:
            _, t_val, _ = await client.query_code(type_code)
            if 0 < t_val <= 100:
                name_code = 18000 + slot
                _, _, name = await client.query_code(name_code, is_string=True)
                
                # Query Val1 (always present for active sensors)
                val1_code = 10000 + slot * 8
                _, v1, _ = await client.query_code(val1_code)
                
                # Query Val2 only for Conductivity (5) and KH Director (40)
                v2 = 0
                if t_val == 5:
                    val2_code = 10000 + slot * 8 + 5
                    _, v2, _ = await client.query_code(val2_code)
                elif t_val == 40:
                    val2_code = 10000 + slot * 8 + 6
                    _, v2, _ = await client.query_code(val2_code)
                
                value = 0.0
                if t_val == 1:  # Temp
                    value = v1 / 10.0
                elif t_val == 2:  # pH
                    value = v1 / 100.0
                elif t_val == 3:  # Redox
                    value = float(v1)
                elif t_val in (5, 11):  # Cond
                    value = v1 / 10.0
                elif t_val == 40:  # KH Director
                    value = v2 / 10.0
                else:
                    value = float(v1)

                active_sensors.append({
                    'slot': slot + 1,
                    'type': sensor_types.get(t_val, f"Type {t_val}"),
                    'name': name or f"Sensor {slot+1}",
                    'value': value,
                    'raw_v1': v1,
                    'raw_v2': v2
                })
        except Exception:
            pass
    return active_sensors

async def get_switches(client: GHLClient) -> List[dict]:
    # Query States Bitmasks
    _, mask16, _ = await client.query_code(10126)
    _, mask32, _ = await client.query_code(10142)
    _, mask48, _ = await client.query_code(10158)
    _, mask64, _ = await client.query_code(10174)
    
    active_switches = []
    for s in range(64):
        try:
            _, fn_val, _ = await client.query_code(779 + s)
            fn_idx = fn_val >> 11
            
            if s < 16:
                on = bool((mask16 >> s) & 1)
            elif s < 32:
                on = bool((mask32 >> (s - 16)) & 1)
            elif s < 48:
                on = bool((mask48 >> (s - 32)) & 1)
            else:
                on = bool((mask64 >> (s - 48)) & 1)
                
            _, _, name = await client.query_code(18064 + s, is_string=True)
            fn_name = SPF_FUNCTIONS.get(fn_idx, f"Func {fn_idx}")
            
            active_switches.append({
                'index': s + 1,
                'name': name or f"Channel {s+1}",
                'function': fn_name,
                'state': on
            })
        except Exception:
            pass
    return active_switches

async def get_dosing_pumps(client: GHLClient) -> List[dict]:
    active_pumps = []
    # Profilux supports up to 32 dosing pumps
    for p in range(32):
        try:
            pump_char = chr(p + 64)
            _, _, name = await client.query_code(18184 + p, is_string=True)
            if name:
                cap_resp = await client.send_cmd(f"{pump_char}AIB\x05")
                cap_val = int(cap_resp) if cap_resp.isdigit() else 0
                
                flow_resp = await client.send_cmd(f"{pump_char}LIB\x05")
                flow_val = int(flow_resp) if flow_resp.isdigit() else 0
                
                fill_resp = await client.send_cmd(f"{pump_char}@IB\x05")
                fill_val = int(fill_resp) if fill_resp.isdigit() else 0
                
                _, act_val, _ = await client.query_code(10312 + p * 6)
                
                percent = (fill_val / cap_val * 100.0) if cap_val > 0 else 0.0
                active_pumps.append({
                    'index': p + 1,
                    'name': name,
                    'capacity': cap_val,
                    'flow_rate': flow_val,
                    'fill_level': fill_val,
                    'percent': percent,
                    'active': bool(act_val)
                })
        except Exception:
            pass
    return active_pumps

async def get_level_controls(client: GHLClient) -> List[dict]:
    active_levels = []
    for l in range(32):
        try:
            _, props, _ = await client.query_code(800 + l * 4)
            op_mode_idx = (props >> 13) & 7
            
            if op_mode_idx > 0:
                _, _, name = await client.query_code(18128 + l, is_string=True)
                _, sources, _ = await client.query_code(800 + l * 4 + 1)
                _, state_byte, _ = await client.query_code(10070 + l)
                
                op_mode_name = LEVEL_OP_MODES.get(op_mode_idx, f"Mode {op_mode_idx}")
                input0 = sources & 15
                input1 = (sources >> 4) & 15
                
                is_alarm = bool((state_byte >> 7) & 1)
                fill_active = bool((state_byte >> 6) & 1)
                drain_active = bool((state_byte >> 5) & 1)
                
                active_levels.append({
                    'index': l + 1,
                    'name': name or f"Level {l+1}",
                    'mode': op_mode_name,
                    'inputs': f"Sensors {input0+1}" + (f", {input1+1}" if op_mode_idx in (2, 5, 6) else ""),
                    'alarm': is_alarm,
                    'status': "DRAINING" if drain_active else "FILLING" if fill_active else "OK"
                })
        except Exception:
            pass
    return active_levels

async def get_level_sensors(client: GHLClient) -> List[dict]:
    sensor_states = []
    for s in range(32):
        try:
            _, s_byte, _ = await client.query_code(10074 + s)
            state_direct = (s_byte >> 7) & 1
            sensor_states.append({
                'index': s + 1,
                'tripped': bool(state_direct)
            })
        except Exception:
            pass
    return sensor_states

async def get_timers(client: GHLClient) -> List[dict]:
    active_timers = []
    for t in range(32):
        try:
            _, _, name = await client.query_code(18152 + t, is_string=True)
            if name:
                _, props, _ = await client.query_code(304 + t * 22 | (5 << 12))
                active_timers.append({
                    'index': t + 1,
                    'name': name,
                    'props': props
                })
        except Exception:
            pass
    return active_timers

async def get_1_10v_interfaces(client: GHLClient) -> List[dict]:
    interfaces = []
    for i in range(16):
        try:
            _, _, name = await client.query_code(18112 + i, is_string=True)
            val_code = 244 + i * 1000
            _, raw_val, _ = await client.query_code(val_code)
            
            fn_code = 246 + i * 1000
            _, fn_val, _ = await client.query_code(fn_code)
            
            val_pct = raw_val / 10.0
            voltage = raw_val / 100.0
            
            interfaces.append({
                'index': i + 1,
                'name': name or f"L-Port {i+1}",
                'value': val_pct,
                'voltage': voltage,
                'function': fn_val
            })
        except Exception:
            pass
    return interfaces

async def get_digital_inputs(client: GHLClient) -> List[dict]:
    inputs = []
    for i in range(8):
        try:
            _, _, name = await client.query_code(18144 + i, is_string=True)
            state_code = 10084 + i * 1000
            _, state, _ = await client.query_code(state_code)
            
            inputs.append({
                'index': i + 1,
                'name': name or f"Digital Input {i+1}",
                'state': state,
                'active': bool(state)
            })
        except Exception:
            pass
    return inputs

async def get_flow_sensors(client: GHLClient) -> List[dict]:
    sensors = []
    for i in range(8):
        try:
            _, _, name = await client.query_code(18230 + i, is_string=True)
            rate_code = 1846 + i
            _, rate, _ = await client.query_code(rate_code)
            
            size_code = 1856 + i
            _, size, _ = await client.query_code(size_code)
            
            flow_rate = rate / 10.0
            sensors.append({
                'index': i + 1,
                'name': name or f"Flow Sensor {i+1}",
                'flow_rate': flow_rate,
                'nominal_size': size
            })
        except Exception:
            pass
    return sensors

async def get_pump_groups(client: GHLClient) -> List[dict]:
    groups = []
    for i in range(4):
        try:
            _, _, name = await client.query_code(18252 + i, is_string=True)
            mode_code = 1868 + i
            _, mode, _ = await client.query_code(mode_code)
            
            groups.append({
                'index': i + 1,
                'name': name or f"Pump Group {i+1}",
                'mode': mode
            })
        except Exception:
            pass
    return groups

# --- Formatting Helpers ---

def pad_str(s: str, length: int) -> str:
    if len(s) > length:
        return s[:length-3] + "..."
    return s.ljust(length)

# --- CLI Dashboard ---

async def display_dashboard(client: GHLClient):
    print("\033[2J\033[H", end="")
    
    now_str = datetime.now().strftime('%Y-%m-%d %I:%M:%S %p')
    print("\033[1;36m┌────────────────────────────────────────────────────────────────────────┐")
    print(f"│ \033[1;35mGHL Profilux Status Dashboard\033[1;36m                                          │")
    print(f"│ Connection: {client.uri:<30}     Time: {now_str:<18} │")
    print("└────────────────────────────────────────────────────────────────────────┘\033[0m")
    
    # 1. Sensors
    sensors = await get_sensors(client)
    print("\033[1;33m┌── Sensors ─────────────────────────────────────────────────────────────┐\033[0m")
    if not sensors:
        print("│  No active sensors found.                                              │")
    else:
        print("│  Slot │ Name             │ Type         │ Value                        │")
        print("│ ──────┼──────────────────┼──────────────┼──────────────────────────────│")
        for s in sensors:
            t_name = s['type']
            val_str = ""
            if t_name == "Temperature":
                val_str = f"\033[1;36m{s['value']:.1f} °C\033[0m"
            elif t_name == "pH":
                val_str = f"\033[1;32m{s['value']:.2f} pH\033[0m"
            elif t_name == "Redox":
                val_str = f"\033[1;31m{s['value']:.0f} mV\033[0m"
            elif t_name == "Cond S (Salinity)":
                val_str = f"\033[1;35m{s['value']:.1f} PSU / {s['raw_v2']/10.0:.1f} mS\033[0m"
            elif t_name == "Cond B":
                val_str = f"\033[1;35m{s['value']:.1f} mS\033[0m"
            elif t_name == "KH Director":
                val_str = f"\033[1;33m{s['value']:.1f} °dKH\033[0m"
            else:
                val_str = f"v1={s['raw_v1']}, v2={s['raw_v2']}"
                
            print(f"│  {s['slot']:<4} │ {pad_str(s['name'], 16)} │ {pad_str(t_name, 12)} │ {val_str:<40} │")
            
    # KH Director timestamp
    try:
        _, khd_ts, _ = await client.query_code(2986)
        if khd_ts > 1000000000:
            khd_dt = datetime.fromtimestamp(khd_ts)
            formatted_khd = khd_dt.strftime('%m/%d/%y at %I:%M %p')
            print("│ ────────────────────────────────────────────────────────────────────── │")
            print(f"│  \033[1;33mKH Director Last Measurement:\033[0m {formatted_khd:<40} │")
    except Exception:
        pass
        
    print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 2. Level Control Circuits & Sensors
    levels = await get_level_controls(client)
    print("\033[1;33m┌── Level Controls & Sensor Inputs ──────────────────────────────────────┐\033[0m")
    if not levels:
        print("│  No level control circuits configured.                                 │")
    else:
        print("│  ID │ Name             │ Mode                │ Inputs      │ Status    │")
        print("│ ────┼──────────────────┼─────────────────────┼─────────────┼───────────│")
        for lvl in levels:
            status_str = "\033[1;32mNORMAL\033[0m"
            if lvl['alarm']:
                status_str = "\033[1;31;5mALARM\033[0m"
            elif lvl['status'] == "FILLING":
                status_str = "\033[1;34mFILLING\033[0m"
            elif lvl['status'] == "DRAINING":
                status_str = "\033[1;35mDRAINING\033[0m"
            print(f"│  {lvl['index']:<2} │ {pad_str(lvl['name'], 16)} │ {pad_str(lvl['mode'], 19)} │ {pad_str(lvl['inputs'], 11)} │ {status_str:<19} │")

    level_sensors = await get_level_sensors(client)
    sensor_states = []
    for ls in level_sensors:
        if ls['tripped']:
            sensor_states.append(f"\033[1;31mS{ls['index']}Tripped\033[0m")
        else:
            sensor_states.append(f"\033[1;30mS{ls['index']}\033[0m")
    if sensor_states:
        disp_states = sensor_states[:16]
        print("│ ────────────────────────────────────────────────────────────────────── │")
        print("│  Level Sensor Inputs: " + " ".join(disp_states) + " " * (45 - len(disp_states) * 5) + " │")

    print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 3. Dosing Pumps
    pumps = await get_dosing_pumps(client)
    print("\033[1;33m┌── Dosing Pumps ────────────────────────────────────────────────────────┐\033[0m")
    if not pumps:
        print("│  No active dosing pumps configured.                                    │")
    else:
        print("│  ID │ Name             │ Flow Rate │ Capacity │ Level      │ Progress  │")
        print("│ ────┼──────────────────┼───────────┼──────────┼────────────┼───────────│")
        for pm in pumps:
            state_marker = "\033[1;32m●\033[0m" if pm['active'] else " "
            flow_str = f"{pm['flow_rate']:>4} mL/m"
            cap_str = f"{pm['capacity']:>4} mL"
            fill_str = f"{pm['fill_level']:>4} mL"
            bar_str = make_progress_bar(pm['percent'], 10)
            print(f"│ {state_marker} {pm['index']:<2} │ {pad_str(pm['name'], 16)} │ {flow_str:<9} │ {cap_str:<8} │ {fill_str:<10} │ {bar_str:<20} │")

    print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 4. Switch Channels
    switches = await get_switches(client)
    print("\033[1;33m┌── Switch Channels ─────────────────────────────────────────────────────┐\033[0m")
    active_sw = [sw for sw in switches if sw['function'] != 'Always Off']
    if not active_sw:
        print("│  No active switch channels configured.                                 │")
    else:
        half = (len(active_sw) + 1) // 2
        for i in range(half):
            sw1 = active_sw[i]
            col1_state = "\033[1;32mON \033[0m" if sw1['state'] else "\033[1;30mOFF\033[0m"
            col1_str = f"{sw1['index']:>2}: {pad_str(sw1['name'], 12)} ({pad_str(sw1['function'], 11)}) [{col1_state}]"
            
            if i + half < len(active_sw):
                sw2 = active_sw[i + half]
                col2_state = "\033[1;32mON \033[0m" if sw2['state'] else "\033[1;30mOFF\033[0m"
                col2_str = f"{sw2['index']:>2}: {pad_str(sw2['name'], 12)} ({pad_str(sw2['function'], 11)}) [{col2_state}]"
            else:
                col2_str = ""
            print(f"│  {col1_str:<32} │ {col2_str:<32}  │")

    print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 5. Timers
    timers = await get_timers(client)
    print("\033[1;33m┌── Timers ──────────────────────────────────────────────────────────────┐\033[0m")
    if not timers:
        print("│  No active custom timers configured.                                   │")
    else:
        for tm in timers:
            print(f"│  Timer {tm['index']:>2} : {pad_str(tm['name'], 20)} (Props: {tm['props']})                         │")
    print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 6. 1-10V Interfaces (L-Ports)
    lports = await get_1_10v_interfaces(client)
    active_lports = [lp for lp in lports if lp['name'] != f"L-Port {lp['index']}" or lp['value'] > 0 or lp['function'] > 0]
    if active_lports:
        print("\033[1;33m┌── 1-10V Interfaces (L-Ports) ──────────────────────────────────────────┐\033[0m")
        for lp in active_lports:
            print(f"│  L-Port {lp['index']:>2} : {pad_str(lp['name'], 20)} | Value: {lp['value']:>5.1f}% ({lp['voltage']:.2f}V) | Function: {lp['function']:<4} │")
        print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 7. Digital Inputs
    digins = await get_digital_inputs(client)
    active_digins = [di for di in digins if di['name'] != f"Digital Input {di['index']}" or di['active']]
    if active_digins:
        print("\033[1;33m┌── Digital Inputs ──────────────────────────────────────────────────────┐\033[0m")
        for di in active_digins:
            state_str = "\033[1;32mACTIVE\033[0m" if di['active'] else "\033[1;30mINACTIVE\033[0m"
            print(f"│  Input {di['index']:>2}  : {pad_str(di['name'], 20)} | State: {state_str:<17}                │")
        print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 8. Flow Sensors
    flow_sens = await get_flow_sensors(client)
    active_flows = [fs for fs in flow_sens if fs['name'] != f"Flow Sensor {fs['index']}" or fs['flow_rate'] > 0 or fs['nominal_size'] > 0]
    if active_flows:
        print("\033[1;33m┌── Flow Sensors ────────────────────────────────────────────────────────┐\033[0m")
        for fs in active_flows:
            print(f"│  Sensor {fs['index']:>2} : {pad_str(fs['name'], 20)} | Rate: {fs['flow_rate']:>6.1f} l/h | Nominal Size: {fs['nominal_size']:<5}  │")
        print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

    # 9. Pump Groups
    pgroups = await get_pump_groups(client)
    active_pgs = [pg for pg in pgroups if pg['name'] != f"Pump Group {pg['index']}" or pg['mode'] > 0]
    if active_pgs:
        print("\033[1;33m┌── Pump Groups ─────────────────────────────────────────────────────────┐\033[0m")
        for pg in active_pgs:
            print(f"│  Group {pg['index']:>2}  : {pad_str(pg['name'], 20)} | Mode: {pg['mode']:<33} │")
        print("\033[1;33m└────────────────────────────────────────────────────────────────────────┘\033[0m")

# --- Async TCP REST HTTP Server ---

async def start_api_server(client: GHLClient, host: str, port: int):
    """Starts the TCP HTTP REST API server using asyncio.start_server."""
    async def handle_request(reader, writer):
        try:
            request_data = await reader.read(4096)
            if not request_data:
                return
            
            request_line = request_data.decode('utf-8', errors='ignore').split('\r\n')[0]
            parts = request_line.split(' ')
            if len(parts) < 2:
                return
                
            method, path = parts[0], parts[1]
            
            if method != 'GET':
                send_response(writer, 405, {"error": "Method Not Allowed"})
                return

            if path == '/api/status':
                status = {
                    "sensors": await get_sensors(client),
                    "switches": await get_switches(client),
                    "dosing_pumps": await get_dosing_pumps(client),
                    "level_controls": await get_level_controls(client),
                    "level_sensors": await get_level_sensors(client),
                    "timers": await get_timers(client),
                    "interfaces_1_10v": await get_1_10v_interfaces(client),
                    "digital_inputs": await get_digital_inputs(client),
                    "flow_sensors": await get_flow_sensors(client),
                    "pump_groups": await get_pump_groups(client)
                }
                try:
                    _, khd_ts, _ = await client.query_code(2986)
                    if khd_ts > 1000000000:
                        status["khd_last_measurement"] = datetime.fromtimestamp(khd_ts).isoformat()
                except Exception:
                    pass
                send_response(writer, 200, status)
                
            elif path == '/api/sensors':
                send_response(writer, 200, await get_sensors(client))
            elif path.startswith('/api/sensors/'):
                try:
                    slot = int(path.split('/')[-1])
                    sensors = await get_sensors(client)
                    sensor = next((s for s in sensors if s["slot"] == slot), None)
                    if sensor:
                        send_response(writer, 200, sensor)
                    else:
                        send_response(writer, 404, {"error": "Sensor not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/switches':
                send_response(writer, 200, await get_switches(client))
            elif path.startswith('/api/switches/'):
                try:
                    idx = int(path.split('/')[-1])
                    switches = await get_switches(client)
                    switch = next((sw for sw in switches if sw["index"] == idx), None)
                    if switch:
                        send_response(writer, 200, switch)
                    else:
                        send_response(writer, 404, {"error": "Switch not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/dosing-pumps':
                send_response(writer, 200, await get_dosing_pumps(client))
            elif path.startswith('/api/dosing-pumps/'):
                try:
                    idx = int(path.split('/')[-1])
                    pumps = await get_dosing_pumps(client)
                    pump = next((p for p in pumps if p["index"] == idx), None)
                    if pump:
                        send_response(writer, 200, pump)
                    else:
                        send_response(writer, 404, {"error": "Dosing pump not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/level-controls':
                send_response(writer, 200, await get_level_controls(client))
            elif path.startswith('/api/level-controls/'):
                try:
                    idx = int(path.split('/')[-1])
                    controls = await get_level_controls(client)
                    control = next((c for c in controls if c["index"] == idx), None)
                    if control:
                        send_response(writer, 200, control)
                    else:
                        send_response(writer, 404, {"error": "Level control not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/level-sensors':
                send_response(writer, 200, await get_level_sensors(client))
            elif path.startswith('/api/level-sensors/'):
                try:
                    idx = int(path.split('/')[-1])
                    sensors = await get_level_sensors(client)
                    sensor = next((s for s in sensors if s["index"] == idx), None)
                    if sensor:
                        send_response(writer, 200, sensor)
                    else:
                        send_response(writer, 404, {"error": "Level sensor not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/timers':
                send_response(writer, 200, await get_timers(client))
            elif path.startswith('/api/timers/'):
                try:
                    idx = int(path.split('/')[-1])
                    timers = await get_timers(client)
                    timer = next((t for t in timers if t["index"] == idx), None)
                    if timer:
                        send_response(writer, 200, timer)
                    else:
                        send_response(writer, 404, {"error": "Timer not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/1-10v-interfaces':
                send_response(writer, 200, await get_1_10v_interfaces(client))
            elif path.startswith('/api/1-10v-interfaces/'):
                try:
                    idx = int(path.split('/')[-1])
                    interfaces = await get_1_10v_interfaces(client)
                    interface = next((i for i in interfaces if i["index"] == idx), None)
                    if interface:
                        send_response(writer, 200, interface)
                    else:
                        send_response(writer, 404, {"error": "Interface not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/digital-inputs':
                send_response(writer, 200, await get_digital_inputs(client))
            elif path.startswith('/api/digital-inputs/'):
                try:
                    idx = int(path.split('/')[-1])
                    inputs = await get_digital_inputs(client)
                    inp = next((i for i in inputs if i["index"] == idx), None)
                    if inp:
                        send_response(writer, 200, inp)
                    else:
                        send_response(writer, 404, {"error": "Digital input not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/flow-sensors':
                send_response(writer, 200, await get_flow_sensors(client))
            elif path.startswith('/api/flow-sensors/'):
                try:
                    idx = int(path.split('/')[-1])
                    sensors = await get_flow_sensors(client)
                    sensor = next((s for s in sensors if s["index"] == idx), None)
                    if sensor:
                        send_response(writer, 200, sensor)
                    else:
                        send_response(writer, 404, {"error": "Flow sensor not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            elif path == '/api/pump-groups':
                send_response(writer, 200, await get_pump_groups(client))
            elif path.startswith('/api/pump-groups/'):
                try:
                    idx = int(path.split('/')[-1])
                    groups = await get_pump_groups(client)
                    group = next((g for g in groups if g["index"] == idx), None)
                    if group:
                        send_response(writer, 200, group)
                    else:
                        send_response(writer, 404, {"error": "Pump group not found"})
                except ValueError:
                    send_response(writer, 400, {"error": "Invalid ID"})

            else:
                send_response(writer, 404, {"error": "Not Found"})
        except Exception as e:
            try:
                send_response(writer, 500, {"error": f"Internal Server Error: {str(e)}"})
            except Exception:
                pass
        finally:
            writer.close()
            await writer.wait_closed()

    def send_response(writer, status_code: int, data: dict):
        status_msg = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed", 500: "Internal Server Error"}.get(status_code, "Unknown")
        import json
        body = json.dumps(data).encode('utf-8')
        response = (
            f"HTTP/1.1 {status_code} {status_msg}\r\n"
            f"Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode('utf-8') + body
        writer.write(response)

    server = await asyncio.start_server(handle_request, host, port)
    async with server:
        await server.serve_forever()

# --- CLI Entrypoint ---

def main():
    # Load configuration from config.json if it exists
    config = {}
    config_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'config.json')
    if not os.path.exists(config_path):
        config_path = 'config.json'
        
    if os.path.exists(config_path):
        try:
            with open(config_path, 'r') as f:
                config = json.load(f)
        except Exception:
            pass

    parser = argparse.ArgumentParser(description="Standalone GHL Profilux WebSocket Status Dashboard")
    parser.add_argument("--uri", default=config.get("uri", ""), help="Device IP or hostname")
    parser.add_argument("--username", default=config.get("username", ""), help="Username")
    parser.add_argument("--password", default=config.get("password", ""), help="Password")
    parser.add_argument("--serve", action="store_true", help="Run in REST API server mode")
    parser.add_argument("--host", default="0.0.0.0", help="Server host IP")
    parser.add_argument("--port", type=int, default=8080, help="Server port number")
    args = parser.parse_args()

    async def run():
        if not args.uri or not args.username or not args.password:
            print("\033[1;31mError: Missing device credentials. Please specify them in config.json or via command line arguments.\033[0m")
            return
            
        client = GHLClient(args.uri, args.username, args.password)
        try:
            await client.connect()
            if args.serve:
                print(f"\033[1;32mStarting REST API server on http://{args.host}:{args.port}...\033[0m")
                await start_api_server(client, args.host, args.port)
            else:
                await display_dashboard(client)
        except Exception as e:
            print(f"\033[1;31mOperation failed: {e}\033[0m")
        finally:
            await client.close()

    asyncio.run(run())

if __name__ == "__main__":
    main()
