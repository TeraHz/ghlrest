import unittest
import urllib.request
import urllib.error
import json
import socket
import threading
import asyncio
import sys
import os

# Add src to sys.path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'src'))

class MockGHLClient:
    """Mock GHL Client mimicking ws_client.GHLClient responses without network calls."""
    def __init__(self, uri, username, password):
        self.uri = uri
        self.username = username
        self.password = password

    async def connect(self):
        pass

    async def query_code(self, code: int, is_string: bool = False, timeout: float = 3.0):
        # Sensors
        if code == 25: # Sensor 1 Type
            return 0, 1, "\x01" # Temp (1)
        elif code == 10000: # Sensor 1 Val1 (Temp)
            return 0, 272, "\x10\x01" # 27.2 C
        elif code == 18000: # Sensor 1 Name
            return 0, 0, "Tank Temp"
            
        elif code == 51: # Sensor 2 Type
            return 0, 2, "\x02" # pH (2)
        elif code == 10008: # Sensor 2 Val1 (pH)
            return 0, 786, "" # 7.86 pH
        elif code == 18001: # Sensor 2 Name
            return 0, 0, "Sensor 2"
            
        elif code == 727: # Sensor 28 Type (KH Director)
            return 0, 40, "(" # KH Director (40)
        elif code == 10222: # Sensor 28 Val2 (KH Director reading)
            return 0, 76, "L" # 7.6 dKH
        elif code == 18027: # Sensor 28 Name
            return 0, 0, "Sensor 28"
        elif code == 2986: # KHD Last Measurement timestamp
            return 0, 1779344400, "" # Jun 18, 2026 at 8:57 PM GMT

        # Level Controls (index 0 is ID 1)
        elif code == 800: # Level 1 Props (OpMode ATO = 1)
            return 0, 1 << 13, ""
        elif code == 801: # Level 1 Sources (Sensor 1)
            return 0, 0, ""
        elif code == 10070: # Level 1 State (alarm = 0, filling active = 1)
            return 0, 64, ""
        elif code == 18128: # Level 1 Name
            return 0, 0, "RO TopOff"
            
        # Level Sensors (index 0 is S1)
        elif code == 10074: # Level Sensor 1 (tripped bit 7 = 1)
            return 0, 128, ""
        elif code == 10075: # Level Sensor 2 (tripped bit 7 = 0)
            return 0, 0, ""

        # Switch Channels (index 0 is switch 1)
        elif code == 779: # Switch 1 Function (Always On = 29)
            return 0, 29 << 11, ""
        elif code == 18064: # Switch 1 Name
            return 0, 0, "Heater Switch"
        elif code == 10126: # Switch 1-16 states (Switch 1 ON = bit 0 = 1)
            return 0, 1, ""
        elif code == 10142: # Switch 17-32 states
            return 0, 0, ""
        elif code == 10158: # Switch 33-48 states
            return 0, 0, ""
        elif code == 10174: # Switch 49-64 states
            return 0, 0, ""

        # Timers (index 0 is timer 1)
        elif code == 18152: # Timer 1 Name
            return 0, 0, "Auto Feed"
        elif code == 20784: # Timer 1 Props (304 | 5<<12)
            return 0, 66576, ""

        # 1-10V Interfaces (index 0 is L1)
        elif code == 18125: # L14 Name
            return 0, 0, "AWC fill"
        elif code == 13244: # L14 Value (%)
            return 0, 120, "" # 12.0%
        elif code == 13246: # L14 Function
            return 0, 5, "" # Function 5

        # Digital Inputs (index 0 is DI1)
        elif code == 18144: # DI1 Name
            return 0, 0, "DI sensor"
        elif code == 10084: # DI1 State
            return 0, 1, "" # active

        # Flow Sensors (index 0 is Flow 1)
        elif code == 18237: # Flow 8 Name
            return 0, 0, "UV pump"
        elif code == 1853: # Flow 8 Flow Rate
            return 0, 10, "" # 1.0 l/h
        elif code == 1863: # Flow 8 Nominal Size
            return 0, 15, "" # 9000 l/h

        # Pump Groups (index 0 is Group 1)
        elif code == 18252: # Group 1 Name
            return 0, 0, "Return Pumps"
        elif code == 1868: # Group 1 Mode
            return 0, 5, "" # Mode 5

        # Dosing Pumps (index 0 is Pump 1)
        elif code == 18184: # Dosing Pump 1 Name
            return 0, 0, "AWC fill"
        elif code == 10312: # Dosing Pump 1 active state
            return 0, 1, "" # active

        # Default NAK/Empty for other queries
        return 0, 0, ""

    async def send_cmd(self, cmd: str, timeout: float = 3.0):
        # Pump 1 capacity, flow rate, fill level (pump 1 char is '@')
        if cmd == "@AIB\x05":
            return "200"
        elif cmd == "@LIB\x05":
            return "100"
        elif cmd == "@@IB\x05":
            return "150"
        elif cmd == "AIB\x05": # Pump 2 capacity
            return "0"
        return ""

    async def close(self):
        pass

def get_free_port():
    s = socket.socket()
    s.bind(('', 0))
    port = s.getsockname()[1]
    s.close()
    return port

class TestGHLRESTAPI(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.port = get_free_port()
        cls.host = '127.0.0.1'
        cls.base_url = f"http://{cls.host}:{cls.port}"
        cls.mock_client = MockGHLClient("127.0.0.1", "admin", "password")
        
        # Start server in a background thread running an asyncio loop
        cls.server_thread = threading.Thread(target=cls._run_server, daemon=True)
        cls.server_thread.start()
        
        # Wait a moment for server to bind
        import time
        time.sleep(0.5)

    @classmethod
    def _run_server(cls):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        # Import start_api_server dynamically
        from ws_client import start_api_server
        
        cls.server_coro = start_api_server(cls.mock_client, cls.host, cls.port)
        try:
            loop.run_until_complete(cls.server_coro)
        except asyncio.CancelledError:
            pass
        finally:
            loop.close()

    def make_get_request(self, path: str):
        url = f"{self.base_url}{path}"
        req = urllib.request.Request(url, method='GET')
        with urllib.request.urlopen(req) as resp:
            data = resp.read()
            return resp.status, json.loads(data.decode('utf-8'))

    def test_unified_status(self):
        status_code, data = self.make_get_request("/api/status")
        self.assertEqual(status_code, 200)
        self.assertIn("sensors", data)
        self.assertIn("switches", data)
        self.assertIn("dosing_pumps", data)
        self.assertIn("level_controls", data)
        self.assertIn("timers", data)

    def test_sensors_list(self):
        status_code, data = self.make_get_request("/api/sensors")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        self.assertTrue(len(data) >= 3)
        
        # Test sensor 1 (Temperature)
        s1 = next((s for s in data if s["slot"] == 1), None)
        self.assertIsNotNone(s1)
        self.assertEqual(s1["name"], "Tank Temp")
        self.assertEqual(s1["type"], "Temperature")
        self.assertAlmostEqual(s1["value"], 27.2)

        # Test sensor 28 (KH Director)
        s28 = next((s for s in data if s["slot"] == 28), None)
        self.assertIsNotNone(s28)
        self.assertEqual(s28["name"], "Sensor 28")
        self.assertEqual(s28["type"], "KH Director")
        self.assertAlmostEqual(s28["value"], 7.6)

    def test_sensor_detail_success(self):
        status_code, data = self.make_get_request("/api/sensors/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["slot"], 1)
        self.assertEqual(data["name"], "Tank Temp")
        self.assertEqual(data["type"], "Temperature")
        self.assertAlmostEqual(data["value"], 27.2)

    def test_sensor_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/sensors/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_switches_list(self):
        status_code, data = self.make_get_request("/api/switches")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        self.assertTrue(len(data) >= 1)
        
        sw1 = next((sw for sw in data if sw["index"] == 1), None)
        self.assertIsNotNone(sw1)
        self.assertEqual(sw1["name"], "Heater Switch")
        self.assertEqual(sw1["function"], "Always On")
        self.assertTrue(sw1["state"])

    def test_switch_detail_success(self):
        status_code, data = self.make_get_request("/api/switches/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 1)
        self.assertEqual(data["name"], "Heater Switch")
        self.assertEqual(data["function"], "Always On")
        self.assertTrue(data["state"])

    def test_switch_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/switches/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_dosing_pumps_list(self):
        status_code, data = self.make_get_request("/api/dosing-pumps")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        self.assertTrue(len(data) >= 1)
        
        dp1 = next((dp for dp in data if dp["index"] == 1), None)
        self.assertIsNotNone(dp1)
        self.assertEqual(dp1["name"], "AWC fill")
        self.assertEqual(dp1["capacity"], 200)
        self.assertEqual(dp1["flow_rate"], 100)
        self.assertEqual(dp1["fill_level"], 150)
        self.assertTrue(dp1["active"])
        self.assertAlmostEqual(dp1["percent"], 75.0)

    def test_dosing_pump_detail_success(self):
        status_code, data = self.make_get_request("/api/dosing-pumps/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 1)
        self.assertEqual(data["name"], "AWC fill")
        self.assertEqual(data["capacity"], 200)
        self.assertEqual(data["flow_rate"], 100)
        self.assertEqual(data["fill_level"], 150)
        self.assertTrue(data["active"])

    def test_dosing_pump_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/dosing-pumps/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_timers_list(self):
        status_code, data = self.make_get_request("/api/timers")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        
        t1 = next((t for t in data if t["index"] == 1), None)
        self.assertIsNotNone(t1)
        self.assertEqual(t1["name"], "Auto Feed")
        self.assertEqual(t1["props"], 66576)

    def test_timer_detail_success(self):
        status_code, data = self.make_get_request("/api/timers/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 1)
        self.assertEqual(data["name"], "Auto Feed")
        self.assertEqual(data["props"], 66576)

    def test_timer_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/timers/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_level_controls_list(self):
        status_code, data = self.make_get_request("/api/level-controls")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        
        lc1 = next((lc for lc in data if lc["index"] == 1), None)
        self.assertIsNotNone(lc1)
        self.assertEqual(lc1["name"], "RO TopOff")
        self.assertEqual(lc1["mode"], "Auto top off (ATO)")
        self.assertEqual(lc1["inputs"], "Sensors 1")
        self.assertEqual(lc1["status"], "FILLING")
        self.assertFalse(lc1["alarm"])

    def test_level_control_detail_success(self):
        status_code, data = self.make_get_request("/api/level-controls/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 1)
        self.assertEqual(data["name"], "RO TopOff")
        self.assertEqual(data["mode"], "Auto top off (ATO)")
        self.assertEqual(data["status"], "FILLING")

    def test_level_control_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/level-controls/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_level_sensors_list(self):
        status_code, data = self.make_get_request("/api/level-sensors")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        
        ls1 = next((ls for ls in data if ls["index"] == 1), None)
        self.assertIsNotNone(ls1)
        self.assertTrue(ls1["tripped"])

        ls2 = next((ls for ls in data if ls["index"] == 2), None)
        self.assertIsNotNone(ls2)
        self.assertFalse(ls2["tripped"])

    def test_level_sensor_detail_success(self):
        status_code, data = self.make_get_request("/api/level-sensors/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 1)
        self.assertTrue(data["tripped"])

    def test_level_sensor_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/level-sensors/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_1_10v_interfaces_list(self):
        status_code, data = self.make_get_request("/api/1-10v-interfaces")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        self.assertTrue(len(data) >= 1)
        
        l14 = next((l for l in data if l["index"] == 14), None)
        self.assertIsNotNone(l14)
        self.assertEqual(l14["name"], "AWC fill")
        self.assertAlmostEqual(l14["value"], 12.0)
        self.assertAlmostEqual(l14["voltage"], 1.2)
        self.assertEqual(l14["function"], 5)

    def test_1_10v_interface_detail_success(self):
        status_code, data = self.make_get_request("/api/1-10v-interfaces/14")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 14)
        self.assertEqual(data["name"], "AWC fill")
        self.assertAlmostEqual(data["value"], 12.0)
        self.assertAlmostEqual(data["voltage"], 1.2)

    def test_1_10v_interface_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/1-10v-interfaces/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_digital_inputs_list(self):
        status_code, data = self.make_get_request("/api/digital-inputs")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        self.assertTrue(len(data) >= 1)
        
        di1 = next((di for di in data if di["index"] == 1), None)
        self.assertIsNotNone(di1)
        self.assertEqual(di1["name"], "DI sensor")
        self.assertEqual(di1["state"], 1)
        self.assertTrue(di1["active"])

    def test_digital_input_detail_success(self):
        status_code, data = self.make_get_request("/api/digital-inputs/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 1)
        self.assertEqual(data["name"], "DI sensor")
        self.assertEqual(data["state"], 1)
        self.assertTrue(data["active"])

    def test_digital_input_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/digital-inputs/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_flow_sensors_list(self):
        status_code, data = self.make_get_request("/api/flow-sensors")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        self.assertTrue(len(data) >= 1)
        
        fs8 = next((fs for fs in data if fs["index"] == 8), None)
        self.assertIsNotNone(fs8)
        self.assertEqual(fs8["name"], "UV pump")
        self.assertAlmostEqual(fs8["flow_rate"], 1.0)
        self.assertEqual(fs8["nominal_size"], 15)

    def test_flow_sensor_detail_success(self):
        status_code, data = self.make_get_request("/api/flow-sensors/8")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 8)
        self.assertEqual(data["name"], "UV pump")
        self.assertAlmostEqual(data["flow_rate"], 1.0)
        self.assertEqual(data["nominal_size"], 15)

    def test_flow_sensor_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/flow-sensors/99")
        self.assertEqual(ctx.exception.code, 404)

    def test_pump_groups_list(self):
        status_code, data = self.make_get_request("/api/pump-groups")
        self.assertEqual(status_code, 200)
        self.assertIsInstance(data, list)
        self.assertTrue(len(data) >= 1)
        
        pg1 = next((pg for pg in data if pg["index"] == 1), None)
        self.assertIsNotNone(pg1)
        self.assertEqual(pg1["name"], "Return Pumps")
        self.assertEqual(pg1["mode"], 5)

    def test_pump_group_detail_success(self):
        status_code, data = self.make_get_request("/api/pump-groups/1")
        self.assertEqual(status_code, 200)
        self.assertEqual(data["index"], 1)
        self.assertEqual(data["name"], "Return Pumps")
        self.assertEqual(data["mode"], 5)

    def test_pump_group_detail_not_found(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.make_get_request("/api/pump-groups/99")
        self.assertEqual(ctx.exception.code, 404)

if __name__ == "__main__":
    unittest.main()
