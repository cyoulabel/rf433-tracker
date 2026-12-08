#!/usr/bin/env python3
"""Rastreador 433 MHz: guarda lo que publica OpenMQTTGateway y lo muestra por ingress."""
import csv
import io
import json
import os
import sqlite3
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import paho.mqtt.client as mqtt

DATA = os.environ.get("DATA_DIR", "/data")
HERE = os.path.dirname(os.path.abspath(__file__))
INGRESS_IP = "172.30.32.2"
RF_PARTS = ("RTL_433toMQTT", "433toMQTT", "PilighttoMQTT")


def load_options():
    try:
        with open(os.path.join(DATA, "options.json")) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


OPTS = load_options()
RETENTION = int(OPTS.get("retention_days", 30))
NEW_TOPIC = OPTS.get("new_device_topic", "rf433_tracker/nuevo")
SEEN_TOPIC = OPTS.get("seen_topic", "rf433_tracker/visto")
TOPICS = OPTS.get("topics") or [f"+/+/{p}/#" for p in RF_PARTS] + ["+/+/SYStoMQTT", "+/+/LWT"]

lock = threading.Lock()
db = sqlite3.connect(os.path.join(DATA, "rf433.db"), check_same_thread=False)
db.row_factory = sqlite3.Row
db.executescript("""
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS devices(
  key TEXT PRIMARY KEY, model TEXT, dev_id TEXT, channel TEXT, name TEXT DEFAULT '',
  hidden INTEGER DEFAULT 0, first_seen REAL, last_seen REAL, count INTEGER DEFAULT 0,
  rssi REAL, last_data TEXT);
CREATE TABLE IF NOT EXISTS messages(
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, key TEXT, gateway TEXT, topic TEXT, payload TEXT);
CREATE INDEX IF NOT EXISTS idx_msg_ts ON messages(ts);
CREATE INDEX IF NOT EXISTS idx_msg_key ON messages(key, id);
CREATE TABLE IF NOT EXISTS gateways(name TEXT PRIMARY KEY, online TEXT, seen REAL, info TEXT);
""")
state = {"mqtt": False}


def identify(parts, idx, data):
    """Devuelve (clave, modelo, id, canal) de un mensaje de radio."""
    suffix = parts[idx + 1:]
    model = data.get("model") or data.get("protocol") or (suffix[0] if suffix else parts[idx])
    dev_id = data.get("id", data.get("value"))
    channel = data.get("channel", data.get("unit"))
    if dev_id is None and suffix:
        dev_id = suffix[-1]
    model = str(model)
    dev_id = "" if dev_id is None else str(dev_id)
    channel = "" if channel is None else str(channel)
    return f"{parts[idx]}|{model}|{channel}|{dev_id}", model, dev_id, channel


def update_gateway(name, online=None, info=None):
    db.execute("INSERT OR IGNORE INTO gateways(name, online, seen, info) VALUES(?,'',0,'{}')", (name,))
    if online is not None:
        db.execute("UPDATE gateways SET online=? WHERE name=?", (online, name))
    if info is not None:
        db.execute("UPDATE gateways SET info=?, online='online', seen=? WHERE name=?",
                   (info, time.time(), name))


def handle(topic, raw, retained=False):
    """Procesa un mensaje MQTT. Devuelve la lista de avisos (topic, datos) a publicar."""
    parts = topic.split("/")
    text = raw.decode("utf-8", "replace")[:4000]
    with lock, db:
        if parts[-1] == "LWT" and len(parts) >= 2:
            update_gateway(parts[-2], online=text.strip()[:20])
            return None
        if parts[-1] == "SYStoMQTT" and len(parts) >= 2:
            update_gateway(parts[-2], info=text)
            return None
        idx = next((i for i, p in enumerate(parts) if p in RF_PARTS), None)
        # Los retenidos son mensajes viejos, no recepciones nuevas.
        if idx is None or retained or not text:
            return None
        try:
            data = json.loads(text)
            if not isinstance(data, dict):
                data = {"value": data}
        except ValueError:
            data = {"raw": text}
        # Un mensaje de estado del propio gateway no es una recepción.
        if idx == len(parts) - 1 and parts[idx] == "RTL_433toMQTT" and "model" not in data:
            return None
        gateway = parts[idx - 1] if idx else ""
        key, model, dev_id, channel = identify(parts, idx, data)
        now = time.time()
        row = db.execute("SELECT last_data, name FROM devices WHERE key=?", (key,)).fetchone()
        new = row is None
        # Se combinan los campos: estaciones como la 5n1 alternan tipos de mensaje.
        merged = json.loads(row["last_data"]) if row else {}
        merged.update(data)
        if new:
            db.execute("INSERT INTO devices(key, model, dev_id, channel, first_seen) VALUES(?,?,?,?,?)",
                       (key, model, dev_id, channel, now))
        rssi = data.get("rssi")
        db.execute("UPDATE devices SET last_seen=?, count=count+1, rssi=COALESCE(?, rssi), last_data=? WHERE key=?",
                   (now, rssi if isinstance(rssi, (int, float)) else None,
                    json.dumps(merged, ensure_ascii=False), key))
        db.execute("INSERT INTO messages(ts, key, gateway, topic, payload) VALUES(?,?,?,?,?)",
                   (now, key, gateway, topic, text))
    info = {"modelo": model, "id": dev_id, "canal": channel, "rssi": data.get("rssi")}
    if new:
        return [(NEW_TOPIC, dict(info, datos=data))]
    if row["name"]:
        return [(SEEN_TOPIC, dict(info, nombre=row["name"], datos=data))]
    return None


def mqtt_credentials():
    if os.environ.get("MQTT_HOST"):
        return {"host": os.environ["MQTT_HOST"], "port": int(os.environ.get("MQTT_PORT", 1883))}
    req = urllib.request.Request("http://supervisor/services/mqtt",
                                 headers={"Authorization": f"Bearer {os.environ['SUPERVISOR_TOKEN']}"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)["data"]


def on_connect(client, userdata, flags, rc, properties=None):
    state["mqtt"] = rc == 0
    print(f"MQTT conectado: {rc}")
    if rc == 0:
        for t in TOPICS:
            client.subscribe(t)


def on_disconnect(client, *args):
    state["mqtt"] = False
    print("MQTT desconectado")


def on_message(client, userdata, msg):
    try:
        for topic, notice in handle(msg.topic, msg.payload, msg.retain) or []:
            if topic:
                client.publish(topic, json.dumps(notice, ensure_ascii=False))
    except Exception as e:  # un mensaje raro no debe tumbar la app
        print(f"Error en {msg.topic}: {e!r}")


def start_mqtt():
    while True:
        try:
            cred = mqtt_credentials()
            try:
                client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
            except AttributeError:
                client = mqtt.Client()
            if cred.get("username"):
                client.username_pw_set(cred["username"], cred.get("password"))
            if cred.get("ssl"):
                client.tls_set()
            client.on_connect, client.on_disconnect, client.on_message = on_connect, on_disconnect, on_message
            client.connect(cred["host"], int(cred["port"]), 60)
            client.loop_forever(retry_first_connection=True)
        except Exception as e:
            print(f"No se pudo conectar a MQTT: {e!r}")
        time.sleep(10)


def purge():
    while True:
        with lock, db:
            db.execute("DELETE FROM messages WHERE ts < ?", (time.time() - RETENTION * 86400,))
        time.sleep(3600)


def query(sql, args=()):
    with lock:
        return [dict(r) for r in db.execute(sql, args).fetchall()]


def safe_cell(v):
    # Lo que llega por radio no debe ejecutarse como fórmula en Excel.
    s = "" if v is None else str(v)
    return "'" + s if s[:1] in ("=", "+", "@", "\t") else s


def export_csv():
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["fecha_hora", "nombre", "modelo", "id", "canal", "gateway", "payload"])
    for r in query("""SELECT m.ts, d.name, d.model, d.dev_id, d.channel, m.gateway, m.payload
                      FROM messages m JOIN devices d USING(key) ORDER BY m.id"""):
        when = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["ts"]))
        w.writerow([when] + [safe_cell(r[k]) for k in ("name", "model", "dev_id", "channel", "gateway", "payload")])
    return out.getvalue().encode("utf-8-sig")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def allowed(self):
        if os.environ.get("ALLOW_ALL") or self.client_address[0] == INGRESS_IP:
            return True
        self.send_error(403)
        return False

    def send(self, body, ctype="application/json", extra=None):
        if not isinstance(body, bytes):
            body = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if not self.allowed():
            return
        url = urlparse(self.path)
        path = url.path.rstrip("/")
        if path.endswith("api/state"):
            key = parse_qs(url.query).get("key", [""])[0]
            where, args = ("WHERE m.key=?", (key,)) if key else ("WHERE d.hidden=0", ())
            self.send({
                "mqtt": state["mqtt"],
                "now": time.time(),
                "gateways": query("SELECT * FROM gateways"),
                "devices": query("SELECT * FROM devices ORDER BY last_seen DESC"),
                "messages": query(f"""SELECT m.ts, m.key, m.payload FROM messages m JOIN devices d USING(key)
                                      {where} ORDER BY m.id DESC LIMIT 200""", args),
            })
        elif path.endswith("export.csv"):
            self.send(export_csv(), "text/csv; charset=utf-8",
                      {"Content-Disposition": 'attachment; filename="rf433.csv"'})
        else:
            with open(os.path.join(HERE, "index.html"), "rb") as f:
                self.send(f.read(), "text/html; charset=utf-8")

    def do_POST(self):
        if not self.allowed():
            return
        if not self.path.rstrip("/").endswith("api/device") or \
                self.headers.get("Content-Type", "") != "application/json":
            return self.send_error(404)
        try:
            body = json.loads(self.rfile.read(min(int(self.headers.get("Content-Length", 0)), 4096)))
            key = str(body["key"])
            with lock, db:
                if "name" in body:
                    db.execute("UPDATE devices SET name=? WHERE key=?", (str(body["name"])[:60], key))
                if "hidden" in body:
                    db.execute("UPDATE devices SET hidden=? WHERE key=?", (int(bool(body["hidden"])), key))
        except (ValueError, KeyError, TypeError):
            return self.send_error(400)
        self.send({"ok": True})


if __name__ == "__main__":
    threading.Thread(target=start_mqtt, daemon=True).start()
    threading.Thread(target=purge, daemon=True).start()
    port = int(os.environ.get("PORT", 8099))
    print(f"Interfaz en el puerto {port}")
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
