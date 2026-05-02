#!/usr/bin/env python3
"""Dashboard Météo Big Data — Flask + Kafka + Chart.js"""
import os
import sys
import json
import csv
import time
import threading
from collections import deque, defaultdict
from datetime import datetime

sys.stdout.reconfigure(encoding="utf-8")

# ── Environnement Windows ────────────────────────────────────────────────────
os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
os.environ["PATH"] = os.environ["PATH"] + r";C:\hadoop\bin"
os.environ.setdefault("JAVA_HOME", r"C:\Program Files\Java\jdk-17.0.19")

from flask import Flask, jsonify, Response

# ── Configuration ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = "meteo"
CSV_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "meteo_historique.csv")
PORT = 5000

_lock = threading.Lock()
latest_data   = {}                     # ville → dernier message
kafka_log     = deque(maxlen=60)
alerts_active = {}                     # ville → message si alerte active
kafka_status  = {"connected": False, "messages_received": 0, "last_message": None}

app = Flask(__name__)


# ── Calcul alerte ────────────────────────────────────────────────────────────
def _alert_for(d: dict) -> dict:
    try:
        temp = float(d.get("temperature") or 0)
        vent = float(d.get("vent") or 0)
    except (TypeError, ValueError):
        temp, vent = 0, 0
    if temp > 35:
        return {"level": "critical", "icon": "🔴", "message": "ALERTE CHALEUR EXTRÊME", "color": "#ef4444"}
    if temp > 30:
        return {"level": "warning",  "icon": "🟠", "message": "Température élevée",      "color": "#f97316"}
    if temp < 5:
        return {"level": "critical", "icon": "🔵", "message": "ALERTE FROID EXTRÊME",    "color": "#3b82f6"}
    if vent > 20:
        return {"level": "warning",  "icon": "🟡", "message": "ALERTE VENT FORT",         "color": "#eab308"}
    return     {"level": "normal",   "icon": "🟢", "message": "Normal",                   "color": "#22c55e"}


def _kafka_thread():
    while True:
        try:
            from kafka import KafkaConsumer
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="meteo_dashboard",
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000,
            )
            with _lock:
                kafka_status["connected"] = True
            print(f"✅  Dashboard connecté à Kafka → {KAFKA_BOOTSTRAP}")

            for msg in consumer:
                data = dict(msg.value)
                ville = data.get("ville", "?")
                alert = _alert_for(data)
                data["alerte"] = alert
                data["received_at"] = datetime.now().strftime("%H:%M:%S")
                with _lock:
                    latest_data[ville] = data
                    kafka_log.appendleft(data)
                    kafka_status["messages_received"] += 1
                    kafka_status["last_message"] = data["received_at"]
                    if alert["level"] != "normal":
                        alerts_active[ville] = data
                    elif ville in alerts_active:
                        del alerts_active[ville]

        except Exception as exc:
            with _lock:
                kafka_status["connected"] = False
            print(f"⚠️   Kafka non disponible ({exc.__class__.__name__}), retry dans 10 s...")
        time.sleep(10)


# ── Analyse Batch CSV ────────────────────────────────────────────────────────
def _batch_analysis() -> dict:
    by_ville = defaultdict(list)
    all_rows = []

    try:
        with open(CSV_FILE, "r", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                try:
                    row["temperature"] = float(row["temperature"])
                    row["humidite"]    = float(row["humidite"])
                    row["vent"]        = float(row["vent"])
                    by_ville[row["ville"]].append(row)
                    all_rows.append(row)
                except (ValueError, KeyError):
                    continue
    except FileNotFoundError:
        return {"error": f"Fichier '{os.path.basename(CSV_FILE)}' introuvable. Lance save_data.py d'abord."}
    except Exception as e:
        return {"error": str(e)}

    if not all_rows:
        return {"error": "Aucune donnée valide dans le CSV."}

    def stats(rows):
        temps = [r["temperature"] for r in rows]
        return {
            "temp_moyenne": round(sum(temps) / len(temps), 2),
            "temp_min":     round(min(temps), 2),
            "temp_max":     round(max(temps), 2),
            "humidite_moy": round(sum(r["humidite"] for r in rows) / len(rows), 1),
            "vent_moyen":   round(sum(r["vent"]     for r in rows) / len(rows), 2),
            "nb_mesures":   len(rows),
        }

    ville_stats = sorted(
        [{"ville": v, **stats(rows)} for v, rows in by_ville.items()],
        key=lambda x: x["temp_moyenne"], reverse=True,
    )
    return {
        "total_mesures":       len(all_rows),
        "ville_stats":         ville_stats,
        "hottest":             max(all_rows, key=lambda r: r["temperature"]),
        "coldest":             min(all_rows, key=lambda r: r["temperature"]),
        "alertes_historiques": sum(1 for r in all_rows if r["temperature"] > 25),
        "generated_at":        datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


# ── Routes Flask ─────────────────────────────────────────────────────────────
@app.route("/")
def index():
    resp = Response(HTML_TEMPLATE, content_type="text/html; charset=utf-8")
    resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate"
    resp.headers["Pragma"] = "no-cache"
    return resp

@app.route("/api/current")
def api_current():
    with _lock:
        return jsonify(list(latest_data.values()))

@app.route("/api/alerts")
def api_alerts():
    with _lock:
        return jsonify(list(alerts_active.values()))

@app.route("/api/kafka-log")
def api_kafka_log():
    with _lock:
        return jsonify(list(kafka_log))

@app.route("/api/status")
def api_status():
    with _lock:
        return jsonify(kafka_status)

@app.route("/api/batch")
def api_batch():
    return jsonify(_batch_analysis())


# ── Template HTML ─────────────────────────────────────────────────────────────
HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="fr" data-theme="dark">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Dashboard Météo Big Data</title>
<style>
:root {
  --bg:      #0a0a12;
  --bg2:     #0f0f1e;
  --card:    #13131f;
  --card2:   #1a1a2e;
  --border:  #1e1e38;
  --accent:  #818cf8;
  --accent2: #6366f1;
  --text1:   #e2e8f0;
  --text2:   #8892a4;
  --green:   #34d399;
  --yellow:  #fbbf24;
  --orange:  #f97316;
  --red:     #f87171;
  --blue:    #60a5fa;
  --shadow:  rgba(0,0,0,.5);
}
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:'Segoe UI',system-ui,sans-serif;background:var(--bg);color:var(--text1);min-height:100vh;transition:background .3s,color .3s}

/* ─ Header ─ */
.hdr{position:sticky;top:0;z-index:200;background:var(--card2);border-bottom:1px solid var(--border);padding:.85rem 1.75rem;display:flex;align-items:center;justify-content:space-between;backdrop-filter:blur(12px)}
.hdr-left{display:flex;align-items:center;gap:.75rem}
.hdr-left h1{font-size:1.3rem;font-weight:700;background:linear-gradient(135deg,var(--accent),#c084fc);-webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text}
.hdr-sub{font-size:.7rem;color:var(--text2);margin-top:2px}
.hdr-right{display:flex;align-items:center;gap:.75rem}
.upd{font-size:.72rem;color:var(--text2)}
.badge{display:flex;align-items:center;gap:.35rem;padding:.3rem .7rem;border-radius:20px;font-size:.75rem;font-weight:600;border:1px solid;transition:all .3s}
.badge.ok{background:rgba(52,211,153,.12);border-color:var(--green);color:var(--green)}
.badge.ko{background:rgba(248,113,113,.12);border-color:var(--red);color:var(--red)}
.dot{width:7px;height:7px;border-radius:50%;background:currentColor;animation:pulse 2s infinite}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}
.ibtn{background:var(--card2);border:1px solid var(--border);color:var(--text1);width:36px;height:36px;border-radius:9px;cursor:pointer;font-size:1rem;display:flex;align-items:center;justify-content:center;transition:all .2s}
.ibtn:hover{background:var(--accent);border-color:var(--accent);transform:scale(1.08)}

/* ─ Stats Row ─ */
.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:1rem;padding:1.25rem 1.75rem}
.sc{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:1.1rem 1.2rem;display:flex;align-items:center;gap:.9rem;transition:transform .2s,box-shadow .2s}
.sc:hover{transform:translateY(-2px);box-shadow:0 8px 24px var(--shadow)}
.si{width:48px;height:48px;border-radius:12px;display:flex;align-items:center;justify-content:center;font-size:1.4rem;flex-shrink:0}
.si.v{background:rgba(129,140,248,.14)} .si.a{background:rgba(248,113,113,.14)}
.si.m{background:rgba(52,211,153,.14)}  .si.t{background:rgba(251,191,36,.14)}
.sv{font-size:1.9rem;font-weight:700;line-height:1}
.sl{font-size:.75rem;color:var(--text2);margin-top:3px}

/* ─ Layout ─ */
.wrap{padding:0 1.75rem 1.75rem}
.grid2{display:grid;grid-template-columns:1fr 320px;gap:1.25rem;margin-bottom:1.25rem}
.grid2.rev{grid-template-columns:1fr 320px}
.card{background:var(--card);border:1px solid var(--border);border-radius:16px;overflow:hidden}
.ch{display:flex;align-items:center;justify-content:space-between;padding:.95rem 1.35rem;border-bottom:1px solid var(--border)}
.ct{font-size:.88rem;font-weight:600;display:flex;align-items:center;gap:.45rem}
.cb{padding:1.35rem}
.cb0{padding:0}

/* ─ Chart ─ */
.chartbox{position:relative;height:290px}

/* ─ Tab buttons ─ */
.tabs{display:flex;gap:.4rem}
.tab{padding:.3rem .7rem;border-radius:7px;border:1px solid var(--border);background:var(--card2);color:var(--text2);font-size:.75rem;font-weight:600;cursor:pointer;transition:all .2s}
.tab:hover,.tab.active{background:var(--accent);border-color:var(--accent);color:#fff}

/* ─ City Cards ─ */
.cgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:.9rem;margin-bottom:1.25rem}
.cc{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:1.1rem;transition:transform .2s,box-shadow .2s,border-color .3s;cursor:default}
.cc:hover{transform:translateY(-3px);box-shadow:0 10px 28px var(--shadow)}
.cc-top{display:flex;justify-content:space-between;align-items:start;margin-bottom:.3rem}
.cc-name{font-size:.95rem;font-weight:600}
.cc-country{font-size:.7rem;color:var(--text2)}
.cc-time{font-size:.65rem;color:var(--text2)}
.cc-temp{font-size:2.2rem;font-weight:700;line-height:1.1;margin:.3rem 0}
.cc-desc{font-size:.75rem;color:var(--text2);text-transform:capitalize;margin-bottom:.4rem}
.cc-row{display:flex;gap:.9rem;font-size:.75rem;color:var(--text2);margin-bottom:.5rem}
.cc-pill{display:inline-flex;align-items:center;gap:.25rem;padding:.2rem .55rem;border-radius:20px;font-size:.68rem;font-weight:600}

/* ─ Alert List ─ */
.alist{max-height:320px;overflow-y:auto;scrollbar-width:thin;scrollbar-color:var(--border) transparent}
.ai{padding:.85rem 1.35rem;border-bottom:1px solid var(--border);display:flex;align-items:center;gap:.65rem;animation:sli .3s ease}
.ai:last-child{border-bottom:none}
@keyframes sli{from{opacity:0;transform:translateY(-8px)}to{opacity:1;transform:translateY(0)}}
.ai-ico{font-size:1.2rem}
.ai-info{flex:1}
.ai-v{font-weight:600;font-size:.85rem}
.ai-m{font-size:.73rem}
.ai-temp{font-size:1.05rem;font-weight:700}
.cnt-badge{padding:.18rem .55rem;border-radius:10px;font-size:.7rem;font-weight:700;background:rgba(248,113,113,.15);color:var(--red)}

/* ─ Kafka Log ─ */
.klog{max-height:320px;overflow-y:auto;scrollbar-width:thin;scrollbar-color:var(--border) transparent}
.li{padding:.65rem 1.35rem;border-bottom:1px solid var(--border);display:flex;align-items:center;gap:.6rem;font-size:.78rem;animation:sli .3s ease}
.li:last-child{border-bottom:none}
.lt{color:var(--accent);font-family:monospace;min-width:55px;font-size:.72rem}
.lv{font-weight:600;min-width:85px}
.ld{color:var(--text2);flex:1;overflow:hidden;white-space:nowrap;text-overflow:ellipsis}
.lpill{padding:.12rem .45rem;border-radius:9px;font-size:.65rem;font-weight:700;white-space:nowrap;flex-shrink:0}

/* ─ Batch ─ */
.batch-highlights{display:grid;grid-template-columns:1fr 1fr;gap:.9rem;margin-bottom:1.1rem}
.bh{background:var(--card2);border:1px solid var(--border);border-radius:12px;padding:1.1rem;text-align:center}
.bh .bl{font-size:.73rem;color:var(--text2);margin-bottom:.35rem}
.bh .bv{font-size:1.7rem;font-weight:700}
.bh .bs{font-size:.75rem;color:var(--text2);margin-top:.2rem}
.tbl-wrap{overflow-x:auto;border-radius:12px;border:1px solid var(--border)}
table{width:100%;border-collapse:collapse;font-size:.8rem}
thead{background:var(--card2);border-bottom:2px solid var(--border)}
th{padding:.8rem 1rem;text-align:left;font-size:.7rem;font-weight:700;text-transform:uppercase;letter-spacing:.4px;color:var(--text2)}
td{padding:.75rem 1rem;border-bottom:1px solid var(--border)}
tr:last-child td{border-bottom:none}
tr:hover td{background:var(--card2)}

/* ─ Misc ─ */
.btn{display:inline-flex;align-items:center;gap:.35rem;padding:.38rem .85rem;border-radius:8px;border:1px solid var(--border);background:var(--card2);color:var(--text1);font-size:.78rem;font-weight:600;cursor:pointer;transition:all .2s}
.btn:hover{background:var(--accent);border-color:var(--accent);color:#fff}
.btn.pri{background:var(--accent);border-color:var(--accent);color:#fff}
.btn.pri:hover{background:var(--accent2)}
.btn:disabled{opacity:.5;cursor:not-allowed}
.empty{text-align:center;padding:2.5rem 1rem;color:var(--text2)}
.empty .ei{font-size:2rem;margin-bottom:.6rem}
.empty p{font-size:.82rem}
.spin{display:inline-block;width:13px;height:13px;border:2px solid rgba(255,255,255,.3);border-top-color:#fff;border-radius:50%;animation:sp .7s linear infinite}
@keyframes sp{to{transform:rotate(360deg)}}
@media(max-width:900px){.grid2{grid-template-columns:1fr}.stats{grid-template-columns:repeat(2,1fr)}}
@media(max-width:600px){.stats{grid-template-columns:1fr 1fr}.cgrid{grid-template-columns:repeat(2,1fr)}}
</style>
</head>
<body>

<!-- ═══ Header ═══════════════════════════════════════════════════════════════ -->
<div class="hdr">
  <div class="hdr-left">
    <span style="font-size:1.7rem">🌤️</span>
    <div>
      <h1>Dashboard Météo Big Data</h1>
      <div class="hdr-sub">Kafka 3.7 • PySpark 4.1.1 • Temps réel</div>
    </div>
  </div>
  <div class="hdr-right">
    <div class="upd" id="last-upd">—</div>
    <div class="badge ko" id="kafka-badge"><div class="dot"></div><span>Kafka</span></div>
    <button class="ibtn" onclick="toggleTheme()" id="theme-btn" title="Dark / Light">🌙</button>
    <button class="ibtn" onclick="fetchAll()" title="Actualiser">🔄</button>
  </div>
</div>

<!-- ═══ Stats ════════════════════════════════════════════════════════════════ -->
<div class="stats">
  <div class="sc"><div class="si v">🌍</div><div><div class="sv" id="s-villes">0</div><div class="sl">Villes actives</div></div></div>
  <div class="sc"><div class="si a">⚡</div><div><div class="sv" id="s-alertes">0</div><div class="sl">Alertes actives</div></div></div>
  <div class="sc"><div class="si m">📨</div><div><div class="sv" id="s-msgs">0</div><div class="sl">Messages reçus</div></div></div>
  <div class="sc"><div class="si t">🌡️</div><div><div class="sv" id="s-avg">—</div><div class="sl">Temp. moyenne</div></div></div>
</div>

<!-- ═══ Contenu principal ════════════════════════════════════════════════════ -->
<div class="wrap">

  <!-- Ligne 1 : Graphique principal + Alertes -->
  <div class="grid2">
    <div class="card">
      <div class="ch">
        <div class="ct">🌡️ Données météo en temps réel</div>
        <div class="tabs">
          <button class="tab active" onclick="switchChart('temp')"  id="tab-temp">Température</button>
          <button class="tab"        onclick="switchChart('humid')" id="tab-humid">Humidité</button>
          <button class="tab"        onclick="switchChart('vent')"  id="tab-vent">Vent</button>
        </div>
      </div>
      <div class="cb"><div class="chartbox"><canvas id="mainChart"></canvas></div></div>
    </div>

    <div class="card">
      <div class="ch">
        <div class="ct">⚡ Alertes actives</div>
        <span class="cnt-badge" id="alert-cnt">0</span>
      </div>
      <div class="alist cb0" id="alert-list">
        <div class="empty"><div class="ei">✅</div><p>Aucune alerte active</p></div>
      </div>
    </div>
  </div>

  <!-- Ligne 2 : Cards villes -->
  <div class="cgrid" id="cities-grid">
    <div class="empty" style="grid-column:1/-1"><div class="ei">🌐</div><p>En attente des données villes…</p></div>
  </div>

  <!-- Ligne 3 : Humidité/Vent + Log Kafka -->
  <div class="grid2">
    <div class="card">
      <div class="ch"><div class="ct">💧 Humidité & Vent par ville</div></div>
      <div class="cb"><div class="chartbox"><canvas id="secChart"></canvas></div></div>
    </div>

    <div class="card">
      <div class="ch">
        <div class="ct">📡 Log Kafka live</div>
        <button class="btn" onclick="clearLog()">Vider</button>
      </div>
      <div class="klog cb0" id="kafka-log">
        <div class="empty"><div class="ei">📡</div><p>En attente des messages Kafka…</p></div>
      </div>
    </div>
  </div>

  <!-- Ligne 4 : Spark Batch -->
  <div class="card" style="margin-top:0">
    <div class="ch">
      <div class="ct">📊 Analyse Spark Batch — meteo_historique.csv</div>
      <button class="btn pri" onclick="fetchBatch()" id="batch-btn">
        <span id="batch-spin" style="display:none" class="spin"></span>
        🚀 Lancer l'analyse
      </button>
    </div>
    <div class="cb" id="batch-body">
      <div class="empty"><div class="ei">📊</div><p>Clique sur "Lancer l'analyse" pour voir les statistiques Spark Batch</p></div>
    </div>
  </div>

</div><!-- /wrap -->

<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<script>
// ═══ État ═══════════════════════════════════════════════════════════════════
let currentData = [];
let logItems    = [];
let totalMsgs   = 0;
let activeChart = 'temp';
let mainChart   = null;
let secChart    = null;
const MAX_LOG   = 60;

// ═══ Couleurs ════════════════════════════════════════════════════════════════
function tempColor(t) {
  if (t > 35) return '#f87171';
  if (t > 30) return '#f97316';
  if (t > 25) return '#fbbf24';
  if (t > 15) return '#34d399';
  if (t > 5)  return '#60a5fa';
  return '#818cf8';
}
function cssVar(v) {
  return getComputedStyle(document.documentElement).getPropertyValue(v).trim();
}

// ═══ Thème (injection inline — fiable dans tous les navigateurs) ══════════════
const THEMES = {
  dark: {
    '--bg':'#0a0a12','--bg2':'#0f0f1e','--card':'#13131f','--card2':'#1a1a2e',
    '--border':'#1e1e38','--accent':'#818cf8','--accent2':'#6366f1',
    '--text1':'#e2e8f0','--text2':'#8892a4','--green':'#34d399',
    '--yellow':'#fbbf24','--orange':'#f97316','--red':'#f87171',
    '--blue':'#60a5fa','--shadow':'rgba(0,0,0,.5)'
  },
  light: {
    '--bg':'#f1f5f9','--bg2':'#e8eef5','--card':'#ffffff','--card2':'#f8fafc',
    '--border':'#dde3ee','--accent':'#6366f1','--accent2':'#4f46e5',
    '--text1':'#1e293b','--text2':'#64748b','--green':'#059669',
    '--yellow':'#b45309','--orange':'#c2410c','--red':'#dc2626',
    '--blue':'#1d4ed8','--shadow':'rgba(0,0,0,.1)'
  }
};
function applyTheme(name) {
  const vars = THEMES[name] || THEMES.dark;
  const root = document.documentElement;
  for (const [k, v] of Object.entries(vars)) root.style.setProperty(k, v);
  root.setAttribute('data-theme', name);
  localStorage.setItem('theme', name);
}
function toggleTheme() {
  const isDark = document.documentElement.getAttribute('data-theme') === 'dark';
  applyTheme(isDark ? 'light' : 'dark');
  document.getElementById('theme-btn').textContent = isDark ? '☀️' : '🌙';
  setTimeout(updateChartsTheme, 50);
}
// Init thème immédiat
(function() {
  const t = localStorage.getItem('theme') || 'dark';
  applyTheme(t);
  const btn = document.getElementById('theme-btn');
  if (btn) btn.textContent = t === 'dark' ? '🌙' : '☀️';
})();

// ═══ Helpers ══════════════════════════════════════════════════════════════════
function emptyHTML(icon, msg) {
  return `<div class="empty"><div class="ei">${icon}</div><p>${msg}</p></div>`;
}

// ═══ API Calls ════════════════════════════════════════════════════════════════
async function fetchAll() {
  await Promise.all([fetchCurrent(), fetchAlerts(), fetchLog(), fetchStatus()]);
  document.getElementById('last-upd').textContent =
    'Mis à jour : ' + new Date().toLocaleTimeString('fr-FR');
}

async function fetchCurrent() {
  try {
    const r = await fetch('/api/current');
    currentData = await r.json();
    updateStats(); refreshCharts(); refreshCities();
  } catch {}
}

async function fetchAlerts() {
  try {
    const r = await fetch('/api/alerts');
    renderAlerts(await r.json());
  } catch {}
}

async function fetchLog() {
  try {
    const r = await fetch('/api/kafka-log');
    logItems = await r.json();
    renderLog();
  } catch {}
}

async function fetchStatus() {
  try {
    const r = await fetch('/api/status');
    const s = await r.json();
    updateKafkaBadge(s.connected);
    totalMsgs = s.messages_received;
    document.getElementById('s-msgs').textContent = totalMsgs;
  } catch {}
}

async function fetchBatch() {
  const btn  = document.getElementById('batch-btn');
  const spin = document.getElementById('batch-spin');
  btn.disabled = true;
  spin.style.display = 'inline-block';
  try {
    const r = await fetch('/api/batch');
    renderBatch(await r.json());
  } catch {
    document.getElementById('batch-body').innerHTML = emptyHTML('❌', "Erreur lors de l'analyse batch.");
  } finally {
    btn.disabled = false;
    spin.style.display = 'none';
  }
}

// ═══ Stats ════════════════════════════════════════════════════════════════════
function updateStats() {
  document.getElementById('s-villes').textContent = currentData.length;
  const al = currentData.filter(d => d.alerte && d.alerte.level !== 'normal').length;
  document.getElementById('s-alertes').textContent = al;
  if (currentData.length) {
    const avg = currentData.reduce((s, d) => s + (d.temperature || 0), 0) / currentData.length;
    document.getElementById('s-avg').textContent = avg.toFixed(1) + '°C';
  }
}

// ═══ Charts ════════════════════════════════════════════════════════════════════
function chartDefaults() {
  const textC = cssVar('--text2');
  const gridC = cssVar('--border');
  return {
    responsive: true, maintainAspectRatio: false,
    animation: { duration: 400 },
    plugins: { legend: { display: false } },
    scales: {
      x: { ticks: { color: textC, font: { size: 10 } }, grid: { color: gridC } },
      y: { ticks: { color: textC, font: { size: 10 } }, grid: { color: gridC } }
    }
  };
}

function initCharts() {
  if (typeof Chart === 'undefined') {
    document.getElementById('mainChart').parentElement.innerHTML =
      '<div class="empty"><div class="ei">📶</div><p>Chart.js non chargé (vérifie ta connexion internet)</p></div>';
    document.getElementById('secChart').parentElement.innerHTML =
      '<div class="empty"><div class="ei">📶</div><p>Chart.js non chargé</p></div>';
    return;
  }
  const def = chartDefaults();
  mainChart = new Chart(document.getElementById('mainChart').getContext('2d'), {
    type: 'bar',
    data: { labels: [], datasets: [{ data: [], backgroundColor: [], borderRadius: 7, borderSkipped: false }] },
    options: { ...def, plugins: { ...def.plugins, tooltip: { callbacks: { label: c => c.raw + '°C' } } } }
  });
  secChart = new Chart(document.getElementById('secChart').getContext('2d'), {
    type: 'bar',
    data: {
      labels: [],
      datasets: [
        { label: 'Humidité (%)', data: [], backgroundColor: 'rgba(96,165,250,.65)',  borderRadius: 7 },
        { label: 'Vent (m/s)',   data: [], backgroundColor: 'rgba(129,140,248,.65)', borderRadius: 7 }
      ]
    },
    options: {
      ...def,
      plugins: { legend: { display: true, labels: { color: cssVar('--text2'), font: { size: 11 }, boxWidth: 12 } } }
    }
  });
}

function sortedByTemp() {
  return [...currentData].sort((a, b) => b.temperature - a.temperature);
}

function refreshCharts() {
  if (!currentData.length || !mainChart) return;
  const s = sortedByTemp();
  const labels = s.map(d => d.ville);

  if (activeChart === 'temp') {
    mainChart.data.datasets[0].data = s.map(d => +(d.temperature || 0).toFixed(1));
    mainChart.data.datasets[0].backgroundColor = s.map(d => tempColor(d.temperature));
    mainChart.options.plugins.tooltip = { callbacks: { label: c => c.raw + ' °C' } };
  } else if (activeChart === 'humid') {
    mainChart.data.datasets[0].data = s.map(d => +(d.humidite || 0).toFixed(1));
    mainChart.data.datasets[0].backgroundColor = s.map(() => 'rgba(96,165,250,.7)');
    mainChart.options.plugins.tooltip = { callbacks: { label: c => c.raw + ' %' } };
  } else {
    mainChart.data.datasets[0].data = s.map(d => +(d.vent || 0).toFixed(1));
    mainChart.data.datasets[0].backgroundColor = s.map(() => 'rgba(251,191,36,.7)');
    mainChart.options.plugins.tooltip = { callbacks: { label: c => c.raw + ' m/s' } };
  }
  mainChart.data.labels = labels;
  mainChart.update();

  secChart.data.labels = labels;
  secChart.data.datasets[0].data = s.map(d => +(d.humidite || 0).toFixed(1));
  secChart.data.datasets[1].data = s.map(d => +(d.vent || 0).toFixed(1));
  secChart.update();
}

function switchChart(type) {
  activeChart = type;
  ['temp','humid','vent'].forEach(t => {
    document.getElementById('tab-' + t).classList.toggle('active', t === type);
  });
  refreshCharts();
}

function updateChartsTheme() {
  if (!mainChart) return;
  const tc = cssVar('--text2'), gc = cssVar('--border');
  [mainChart, secChart].forEach(ch => {
    if (!ch) return;
    ch.options.scales.x.ticks.color = tc; ch.options.scales.x.grid.color = gc;
    ch.options.scales.y.ticks.color = tc; ch.options.scales.y.grid.color = gc;
    if (ch.options.plugins.legend.labels) ch.options.plugins.legend.labels.color = tc;
    ch.update();
  });
}

// ═══ City Cards ════════════════════════════════════════════════════════════════
function refreshCities() {
  const grid = document.getElementById('cities-grid');
  if (!currentData.length) return;
  const s = sortedByTemp();
  grid.innerHTML = s.map(d => {
    const al = d.alerte || { level:'normal', icon:'🟢', message:'Normal', color:'#22c55e' };
    const tc = tempColor(d.temperature || 0);
    const highlight = al.level !== 'normal' ? `border-color:${al.color}55` : '';
    return `<div class="cc" style="${highlight}">
      <div class="cc-top">
        <div><div class="cc-name">${d.ville}</div><div class="cc-country">${d.pays || ''}</div></div>
        <div class="cc-time">${d.received_at || ''}</div>
      </div>
      <div class="cc-temp" style="color:${tc}">${(d.temperature||0).toFixed(1)}°C</div>
      <div class="cc-desc">${d.description || ''}</div>
      <div class="cc-row"><span>💧 ${(d.humidite||0).toFixed(0)}%</span><span>💨 ${(d.vent||0).toFixed(1)} m/s</span></div>
      <div class="cc-pill" style="background:${al.color}18;color:${al.color}">${al.icon} ${al.message}</div>
    </div>`;
  }).join('');
}

// ═══ Alertes ═════════════════════════════════════════════════════════════════
function renderAlerts(alerts) {
  document.getElementById('alert-cnt').textContent = alerts.length;
  const el = document.getElementById('alert-list');
  if (!alerts.length) { el.innerHTML = emptyHTML('✅', 'Aucune alerte active'); return; }
  el.innerHTML = alerts.map(a => {
    const al = a.alerte || { icon:'⚠️', message:'Alerte', color:'#fbbf24' };
    return `<div class="ai">
      <div class="ai-ico">${al.icon}</div>
      <div class="ai-info">
        <div class="ai-v">${a.ville} <span style="font-size:.7rem;color:var(--text2)">${a.pays||''}</span></div>
        <div class="ai-m" style="color:${al.color}">${al.message}</div>
        <div class="ai-m" style="color:var(--text2)">${a.description||''} • 💨 ${(a.vent||0).toFixed(1)} m/s</div>
      </div>
      <div class="ai-temp" style="color:${tempColor(a.temperature||0)}">${(a.temperature||0).toFixed(1)}°C</div>
    </div>`;
  }).join('');
}

// ═══ Log Kafka ════════════════════════════════════════════════════════════════
function addLog(msg) {
  logItems.unshift(msg);
  if (logItems.length > MAX_LOG) logItems.length = MAX_LOG;
  renderLog();
}
function clearLog() { logItems = []; renderLog(); }
function renderLog() {
  const el = document.getElementById('kafka-log');
  if (!logItems.length) { el.innerHTML = emptyHTML('📡', 'En attente des messages Kafka…'); return; }
  el.innerHTML = logItems.map(m => {
    const al = m.alerte || { level:'normal', icon:'🟢', color:'#22c55e' };
    return `<div class="li">
      <span class="lt">${m.received_at||''}</span>
      <span class="lv">${m.ville}</span>
      <span style="font-weight:700;color:${tempColor(m.temperature||0)};min-width:55px">${(m.temperature||0).toFixed(1)}°C</span>
      <span class="ld">${m.description||''}</span>
      <span class="lpill" style="background:${al.color}18;color:${al.color}">${al.icon}</span>
    </div>`;
  }).join('');
}

// ═══ Kafka Badge ══════════════════════════════════════════════════════════════
function updateKafkaBadge(ok) {
  const b = document.getElementById('kafka-badge');
  b.className = 'badge ' + (ok ? 'ok' : 'ko');
  b.querySelector('span').textContent = ok ? 'Kafka ✓' : 'Kafka ✗';
}

// ═══ Batch ════════════════════════════════════════════════════════════════════
function renderBatch(d) {
  const body = document.getElementById('batch-body');
  if (d.error) {
    body.innerHTML = `<div class="empty"><div class="ei">⚠️</div><p>${d.error}</p></div>`; return;
  }
  const rows = d.ville_stats.map((v,i) => `<tr>
    <td style="color:var(--text2);font-weight:600">${i+1}</td>
    <td><strong>${v.ville}</strong></td>
    <td style="color:${tempColor(v.temp_moyenne)};font-weight:700">${v.temp_moyenne}°C</td>
    <td style="color:var(--blue)">${v.temp_min}°C</td>
    <td style="color:var(--orange)">${v.temp_max}°C</td>
    <td>💧 ${v.humidite_moy}%</td>
    <td>💨 ${v.vent_moyen} m/s</td>
    <td style="color:var(--text2)">${v.nb_mesures}</td>
  </tr>`).join('');

  body.innerHTML = `
  <div style="font-size:.75rem;color:var(--text2);margin-bottom:1rem">
    📁 <strong>${d.total_mesures}</strong> mesures •
    ⚠️ <strong>${d.alertes_historiques}</strong> enregistrements temp > 25°C •
    Généré le ${d.generated_at}
  </div>
  <div class="batch-highlights">
    <div class="bh" style="border-color:#f9731655">
      <div class="bl">🔥 Ville la plus chaude</div>
      <div class="bv" style="color:var(--orange)">${(d.hottest.temperature||0).toFixed(1)}°C</div>
      <div class="bs">${d.hottest.ville} — ${d.hottest.timestamp||''}</div>
    </div>
    <div class="bh" style="border-color:#60a5fa55">
      <div class="bl">🧊 Ville la plus froide</div>
      <div class="bv" style="color:var(--blue)">${(d.coldest.temperature||0).toFixed(1)}°C</div>
      <div class="bs">${d.coldest.ville} — ${d.coldest.timestamp||''}</div>
    </div>
  </div>
  <div class="tbl-wrap">
    <table>
      <thead><tr>
        <th>#</th><th>Ville</th><th>Moy.</th><th>Min</th><th>Max</th>
        <th>Humidité</th><th>Vent</th><th>Mesures</th>
      </tr></thead>
      <tbody>${rows}</tbody>
    </table>
  </div>`;
}

try { initCharts(); } catch(e) { console.error('initCharts:', e); }
fetchAll();
setInterval(fetchStatus, 5000);
setInterval(fetchAll,   30000);
</script>
</body>
</html>"""


# ── Main ─────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    t = threading.Thread(target=_kafka_thread, daemon=True, name="kafka-consumer")
    t.start()
    print("=" * 55)
    print("  🌤️  Dashboard Météo Big Data")
    print(f"  🌐  http://localhost:{PORT}")
    print("=" * 55)
    print("  APIs disponibles :")
    print(f"    GET /api/current    → données temps réel")
    print(f"    GET /api/alerts     → alertes actives")
    print(f"    GET /api/kafka-log  → log des messages")
    print(f"    GET /api/batch      → analyse CSV")
    print(f"    GET /api/status     → statut Kafka")
    print("=" * 55)
    app.run(host="0.0.0.0", port=PORT, debug=False, use_reloader=False)
