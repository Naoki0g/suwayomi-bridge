#!/usr/bin/env python3
"""Mini Painel Web e endpoint /status para monitoramento e gerenciamento do proxy.

Modulo sem dependencias externas (apenas stdlib Python), integrado ao proxy_service.py.
"""

from __future__ import annotations

import glob
import json
import os
import platform
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

START_TIME = time.time()
START_ISO = time.strftime("%Y-%m-%d %H:%M:%S")

_METRICS_LOCK = threading.Lock()
_METRICS = {
    "total_requests": 0,
    "ok_2xx": 0,
    "err_4xx": 0,
    "err_5xx": 0,
    "routes": {},  # route_key -> {ok, err, last_status, last_ts}
}


def _route_group(path: str) -> str:
    if not path or path == "/":
        return "/"
    parts = [p for p in path.split("/") if p]
    if not parts:
        return "/"
    if len(parts) >= 2 and parts[0] not in ("api", "proxy", "image", "admin", "status", "health"):
        return f"/{parts[0]}/{parts[1]}"
    return f"/{parts[0]}"


def record_request(path: str, status: int) -> None:
    if path.startswith("/admin") or path in ("/health", "/status"):
        return
    group = _route_group(path)
    now_str = time.strftime("%H:%M:%S")
    with _METRICS_LOCK:
        _METRICS["total_requests"] += 1
        if 200 <= status < 400:
            _METRICS["ok_2xx"] += 1
        elif 400 <= status < 500:
            _METRICS["err_4xx"] += 1
        else:
            _METRICS["err_5xx"] += 1

        r = _METRICS["routes"].get(group)
        if r is None:
            if len(_METRICS["routes"]) > 64:
                _METRICS["routes"].clear()
            r = {"ok": 0, "err": 0, "last_status": status, "last_ts": now_str}
            _METRICS["routes"][group] = r
        if 200 <= status < 400:
            r["ok"] += 1
        else:
            r["err"] += 1
        r["last_status"] = status
        r["last_ts"] = now_str


def _read_first_line(path: str) -> str | None:
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            return f.readline().strip()
    except Exception:
        return None


def _get_battery_info() -> dict | None:
    bat_dir = "/sys/class/power_supply/battery"
    if not os.path.isdir(bat_dir):
        return None
    cap = _read_first_line(os.path.join(bat_dir, "capacity"))
    st = _read_first_line(os.path.join(bat_dir, "status"))
    temp = _read_first_line(os.path.join(bat_dir, "temp"))
    temp_c = None
    if temp and temp.lstrip("-").isdigit():
        temp_c = round(int(temp) / 10.0, 1)
    return {
        "level": int(cap) if cap and cap.isdigit() else None,
        "status": st or "unknown",
        "temp_c": temp_c,
    }


def _check_tcp(host: str, port: int, timeout: float = 0.8) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except Exception:
        return False


def _get_cache_stats(cache_dir: str) -> dict:
    files = 0
    total_bytes = 0
    try:
        if os.path.isdir(cache_dir):
            for entry in os.scandir(cache_dir):
                if entry.is_file():
                    files += 1
                    try:
                        total_bytes += entry.stat().st_size
                    except OSError:
                        pass
    except Exception:
        pass
    return {
        "dir": cache_dir,
        "files": files,
        "size_mb": round(total_bytes / (1024 * 1024), 2),
    }


def _list_plugins(extensions_dir: str, loaded_modules: dict) -> list[dict]:
    result = []
    loaded_names = {os.path.basename(p) for p in loaded_modules.keys()}
    if os.path.isdir(extensions_dir):
        for path in sorted(glob.glob(os.path.join(extensions_dir, "*.py"))):
            name = os.path.basename(path)
            if name.startswith("_"):
                continue
            result.append({"name": name, "loaded": name in loaded_names})
    return result


def build_status_payload(base_dir: str, cache_dir: str, extensions_dir: str, loaded_modules: dict, port: int) -> dict:
    uptime_sec = int(time.time() - START_TIME)
    with _METRICS_LOCK:
        metrics_copy = {
            "total_requests": _METRICS["total_requests"],
            "ok_2xx": _METRICS["ok_2xx"],
            "err_4xx": _METRICS["err_4xx"],
            "err_5xx": _METRICS["err_5xx"],
            "routes": {k: dict(v) for k, v in _METRICS["routes"].items()},
        }
    return {
        "status": "ok",
        "uptime_sec": uptime_sec,
        "started_at": START_ISO,
        "now": time.strftime("%Y-%m-%d %H:%M:%S"),
        "pid": os.getpid(),
        "port": port,
        "python": platform.python_version(),
        "machine": platform.machine(),
        "is_android": os.path.isdir("/system/bin") and os.path.exists("/system/build.prop"),
        "battery": _get_battery_info(),
        "warp_tunnel_11080": _check_tcp("127.0.0.1", 11080),
        "plugins": _list_plugins(extensions_dir, loaded_modules),
        "cache": _get_cache_stats(cache_dir),
        "metrics": metrics_copy,
    }


def _tail_file(path: str, lines: int = 80) -> str:
    if not os.path.isfile(path):
        return f"(arquivo não encontrado: {path})"
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            chunk_size = min(size, 65536)
            f.seek(max(0, size - chunk_size))
            data = f.read().decode("utf-8", errors="replace")
        parts = data.splitlines()
        return "\n".join(parts[-lines:])
    except Exception as exc:
        return f"(erro ao ler log: {exc})"


def _check_auth(handler, qs: dict) -> bool:
    expected = os.environ.get("ADMIN_TOKEN", "").strip()
    if not expected:
        return True
    provided = (
        handler.headers.get("X-Admin-Token")
        or (qs.get("token", [""])[0] if qs else "")
        or ""
    ).strip()
    return provided == expected


def _run_self_tests(port: int) -> list[dict]:
    tests: list[tuple[str, str]] = [("Local Health", f"http://127.0.0.1:{port}/health")]
    raw_targets = os.environ.get("ADMIN_TEST_TARGETS", "").strip()
    if raw_targets:
        # Format: Label1=path_or_query;Label2=path_or_query
        for item in raw_targets.split(";"):
            item = item.strip()
            if "=" in item:
                label, rel = item.split("=", 1)
                rel = rel.strip()
                url = rel if rel.startswith("http") else f"http://127.0.0.1:{port}{rel}"
                tests.append((label.strip(), url))

    results = []
    for label, url in tests:
        t0 = time.monotonic()
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=18) as resp:
                body = resp.read(200).decode("utf-8", errors="replace")
                results.append(
                    {
                        "name": label,
                        "ok": 200 <= resp.status < 300,
                        "status": resp.status,
                        "ms": int((time.monotonic() - t0) * 1000),
                        "preview": body[:140],
                    }
                )
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read(200).decode("utf-8", errors="replace")
            except Exception:
                pass
            results.append(
                {
                    "name": label,
                    "ok": False,
                    "status": e.code,
                    "ms": int((time.monotonic() - t0) * 1000),
                    "preview": body[:140] or str(e),
                }
            )
        except Exception as exc:
            results.append(
                {
                    "name": label,
                    "ok": False,
                    "status": 0,
                    "ms": int((time.monotonic() - t0) * 1000),
                    "preview": str(exc)[:140],
                }
            )
    return results


def _clear_cache(cache_dir: str) -> dict:
    removed = 0
    freed = 0
    if os.path.isdir(cache_dir):
        for entry in os.scandir(cache_dir):
            if entry.is_file():
                try:
                    sz = entry.stat().st_size
                    os.unlink(entry.path)
                    removed += 1
                    freed += sz
                except OSError:
                    pass
    return {"removed_files": removed, "freed_mb": round(freed / (1024 * 1024), 2)}


def _refresh_plugin_keys(loaded_modules: dict, extensions_dir: str) -> list[dict]:
    results = []
    for path, (_, mod) in list(loaded_modules.items()):
        name = os.path.basename(path)
        fn = getattr(mod, "refresh_crypto_material", None)
        get_sess = getattr(mod, "_get_session", None)
        if callable(fn):
            try:
                sess = get_sess(False) if callable(get_sess) else None
                ok = bool(fn(sess)) if sess is not None else bool(fn())
                results.append({"plugin": name, "refreshed": ok})
            except Exception as exc:
                results.append({"plugin": name, "refreshed": False, "error": str(exc)})
    if not results:
        results.append({"plugin": "none", "refreshed": False, "note": "Nenhum plugin carregado com refresh_crypto_material"})
    return results


ADMIN_HTML = r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Suwayomi Bridge — Painel de Gerenciamento</title>
<style>
  :root {
    --bg: #0d1117; --card: #161b22; --border: #30363d; --text: #e6edf3;
    --muted: #8b949e; --ok: #3fb950; --warn: #d29922; --err: #f85149; --accent: #58a6ff;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; background: var(--bg); color: var(--text); }
  .wrap { max-width: 1020px; margin: 0 auto; padding: 16px; }
  header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 16px; }
  h1 { font-size: 1.25rem; margin: 0; display: flex; align-items: center; gap: 8px; }
  .dot { width: 10px; height: 10px; border-radius: 50%; background: var(--muted); display: inline-block; }
  .dot.ok { background: var(--ok); box-shadow: 0 0 8px var(--ok); }
  .dot.err { background: var(--err); box-shadow: 0 0 8px var(--err); }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 16px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px; }
  .label { font-size: 0.78rem; color: var(--muted); text-transform: uppercase; letter-spacing: .04em; }
  .val { font-size: 1.35rem; font-weight: 600; margin-top: 4px; }
  .sub { font-size: 0.8rem; color: var(--muted); margin-top: 4px; }
  .actions { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 16px; }
  button { background: #21262d; color: var(--text); border: 1px solid var(--border); border-radius: 8px; padding: 9px 14px; font-size: 0.88rem; cursor: pointer; font-weight: 500; }
  button:hover { border-color: var(--accent); }
  button.primary { background: #1f6feb; border-color: #1f6feb; color: #fff; }
  button.danger { background: #3b171b; border-color: #f8514966; color: #ff7b72; }
  button:disabled { opacity: 0.55; cursor: wait; }
  table { width: 100%; border-collapse: collapse; font-size: 0.88rem; }
  th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 500; }
  .badge { padding: 2px 8px; border-radius: 999px; font-size: 0.75rem; font-weight: 600; }
  .badge.ok { background: #23863633; color: var(--ok); }
  .badge.err { background: #f8514933; color: var(--err); }
  .tabs { display: flex; gap: 8px; margin-bottom: 8px; align-items: center; }
  .tabs button.active { background: var(--accent); color: #0d1117; border-color: var(--accent); }
  pre { background: #090c10; border: 1px solid var(--border); border-radius: 8px; padding: 12px; overflow-x: auto; max-height: 360px; font-size: 0.78rem; line-height: 1.45; margin: 0; white-space: pre-wrap; word-break: break-all; }
  .toast { margin-bottom: 12px; padding: 10px 14px; border-radius: 8px; background: #1f6feb22; border: 1px solid #1f6feb88; font-size: 0.88rem; display: none; }
  .auth-bar { display: flex; gap: 8px; align-items: center; }
  input[type=password], input[type=text] { background: #090c10; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 6px 10px; font-size: 0.85rem; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1><span id="statusDot" class="dot"></span> Suwayomi Bridge — Painel</h1>
    <div class="auth-bar">
      <input id="tokenInput" type="password" placeholder="Admin Token (se configurado)" />
      <button onclick="saveToken()">Salvar Token</button>
    </div>
  </header>

  <div id="toast" class="toast"></div>

  <div class="grid">
    <div class="card">
      <div class="label">Uptime</div>
      <div id="uptimeVal" class="val">--</div>
      <div id="startedVal" class="sub">--</div>
    </div>
    <div class="card">
      <div class="label">Bateria (Android)</div>
      <div id="batVal" class="val">--</div>
      <div id="batSub" class="sub">--</div>
    </div>
    <div class="card">
      <div class="label">Túnel WARP (11080)</div>
      <div id="warpVal" class="val">--</div>
      <div id="hostSub" class="sub">--</div>
    </div>
    <div class="card">
      <div class="label">Requisições</div>
      <div id="reqVal" class="val">--</div>
      <div id="reqSub" class="sub">--</div>
    </div>
    <div class="card">
      <div class="label">Cache de Imagens</div>
      <div id="cacheVal" class="val">--</div>
      <div id="cacheSub" class="sub">--</div>
    </div>
  </div>

  <div class="actions">
    <button class="primary" onclick="loadAll()">🔄 Atualizar</button>
    <button onclick="runTests(this)">🧪 Testar Fontes</button>
    <button onclick="refreshKeys(this)">🔑 Atualizar Chaves</button>
    <button onclick="clearCache(this)">🧹 Limpar Cache</button>
    <button class="danger" onclick="restartProxy(this)">♻️ Reiniciar Proxy</button>
  </div>

  <div id="testCard" class="card" style="display:none; margin-bottom:16px;">
    <div class="label" style="margin-bottom:8px;">Resultado dos Testes Fim-a-Fim</div>
    <table>
      <thead><tr><th>Fonte</th><th>Status</th><th>Latência</th><th>Resposta</th></tr></thead>
      <tbody id="testBody"></tbody>
    </table>
  </div>

  <div class="card" style="margin-bottom:16px;">
    <div class="label" style="margin-bottom:8px;">Métricas por Rota & Plugins</div>
    <div id="pluginsLine" class="sub" style="margin-bottom:10px;">Plugins: --</div>
    <table>
      <thead><tr><th>Rota</th><th>2xx/3xx</th><th>Erros</th><th>Último Status</th><th>Horário</th></tr></thead>
      <tbody id="routesBody"><tr><td colspan="5" style="color:var(--muted)">Sem requisições registradas ainda.</td></tr></tbody>
    </table>
  </div>

  <div class="card">
    <div class="tabs">
      <button id="tabProxy" class="active" onclick="selectLog('proxy')">proxy.log</button>
      <button id="tabTunnel" onclick="selectLog('tunnel')">tunnel.log</button>
      <label style="margin-left:auto; font-size:0.82rem; color:var(--muted); display:flex; align-items:center; gap:6px;">
        <input id="autoRefresh" type="checkbox" checked /> Auto-atualizar (5s)
      </label>
    </div>
    <pre id="logBox">Carregando logs...</pre>
  </div>
</div>

<script>
let currentLog = 'proxy';
const tokenInput = document.getElementById('tokenInput');
const urlToken = new URLSearchParams(location.search).get('token');
if (urlToken) localStorage.setItem('bridge_admin_token', urlToken);
tokenInput.value = localStorage.getItem('bridge_admin_token') || '';

function getHeaders() {
  const t = localStorage.getItem('bridge_admin_token') || '';
  return t ? { 'X-Admin-Token': t } : {};
}
function saveToken() {
  localStorage.setItem('bridge_admin_token', tokenInput.value.trim());
  showToast('Token salvo.');
  loadAll();
}
function showToast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.style.display = 'block';
  setTimeout(() => { el.style.display = 'none'; }, 5000);
}
function fmtUptime(s) {
  const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
  return (d ? d + 'd ' : '') + (h ? h + 'h ' : '') + m + 'm ' + sec + 's';
}
async function loadStatus() {
  try {
    const r = await fetch('/status');
    const d = await r.json();
    document.getElementById('statusDot').className = 'dot ok';
    document.getElementById('uptimeVal').textContent = fmtUptime(d.uptime_sec || 0);
    document.getElementById('startedVal').textContent = 'Iniciado: ' + d.started_at;
    if (d.battery && d.battery.level !== null) {
      document.getElementById('batVal').textContent = d.battery.level + '%';
      document.getElementById('batSub').textContent = (d.battery.status || '') + (d.battery.temp_c ? ' • ' + d.battery.temp_c + '°C' : '');
    } else {
      document.getElementById('batVal').textContent = 'PC / N/A';
      document.getElementById('batSub').textContent = d.machine + ' • Python ' + d.python;
    }
    document.getElementById('warpVal').textContent = d.warp_tunnel_11080 ? 'Ativo' : 'Inativo';
    document.getElementById('hostSub').textContent = (d.is_android ? 'Android' : 'Linux') + ' • PID ' + d.pid;
    const m = d.metrics || {};
    document.getElementById('reqVal').textContent = m.total_requests || 0;
    document.getElementById('reqSub').textContent = `OK: ${m.ok_2xx||0} • 4xx: ${m.err_4xx||0} • 5xx: ${m.err_5xx||0}`;
    document.getElementById('cacheVal').textContent = (d.cache?.size_mb ?? 0) + ' MB';
    document.getElementById('cacheSub').textContent = (d.cache?.files ?? 0) + ' arquivos';
    const plugs = (d.plugins || []).map(p => `${p.name} (${p.loaded ? 'ativo' : 'pronto'})`).join(', ') || 'nenhum';
    document.getElementById('pluginsLine').textContent = 'Plugins: ' + plugs;

    const routes = Object.entries(m.routes || {});
    const tb = document.getElementById('routesBody');
    if (!routes.length) {
      tb.innerHTML = '<tr><td colspan="5" style="color:var(--muted)">Sem requisições registradas ainda.</td></tr>';
    } else {
      tb.innerHTML = routes.map(([k, v]) => `
        <tr>
          <td><code>${k}</code></td>
          <td>${v.ok}</td>
          <td>${v.err}</td>
          <td><span class="badge ${v.last_status < 400 ? 'ok' : 'err'}">${v.last_status}</span></td>
          <td>${v.last_ts}</td>
        </tr>`).join('');
    }
  } catch (e) {
    document.getElementById('statusDot').className = 'dot err';
  }
}
async function loadLogs() {
  try {
    const r = await fetch(`/admin/api/logs?file=${currentLog}&lines=80`, { headers: getHeaders() });
    if (r.status === 401) {
      document.getElementById('logBox').textContent = 'Token de administrador necessário para ver logs e executar ações.';
      return;
    }
    const d = await r.json();
    const box = document.getElementById('logBox');
    box.textContent = d.content || '(vazio)';
    box.scrollTop = box.scrollHeight;
  } catch (e) {}
}
function selectLog(name) {
  currentLog = name;
  document.getElementById('tabProxy').className = name === 'proxy' ? 'active' : '';
  document.getElementById('tabTunnel').className = name === 'tunnel' ? 'active' : '';
  loadLogs();
}
async function runTests(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/admin/api/test', { method: 'POST', headers: getHeaders() });
    if (r.status === 401) return showToast('Token inválido.');
    const d = await r.json();
    document.getElementById('testCard').style.display = 'block';
    document.getElementById('testBody').innerHTML = (d.results || []).map(x => `
      <tr>
        <td>${x.name}</td>
        <td><span class="badge ${x.ok ? 'ok' : 'err'}">${x.status || 'ERR'}</span></td>
        <td>${x.ms} ms</td>
        <td><code>${(x.preview || '').replace(/</g, '&lt;')}</code></td>
      </tr>`).join('');
    loadStatus();
  } finally { btn.disabled = false; }
}
async function clearCache(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/admin/api/clear-cache', { method: 'POST', headers: getHeaders() });
    if (r.status === 401) return showToast('Token inválido.');
    const d = await r.json();
    showToast(`Cache limpo: ${d.removed_files} arquivos (${d.freed_mb} MB liberados).`);
    loadStatus();
  } finally { btn.disabled = false; }
}
async function refreshKeys(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/admin/api/refresh-keys', { method: 'POST', headers: getHeaders() });
    if (r.status === 401) return showToast('Token inválido.');
    const d = await r.json();
    showToast('Refresh de chaves: ' + JSON.stringify(d.results));
  } finally { btn.disabled = false; }
}
async function restartProxy(btn) {
  if (!confirm('Reiniciar o proxy agora? Ele voltará em ~2 segundos.')) return;
  btn.disabled = true;
  try {
    const r = await fetch('/admin/api/restart', { method: 'POST', headers: getHeaders() });
    if (r.status === 401) return showToast('Token inválido.');
    showToast('Reiniciando proxy... reconectando em 3s.');
    setTimeout(loadAll, 3500);
  } finally { btn.disabled = false; }
}
function loadAll() { loadStatus(); loadLogs(); }
loadAll();
setInterval(() => { if (document.getElementById('autoRefresh').checked) loadAll(); }, 5000);
</script>
</body>
</html>
"""


def handle_admin_request(
    handler,
    method: str,
    parsed: urllib.parse.ParseResult,
    qs: dict,
    *,
    base_dir: str,
    cache_dir: str,
    extensions_dir: str,
    loaded_modules: dict,
    port: int,
    head_only: bool = False,
) -> bool:
    path = parsed.path

    if path == "/status":
        payload = build_status_payload(base_dir, cache_dir, extensions_dir, loaded_modules, port)
        handler._send_json(200, payload, head_only=head_only)
        return True

    if path in ("/admin", "/admin/"):
        handler._send_bytes(200, "text/html; charset=utf-8", ADMIN_HTML.encode("utf-8"), head_only=head_only)
        return True

    if not path.startswith("/admin/api/"):
        return False

    if not _check_auth(handler, qs):
        handler._send_json(401, {"error": "Unauthorized: invalid or missing ADMIN_TOKEN"}, head_only=head_only)
        return True

    if path == "/admin/api/logs" and method == "GET":
        which = qs.get("file", ["proxy"])[0]
        lines = min(300, max(10, int(qs.get("lines", ["80"])[0] or "80")))
        log_name = "tunnel.log" if which == "tunnel" else "proxy.log"
        log_path = os.path.join(base_dir, "logs", log_name)
        handler._send_json(200, {"file": log_name, "content": _tail_file(log_path, lines)}, head_only=head_only)
        return True

    if path == "/admin/api/test" and method == "POST":
        handler._send_json(200, {"results": _run_self_tests(port)}, head_only=head_only)
        return True

    if path == "/admin/api/clear-cache" and method == "POST":
        handler._send_json(200, _clear_cache(cache_dir), head_only=head_only)
        return True

    if path == "/admin/api/refresh-keys" and method == "POST":
        handler._send_json(200, {"results": _refresh_plugin_keys(loaded_modules, extensions_dir)}, head_only=head_only)
        return True

    if path == "/admin/api/restart" and method == "POST":
        handler._send_json(200, {"restarting": True}, head_only=head_only)

        def _delayed_exit():
            time.sleep(0.5)
            os._exit(0)

        threading.Thread(target=_delayed_exit, daemon=True).start()
        return True

    handler._send_json(404, {"error": f"Unknown admin endpoint: {path}"}, head_only=head_only)
    return True
