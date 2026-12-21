#!/usr/bin/env python3
"""
Bateria de testes SRT (app OceanPilot no DJI RC Plus -> MediaMTX).

Roda no PC receptor (onde está o MediaMTX). Para cada rodada:
  1. envia os parâmetros da rodada ao app (POST http://<rc>:8080/video/srt/config), que
     reinicia o stream. Com --manual (ou se o app recusar, ex.: motores ligados), mostra o
     que configurar no MENU do app e espera Enter;
  2. espera o app reconectar e CONFERE a configuração efetiva lida do app
     (GET http://<rc>:8080/video/srt), inclusive a latência negociada;
  3. mede por N segundos, a 1 Hz:
       - receptor: API do MediaMTX /v3/srtconns/list (stats libsrt do receptor);
       - emissor:  GET /video/srt/stats do app (stats libsrt do emissor + encoder);
       - vídeo:    ffprobe no RTSP local (fps real, keyframes, congelamentos);
  4. grava tudo em <saida>/<rodada>/ (padrão: test/resultados/srt-<plano>-<data>/) e uma linha-resumo em <saida>/resultados.csv.

Resolução e FPS não fazem parte das rodadas: ajuste no menu do app antes (o script mostra
os valores atuais no início).

Opcional: --adb grava o logcat do app (SrtStreamer/VideoEncoder) da sessão inteira.

Só usa a biblioteca padrão do Python + ffprobe (e adb, se --adb).

Planos (--plano):
  bancada  1 rodada de 30 s com a config atual, para validar o pipeline.
  teto     4, 6 e 8 Mbps (GOP 1 s, latência 500): o teto de ~4 Mbps é do app ou da rede?
  matriz   bitrate {2; 2,5; 3; 3,5} x GOP {1, 2, 4} s, latência 500, 5 repetições (padrão),
           cada repetição em ordem sorteada.
  latencia latência {300, 500, 800} com --kbps/--gop fixos, 3 repetições (padrão), cada
           repetição em ordem sorteada.
  adaptativo bitrate adaptativo {desligado, ligado} x latência {300, 500}, com --kbps/--gop
           fixos e piso --adapt-min, 3 repetições (padrão) em ordem sorteada. Requer o app com
           bitrate adaptativo (campos adaptive/adaptMinKbps em /video/srt/config).

Ordem sorteada: a semente usada é mostrada no início e gravada em sessao.json e na coluna
"semente" do resultados.csv; --semente N reproduz a mesma ordem. A ordem completa planejada
fica em ordem_planejada.csv antes da primeira rodada.

Ping paralelo: durante a sessão inteira o script roda "ping -D -i 0.2" para o RC (host do
--app) e para cada host de --ping (ex.: o IP interno do FortiGate do barco) e grava tudo em
<saida>/ping.csv. Cada linha do resultados.csv ganha, por host, mediana/P95 do RTT, perda e %
de amostras acima de --limiar-rtt, mais a coluna "rede" (boa/ruim). A classificação usa o
primeiro host de --ping (ou o RC, se não houver); sem ping, usa o rx_rtt_p95 do SRT.
Regra: ruim se P95 do RTT > --limiar-rtt ou perda do ping > 2%.

Resumo por configuração: ao final (também com Ctrl+C) grava <saida>/resumo_por_config.csv
com as medianas por configuração e imprime dois rankings: com todas as rodadas e só com as
rodadas de rede boa. Critério do ranking (nesta ordem): menor mediana de congel_tela_300ms,
maior mediana de fps_real, menor mediana de rx_perda_pct.
Para recalcular o resumo de uma pasta já medida: --resumir <pasta> (não precisa de --app).

Exemplos:
  python3 srt_test_matrix.py --app http://10.50.20.10:8080 --plano bancada
  python3 srt_test_matrix.py --app http://10.50.20.10:8080 --plano teto --adb
  python3 srt_test_matrix.py --app http://10.50.20.10:8080 --plano matriz --ping 10.50.20.1
  python3 srt_test_matrix.py --app http://10.50.20.10:8080 --plano latencia --kbps 3000 --gop 2
  python3 srt_test_matrix.py --app http://10.50.20.10:8080 --plano adaptativo --kbps 3000 --gop 1 --ping 10.50.20.1
  python3 srt_test_matrix.py --resumir test/resultados/srt-matriz-20261214-141604
"""
import argparse
import csv
import datetime as dt
import json
import os
import random
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

# --------------------------------------------------------------------------------------
# Planos
# --------------------------------------------------------------------------------------

BASE = {"kbps": 3000, "iframeSec": 1, "latencyMs": 500, "overheadPct": 25,
        "payloadSize": 1316, "maxBwKbps": 0, "adaptive": 0, "adaptMinKbps": 1200}


def plano(nome, args):
    def run(**kw):
        r = dict(BASE)
        r.update(kw)
        return r

    if nome == "bancada":
        return [None]  # None = não muda nada, mede a config atual
    if nome == "teto":
        return [run(kbps=k) for k in (4000, 6000, 8000, 3000)]
    if nome == "matriz":
        pontos = [run(kbps=k, iframeSec=g) for k in (2000, 2500, 3000, 3500) for g in (1, 2, 4)]
        return sortear(pontos, args.reps, args.semente)
    if nome == "latencia":
        pontos = [run(kbps=args.kbps, iframeSec=args.gop, latencyMs=l) for l in (300, 500, 800)]
        return sortear(pontos, args.reps, args.semente)
    if nome == "adaptativo":
        pontos = [run(kbps=args.kbps, iframeSec=args.gop, latencyMs=l, adaptive=a,
                      adaptMinKbps=args.adapt_min)
                  for l in (300, 500) for a in (0, 1)]
        return sortear(pontos, args.reps, args.semente)
    sys.exit(f"plano desconhecido: {nome}")


def sortear(pontos, reps, semente):
    """Cada repetição roda todos os pontos uma vez, em ordem sorteada (independente por
    repetição). Assim uma janela de rede ruim de vários minutos cai em configurações
    misturadas, e não em um bloco inteiro (ex.: os 3 GOPs de um mesmo bitrate).
    A semente é gravada, então a mesma ordem pode ser reproduzida com --semente.
    Evita repetir a mesma configuração na virada de uma repetição para a outra."""
    rng = random.Random(semente)
    seq = []
    for rep in range(1, reps + 1):
        ordem = list(pontos)
        for _ in range(100):
            rng.shuffle(ordem)
            if not seq or len(ordem) == 1 or chave(ordem[0]) != chave(seq[-1]):
                break
        seq.extend(dict(p, _rep=rep) for p in ordem)
    return seq


def chave(alvo):
    return tuple(alvo.get(k) for k in BASE)


MENU = [  # (chave, item do menu, formatação)
    ("kbps", "Video Bitrate", lambda v: f"{v} kbps"),
    ("iframeSec", "Keyframe Interval", lambda v: f"{v} s"),
    ("latencyMs", "SRT Latency", lambda v: f"{v} ms"),
    ("overheadPct", "SRT Retransmit Overhead", lambda v: f"{v} %"),
    ("payloadSize", "SRT Payload Size", lambda v: f"{v} B"),
    ("maxBwKbps", "SRT Max Bandwidth", lambda v: "auto" if v == 0 else f"{v} kbps"),
    ("adaptive", "Adaptive Bitrate", lambda v: "On" if v else "Off"),
    ("adaptMinKbps", "Adaptive Min Bitrate", lambda v: f"{v} kbps"),
]

# --------------------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------------------


def get_json(url, timeout=3):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None


def post_json(url, dados, timeout=5):
    req = urllib.request.Request(url, data=json.dumps(dados).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"}


def receptor(api, path):
    d = get_json(f"{api}/v3/srtconns/list")
    if not d:
        return None
    items = d.get("items", [])
    for it in items:
        if it.get("path") == path and it.get("state") == "publish":
            return it
    return None


def flatten(d, prefix=""):
    out = {}
    for k, v in (d or {}).items():
        if isinstance(v, dict):
            out.update(flatten(v, f"{prefix}{k}."))
        else:
            out[f"{prefix}{k}"] = v
    return out

# --------------------------------------------------------------------------------------
# Conferência da configuração efetiva
# --------------------------------------------------------------------------------------


def conferir(eff, alvo):
    """Compara o pedido com o que o app reporta como efetivo. Retorna lista de divergências."""
    if not eff or eff.get("state") != "connected":
        return ["app não conectado"]
    req = eff.get("requested", {})
    srt = eff.get("srt", {})
    div = []
    for k in BASE:
        if alvo.get(k) is not None and req.get(k) != alvo[k]:
            div.append(f"{k}: pedido {alvo[k]}, app usa {req.get(k)}")
    neg = srt.get("latencyNegotiatedMs")
    if alvo.get("latencyMs") and neg is not None and neg != alvo["latencyMs"]:
        div.append(f"latência negociada {neg} ms != {alvo['latencyMs']} ms (o receptor pediu mais?)")
    return div


def aplicar(app, alvo):
    """Envia os parâmetros ao app. Retorna (ok, mensagem). Se o app reiniciou o stream,
    espera a sessão antiga cair (sai de 'connected') antes de devolver, para que
    esperar_config não confunda a sessão antiga com a nova."""
    r = post_json(f"{app}/video/srt/config", {k: alvo[k] for k in BASE})
    if r.get("error"):
        return False, r["error"]
    if not r.get("restarting"):
        return True, "app já estava com essa configuração (sem reinício)"
    t0 = time.time()
    while time.time() - t0 < 10:
        eff = get_json(f"{app}/video/srt", timeout=1)
        if eff and eff.get("state") != "connected":
            break
        time.sleep(0.2)
    return True, f"reiniciando o stream (mudou: {r.get('changed')})"


def instrucoes_menu(alvo, anterior):
    print("Configure no MENU do app (Settings):")
    for k, item, fmt in MENU:
        marca = "   <-- MUDA" if (anterior is None or anterior.get(k) != alvo[k]) else ""
        print(f"   {item:26s} = {fmt(alvo[k])}{marca}")
    input("Quando terminar de configurar, tecle Enter... ")


def esperar_config(app, alvo, timeout=90):
    t0 = time.time()
    ultimo = None
    while time.time() - t0 < timeout:
        eff = get_json(f"{app}/video/srt")
        if eff is not None:
            ultimo = eff
            if not conferir(eff, alvo):
                return eff, []
        time.sleep(1)
    return ultimo, conferir(ultimo, alvo)

# --------------------------------------------------------------------------------------
# Ping paralelo (thread por host, sessão inteira)
# --------------------------------------------------------------------------------------

RE_PING = re.compile(r"^\[(\d+\.\d+)\].*icmp_seq=(\d+).*time=([\d.]+) ms")


class Pinger(threading.Thread):
    """Roda "ping -D -n -i 0.2 <host>" e guarda (hora_envio, seq, rtt_ms) de cada resposta.
    A hora de envio é estimada como hora_resposta - rtt, para que uma resposta atrasada
    conte na janela em que o pacote saiu. Perdas são os icmp_seq que nunca responderam."""

    def __init__(self, rotulo, host, escritor, trava):
        super().__init__(daemon=True)
        self.rotulo, self.host = rotulo, host
        self.escritor, self.trava = escritor, trava
        self.amostras = []  # (t_envio, seq, rtt_ms)
        self.proc = None

    def run(self):
        try:
            self.proc = subprocess.Popen(["ping", "-D", "-n", "-i", "0.2", self.host],
                                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                         text=True, env=dict(os.environ, LC_ALL="C"))
        except FileNotFoundError:
            print("AVISO: comando ping não encontrado; ping paralelo desligado.")
            return
        for linha in self.proc.stdout:
            m = RE_PING.match(linha)
            if not m:
                continue
            t_resp, seq, rtt = float(m.group(1)), int(m.group(2)), float(m.group(3))
            t_env = t_resp - rtt / 1000
            with self.trava:
                self.amostras.append((t_env, seq, rtt))
                self.escritor.writerow([f"{t_env:.3f}", f"{t_resp:.3f}", self.rotulo, self.host, seq, rtt])

    def janela(self, t0, t1):
        with self.trava:
            return [a for a in self.amostras if t0 <= a[0] < t1]

    def stop(self):
        if self.proc:
            self.proc.terminate()


def resumo_ping(pingers, t0, t1, limiar):
    out = {}
    for p in pingers:
        am = p.janela(t0, t1)
        pre = f"ping_{p.rotulo}"
        if not am:
            out.update({f"{pre}_rtt_med": None, f"{pre}_rtt_p95": None,
                        f"{pre}_perda_pct": None, f"{pre}_acima_limiar_pct": None})
            continue
        rtts = [a[2] for a in am]
        seqs = {a[1] for a in am}
        esperados = max(seqs) - min(seqs) + 1
        out.update({
            f"{pre}_rtt_med": r2(statistics.median(rtts)),
            f"{pre}_rtt_p95": r2(p95(rtts)),
            f"{pre}_perda_pct": r2(100 * (esperados - len(seqs)) / esperados),
            f"{pre}_acima_limiar_pct": r2(100 * sum(1 for r in rtts if r > limiar) / len(rtts)),
        })
    return out


def classificar_rede(linha, ref, limiar):
    """Devolve (rede, fonte). ref = rótulo do host de referência do ping, ou None."""
    p95_ref = linha.get(f"ping_{ref}_rtt_p95") if ref else None
    if p95_ref not in (None, ""):
        perda = float(linha.get(f"ping_{ref}_perda_pct") or 0)
        ruim = float(p95_ref) > limiar or perda > 2
        return ("ruim" if ruim else "boa"), f"ping_{ref}"
    srt = linha.get("rx_rtt_p95")
    if srt in (None, ""):
        return None, None
    return ("ruim" if float(srt) > limiar else "boa"), "rx_rtt_p95"

# --------------------------------------------------------------------------------------
# Resumo por configuração
# --------------------------------------------------------------------------------------

METRICAS = ["congel_tela_300ms", "fps_real", "rx_perda_pct", "maior_parada_s", "tempo_parado_s",
            "rx_rtt_p95", "rx_drop", "tx_drop", "enc_kbps", "pct_tempo_reduzido"]


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def mediana(vals):
    vals = [v for v in vals if v is not None]
    return r2(statistics.median(vals)) if vals else None


def resumir(resumo_csv, limiar=200, ref=None):
    """Lê resultados.csv, agrupa por (kbps, GOP, latência, adaptativo) e grava resumo_por_config.csv.
    Se o CSV não tiver a coluna "rede" (sessões antigas), classifica pelo rx_rtt_p95."""
    with open(resumo_csv) as f:
        linhas = list(csv.DictReader(f))
    if not linhas:
        print("resultados.csv vazio; nada a resumir.")
        return
    for ln in linhas:
        if not ln.get("rede"):
            ln["rede"], ln["rede_fonte"] = classificar_rede(ln, ref, limiar)
    grupos = {}
    for ln in linhas:
        grupos.setdefault((ln.get("kbps"), ln.get("iframeSec"), ln.get("latencyMs"),
                           ln.get("adaptive") or "0"), []).append(ln)

    def med_grupo(lns):
        return {m: mediana([num(x.get(m)) for x in lns]) for m in METRICAS}

    def ordem(med):
        inf = float("inf")
        c, fps, perda = med["congel_tela_300ms"], med["fps_real"], med["rx_perda_pct"]
        return (inf if c is None else c, inf if fps is None else -fps, inf if perda is None else perda)

    saida = []
    for (kbps, gop, lat, adapt), lns in grupos.items():
        boas = [x for x in lns if x.get("rede") == "boa"]
        med_t, med_b = med_grupo(lns), med_grupo(boas)
        saida.append({"kbps": kbps, "iframeSec": gop, "latencyMs": lat, "adaptive": adapt,
                      "n": len(lns), "n_rede_boa": len(boas),
                      **{f"{m}_med": med_t[m] for m in METRICAS},
                      **{f"{m}_med_rede_boa": med_b[m] for m in METRICAS},
                      "_ord_t": ordem(med_t), "_ord_b": ordem(med_b)})

    for tipo, campo, sufixo in (("todas as rodadas", "_ord_t", "_med"),
                                ("só rodadas de rede boa", "_ord_b", "_med_rede_boa")):
        saida.sort(key=lambda s: s[campo])
        for pos, s in enumerate(saida, 1):
            s["pos_todas" if campo == "_ord_t" else "pos_rede_boa"] = pos
        print(f"\nRanking por configuração ({tipo}); medianas:")
        print(f"  {'pos':>3} {'kbps':>5} {'GOP':>3} {'lat':>4} {'adp':>3} {'n':>2} {'boa':>3} "
              f"{'congel':>6} {'fps':>6} {'perda%':>6} {'parada_s':>8} {'parado_s':>8} {'rtt_p95':>7}")
        for s in saida:
            print(f"  {s['pos_todas' if campo == '_ord_t' else 'pos_rede_boa']:>3} {s['kbps']:>5} "
                  f"{s['iframeSec']:>3} {s['latencyMs']:>4} {s['adaptive']:>3} {s['n']:>2} {s['n_rede_boa']:>3} "
                  f"{fmt_num(s['congel_tela_300ms' + sufixo]):>6} {fmt_num(s['fps_real' + sufixo]):>6} "
                  f"{fmt_num(s['rx_perda_pct' + sufixo]):>6} {fmt_num(s['maior_parada_s' + sufixo]):>8} "
                  f"{fmt_num(s['tempo_parado_s' + sufixo]):>8} "
                  f"{fmt_num(s['rx_rtt_p95' + sufixo]):>7}")

    saida.sort(key=lambda s: s["_ord_t"])
    for s in saida:
        del s["_ord_t"], s["_ord_b"]
    destino = os.path.join(os.path.dirname(os.path.abspath(resumo_csv)), "resumo_por_config.csv")
    salvar_csv(destino, saida)
    ruins = sum(1 for x in linhas if x.get("rede") == "ruim")
    fontes = sorted({x.get("rede_fonte") for x in linhas if x.get("rede_fonte")})
    print(f"\nRodadas com rede ruim: {ruins}/{len(linhas)} (fonte: {', '.join(fontes) or '-'}, "
          f"limiar {limiar} ms)")
    print(f"Resumo por configuração: {destino}")


def fmt_num(v):
    return "-" if v is None else f"{v:g}"

# --------------------------------------------------------------------------------------
# ffprobe (thread)
# --------------------------------------------------------------------------------------


class Probe(threading.Thread):
    def __init__(self, rtsp):
        super().__init__(daemon=True)
        self.rtsp = rtsp
        self.frames = []  # (wall_time, pts, key)
        self.res = None
        self.stop_flag = False
        self.proc = None

    def run(self):
        cmd = ["ffprobe", "-v", "error", "-rtsp_transport", "tcp", "-select_streams", "v:0",
               "-show_entries", "frame=key_frame,best_effort_timestamp_time,width,height",
               "-of", "compact=p=0", self.rtsp]
        self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        for line in self.proc.stdout:
            if self.stop_flag:
                break
            f = dict(i.split("=", 1) for i in line.strip().split("|") if "=" in i)
            ts = f.get("best_effort_timestamp_time")
            if not ts or ts == "N/A":
                continue
            if self.res is None and "width" in f:
                self.res = f"{f['width']}x{f.get('height')}"
            self.frames.append((time.time(), float(ts), f.get("key_frame") == "1"))

    def stop(self):
        self.stop_flag = True
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()

# --------------------------------------------------------------------------------------
# Uma rodada
# --------------------------------------------------------------------------------------


def medir(args, pasta, eff):
    os.makedirs(pasta, exist_ok=True)
    probe = Probe(f"{args.rtsp}/{args.path}")
    probe.start()
    time.sleep(3)  # ffprobe abrir o RTSP

    rx_rows, tx_rows = [], []
    t_fim = time.time() + args.duracao
    while time.time() < t_fim:
        t = time.time()
        rx = receptor(args.api, args.path)
        if rx:
            rx_rows.append({"ts": int(t * 1000), **flatten(rx)})
        if args.app:
            tx = get_json(f"{args.app}/video/srt/stats", timeout=1)
            if tx:
                tx_rows.append({"ts_pc": int(t * 1000), **flatten(tx)})
        restante = int(t_fim - time.time())
        print(f"\r  medindo... {restante:4d}s  "
              f"rx={rx.get('mbpsReceiveRate', 0):.2f}Mbps rtt={rx.get('msRTT', 0):.0f}ms  " if rx else
              f"\r  medindo... {restante:4d}s  (receptor sem publish!)        ", end="", flush=True)
        time.sleep(max(0, 1 - (time.time() - t)))
    print()
    probe.stop()

    salvar_csv(os.path.join(pasta, "receptor.csv"), rx_rows)
    salvar_csv(os.path.join(pasta, "emissor.csv"), tx_rows)
    salvar_csv(os.path.join(pasta, "frames.csv"),
               [{"wall": w, "pts": p, "key": int(k)} for w, p, k in probe.frames])
    with open(os.path.join(pasta, "config_efetiva.json"), "w") as f:
        json.dump(eff, f, indent=2)
    return resumo(rx_rows, tx_rows, probe)


def salvar_csv(path, rows):
    if not rows:
        open(path, "w").close()
        return
    campos = []
    for r in rows:
        for k in r:
            if k not in campos:
                campos.append(k)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=campos)
        w.writeheader()
        w.writerows(rows)


def delta(rows, *chaves):
    for k in chaves:
        vals = [r[k] for r in rows if isinstance(r.get(k), (int, float))]
        if len(vals) >= 2:
            return vals[-1] - vals[0]
    return None


def p95(v):
    if not v:
        return None
    v = sorted(v)
    return v[min(len(v) - 1, int(round(0.95 * (len(v) - 1))))]


def soma(rows, k):
    vals = [r[k] for r in rows if isinstance(r.get(k), (int, float))]
    return sum(vals) if vals else None


def media(rows, k):
    vals = [r[k] for r in rows if isinstance(r.get(k), (int, float))]
    return statistics.mean(vals) if vals else None


def resumo(rx, tx, probe):
    fr = probe.frames
    fps = congel_pts = congel_wall = gap_max = parado = None
    if len(fr) >= 2:
        dur = fr[-1][1] - fr[0][1]
        fps = (len(fr) - 1) / dur if dur > 0 else None
        gaps_pts = [b[1] - a[1] for a, b in zip(fr, fr[1:])]
        gaps_wall = [b[0] - a[0] for a, b in zip(fr, fr[1:])]
        congel_pts = sum(1 for g in gaps_pts if g > 0.1)     # > 3 quadros faltando
        congel_wall = sum(1 for g in gaps_wall if g > 0.3)   # tela parada > 300 ms
        gap_max = max(gaps_wall)
        parado = sum(g for g in gaps_wall if g > 0.3)        # tempo total de tela parada
    keys = [p for _, p, k in fr if k]
    gop = statistics.mean([b - a for a, b in zip(keys, keys[1:])]) if len(keys) >= 2 else None
    rtts = [r["msRTT"] for r in rx if isinstance(r.get("msRTT"), (int, float))]
    recv = delta(rx, "packetsReceived")
    loss = delta(rx, "packetsReceivedLoss", "packetsReceivedLost")
    return {
        "res": probe.res,
        "fps_real": r2(fps),
        "gop_real_s": r2(gop),
        "congel_pts": congel_pts,
        "congel_tela_300ms": congel_wall,
        "maior_parada_s": r2(gap_max),
        "tempo_parado_s": r2(parado),
        "rx_mbps": r2(media(rx, "mbpsReceiveRate")),
        "rx_rtt_med": r2(statistics.median(rtts)) if rtts else None,
        "rx_rtt_p95": r2(p95(rtts)),
        "rx_lat_ms": rx[-1].get("msReceiveTsbPdDelay") if rx else None,
        "rx_pkt": recv,
        "rx_perda": loss,
        "rx_perda_pct": r2(100 * loss / recv) if recv and loss is not None else None,
        "rx_retrans": delta(rx, "packetsReceivedRetrans"),
        "rx_drop": delta(rx, "packetsReceivedDrop"),
        "enc_kbps": r2(media(tx, "encoder.kbps")),
        "enc_fps": r2(media(tx, "encoder.fps")),
        "enc_max_quadro_B": max([r["encoder.maxFrameBytes"] for r in tx if "encoder.maxFrameBytes" in r], default=None),
        "enc_keyframe_B": tx[-1].get("encoder.lastKeyframeBytes") if tx else None,
        "fila_descartes": soma(tx, "encoder.queueDrops"),
        "tx_mbps": r2(media(tx, "srt.mbpsSendRate")),
        "tx_maxbw_mbps": r2(media(tx, "srt.mbpsMaxBW")),
        "tx_bw_estimada_mbps": r2(media(tx, "srt.mbpsBandwidth")),
        "tx_pkt": soma(tx, "srt.pktSent"),
        "tx_retrans": soma(tx, "srt.pktRetrans"),
        "tx_perda_nak": soma(tx, "srt.pktSndLoss"),
        "tx_drop": soma(tx, "srt.pktSndDrop"),
        "tx_sndbuf_ms_max": max([r["srt.msSndBuf"] for r in tx if "srt.msSndBuf" in r], default=None),
        "tx_lat_ms": tx[-1].get("srt.msSndTsbPdDelay") if tx else None,
        # Bitrate adaptativo: alvo médio pedido ao encoder, % das amostras abaixo do teto e
        # número de reduções (contador acumulado da sessão no app).
        "enc_alvo_kbps": r2(media(tx, "encoder.targetKbps")),
        "pct_tempo_reduzido": pct_reduzido(tx),
        "adapt_reducoes": delta(tx, "adapt.decreases"),
        "adapt_fila_ms_max": max([r["adapt.queueMs"] for r in tx if "adapt.queueMs" in r], default=None),
        "amostras_rx": len(rx),
        "amostras_tx": len(tx),
    }


def pct_reduzido(tx):
    """% das amostras de 1 Hz em que o alvo do encoder estava abaixo do bitrate configurado."""
    pares = [(r["encoder.targetKbps"], r["encoder.configuredKbps"]) for r in tx
             if isinstance(r.get("encoder.targetKbps"), (int, float))
             and isinstance(r.get("encoder.configuredKbps"), (int, float))]
    if not pares:
        return None
    return r2(100 * sum(1 for alvo, teto in pares if alvo < teto) / len(pares))


def r2(v):
    return round(v, 2) if isinstance(v, float) else v

# --------------------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------------------


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--app", help="URL do app no RC, ex.: http://10.50.20.10:8080")
    ap.add_argument("--plano", default="bancada", choices=["bancada", "teto", "matriz", "latencia", "adaptativo"])
    ap.add_argument("--duracao", type=int, default=120, help="segundos por rodada (bancada: 30)")
    ap.add_argument("--aquecimento", type=int, default=10, help="segundos após conectar antes de medir")
    ap.add_argument("--reps", type=int, default=None,
                    help="repetições por configuração (padrão: matriz 5, latencia 3)")
    ap.add_argument("--semente", type=int, default=None,
                    help="semente do sorteio da ordem (padrão: sorteada e mostrada no início)")
    ap.add_argument("--ping", action="append", default=[], metavar="HOST",
                    help="host extra para o ping paralelo (repetível), ex.: IP interno do "
                         "FortiGate do barco. O RC é sempre pingado. O primeiro --ping é a "
                         "referência da coluna 'rede'.")
    ap.add_argument("--sem-ping", action="store_true", help="desliga o ping paralelo")
    ap.add_argument("--limiar-rtt", type=float, default=200,
                    help="ms; rodada com P95 do RTT acima disso é 'rede ruim' (padrão 200)")
    ap.add_argument("--resumir", metavar="PASTA",
                    help="só recalcula resumo_por_config.csv a partir de PASTA/resultados.csv")
    ap.add_argument("--kbps", type=int, default=3000, help="planos latencia e adaptativo")
    ap.add_argument("--gop", type=int, default=2, help="planos latencia e adaptativo")
    ap.add_argument("--adapt-min", type=int, default=1200,
                    help="plano adaptativo: piso do bitrate adaptativo em kbps (800, 1000, 1200, 1500, 2000)")
    ap.add_argument("--path", default="drone_1")
    ap.add_argument("--rtsp", default="rtsp://localhost:8554")
    ap.add_argument("--api", default="http://localhost:9997")
    ap.add_argument("--saida", default=None,
                    help="pasta de saída (padrão: test/resultados/srt-<plano>-<data>)")
    ap.add_argument("--adb", action="store_true", help="gravar logcat do app via adb")
    ap.add_argument("--manual", action="store_true",
                    help="não enviar parâmetros ao app; pedir para configurar pelo menu")
    args = ap.parse_args()
    if args.resumir:
        resumir(os.path.join(args.resumir, "resultados.csv"), args.limiar_rtt)
        return
    if not args.app:
        ap.error("--app é obrigatório (exceto com --resumir)")
    if args.plano == "bancada" and args.duracao == 120:
        args.duracao = 30
    if args.reps is None:
        args.reps = 5 if args.plano == "matriz" else 3
    if args.semente is None:
        args.semente = random.SystemRandom().randrange(1_000_000)

    if args.saida:
        saida = args.saida
    else:  # sempre em test/resultados/, independente de onde o script foi chamado
        base = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resultados")
        saida = os.path.join(base, f"srt-{args.plano}-{dt.datetime.now():%Y%m%d-%H%M%S}")
    os.makedirs(saida, exist_ok=True)
    print(f"Resultados em: {os.path.abspath(saida)}")

    # Pré-checagem
    eff = get_json(f"{args.app}/video/srt")
    if eff is None:
        sys.exit(f"ERRO: app não responde em {args.app}/video/srt (IP do RC? porta 8080 liberada?)")
    print(f"App: estado={eff.get('state')} libsrt={eff.get('libsrt')} runName={eff.get('runName')}")
    req = eff.get("requested", {})
    print(f"Resolução/FPS (ajuste no menu se não for o desejado): "
          f"{req.get('width')}x{req.get('height')} @ {req.get('fps')} fps")
    if get_json(f"{args.api}/v3/srtconns/list") is None:
        sys.exit(f"ERRO: API do MediaMTX não responde em {args.api}")

    logcat = None
    if args.adb:
        subprocess.run(["adb", "logcat", "-c"], check=False)
        logcat = subprocess.Popen(["adb", "logcat", "-v", "epoch", "-s",
                                   "SrtStreamer:*", "VideoEncoder:*", "SharedDJIFrameSource:*"],
                                  stdout=open(os.path.join(saida, "logcat.txt"), "w"),
                                  stderr=subprocess.DEVNULL)

    rodadas = plano(args.plano, args)
    sorteado = args.plano in ("matriz", "latencia", "adaptativo")
    if sorteado:
        print(f"Ordem sorteada: semente {args.semente}, {args.reps} repetições, "
              f"{len(rodadas)} rodadas (~{len(rodadas) * (args.duracao + args.aquecimento + 15) / 60:.0f} min)")
        salvar_csv(os.path.join(saida, "ordem_planejada.csv"),
                   [{"rodada": i, "rep": a["_rep"], **{k: a[k] for k in BASE}}
                    for i, a in enumerate(rodadas, 1)])
    with open(os.path.join(saida, "sessao.json"), "w") as f:
        json.dump({"inicio": dt.datetime.now().isoformat(timespec="seconds"), "argv": sys.argv,
                   **{k: v for k, v in vars(args).items()}}, f, indent=2)

    # Ping paralelo durante a sessão inteira
    pingers = []
    ref_ping = None
    ping_arq = None
    if not args.sem_ping:
        rc_host = urllib.parse.urlparse(args.app).hostname
        alvos_ping = [("rc", rc_host)] + [(re.sub(r"\W", "_", h), h) for h in args.ping]
        ref_ping = alvos_ping[1][0] if len(alvos_ping) > 1 else "rc"
        ping_arq = open(os.path.join(saida, "ping.csv"), "w", newline="", buffering=1)
        escritor = csv.writer(ping_arq)
        escritor.writerow(["t_envio", "t_resposta", "rotulo", "host", "icmp_seq", "rtt_ms"])
        trava = threading.Lock()
        for rot, h in alvos_ping:
            p = Pinger(rot, h, escritor, trava)
            p.start()
            pingers.append(p)
        print("Ping paralelo: " + ", ".join(f"{h} (ping_{rot})" for rot, h in alvos_ping)
              + f"; referência da coluna 'rede': ping_{ref_ping}")
        time.sleep(2)
        if not any(p.amostras for p in pingers):
            print("AVISO: nenhuma resposta de ping em 2 s; confira os hosts (seguindo assim mesmo).")

    resumo_csv = os.path.join(saida, "resultados.csv")
    linhas = []
    contagem = {}
    try:
        for i, alvo in enumerate(rodadas, 1):
            print(f"\n=== Rodada {i}/{len(rodadas)} ===")
            if alvo is None:
                eff = get_json(f"{args.app}/video/srt")
                div = [] if eff and eff.get("state") == "connected" else ["app não conectado"]
                alvo = eff.get("requested", {}) if eff else {}
            else:
                anterior = rodadas[i - 2] if i > 1 else None
                if args.manual:
                    instrucoes_menu(alvo, anterior)
                else:
                    print("  enviando ao app: " + ", ".join(f"{item}={fmt(alvo[k])}" for k, item, fmt in MENU))
                    ok, msg = aplicar(args.app, alvo)
                    print(f"  {msg}")
                    if not ok:
                        print("  O app recusou; configure manualmente.")
                        instrucoes_menu(alvo, anterior)
                print("  aguardando o app reconectar com essa configuração...")
                eff, div = esperar_config(args.app, alvo)

            if div:
                print("  ATENÇÃO, config efetiva diverge:")
                for d in div:
                    print(f"    - {d}")
                if input("  [m]edir assim mesmo / [p]ular rodada? ").strip().lower().startswith("p"):
                    continue

            lat = (eff or {}).get("srt", {}).get("latencyNegotiatedMs")
            print(f"  efetivo: {(eff or {}).get('runName')}  (latência negociada {lat} ms)")
            print(f"  aquecimento {args.aquecimento}s...")
            time.sleep(args.aquecimento)

            nome = (eff or {}).get("runName") or f"rodada{i}"
            contagem[nome] = contagem.get(nome, 0) + 1
            rep = alvo.get("_rep", contagem[nome])
            pasta_nome = f"{i:02d}_{nome}_r{rep}"
            inicio = dt.datetime.now().isoformat(timespec="seconds")
            t0 = time.time()
            r = medir(args, os.path.join(saida, pasta_nome), eff)
            t1 = time.time()
            linha = {"rodada": i, "rep": rep, "semente": args.semente if sorteado else None,
                     "nome": pasta_nome, "inicio": inicio, "fim": dt.datetime.now().isoformat(timespec="seconds"),
                     **{k: alvo.get(k) for k in BASE}, "lat_negociada": lat, **r,
                     **resumo_ping(pingers, t0, t1, args.limiar_rtt)}
            linha["rede"], linha["rede_fonte"] = classificar_rede(linha, ref_ping, args.limiar_rtt)
            linhas.append(linha)
            salvar_csv(resumo_csv, linhas)
            print(f"  fps={r['fps_real']} congel={r['congel_tela_300ms']} rx={r['rx_mbps']}Mbps "
                  f"rtt_p95={r['rx_rtt_p95']} perda={r['rx_perda_pct']}% | enc={r['enc_kbps']}kbps "
                  f"tx_drop={r['tx_drop']} retrans={r['tx_retrans']} fila_desc={r['fila_descartes']}"
                  + (f" | alvo={r['enc_alvo_kbps']}kbps reduzido={r['pct_tempo_reduzido']}% "
                     f"reducoes={r['adapt_reducoes']}" if alvo.get("adaptive") else ""))
            if pingers:
                print("  ping: " + "  ".join(
                    f"{p.rotulo} p95={linha.get(f'ping_{p.rotulo}_rtt_p95')}ms "
                    f"perda={linha.get(f'ping_{p.rotulo}_perda_pct')}%" for p in pingers)
                    + f"  -> rede {linha['rede']}")
    except KeyboardInterrupt:
        print("\nInterrompido; o que já foi medido está salvo.")
    finally:
        if logcat:
            logcat.terminate()
        for p in pingers:
            p.stop()
        if ping_arq:
            time.sleep(0.5)
            ping_arq.close()

    print(f"\nPronto. Resultados por rodada: {os.path.abspath(resumo_csv)}")
    if linhas and args.plano != "bancada":
        resumir(resumo_csv, args.limiar_rtt, ref_ping)


if __name__ == "__main__":
    main()
