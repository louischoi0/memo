#!/usr/bin/env python3
# perf.py 의 비율로 scenario.json 의 시나리오들을 섞어 보낸다.
#
#   - 비율   : perf.py 상단의 *_send_ratio / *_recv_ratio 를 읽어 perf.py 와 같은 식으로 계산한다.
#              아래 GROUPS 에 없는 흐름은 빼고, 남은 흐름의 합이 -t 가 되도록 다시 나눈다.
#   - 메시지 : 번호, 첨부, 헤더는 모두 scenario.json 의 값. 그룹 안의 시나리오는 균등하게 보낸다.
#   - 목적지 : autotest.py / tps.sh 와 같다 (--req_url > 환경변수 > 127.0.0.1). perf.py 의 MRS_IP 는 쓰지 않는다.
#   - --run 이 없으면 계획만 출력하고 보내지 않는다.
#
# 예) bin/perf_scene.py -t 100                  # 계획만 확인
#     bin/perf_scene.py -t 10 -c 100 --run      # 100건
#     bin/perf_scene.py -t 100 -s 600 --run     # 10분
import argparse
import copy
import multiprocessing as mp
import os
import signal
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import config
from config import scenario_config
import logger
from logger import ER
import perf
import scenario

current_dir = os.path.dirname(os.path.abspath(__file__))
conf_dir = os.path.join(current_dir, "..", "conf")
log_dir = os.path.join(current_dir, "..", "log")

# (그룹 이름, perf.py 흐름, 시나리오 ID)
GROUPS = [
    ("자사->타사", ("gm2m4", "lm2m4"), [1104, 1105, 1109, 1112, 2065]),
    ("타사->자사", ("m42gm", "m42lm"), [1304, 1305, 1321]),
    ("자사->MM7",  ("gm2m7", "lm2m7"), [1014, 1015]),
]
TABLE_SIZE = 10000
REPORT_SEC = 10


def flow_ratios():
    """perf.py 와 같은 식으로 구한 흐름별 비율 (총 TPS 1 기준, GMMSC 는 Phone + Web)"""
    send = {"gm": perf.gm_send_ratio, "lm": perf.lm_send_ratio, "m4": perf.m4_send_ratio}
    send_sum = sum(send.values()) + perf.m7_send_ratio
    # 착신 비율을 그 착신으로 보내는 발신 종류 수로 나눈 값
    gm, lm = perf.gm_recv_ratio / 3, perf.lm_recv_ratio / 3
    m4, m7 = perf.m4_recv_ratio / 2, perf.m7_recv_ratio / 2
    ratio = {
        "gm2m4": send["gm"] * m4 / (lm + m4 + m7),
        "gm2m7": send["gm"] * m7 / (lm + m4 + m7),
        "lm2m4": send["lm"] * m4 / (gm + m4 + m7),
        "lm2m7": send["lm"] * m7 / (gm + m4 + m7),
        "m42gm": send["m4"] * gm / (gm + lm),
        "m42lm": send["m4"] * lm / (gm + lm),
    }
    return {k: v / send_sum for k, v in ratio.items()}


def build_plan():
    """[(그룹 이름, 시나리오, 비중)] 을 돌려준다. 비중의 합은 1"""
    flows = flow_ratios()
    by_id = {s["id"]: s for s in scenario_config["Scene"]}
    weights = [sum(flows[f] for f in names) for _, names, _ in GROUPS]
    plan = []
    for (name, _, ids), weight in zip(GROUPS, weights):
        for sid in ids:
            if sid not in by_id:
                raise ValueError("시나리오 {} 가 scenario.json 에 없습니다".format(sid))
            for file in by_id[sid]["simul"]["FILE"]:
                path = os.path.join(scenario_config["MediaPath"], file)
                if not os.path.isfile(path):
                    raise ValueError("시나리오 {} 의 첨부가 없습니다 : {}".format(sid, path))
            plan.append((name, by_id[sid], weight / sum(weights) / len(ids)))
    return plan


def build_table(shares):
    """전송 순번 -> 시나리오 인덱스. 어느 구간을 잘라도 비중에 가깝게 고르게 섞는다"""
    counts = [0] * len(shares)
    table = []
    for n in range(1, TABLE_SIZE + 1):
        idx = max(range(len(shares)), key=lambda i: shares[i] * n - counts[i])
        counts[idx] += 1
        table.append(idx)
    return table


class LineLog:
    """송신 모듈이 print 하는 실패 사유를 스레드별로 한 줄씩 모아 로그 파일에 남긴다"""
    def __init__(self, path):
        self.fp = open(path, "a", encoding="utf-8")
        self.local = threading.local()
        self.lock = threading.Lock()

    def write(self, text):
        buf = getattr(self.local, "buf", "") + text
        *lines, self.local.buf = buf.split("\n")
        for line in lines:
            if line.strip():
                with self.lock:
                    self.fp.write("{}|{}\n".format(datetime.now().strftime("%Y%m%d %H%M%S"), line))
                    self.fp.flush()
        return len(text)

    def flush(self):
        pass


class Stats:
    def __init__(self, size):
        self.lock = mp.Lock()
        self.sent = mp.Array("l", size, lock=False)
        self.ok = mp.Array("l", size, lock=False)
        self.fail = mp.Array("l", size, lock=False)
        self.rt_sum = mp.Array("d", size, lock=False)
        self.rt_max = mp.Array("d", size, lock=False)
        self.lag_max = mp.Value("d", 0.0, lock=False)   # 예정 시각보다 늦게 나간 시간의 최대


def worker(widx, args, scenes, table, t0, stop_ev, stats, log_file):
    signal.signal(signal.SIGINT, signal.SIG_IGN)    # 중지는 부모가 stop_ev 로 알린다
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    sys.stdout = LineLog(log_file)
    socket.setdefaulttimeout(args.timeout)

    def send_one(idx, sched):
        if stop_ev.is_set():
            return
        start = time.time()
        with stats.lock:
            stats.sent[idx] += 1
            stats.lag_max.value = max(stats.lag_max.value, start - sched)
        scene = scenes[idx]
        try:
            ok = bool(scenario.send_message(copy.deepcopy(scene["simul"]), scene["id"]))
        except Exception as e:
            print("send exception {!r}".format(e))
            ok = False
        elapsed = time.time() - start
        if not ok:
            print("FAIL ({}) {}".format(scene["id"], scene["name"]))
        with stats.lock:
            (stats.ok if ok else stats.fail)[idx] += 1
            stats.rt_sum[idx] += elapsed
            stats.rt_max[idx] = max(stats.rt_max[idx], elapsed)

    pool = ThreadPoolExecutor(max_workers=args.max_inflight)
    seq = widx
    while not stop_ev.is_set():
        offset = seq / args.tps
        if (args.count >= 0 and seq >= args.count) or (args.duration and offset >= args.duration):
            break
        wait = t0 + offset - time.time()
        if wait > 0 and stop_ev.wait(wait):
            break
        pool.submit(send_one, table[seq % len(table)], t0 + offset)
        seq += args.procs
    pool.shutdown(wait=True)


def main():
    parser = argparse.ArgumentParser(description="perf.py 비율로 scenario.json 의 시나리오들을 섞어 전송")
    parser.add_argument("--tps", "-t", type=float, default=1, help="총 TPS (기본 1)")
    parser.add_argument("--count", "-c", type=int, default=-1, help="총 전송 건수 (기본 -1, 무제한)")
    parser.add_argument("--duration", "-s", type=float, default=0, help="전송 시간(초). 0 이면 제한 없음")
    parser.add_argument("--run", action="store_true", help="실제로 전송한다. 없으면 계획만 출력")
    parser.add_argument("--req_url", default=None, help="목적지 (test.sh 의 --req_url 과 같은 형식)")
    parser.add_argument("--procs", type=int, default=min(4, os.cpu_count() or 1), help="전송 프로세스 수")
    parser.add_argument("--max-inflight", type=int, default=500, help="프로세스당 동시 전송 최대 건수")
    parser.add_argument("--timeout", type=float, default=30, help="소켓 타임아웃(초)")
    args = parser.parse_args()
    if args.tps <= 0 or args.procs < 1 or args.max_inflight < 1 or args.timeout <= 0:
        parser.error("--tps, --procs, --max-inflight, --timeout 은 0 보다 커야 합니다")

    config.initialize(scenario_json=os.path.join(conf_dir, "scenario.json"),
                      pattern_json=os.path.join(conf_dir, "pattern.json"))
    logger.initialize(log_level=ER, log_dir="")
    if args.req_url:
        scenario.parse_req_url(args.req_url)    # 형식 검사
        scenario.req_url = args.req_url
    try:
        plan = build_plan()
    except ValueError as e:
        print(e)
        return 2
    scenes = [scene for _, scene, _ in plan]

    log_file = None

    def out(text=""):
        print(text, flush=True)
        if log_file:
            with open(log_file, "a", encoding="utf-8") as fp:
                fp.write(text + "\n")

    if args.run:
        os.makedirs(log_dir, exist_ok=True)
        log_file = os.path.abspath(os.path.join(log_dir, "{}_perf_scene_{:g}TPS.log".format(
            datetime.now().strftime("%Y%m%d_%H%M%S"), args.tps)))
        out("log : {}  pid : {}".format(log_file, os.getpid()))

    out("총 {:g} TPS, 건수 {}, 시간 {}".format(
        args.tps, args.count if args.count >= 0 else "무제한",
        "{:g}초".format(args.duration) if args.duration else "무제한"))
    for name, _, _ in GROUPS:
        rows = [(s, w) for g, s, w in plan if g == name]
        share = sum(w for _, w in rows)
        out("[{}] {:.2f}%  {:.3f} TPS".format(name, share * 100, share * args.tps))
        for scene, weight in rows:
            simul = scene["simul"]
            host, port, _ = scenario.resolve_destination(simul["SEND_TYPE"])
            out("  {:<5} {:>8.3f} TPS  {} {}:{}  {} -> {}  {}".format(
                scene["id"], weight * args.tps, simul["SEND_TYPE"], host, port,
                simul["FROM_MDN"], simul["TO_MDN"], scene["name"]))
    if any(s["simul"]["TO_MDN"] == "119" for s in scenes):
        out("[주의] 수신번호 119 가 들어 있습니다. MRS 의 송신 목적지가 시험용 수신기인지 확인하세요.")
    if not args.run:
        out("계획만 출력했습니다. 실제로 보내려면 --run 을 붙이세요.")
        return 0

    stats = Stats(len(scenes))
    stop_ev = mp.Event()
    table = build_table([w for _, _, w in plan])
    t0 = time.time() + 0.5
    procs = [mp.Process(target=worker, args=(i, args, scenes, table, t0, stop_ev, stats, log_file))
             for i in range(args.procs)]
    for p in procs:
        p.start()

    stopping = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda signum, frame: stopping.append(signum))

    def report(title, elapsed):
        with stats.lock:
            sent, ok, fail = list(stats.sent), list(stats.ok), list(stats.fail)
            rt_sum, rt_max, lag = list(stats.rt_sum), list(stats.rt_max), stats.lag_max.value
        out()
        out("= {}  {:.1f}초  최대 전송 지연 {:.0f}ms".format(title, elapsed, lag * 1000))
        out("{:<6}{:>9}{:>9}{:>9}{:>10}{:>11}{:>11}".format("ID", "SENT", "OK", "FAIL", "TPS", "RT_avg", "RT_max"))
        for i, scene in enumerate(scenes):
            done = ok[i] + fail[i]
            out("{:<6}{:>9}{:>9}{:>9}{:>10.3f}{:>9.0f}ms{:>9.0f}ms".format(
                scene["id"], sent[i], ok[i], fail[i], sent[i] / elapsed,
                (rt_sum[i] / done if done else 0) * 1000, rt_max[i] * 1000))
        out("{:<6}{:>9}{:>9}{:>9}{:>10.3f}".format(
            "TOTAL", sum(sent), sum(ok), sum(fail), sum(sent) / elapsed))
        return sum(fail)

    next_report = t0 + REPORT_SEC
    while any(p.is_alive() for p in procs):
        time.sleep(0.2)
        if stopping and not stop_ev.is_set():
            stop_ev.set()
            out("[중지] 새 전송을 멈추고 진행 중인 응답을 기다립니다 (최대 약 {:g}초)".format(args.timeout))
        if time.time() >= next_report:
            report("CURRENT", time.time() - t0)
            next_report += REPORT_SEC
    for p in procs:
        p.join()
    fail = report("RESULT (응답 대기 포함)", max(time.time() - t0, 0.001))
    crashed = [p.exitcode for p in procs if p.exitcode != 0]
    if crashed:
        out("[오류] 비정상 종료한 전송 프로세스 : {}".format(crashed))
    if fail:
        out("실패 사유 : grep -E 'fail|exception|FAIL \\(' {}".format(log_file))
    return 1 if fail or crashed else 0


if __name__ == "__main__":
    sys.exit(main())
