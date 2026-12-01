"""超时重试 · 在途名额试发模式的端到端自测。

直接运行:
    PYTHONPATH=.pylibs/lib/python3.11/site-packages \\
        python tests/test_lab.py

依赖 fastapi + httpx（TestClient）。注意：本测试使用
``with TestClient(app)`` 的常驻 portal 事件循环，因为演练引擎的
后端处理 / 编排任务是在请求处理过程中 ``asyncio.create_task`` 拉起的，
非常驻 portal 会在每个请求结束后销毁循环、杀掉这些任务。

覆盖：
  1. 初始空状态 / 参数校验；
  2. 快速成功：一次尝试按时回复，名额即时释放；
  3. 超时 -> 换端点重试一次；两次都超时；迟到回复只打标记不改结论；
     超时结案时已接单尝试仍占用名额，处理完才释放；
  4. 最大在途满员立即拒接 + 轮转选点 + 并发争用（4 笔连发）；
  5. 重试放大在途：cap=3 连发 4 笔，峰值在途 6（首投 4 + 重试接单 2），
     2 次重试被拒，6 个已接单尝试全部迟到完成；
  6. 等待期间切换就绪态：重试按“当时”的兜底路由选点，下线端点的在途
     名额仍占至处理完；
  7. 重置 / 重新导入开启新一轮：旧轮请求被取消、不再重试，旧后端迟到
     完成只写旧轮计数，新轮名额始终为 0、记录为空。
"""

import os
import sys
import time

os.environ.setdefault("RECOMPUTE_DELAY", "0.25")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402
from app import store as store_mod  # noqa: E402
from app.lab import lab_engine  # noqa: E402

# 本进程内把重算延迟压到较小值；场景 6 会临时调大以稳定观察兜底窗口
store_mod.RECOMPUTE_DELAY = 0.25

E_A1 = "10.0.1.11"
E_A2 = "10.0.1.12"
E_B1 = "10.0.2.21"
E_C1 = "10.0.3.31"

SLICE = {
    "apiVersion": "discovery.k8s.io/v1",
    "kind": "EndpointSlice",
    "metadata": {"name": "lab-demo"},
    "addressType": "IPv4",
    "endpoints": [
        {"addresses": [E_A1], "zone": "zone-a", "conditions": {"ready": True}},
        {"addresses": [E_A2], "zone": "zone-a", "conditions": {"ready": True}},
        {"addresses": [E_B1], "zone": "zone-b", "conditions": {"ready": True}},
        {"addresses": [E_C1], "zone": "zone-c", "conditions": {"ready": True}},
    ],
    "ports": [{"port": 8080}],
}

CHECKS = 0


def check(cond, msg):
    global CHECKS
    if not cond:
        raise AssertionError(msg)
    CHECKS += 1
    print(f"PASS {msg}")


def lab(client):
    r = client.get("/api/lab/state")
    assert r.status_code == 200, r.text
    return r.json()


def wait_idle(client, timeout=15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        s = client.get("/api/state").json()
        if s.get("loaded") and not s["computing"]:
            return s
        time.sleep(0.03)
    raise AssertionError("路由重算一直未结束")


def fresh_round(client):
    """重置 + 导入标准切片，等待 hints 稳定；返回稳定后的 state。"""
    client.post("/api/reset")
    r = client.post("/api/import", json=SLICE)
    assert r.status_code == 200, r.text
    s = wait_idle(client)
    check(s["route"]["mode"] == "hints", "新轮导入后 hints 稳定生效")
    za = s["route"]["zone_endpoints"]["zone-a"]
    check(za == [E_A1, E_A2], f"zone-a hints 候选顺序为 [{E_A1},{E_A2}]，实际 {za}")
    return s


def set_settings(client, items):
    r = client.post("/api/lab/settings", json={"settings": items})
    assert r.status_code == 200, r.text
    return r.json()


def send(client, zone="zone-a", wait_ms=120, retry=True):
    r = client.post(
        "/api/lab/send",
        json={"source_zone": zone, "wait_ms": wait_ms, "retry": retry},
    )
    assert r.status_code == 200, r.text
    return r.json()


def find_req(state, rid):
    for r in state.get("requests", []):
        if r["id"] == rid:
            return r
    return None


def wait_request(client, rid, predicate, timeout=8.0, interval=0.015):
    """轮询直到 predicate(req, lab_state) 为真，返回 (req, state)。"""
    deadline = time.time() + timeout
    last_req, last_state = None, None
    while time.time() < deadline:
        st = lab(client)
        req = find_req(st, rid)
        if req is not None:
            last_req, last_state = req, st
            if predicate(req, st):
                return req, st
        time.sleep(interval)
    raise AssertionError(f"等待请求 {rid} 满足条件超时；最后请求={last_req}\n最后状态={last_state}")


def wait_all_terminal(client, rids, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = lab(client)
        reqs = {r["id"]: r for r in st["requests"]}
        if all(rid in reqs and reqs[rid]["conclusion"] is not None for rid in rids):
            return st, [reqs[rid] for rid in rids]
        time.sleep(0.015)
    raise AssertionError("部分请求长期停留在进行中")


def ep_inflight(st, eid):
    for e in st["endpoints"]:
        if e["id"] == eid:
            return e["inflight"]
    raise KeyError(eid)


def run():
    with TestClient(app) as client:
        # ---------- 0. 空状态与参数校验 ----------
        client.post("/api/reset")
        st0 = lab(client)
        check(st0["loaded"] is False and st0["requests"] == [], "未导入时 /api/lab/state 为未加载")
        r = client.post("/api/lab/send", json={"source_zone": "zone-a", "wait_ms": 100})
        check(r.status_code == 400, "未导入时试发返回 400")

        fresh_round(client)

        r = client.post("/api/lab/send", json={"source_zone": "nope", "wait_ms": 100})
        check(r.status_code == 400, "未知来源区试发返回 400")
        r = client.post("/api/lab/send", json={"source_zone": "zone-a", "wait_ms": 5})
        check(r.status_code == 422, "等待时长低于下限被 pydantic 拒绝(422)")
        r = client.post("/api/lab/settings", json={"settings": [{"endpoint_id": "ghost", "service_ms": 10}]})
        check(r.status_code == 400, "未知端点设置演练参数返回 400")
        r = client.post("/api/lab/settings", json={"settings": [{"endpoint_id": E_A1, "service_ms": -1}]})
        check(r.status_code == 422, "负处理耗时被拒绝(422)")

        # 演练参数不改变路由代际
        gen_before = client.get("/api/state").json()["generation"]
        set_settings(client, [{"endpoint_id": E_A1, "service_ms": 250, "max_inflight": 3}])
        gen_after = client.get("/api/state").json()["generation"]
        check(gen_after == gen_before, "应用演练参数不递增路由代际")
        ep = next(e for e in client.get("/api/state").json()["endpoints"] if e["id"] == E_A1)
        check(ep["service_ms"] == 250 and ep["max_inflight"] == 3, "演练参数已写入端点状态")

        # ---------- 1. 快速成功：一次尝试 ----------
        fresh_round(client)
        set_settings(client, [
            {"endpoint_id": E_A1, "service_ms": 120, "max_inflight": 5},
            {"endpoint_id": E_A2, "service_ms": 120, "max_inflight": 5},
            {"endpoint_id": E_B1, "service_ms": 120, "max_inflight": 5},
            {"endpoint_id": E_C1, "service_ms": 120, "max_inflight": 5},
        ])
        r0 = send(client, wait_ms=1000, retry=True)
        rid1 = r0["id"]
        check(r0["conclusion"] is None and len(r0["attempts"]) == 1, "成功场景：首投已派发且请求进行中")
        check(r0["attempts"][0]["endpoint_id"] == E_A1, "每区首轮游标选 zone-a 第一个端点 10.0.1.11")
        check(r0["attempts"][0]["inflight_after"] == 1, "接单后在途计数 0→1")
        req1, st1 = wait_request(
            client, rid1, lambda q, s: q["conclusion"] == "success", timeout=5
        )
        check(len(req1["attempts"]) == 1 and req1["attempts"][0]["state"] == "success",
              "120ms 处理 < 1000ms 等待：首投按时成功，不触发重试")
        deadline = time.time() + 3
        while time.time() < deadline and ep_inflight(lab(client), E_A1) != 0:
            time.sleep(0.02)
        check(ep_inflight(lab(client), E_A1) == 0, "处理完成后名额释放，在途归 0")
        check(lab(client)["stats"]["late_replies"] == 0, "成功场景没有迟到回复")

        # ---------- 2. 超时 -> 换端点重试一次；迟到回复不改结论 ----------
        fresh_round(client)
        set_settings(client, [
            {"endpoint_id": E_A1, "service_ms": 1200, "max_inflight": 5},
            {"endpoint_id": E_A2, "service_ms": 1200, "max_inflight": 5},
            {"endpoint_id": E_B1, "service_ms": 100, "max_inflight": 5},
            {"endpoint_id": E_C1, "service_ms": 100, "max_inflight": 5},
        ])
        r2 = send(client, wait_ms=120, retry=True)
        rid2 = r2["id"]
        # 等第二次尝试派发（首投 120ms 超时后立即换点）
        req2, st2 = wait_request(
            client, rid2, lambda q, s: len(q["attempts"]) == 2, timeout=4
        )
        targets = [a["endpoint_id"] for a in req2["attempts"]]
        check(targets == [E_A1, E_A2], f"超时后换端点重试：目标序列 {targets}（首投 {E_A1}，重试 {E_A2}）")
        check(all(a["route_mode"] == "hints" for a in req2["attempts"]), "两次尝试都按当时 hints 路由")
        # 第二次尝试刚派发时，两个慢端点都仍在处理、各占 1 个名额
        check(ep_inflight(st2, E_A1) == 1 and ep_inflight(st2, E_A2) == 1,
              "重试派发瞬间：首投旧尝试仍占 E_A1 名额，重试占 E_A2 名额（在途叠加）")
        req2, _ = wait_request(
            client, rid2, lambda q, s: q["conclusion"] is not None, timeout=5
        )
        check(req2["conclusion"] == "timeout_failed",
              f"两次尝试均超过 120ms 等待窗，请求结论=超时失败（实际 {req2['conclusion']}）")
        # 结论刚下时后端 1200ms 耗时远未结束：名额必须仍被占用
        st_now = lab(client)
        check(ep_inflight(st_now, E_A1) == 1 and ep_inflight(st_now, E_A2) == 1,
              "请求已按超时结案，但已接单尝试仍占用名额直到后端处理完")
        # 等后端迟到完成
        req2, st_late = wait_request(
            client, rid2,
            lambda q, s: all(a["late"] for a in q["attempts"])
            and all(a["backend_state"] == "done" for a in q["attempts"]),
            timeout=5,
        )
        check(req2["conclusion"] == "timeout_failed", "迟到回复到达后请求结论仍为超时失败（不被改写）")
        check(all(a["state"] == "timeout" for a in req2["attempts"]),
              "尝试的客户端结论保持 timeout，迟到只体现为 late 标记")
        check(st_late["stats"]["late_replies"] >= 2, "统计到 2 条迟到回复")
        deadline = time.time() + 3
        while time.time() < deadline and (ep_inflight(lab(client), E_A1) or ep_inflight(lab(client), E_A2)):
            time.sleep(0.02)
        check(ep_inflight(lab(client), E_A1) == 0 and ep_inflight(lab(client), E_A2) == 0,
              "两个后端处理完成后旧名额全部释放")

        # ---------- 3. 满员立即拒接 + 轮转 + 并发争用 ----------
        fresh_round(client)
        set_settings(client, [
            {"endpoint_id": E_A1, "service_ms": 1500, "max_inflight": 1},
            {"endpoint_id": E_A2, "service_ms": 1500, "max_inflight": 1},
            {"endpoint_id": E_B1, "service_ms": 100, "max_inflight": 5},
            {"endpoint_id": E_C1, "service_ms": 100, "max_inflight": 5},
        ])
        rids3 = []
        immediate = []
        for _ in range(4):
            rr = send(client, wait_ms=3000, retry=False)
            rids3.append(rr["id"])
            immediate.append((rr["conclusion"], rr["attempts"][0]["endpoint_id"],
                              rr["attempts"][0]["state"]))
        check(immediate == [
            (None, E_A1, "inflight"),
            (None, E_A2, "inflight"),
            ("rejected", E_A1, "rejected"),
            ("rejected", E_A2, "rejected"),
        ], f"4 笔连发按轮转选点且 cap=1 时后两笔立即拒接：{immediate}")
        st3 = lab(client)
        check(ep_inflight(st3, E_A1) == 1 and ep_inflight(st3, E_A2) == 1,
              "并发下两个端点各有 1 个在途（满员），被拒请求不占名额")
        st3, reqs3 = wait_all_terminal(client, rids3, timeout=7)
        conc = sorted(r["conclusion"] for r in reqs3)
        check(conc == ["rejected", "rejected", "success", "success"],
              f"两笔接单请求在 1500ms 处理完后成功，两笔拒接终态不变：{conc}")
        check(st3["stats"]["rejections"] == 2 and st3["stats"]["success"] == 2,
              "统计：2 次拒接 / 2 次成功")
        check(st3["stats"]["inflight_total"] == 0, "全部处理完后在途合计归 0")

        # ---------- 4. 重试放大在途（核心挤占场景） ----------
        fresh_round(client)
        set_settings(client, [
            {"endpoint_id": E_A1, "service_ms": 1000, "max_inflight": 3},
            {"endpoint_id": E_A2, "service_ms": 1000, "max_inflight": 3},
            {"endpoint_id": E_B1, "service_ms": 100, "max_inflight": 5},
            {"endpoint_id": E_C1, "service_ms": 100, "max_inflight": 5},
        ])
        rids4 = [send(client, wait_ms=150, retry=True)["id"] for _ in range(4)]

        peak_a1 = peak_a2 = peak_total = 0
        deadline = time.time() + 6
        while time.time() < deadline:
            st = lab(client)
            i1, i2 = ep_inflight(st, E_A1), ep_inflight(st, E_A2)
            peak_a1 = max(peak_a1, i1)
            peak_a2 = max(peak_a2, i2)
            peak_total = max(peak_total, st["stats"]["inflight_total"])
            if st["stats"]["late_replies"] >= 6 and all(
                find_req(st, rid) and find_req(st, rid)["conclusion"] for rid in rids4
            ):
                break
            time.sleep(0.01)
        st4, reqs4 = wait_all_terminal(client, rids4, timeout=8)
        check(peak_a1 >= 3 and peak_a2 >= 3,
              f"重试叠加后端点在途峰值：E_A1={peak_a1} E_A2={peak_a2}（均达到 cap=3）")
        check(peak_total >= 6,
              f"4 笔首投只产生 4 个在途；重试额外接单后峰值在途合计={peak_total}（>=6，证明重试放大挤占）")
        concl4 = {}
        att_states = []
        for q in reqs4:
            concl4[q["conclusion"]] = concl4.get(q["conclusion"], 0) + 1
            att_states.extend(a["state"] for a in q["attempts"])
        check(concl4.get("timeout_failed") == 2 and concl4.get("rejected") == 2,
              f"4 笔请求结论分布：2 笔两次超时失败 + 2 笔重试满员拒接，实际 {concl4}")
        check(st4["stats"]["attempts_total"] == 8, "每笔请求恰好 2 次尝试，共 8 次")
        check(st4["stats"]["timeouts"] == 6, "6 个已接单尝试（4 首投 + 2 重试接单）全部客户端超时")
        check(st4["stats"]["rejections"] == 2, "2 个重试尝试因目标满员被立即拒接")
        check(st4["stats"]["late_replies"] == 6, "6 个慢处理尝试均在客户端超时后迟到完成")
        check(st4["stats"]["inflight_total"] == 0, "所有后端处理完成后在途名额全部释放")

        # ---------- 5. 等待期间切换就绪态：重试按当时路由走兜底 ----------
        store_mod.RECOMPUTE_DELAY = 2.0  # 拉长重算窗口，稳定命中 computing 兜底
        fresh_round(client)
        store_mod.RECOMPUTE_DELAY = 2.0
        set_settings(client, [
            {"endpoint_id": E_A1, "service_ms": 900, "max_inflight": 5},
            {"endpoint_id": E_A2, "service_ms": 900, "max_inflight": 5},
            {"endpoint_id": E_B1, "service_ms": 900, "max_inflight": 5},
            {"endpoint_id": E_C1, "service_ms": 900, "max_inflight": 5},
        ])
        r5 = send(client, wait_ms=120, retry=True)
        rid5 = r5["id"]
        check(r5["attempts"][0]["endpoint_id"] == E_A1, "场景5首投仍选 E_A1")
        # 等待中把 E_A1 下线
        rt = client.post(f"/api/endpoints/{E_A1}/ready", json={"ready": False})
        check(rt.status_code == 200 and rt.json()["computing"] is True,
              "等待期间切换就绪态成功，旧 hints 立即停用并进入重算")
        # 下线端点的已接单尝试仍占名额
        saw_held = False
        deadline = time.time() + 2
        while time.time() < deadline:
            st = lab(client)
            row = next(e for e in st["endpoints"] if e["id"] == E_A1)
            if row["ready"] is False and row["inflight"] == 1:
                saw_held = True
                break
            time.sleep(0.01)
        check(saw_held, "E_A1 已切换为下线，但其在途尝试仍占用 1 个名额直到处理完")
        req5, st5 = wait_request(
            client, rid5, lambda q, s: len(q["attempts"]) == 2, timeout=4
        )
        a1, a2 = req5["attempts"]
        check(a1["endpoint_id"] == E_A1 and a1["state"] == "timeout", "首投 E_A1 客户端超时")
        check(a2["route_mode"] == "fallback",
              f"重试按切换就绪态后的当时路由选择，模式={a2['route_mode']}（期望 fallback 兜底）")
        check(a2["endpoint_id"] in (E_A2, E_B1, E_C1) and a2["endpoint_id"] != E_A1,
              f"重试落点 {a2['endpoint_id']} 来自当前就绪集合且不是已下线的 E_A1")
        req5, _ = wait_request(client, rid5, lambda q, s: q["conclusion"] is not None, timeout=5)
        check(req5["conclusion"] == "timeout_failed", "场景5请求最终超时失败（两次等待均未回复）")
        wait_request(client, rid5, lambda q, s: all(a["late"] for a in q["attempts"]), timeout=5)
        check(ep_inflight(lab(client), E_A1) == 0, "E_A1 的迟到处理完成后其旧名额释放")
        store_mod.RECOMPUTE_DELAY = 0.25

        # ---------- 6. 轮次隔离：重置 / 重新导入 ----------
        # 6a. 旧请求已结案但后端仍在跑：迟到完成不得改动新轮名额
        fresh_round(client)
        old_round_6a = lab(client)["round_id"]
        set_settings(client, [
            {"endpoint_id": E_A1, "service_ms": 1500, "max_inflight": 10},
            {"endpoint_id": E_A2, "service_ms": 1500, "max_inflight": 10},
            {"endpoint_id": E_B1, "service_ms": 100, "max_inflight": 10},
            {"endpoint_id": E_C1, "service_ms": 100, "max_inflight": 10},
        ])
        r6a = send(client, wait_ms=150, retry=False)
        rid6a = r6a["id"]
        req6a, _ = wait_request(client, rid6a, lambda q, s: q["conclusion"] is not None, timeout=4)
        check(req6a["conclusion"] == "timeout_failed", "6a 旧请求先以超时结案")
        check(ep_inflight(lab(client), E_A1) == 1, "切换前旧轮 E_A1 仍有 1 个在途")

        client.post("/api/reset")
        client.post("/api/import", json=SLICE)
        wait_idle(client)
        st_new = lab(client)
        new_round_6a = st_new["round_id"]
        check(new_round_6a != old_round_6a, "重置+导入后 lab 轮次 id 变化")
        check(st_new["requests"] == [] and st_new["stats"]["requests_total"] == 0,
              "新轮请求记录为空，看不到上一轮请求")
        check(all(e["inflight"] == 0 for e in st_new["endpoints"]), "新轮所有端点在途数初始为 0")
        # 等待超过旧后端 1500ms 耗时，期间旧任务的迟到完成只能写旧轮
        deadline = time.time() + 2.5
        dirty = False
        while time.time() < deadline:
            st = lab(client)
            if st["round_id"] != new_round_6a or st["requests"] or any(e["inflight"] != 0 for e in st["endpoints"]):
                dirty = True
                break
            time.sleep(0.05)
        check(not dirty, "旧轮后端迟到完成后，新轮名额与记录始终未被改动")
        old_rnd = lab_engine.rounds.get(old_round_6a)
        deadline = time.time() + 3
        while old_rnd is not None and time.time() < deadline and sum(old_rnd.inflight.values()) != 0:
            time.sleep(0.05)
        check(old_rnd is not None and sum(old_rnd.inflight.values()) == 0,
              "旧轮自己的计数器在后端处理完成后正常释放（轮次隔离但名额不泄漏）")
        old_req = next((q for q in old_rnd.requests if q.id == rid6a), None) if old_rnd else None
        check(old_req is not None and old_req.conclusion == "timeout_failed",
              "旧请求结论保持 timeout_failed，未被迟到回复或新轮改写")

        # 6b. 旧请求等待中切换轮次：编排被取消，不得在新一轮重试
        old_round_6b = lab(client)["round_id"]
        set_settings(client, [
            {"endpoint_id": E_A1, "service_ms": 2000, "max_inflight": 10},
            {"endpoint_id": E_A2, "service_ms": 2000, "max_inflight": 10},
            {"endpoint_id": E_B1, "service_ms": 2000, "max_inflight": 10},
            {"endpoint_id": E_C1, "service_ms": 2000, "max_inflight": 10},
        ])
        r6b = send(client, wait_ms=800, retry=True)  # 800ms 窗口，50ms 内就切轮
        rid6b = r6b["id"]
        time.sleep(0.08)
        client.post("/api/reset")
        client.post("/api/import", json=SLICE)
        wait_idle(client)
        new_round_6b = lab(client)["round_id"]
        check(new_round_6b != old_round_6b, "6b 再次切换到全新轮次")

        old_rnd_b = lab_engine.rounds.get(old_round_6b)
        superseded = False
        deadline = time.time() + 3
        while old_rnd_b is not None and time.time() < deadline:
            q = next((x for x in old_rnd_b.requests if x.id == rid6b), None)
            if q is not None and q.conclusion == "superseded":
                superseded = True
                break
            time.sleep(0.02)
        check(superseded, "等待中的旧请求在新一轮开启时被终止并标记 superseded，不再重试")
        old_q = next((x for x in old_rnd_b.requests if x.id == rid6b), None) if old_rnd_b else None
        check(old_q is not None and len(old_q.attempts) == 1,
              "旧请求只保留切换前的首投尝试，没有在新一轮产生重试")

        # 等旧后端（2000ms）跑完，确认新轮全程干净
        deadline = time.time() + 3.2
        dirty = False
        while time.time() < deadline:
            st = lab(client)
            if st["round_id"] != new_round_6b or st["requests"] or any(e["inflight"] != 0 for e in st["endpoints"]):
                dirty = True
                break
            time.sleep(0.05)
        check(not dirty, "6b 旧轮已接单尝试的处理 / 释放全程不触碰新轮名额与记录")

        # ---------- 收尾：重置回空 ----------
        client.post("/api/reset")
        check(lab(client)["loaded"] is False, "最终重置后演练状态为空")

    print(f"\n全部超时重试 / 在途名额演练测试通过（{CHECKS} 项断言）")


if __name__ == "__main__":
    try:
        run()
    except Exception:
        import traceback

        traceback.print_exc()
        sys.exit(1)
