"""超时重试 · 在途名额演练引擎（试发模式）。

语义要点（与需求逐条对应）
--------------------------
1. 一次“发一笔请求”只创建一个 LabRequest；一笔请求最多两次尝试：
   首投 + 满足条件时换端点重试一次（不会无限重试）。
2. 每次尝试派发的瞬间都调用 ``store.snapshot()`` 解析“当时”的生效路由：
   hints 取该来源区归属端点，否则取全体就绪端点兜底；重试同样重新解析，
   因此等待期间切换就绪态 / 参数 / 代际变化都会影响重试落点。
3. 每个端点有 ``max_inflight``（最大在途数）。接单 = 同步完成
   “读计数 -> 判满 -> 自增”（协程内中间没有 await，天然原子）；
   选中端点已满时该次尝试立即 ``rejected``，不创建后端处理任务、不占名额。
4. 已接单尝试由独立后端任务按端点 ``service_ms`` 模拟处理耗时，
   处理完成时才释放所属轮次的在途名额。客户端用 ``wait_ms`` 等待回复：
   - 时限内事件被置位 => 该次尝试 ``success``，请求结论成功；
   - 超时 => 该次尝试 ``timeout``，但后端任务继续；后端迟到完成只打
     ``late=True`` 标记，**绝不改写请求结论**。
5. 开启重试且首投超时后，若“当前路由”仍存在与首投目标不同的候选端点，
   则选另一个候选重试一次；否则请求以超时失败返回。重试尝试同样受
   在途名额约束，满员即拒接。
6. 轮次（Round）与一次导入 / 重置一一对应。``start_round`` 会取消旧轮次
   的请求编排任务（旧请求不再重试、不再产生新尝试），但**不取消**旧的
   后端处理任务：已接单尝试仍占旧轮次名额直到处理完，且完成回调只写
   旧 Round 自己的计数器，不可能改动新一轮的名额或记录。

所有引擎状态都在 Web 事件循环线程上访问（uvicorn 单进程单循环；
测试使用 ``with TestClient(app)`` 的常驻 portal 循环），无需加锁。
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from .importer import DEFAULT_MAX_INFLIGHT, DEFAULT_SERVICE_MS
from .solver import ValidationError
from .store import store

# 每轮最多保留的请求记录数（仅展示/统计用，超出丢弃最旧）
MAX_REQUESTS_PER_ROUND = 300

# 请求结论 / 尝试状态（前端文案与颜色以此为准）
CONCLUSION_ONGOING = None
CONCLUSION_SUCCESS = "success"
CONCLUSION_TIMEOUT = "timeout_failed"
CONCLUSION_REJECTED = "rejected"
CONCLUSION_NO_ROUTE = "no_route"
CONCLUSION_SUPERSEDED = "superseded"

ATT_INFLIGHT = "inflight"      # 已接单，后端处理中，客户端等待回复
ATT_SUCCESS = "success"       # 等待时限内收到回复
ATT_TIMEOUT = "timeout"        # 客户端等待超时（后端可能仍在处理）
ATT_REJECTED = "rejected"      # 选中端点满员，立即拒接
ATT_NO_ROUTE = "no_route"     # 当时路由没有候选端点


@dataclass
class Attempt:
    """一次端点尝试（首投或重试）的完整记录。"""

    id: str
    attempt_no: int
    source_zone: str
    wait_ms: float
    route_mode: str
    route_reason: Optional[str]
    generation: int
    started_at_ms: float
    endpoint_id: Optional[str] = None
    endpoint_zone: Optional[str] = None
    service_ms: Optional[float] = None
    state: str = ATT_INFLIGHT
    backend_state: str = "none"  # none | processing | done
    admitted: bool = False
    inflight_before: int = 0
    inflight_after: int = 0
    client_done_at_ms: Optional[float] = None
    server_done_at_ms: Optional[float] = None
    late: bool = False
    note: str = ""
    event: Optional[asyncio.Event] = field(default=None, repr=False)


@dataclass
class LabRequest:
    """一笔试发请求（含至多两次尝试）及其不可变结论。"""

    id: str
    source_zone: str
    wait_ms: float
    retry_enabled: bool
    created_at_ms: float
    conclusion: Optional[str] = None
    conclusion_at_ms: Optional[float] = None
    note: str = ""
    attempts: List[Attempt] = field(default_factory=list)


@dataclass
class Round:
    """一轮演练：导入或重置开启；名额计数器与请求记录轮次隔离。"""

    id: str
    reason: str  # import | reset
    start_mono: float
    inflight: Dict[str, int] = field(default_factory=dict)
    rr_cursor: Dict[str, int] = field(default_factory=dict)
    requests: List[LabRequest] = field(default_factory=list)
    orchestrators: Set[asyncio.Task] = field(default_factory=set)
    backend_tasks: Set[asyncio.Task] = field(default_factory=set)
    closed: bool = False


class LabEngine:
    """试发模式引擎单例（由 app.main 持有 ``lab_engine``）。"""

    def __init__(self) -> None:
        self._round: Optional[Round] = None
        # 保留最近若干轮对象，便于跨轮隔离自查 / 测试断言
        self.rounds: Dict[str, Round] = {}
        # 引擎级强引用：事件循环对任务只持弱引用，避免任务被中途 GC
        self._keepalive: Set[asyncio.Task] = set()

    def _spawn(self, coro, *round_sets: Set[asyncio.Task]) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._keepalive.add(task)
        task.add_done_callback(self._keepalive.discard)
        for s in round_sets:
            s.add(task)
            task.add_done_callback(s.discard)
        return task

    # ---------- 轮次生命周期 ----------

    def start_round(self, reason: str) -> str:
        """开启新一轮：作废旧轮次编排，旧后端任务自然跑完但只写旧轮次。"""
        old = self._round
        if old is not None:
            old.closed = True
            for task in list(old.orchestrators):
                task.cancel()
            # 刻意不取消 old.backend_tasks：已接单尝试必须占名额到处理完。
        rid = "r-" + uuid.uuid4().hex[:8]
        rnd = Round(id=rid, reason=reason, start_mono=time.monotonic())
        self._round = rnd
        self.rounds[rid] = rnd
        if len(self.rounds) > 8:
            for old_id in list(self.rounds.keys()):
                if old_id != rid:
                    self.rounds.pop(old_id, None)
                    break
        return rid

    @property
    def current_round(self) -> Optional[Round]:
        return self._round

    @staticmethod
    def _rel_ms(rnd: Round) -> float:
        return (time.monotonic() - rnd.start_mono) * 1000.0

    # ---------- 路由候选解析（每次尝试实时调用） ----------

    def _route_context(self, source_zone: str):
        """返回 (snapshot, route, 有序候选端点 id 列表)。

        候选完全取自调用瞬间 store 的生效路由，不缓存到请求级别，
        保证重试“按当时的 hints 或兜底”选端点。
        """
        snap = store.snapshot()
        if not snap.get("loaded"):
            return snap, None, []
        route = snap.get("route") or {}
        if not route.get("reachable"):
            return snap, route, []
        if route.get("mode") == "hints":
            raw = list(route.get("zone_endpoints", {}).get(source_zone, []) or [])
            ready_ids = {e["id"] for e in snap.get("endpoints", []) if e.get("ready")}
            cands = [c for c in raw if c in ready_ids]
        else:
            # fallback（computing / infeasible / no_traffic）：全体就绪端点
            cands = [e["id"] for e in snap.get("endpoints", []) if e.get("ready")]
        seen: Set[str] = set()
        ordered: List[str] = []
        for c in cands:
            if c not in seen:
                seen.add(c)
                ordered.append(c)
        return snap, route, ordered

    # ---------- 尝试派发（同步段：选点 + 准入占名额） ----------

    def _dispatch(
        self,
        rnd: Round,
        req: LabRequest,
        attempt_no: int,
        exclude: Optional[str],
    ) -> Attempt:
        snap, route, cands = self._route_context(req.source_zone)
        att = Attempt(
            id="a-" + uuid.uuid4().hex[:8],
            attempt_no=attempt_no,
            source_zone=req.source_zone,
            wait_ms=float(req.wait_ms),
            route_mode=str((route or {}).get("mode") or "none"),
            route_reason=(route or {}).get("reason"),
            generation=int(snap.get("generation", 0) or 0) if snap.get("loaded") else 0,
            started_at_ms=self._rel_ms(rnd),
        )
        req.attempts.append(att)

        if not cands:
            att.state = ATT_NO_ROUTE
            att.backend_state = "none"
            att.client_done_at_ms = self._rel_ms(rnd)
            att.note = "当前生效路由没有可用候选端点（无就绪端点，或该来源区在 hints 下未分配端点）"
            return att

        ep_map = {e["id"]: e for e in snap.get("endpoints", [])}
        cursor = int(rnd.rr_cursor.get(req.source_zone, 0))

        if exclude is not None and exclude in cands and len(cands) > 1:
            # 重试换端点：取上一目标在当前候选序中的下一个（循环）
            idx = cands.index(exclude)
            chosen = cands[(idx + 1) % len(cands)]
            rnd.rr_cursor[req.source_zone] = idx + 1
        else:
            # 首投，或路由已变化导致旧目标不在候选中：按每区轮转游标选
            chosen = cands[cursor % len(cands)]
            rnd.rr_cursor[req.source_zone] = cursor + 1

        ep = ep_map.get(chosen, {})
        att.endpoint_id = chosen
        att.endpoint_zone = ep.get("zone")
        att.service_ms = float(ep.get("service_ms", DEFAULT_SERVICE_MS))
        cap = int(ep.get("max_inflight", DEFAULT_MAX_INFLIGHT))
        cur = int(rnd.inflight.get(chosen, 0))
        att.inflight_before = cur

        if cur >= cap:
            # 满员：立即拒接，不排队、不等待、不占名额
            att.state = ATT_REJECTED
            att.backend_state = "none"
            att.inflight_after = cur
            att.client_done_at_ms = self._rel_ms(rnd)
            att.note = f"选中端点 {chosen} 当前在途 {cur}/{cap} 已满，立即拒接"
            return att

        # 准入成功：检查与自增之间没有 await，协作式调度下即原子操作
        rnd.inflight[chosen] = cur + 1
        att.inflight_after = cur + 1
        att.admitted = True
        att.state = ATT_INFLIGHT
        att.backend_state = "processing"
        att.event = asyncio.Event()

        self._spawn(self._backend_process(rnd, att), rnd.backend_tasks)
        return att

    # ---------- 后端模拟处理（占用名额直到处理完） ----------

    async def _backend_process(self, rnd: Round, att: Attempt) -> None:
        service_s = max(0.0, float(att.service_ms or 0.0) / 1000.0)
        if service_s > 0:
            await asyncio.sleep(service_s)
        # 完成回调只可能写本尝试所属轮次的计数器
        att.backend_state = "done"
        att.server_done_at_ms = self._rel_ms(rnd)
        eid = att.endpoint_id or ""
        rnd.inflight[eid] = max(0, int(rnd.inflight.get(eid, 0)) - 1)
        if att.state == ATT_TIMEOUT:
            # 客户端已按超时结案；这里只是迟到的后端回复，仅作标记
            att.late = True
            att.note = (
                (att.note + "；") if att.note else ""
            ) + "后端在客户端超时后才处理完成（迟到回复，不改变请求结论）"
        if att.event is not None:
            att.event.set()

    @staticmethod
    async def _wait_client_reply(att: Attempt, wait_ms: float) -> bool:
        """在每次尝试的等待时限内等后端回复；返回是否按时收到。"""
        if att.event is None:
            return False
        try:
            await asyncio.wait_for(
                att.event.wait(), timeout=max(0.001, float(wait_ms) / 1000.0)
            )
            return True
        except asyncio.TimeoutError:
            return False

    # ---------- 请求编排：首投 -> 超时 -> 至多一次换端点重试 ----------

    async def _orchestrate(self, rnd: Round, req: LabRequest, first: Attempt) -> None:
        try:
            replied = await self._wait_client_reply(first, req.wait_ms)
            if replied:
                first.state = ATT_SUCCESS
                first.client_done_at_ms = self._rel_ms(rnd)
                req.conclusion = CONCLUSION_SUCCESS
                req.conclusion_at_ms = first.client_done_at_ms
                req.note = "首投在等待时限内收到后端回复"
                return

            # 首投客户端超时（后端任务仍在跑，名额仍被占用）
            first.state = ATT_TIMEOUT
            first.client_done_at_ms = self._rel_ms(rnd)

            if not req.retry_enabled:
                req.conclusion = CONCLUSION_TIMEOUT
                req.conclusion_at_ms = first.client_done_at_ms
                req.note = "首投等待超时；重试开关关闭，请求按超时返回"
                return

            _snap, _route, cands = self._route_context(req.source_zone)
            others = [c for c in cands if c != first.endpoint_id]
            if not others:
                req.conclusion = CONCLUSION_TIMEOUT
                req.conclusion_at_ms = self._rel_ms(rnd)
                req.note = "首投超时；当前路由已无其他候选端点，不能换端点重试"
                return

            second = self._dispatch(rnd, req, 2, exclude=first.endpoint_id)
            if second.state == ATT_REJECTED:
                req.conclusion = CONCLUSION_REJECTED
                req.conclusion_at_ms = self._rel_ms(rnd)
                req.note = f"首投超时后换端点重试，但重试目标满员被立即拒接：{second.note}"
                return
            if second.state == ATT_NO_ROUTE:
                req.conclusion = CONCLUSION_NO_ROUTE
                req.conclusion_at_ms = self._rel_ms(rnd)
                req.note = "重试派发时当前路由已无候选端点"
                return

            replied2 = await self._wait_client_reply(second, req.wait_ms)
            if replied2:
                second.state = ATT_SUCCESS
                second.client_done_at_ms = self._rel_ms(rnd)
                req.conclusion = CONCLUSION_SUCCESS
                req.conclusion_at_ms = second.client_done_at_ms
                req.note = "首投超时；换端点重试在等待时限内成功"
            else:
                second.state = ATT_TIMEOUT
                second.client_done_at_ms = self._rel_ms(rnd)
                req.conclusion = CONCLUSION_TIMEOUT
                req.conclusion_at_ms = second.client_done_at_ms
                req.note = "重试仍超过等待时限；该请求以超时失败结案（两次尝试的后端处理可能仍在进行）"
        except asyncio.CancelledError:
            # 新一轮开启：编排被终止，旧请求不得在新一轮重试或结案改写
            if req.conclusion is None:
                req.conclusion = CONCLUSION_SUPERSEDED
                req.conclusion_at_ms = self._rel_ms(rnd)
                req.note = "演练已开启新一轮，本请求编排终止（不再重试）；已接单尝试继续处理并释放旧轮次名额"
            raise

    # ---------- 对外操作 ----------

    async def send_request(
        self, source_zone: str, wait_ms: float, retry: bool
    ) -> dict:
        snap = store.snapshot()
        if not snap.get("loaded"):
            raise ValidationError("尚未导入 EndpointSlice")
        if source_zone not in snap.get("zones", []):
            raise ValidationError(f"未知来源区: {source_zone}")

        rnd = self._round
        if rnd is None:  # 理论上导入/重置路由都会先开轮，这里兜底
            self.start_round("bootstrap")
            rnd = self._round  # type: ignore[assignment]

        req = LabRequest(
            id="req-" + uuid.uuid4().hex[:10],
            source_zone=source_zone,
            wait_ms=float(wait_ms),
            retry_enabled=bool(retry),
            created_at_ms=self._rel_ms(rnd),
        )
        rnd.requests.append(req)
        if len(rnd.requests) > MAX_REQUESTS_PER_ROUND:
            del rnd.requests[: len(rnd.requests) - MAX_REQUESTS_PER_ROUND]

        # 首投在响应返回前完成派发（选点/准入/拒接都立即体现在记录里）
        first = self._dispatch(rnd, req, 1, exclude=None)
        if first.state == ATT_REJECTED:
            req.conclusion = CONCLUSION_REJECTED
            req.conclusion_at_ms = self._rel_ms(rnd)
            req.note = first.note
        elif first.state == ATT_NO_ROUTE:
            req.conclusion = CONCLUSION_NO_ROUTE
            req.conclusion_at_ms = self._rel_ms(rnd)
            req.note = first.note
        else:
            self._spawn(self._orchestrate(rnd, req, first), rnd.orchestrators)

        return self._req_dict(req)

    # ---------- 快照 / 序列化 ----------

    @staticmethod
    def _att_dict(a: Attempt) -> dict:
        return {
            "id": a.id,
            "attempt_no": a.attempt_no,
            "source_zone": a.source_zone,
            "endpoint_id": a.endpoint_id,
            "endpoint_zone": a.endpoint_zone,
            "route_mode": a.route_mode,
            "route_reason": a.route_reason,
            "generation": a.generation,
            "wait_ms": round(a.wait_ms, 3),
            "service_ms": None if a.service_ms is None else round(a.service_ms, 3),
            "state": a.state,
            "backend_state": a.backend_state,
            "admitted": a.admitted,
            "inflight_before": a.inflight_before,
            "inflight_after": a.inflight_after,
            "started_at_ms": round(a.started_at_ms, 1),
            "client_done_at_ms": None
            if a.client_done_at_ms is None
            else round(a.client_done_at_ms, 1),
            "server_done_at_ms": None
            if a.server_done_at_ms is None
            else round(a.server_done_at_ms, 1),
            "late": a.late,
            "note": a.note,
        }

    def _req_dict(self, r: LabRequest) -> dict:
        return {
            "id": r.id,
            "source_zone": r.source_zone,
            "wait_ms": round(r.wait_ms, 3),
            "retry_enabled": r.retry_enabled,
            "created_at_ms": round(r.created_at_ms, 1),
            "conclusion": r.conclusion,
            "conclusion_at_ms": None
            if r.conclusion_at_ms is None
            else round(r.conclusion_at_ms, 1),
            "note": r.note,
            "active": r.conclusion is None,
            "attempts": [self._att_dict(a) for a in r.attempts],
        }

    def _stats(self, rnd: Round) -> dict:
        stats = {
            "requests_total": len(rnd.requests),
            "ongoing": 0,
            CONCLUSION_SUCCESS: 0,
            CONCLUSION_TIMEOUT: 0,
            CONCLUSION_REJECTED: 0,
            CONCLUSION_NO_ROUTE: 0,
            CONCLUSION_SUPERSEDED: 0,
            "attempts_total": 0,
            "timeouts": 0,
            "rejections": 0,
            "success_replies": 0,
            "late_replies": 0,
            "inflight_total": sum(int(v) for v in rnd.inflight.values()),
        }
        for req in rnd.requests:
            c = req.conclusion
            if c is None:
                stats["ongoing"] += 1
            elif c in stats:
                stats[c] += 1
            for att in req.attempts:
                stats["attempts_total"] += 1
                if att.state == ATT_TIMEOUT:
                    stats["timeouts"] += 1
                elif att.state == ATT_REJECTED:
                    stats["rejections"] += 1
                elif att.state == ATT_SUCCESS:
                    stats["success_replies"] += 1
                if att.late:
                    stats["late_replies"] += 1
        return stats

    def state_snapshot(self) -> dict:
        snap = store.snapshot()
        rnd = self._round
        if not snap.get("loaded") or rnd is None:
            return {
                "loaded": False,
                "round_id": None,
                "round_reason": None,
                "now_ms": 0,
                "zones": [],
                "endpoints": [],
                "stats": self._empty_stats(),
                "requests": [],
            }
        endpoints = []
        for e in snap.get("endpoints", []):
            endpoints.append(
                {
                    "id": e["id"],
                    "zone": e["zone"],
                    "ready": bool(e.get("ready")),
                    "service_ms": float(e.get("service_ms", DEFAULT_SERVICE_MS)),
                    "max_inflight": int(e.get("max_inflight", DEFAULT_MAX_INFLIGHT)),
                    "inflight": int(rnd.inflight.get(e["id"], 0)),
                }
            )
        return {
            "loaded": True,
            "round_id": rnd.id,
            "round_reason": rnd.reason,
            "now_ms": round(self._rel_ms(rnd), 1),
            "zones": list(snap.get("zones", [])),
            "endpoints": endpoints,
            "stats": self._stats(rnd),
            # 最新请求在前，便于页面直接展示
            "requests": [self._req_dict(r) for r in reversed(rnd.requests)],
        }

    @staticmethod
    def _empty_stats() -> dict:
        return {
            "requests_total": 0,
            "ongoing": 0,
            CONCLUSION_SUCCESS: 0,
            CONCLUSION_TIMEOUT: 0,
            CONCLUSION_REJECTED: 0,
            CONCLUSION_NO_ROUTE: 0,
            CONCLUSION_SUPERSEDED: 0,
            "attempts_total": 0,
            "timeouts": 0,
            "rejections": 0,
            "success_replies": 0,
            "late_replies": 0,
            "inflight_total": 0,
        }


lab_engine = LabEngine()
