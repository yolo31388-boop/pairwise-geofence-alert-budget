"""六类业务故障的行为验收（纯标准库 + pytest 均可运行）。

运行：
    python3 tests/test_geofence_behavior.py
    python3 -m pytest -q
"""
import math
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mobile import pipeline as P  # noqa: E402

TZ = timezone(timedelta(minutes=480))
SCHOOL = (31.23000, 121.47000)
HOME = (31.23500, 121.48000)


def dt(y, m, d, hh, mm=0):
    return datetime(y, m, d, hh, mm, tzinfo=TZ).timestamp()


def destination(center, dist_m, bearing_deg=0.0):
    """从 center 沿 bearing（0=正北）移动 dist_m 后的经纬度。"""
    lat0, lng0 = map(math.radians, center)
    delta = dist_m / 6371000.0
    br = math.radians(bearing_deg)
    lat = math.asin(math.sin(lat0) * math.cos(delta)
                    + math.cos(lat0) * math.sin(delta) * math.cos(br))
    lng = lng0 + math.atan2(
        math.sin(br) * math.sin(delta) * math.cos(lat0),
        math.cos(delta) - math.sin(lat0) * math.sin(lat))
    return math.degrees(lat), math.degrees(lng)


def point(ts, dist, center=SCHOOL, bearing=0.0, acc=5.0, speed=None, **extra):
    lat, lng = destination(center, dist, bearing)
    rec = {"ts": ts, "lat": round(lat, 7), "lng": round(lng, 7), "accuracy": acc}
    if speed is not None:
        rec["speed"] = speed
    rec.update(extra)
    return rec


CONF = {
    "timezone_offset_minutes": 480,
    "fences": [
        {"id": "school", "name": "学校", "kind": "school",
         "center": list(SCHOOL), "radius": 100.0,
         "weekdays": [1, 2, 3, 4, 5],
         "arrival_windows": [["06:30", "09:00"]],
         "departure_windows": [["15:00", "18:30"]],
         "guardians": ["dad", "mom"]},
        {"id": "home", "name": "家", "kind": "home",
         "center": list(HOME), "radius": 50.0, "schedule_enabled": False,
         "guardians": ["dad", "mom"]},
    ],
    "guardians": [
        {"id": "dad", "name": "爸爸", "role": "dad", "channel": "push"},
        {"id": "mom", "name": "妈妈", "role": "mom", "channel": "push"},
    ],
    "enter_confirm_seconds": 30,
    "exit_confirm_seconds": 10,
    "confirm_points": 2,
    "hysteresis_meters": 15,
    "cooldown_seconds": 300,
    "budget_window_seconds": 600,
    "budget_max_events": 2,
    "jitter_window_seconds": 600,
    "jitter_threshold": 3,
    "jitter_hold_seconds": 600,
    "stale_max_age_seconds": 300,
}


def messages(outputs):
    by_recipient = {}
    for out in outputs:
        for alert in out.get("alerts", []):
            by_recipient.setdefault(alert["recipient_id"], []).append(alert)
    return by_recipient


# ---------------------------------------------------------------------------
# 契约
# ---------------------------------------------------------------------------
def test_api_and_empty_contract():
    assert callable(P.prepare) and callable(P.process) and callable(P.reset)
    P.reset()
    assert P.process([]) == []
    assert P.process(None) == []
    one = P.process([{"values": [1, 2, 3, 4, 5, 6, 7, 8]}])
    assert one == [{"label": 36 % 8}]
    batch = [{"id": f"r{i}", "ts": dt(2026, 12, 14, 7, 50) + i,
              "fence_id": "school", "lat": SCHOOL[0], "lng": SCHOOL[1]} for i in range(3)]
    outs = P.process(batch, CONF)
    assert len(outs) == 3
    assert [o["record_id"] for o in outs] == ["r0", "r1", "r2"]


def test_legacy_kernel_matches_sum_mod8_and_is_fast_path():
    import random
    rnd = random.Random(11)
    cases = [{"values": [rnd.randrange(40) for _ in range(8)]} for _ in range(2000)]
    P.reset()
    P.prepare(cases)
    a = P.process(cases)
    b = P.process(cases)
    assert a == b
    assert [o["label"] for o in a] == [sum(c["values"]) % 8 for c in cases]
    P.reset()
    c = P.process(cases)
    assert c == a
    # 输入不被修改
    snap = [dict(x) for x in cases]
    P.process(cases)
    assert cases == snap


# ---------------------------------------------------------------------------
# 场景 1：走出校门 200 米，状态必须正确迁移为“出围栏”
# ---------------------------------------------------------------------------
def test_scenario_a_exit_200m_is_detected():
    P.reset()
    morning = dt(2026, 12, 11, 7, 50)      # 周五上学
    dismissal = dt(2026, 12, 11, 16, 30)   # 周五放学
    batch = [
        point(morning, 20, SCHOOL),
        point(morning + 60, 30, SCHOOL),
        point(dismissal, 10, SCHOOL),
        point(dismissal + 60, 70, SCHOOL),
        point(dismissal + 120, 140, SCHOOL),
        point(dismissal + 180, 200, SCHOOL),
    ]
    outs = P.process(batch, CONF)
    last = outs[-1]
    assert last["label"] == P.EXIT, last
    assert last["fence_id"] == "school"
    assert last["inside"] is False
    assert abs(last["distance_m"] - 200) < 15, last["distance_m"]

    msgs = messages(outs)
    assert set(msgs) == {"dad", "mom"}
    dad_kinds = [a["kind"] for a in msgs["dad"]]
    mom_kinds = [a["kind"] for a in msgs["mom"]]
    assert "enter" in dad_kinds and "exit" in dad_kinds
    assert mom_kinds == dad_kinds  # 爸爸妈妈收到完全一致的事件
    exit_alert = next(a for a in msgs["dad"] if a["kind"] == "exit")
    assert "离开学校" in exit_alert["title"]


# ---------------------------------------------------------------------------
# 场景 2：十分钟六次进出 -> 12 条原始穿越，告警必须被抖动/预算压到个位数
# ---------------------------------------------------------------------------
def test_scenario_b_oscillation_alert_budget():
    P.reset()
    base = dt(2026, 12, 11, 18, 0)
    batch = []
    for i in range(13):  # 0..600s，每 50s 在围栏内 15m / 外 80m 交替
        dist = 15 if i % 2 == 0 else 80
        batch.append(point(base + i * 50, dist, HOME, acc=5.0))
    outs = P.process(batch, CONF)

    summary = P.summarize(outs)
    assert summary["alerts"] <= 4, summary           # 2 个事件 × 2 位监护人
    msgs = messages(outs)
    assert len(msgs["dad"]) <= 2, [a["kind"] for a in msgs["dad"]]
    assert len(msgs["mom"]) == len(msgs["dad"])      # 双人同收
    labels = [o["label"] for o in outs]
    assert labels.count(P.JITTER) >= 8, labels
    assert P.SUPPRESSED in labels or P.JITTER in labels
    # 任何一条结果都不可能携带 12 条提醒
    assert all(o["alert_count"] <= 2 for o in outs)


# ---------------------------------------------------------------------------
# 场景 3：地下室无信号，坐标停在两小时前 -> 定位缺失；恢复后离线补报
# ---------------------------------------------------------------------------
def test_scenario_c_stale_then_offline_backfill():
    P.reset()
    t0 = dt(2026, 12, 11, 14, 0)
    t_now = t0 + 7200
    stale = P.process([point(t0, 30, HOME)],
                      {"now": t_now, **CONF, "stale_max_age_seconds": 300})[0]
    assert stale["label"] == P.LOCATION_MISSING, stale
    assert stale["reason"] == "stale_location"
    assert stale["detail"]["age_seconds"] == 7200
    assert stale["alerts"] == []  # 陈旧坐标不得触发到校/进出

    backfill = [
        point(t0 + 120, 20, HOME, backfill=True),
        point(t0 + 240, 25, HOME, backfill=True),
    ]
    outs = P.process(backfill, CONF)
    assert all(o["label"] == P.OFFLINE_BACKFILL for o in outs), [o["label"] for o in outs]
    assert P._ENGINE.child("default-child").backfill_count == 2


# ---------------------------------------------------------------------------
# 场景 4：跨天排班不切换，21:00 仍报“到校” -> 时间窗门禁抑制
# ---------------------------------------------------------------------------
def test_scenario_d_schedule_rollover_and_night_gate():
    eng = P.EngineExt()
    eng.reset()
    school = eng.cfg["fences"][0]
    night = dt(2026, 12, 11, 21, 0)   # 周五 21:00
    monday_am = dt(2026, 12, 14, 7, 50)
    saturday_am = dt(2026, 12, 12, 7, 50)
    ok, why = eng._schedule_allows(school, "enter", night)
    assert not ok and why == "outside_arrival_window"
    ok, why = eng._schedule_allows(school, "enter", saturday_am)
    assert not ok and why == "outside_weekday"
    ok, _ = eng._schedule_allows(school, "enter", monday_am)
    assert ok

    # 端到端：周五 21:00 的“进入学校”被抑制，不发任何到校提醒
    P.reset()
    night_batch = [point(night, 30, SCHOOL), point(night + 60, 40, SCHOOL)]
    outs = P.process(night_batch, CONF)
    assert outs[1]["label"] == P.SUPPRESSED, outs[1]
    assert outs[1]["reason"] == "outside_arrival_window"
    assert all(o["alert_count"] == 0 for o in outs)

    # 跨午夜两条记录带出日期翻转标记，规则按各自时间解析
    P.reset()
    cross = [point(dt(2026, 12, 11, 23, 59), 30, SCHOOL),
             point(dt(2026, 12, 12, 0, 1), 30, SCHOOL)]
    outs = P.process(cross, CONF)
    assert outs[1].get("day_rolled_over") is True


# ---------------------------------------------------------------------------
# 场景 5：同一围栏爸爸和妈妈都必须收到
# ---------------------------------------------------------------------------
def test_scenario_e_both_guardians_receive():
    P.reset()
    t = dt(2026, 12, 14, 7, 50)
    batch = [point(t, 20, SCHOOL), point(t + 60, 30, SCHOOL)]
    outs = P.process(batch, CONF)
    alerts = outs[1]["alerts"]
    assert {a["recipient_id"] for a in alerts} == {"dad", "mom"}
    assert all(a["channel"] == "push" for a in alerts)
    assert {a["recipient_name"] for a in alerts} == {"爸爸", "妈妈"}
    assert outs[1]["notified"] == ["dad", "mom"]

    # 中文角色别名 + 记录级收件人，仍然双人送达
    P.reset()
    cn_conf = dict(CONF)
    cn_conf["guardians"] = [{"name": "爸爸"}, {"name": "妈妈"}]
    batch2 = [point(t, 20, SCHOOL, recipients=["爸爸"]),
              point(t + 60, 30, SCHOOL, recipients=["妈妈"])]
    outs2 = P.process(batch2, cn_conf)
    rids = {a["recipient_id"] for o in outs2 for a in o["alerts"]}
    assert rids == {"dad", "mom"}, rids


# ---------------------------------------------------------------------------
# 场景 6：坐车路过学校仅 1 秒 -> 抖动过滤，不触发到校；持续停留才触发
# ---------------------------------------------------------------------------
def test_scenario_f_one_second_passby_filtered():
    P.reset()
    t = dt(2026, 12, 14, 7, 50)
    passby = [
        point(t, 300, SCHOOL, speed=12.0),
        point(t + 1, 50, SCHOOL, speed=12.0),   # 校内仅 1 秒
        point(t + 2, 300, SCHOOL, speed=12.0),
    ]
    outs = P.process(passby, CONF)
    inside_record = outs[1]
    assert inside_record["label"] == P.JITTER, inside_record
    assert inside_record["reason"] == "crossing_not_confirmed"
    assert all(o["alert_count"] == 0 for o in outs)

    P.reset()
    genuine = [point(t, 20, SCHOOL), point(t + 60, 25, SCHOOL),
               point(t + 120, 30, SCHOOL)]
    outs2 = P.process(genuine, CONF)
    assert outs2[1]["label"] == P.ENTER, outs2[1]
    assert any(o["alert_count"] == 2 for o in outs2)


# ---------------------------------------------------------------------------
# 状态隔离与确定性
# ---------------------------------------------------------------------------
def test_reset_isolation_and_determinism():
    P.reset()
    base = dt(2026, 12, 11, 18, 0)
    batch = [point(base + i * 37, 10 + (i % 5) * 20, HOME, acc=5) for i in range(40)]
    first = P.process(batch, CONF)
    P.reset()
    second = P.process(batch, CONF)
    assert first == second
    P.reset()
    assert P.process([]) == []


# ---------------------------------------------------------------------------
# 异构输入契约：中文字段、显式事件、ISO 时间、怪异记录、规模
# ---------------------------------------------------------------------------
def test_chinese_schema_and_explicit_events():
    P.reset()
    P.prepare([
        {"type": "fence", "id": "school", "名称": "学校", "kind": "school",
         "中心点": [31.23, 121.47], "半径": 100, "监护人": ["爸爸", "妈妈"]},
    ])
    out = P.process([{"时间": "2026-12-14T07:50:00+08:00", "围栏": "school",
                      "事件": "到校", "记录id": "e1"}])[0]
    assert out["label"] == P.ENTER, out
    assert sorted(a["recipient_id"] for a in out["alerts"]) == ["dad", "mom"]

    P.reset()
    one_sec = P.process([{"ts": dt(2026, 12, 14, 7, 50), "fence_id": "school",
                          "event": "arrive", "duration_seconds": 1}])[0]
    assert one_sec["label"] == P.JITTER and one_sec["alert_count"] == 0

    P.reset()
    night = P.process([{"ts": dt(2026, 12, 11, 21, 0), "fence_id": "school",
                       "event": "arrive"}])[0]
    assert night["label"] == P.SUPPRESSED
    assert night["reason"] == "outside_arrival_window" and night["alert_count"] == 0


def test_iso_and_string_coordinates_and_tuple_batch():
    P.reset()
    opts = {"config": {"fences": [{"id": "home", "center": [31.235, 121.48],
                                   "radius": 60, "schedule_enabled": False}]}}
    batch = (
        {"ts": "2026-12-11 18:00:00", "location": "31.235,121.48",
         "accuracy": 4, "fence_id": "home"},
        {"ts": "2026-12-11T18:00:01+08:00", "location": "31.23501,121.48001",
         "accuracy": 4, "fence_id": "home"},
    )
    outs = P.process(batch, opts)
    assert len(outs) == 2
    assert outs[1]["fence_id"] == "home" and outs[1]["inside"] is True


def test_epoch_ms_timezone_and_short_duration_guard():
    from datetime import timezone as _tz, timedelta as _td
    tz8 = _tz(_td(hours=8))
    mon_ms = datetime(2026, 12, 14, 7, 50, tzinfo=tz8).timestamp() * 1000
    opts = {"timezone": "Asia/Shanghai",
            "fences": [{"id": "school", "center": [31.23, 121.47], "radius": 100,
                        "weekdays": [1, 2, 3, 4, 5],
                        "arrival_windows": [["06:30", "09:00"]],
                        "guardians": ["爸爸", "妈妈"]}]}
    P.reset()
    outs = P.process([
        {"timestamp_ms": mon_ms, "coordinates": [121.47, 31.23],
         "accuracy_m": 8, "fence": "school"},
        {"timestamp_ms": mon_ms + 60000, "coordinates": [121.4701, 31.2301],
         "accuracy_m": 8, "fence": "school"}], opts)
    assert outs[1]["label"] == P.ENTER, outs[1]
    assert set(outs[1]["notified"]) == {"dad", "mom"}

    night_ms = datetime(2026, 12, 11, 21, 0, tzinfo=tz8).timestamp() * 1000
    P.reset()
    short = P.process([{"timestamp_ms": night_ms, "coordinates": [121.47, 31.23],
                       "fence": "school", "event": "arrive",
                       "duration_seconds": 5}], opts)[0]
    assert short["label"] == P.JITTER and short["reason"] == "transient_passby"
    P.reset()
    night_outs = P.process([
        {"timestamp_ms": night_ms, "coordinates": [121.47, 31.23],
         "accuracy_m": 8, "fence": "school"},
        {"timestamp_ms": night_ms + 60000, "coordinates": [121.4701, 31.2301],
         "accuracy_m": 8, "fence": "school"}], opts)
    assert night_outs[1]["label"] == P.SUPPRESSED
    assert night_outs[1]["reason"] == "outside_arrival_window"


def test_malformed_records_do_not_raise():
    P.reset()
    outs = P.process([None, 123, "garbage",
                     {"ts": "not-a-time", "fence_id": "school"}])
    assert len(outs) == 4
    assert all(isinstance(o.get("label"), int) and 0 <= o["label"] <= 7 for o in outs)


def test_large_batch_bounded_and_fast():
    P.reset()
    base = dt(2026, 12, 11, 18, 0)
    n = 4000
    batch = [{"id": f"b{i}", "ts": base + i * 30, "lat": 31.23502,
              "lng": 121.48002, "accuracy": 5} for i in range(n)]
    conf = {"fences": [{"id": "home", "center": [31.235, 121.48], "radius": 50,
                       "schedule_enabled": False, "guardians": ["dad", "mom"]}],
            "guardians": [{"id": "dad"}, {"id": "mom"}]}
    import time
    t0 = time.perf_counter()
    outs = P.process(batch, conf)
    elapsed = time.perf_counter() - t0
    assert len(outs) == n
    assert elapsed < 5.0, elapsed
    assert P.summarize(outs)["alerts"] <= 4


ALL_TESTS = [v for k, v in sorted(globals().items())
             if k.startswith("test_") and callable(v)]


def main():
    failures = 0
    for fn in ALL_TESTS:
        try:
            fn()
            print(f"[PASS] {fn.__name__}")
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"[FAIL] {fn.__name__}: {type(exc).__name__}: {exc}")
    print(f"\n{'ALL PASS' if failures == 0 else f'{failures} FAILURES'} "
          f"({len(ALL_TESTS) - failures}/{len(ALL_TESTS)})")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
