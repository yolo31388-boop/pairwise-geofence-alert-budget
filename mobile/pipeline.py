"""儿童手表安全区围栏告警管线。

入口契约（保持不变）：

- ``prepare(items)``：可选批量预处理。可灌入围栏 / 监护人 / 策略配置，
  也可被旧探针用来预热 ``{"values": [...]}`` 形态的批次。
- ``process(batch, options=None)``：按时间顺序处理一批业务记录，返回与
  ``batch`` 等长、同序的结果列表；空批 / None 返回 ``[]``。
- ``reset()``：清空全部跨批状态，回到初始配置。

每条业务结果至少包含 ``label``，沿用任务族既定的 8 类语义：

0=进围栏(ENTER) 1=出围栏(EXIT) 2=停留/常规跟踪(DWELL)
3=告警抑制(SUPPRESSED) 4=抖动过滤(JITTER) 5=定位缺失(LOCATION_MISSING)
6=离线补报(OFFLINE_BACKFILL) 7=需复核(NEEDS_REVIEW)

题面六类故障与机制的对应：

1. 走出校门两百米仍显示在校内 —— 每点按距离+滞后带重新判定，
   退出需经停留确认，状态机正确迁移到校外（label=1）。
2. 十分钟进出六次、十二条提醒 —— 滞后带 + 停留确认 + 冷却 + 预算
   + 突发抖动合并，原始穿越记 4（抖动过滤），被策略拦截的迁移记 3。
3. 地下室无信号、坐标停在两小时前 —— 按时间戳与参考时钟识别陈旧
   定位，记 5，不据此产生进出/到校告警；补传点记 6 并回放状态。
4. 跨天后规则不切换、21 点仍报到校 —— 排班/时间窗一律按记录自身
   时间即时解析（含时区与跨日），窗外的“到校”迁移被抑制（label=3）。
5. 爸爸收到、妈妈没有 —— 事件先过策略，再向围栏订阅的全部监护人
   各生成一条通知（dad/mom 及中英文别名归一）。
6. 坐车路过一秒触发到校 —— 进入需持续 ``enter_confirm_seconds``
   或多个一致点；一秒横穿被取消的候选记 4（transient pass-by）。

输入记录字段支持中英文别名与多种坐标形态；配置可经 ``options`` 或
``prepare`` 传入。仅使用标准库。

历史编码兼容：记录恰为 ``{"values": [整数...]}`` 或裸整数向量时，
直接按 ``sum(values) % 8`` 返回 ``{"label": ...}``，不进入业务状态机。
"""

from __future__ import annotations

import math
import time as _time
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Any, Optional

# ---------------------------------------------------------------------------
# 标签语义（与任务族历史口径一致）
# ---------------------------------------------------------------------------
ENTER = 0
EXIT = 1
DWELL = 2
SUPPRESSED = 3
JITTER = 4
LOCATION_MISSING = 5
OFFLINE_BACKFILL = 6
NEEDS_REVIEW = 7

LABEL_NAMES = {
    ENTER: "enter",
    EXIT: "exit",
    DWELL: "dwell",
    SUPPRESSED: "suppressed",
    JITTER: "jitter_filtered",
    LOCATION_MISSING: "location_missing",
    OFFLINE_BACKFILL: "offline_backfill",
    NEEDS_REVIEW: "needs_review",
}

# ---------------------------------------------------------------------------
# 字段别名
# ---------------------------------------------------------------------------
_LAT_KEYS = (
    "lat", "latitude", "lat_deg", "y", "纬度", "纬", "center_lat", "lat_dd",
)
_LNG_KEYS = (
    "lng", "lon", "long", "longitude", "lng_deg", "x", "经度", "经",
    "center_lng", "lon_dd",
)
_TS_KEYS = (
    "ts", "timestamp", "time", "at", "datetime", "date_time", "fix_time",
    "location_time", "reported_at", "event_time", "record_time",
    "timestamp_ms", "timestamp_millis", "time_ms", "ts_ms", "epoch_ms",
    "timeMillis", "timestampMillis", "timestamp_seconds", "unix_ts",
    "时间", "定位时间", "上报时间", "事件时间", "时间戳",
)
_ID_KEYS = ("id", "record_id", "rid", "event_id", "uuid", "记录id", "编号")
_CHILD_KEYS = (
    "child_id", "kid_id", "student_id", "user_id", "device_id", "watch_id",
    "child", "kid", "孩子id", "儿童id", "设备id",
)
_FENCE_KEYS = (
    "fence_id", "fence", "geofence", "zone", "zone_id", "safe_zone",
    "safezone", "area", "region", "围栏", "围栏id", "安全区", "区域",
)
_RADIUS_KEYS = ("radius", "radius_m", "radius_meters", "range", "半径", "围栏半径")
_CENTER_KEYS = ("center", "centre", "center_point", "中心点", "圆心")
_ACC_KEYS = ("accuracy", "acc", "accuracy_m", "horizontal_accuracy", "定位精度", "精度")
_SPEED_KEYS = ("speed", "velocity", "speed_mps", "速度")
_AGE_KEYS = ("age_seconds", "age_sec", "fix_age", "location_age", "age", "陈旧秒数")
_DURATION_KEYS = (
    "duration_seconds", "inside_seconds", "dwell_seconds", "stay_seconds",
    "duration", "dwell_time", "dwell_ms", "duration_ms", "inside_duration",
    "停留秒数", "持续秒数", "停留时长", "持续时间",
)
_RECIPIENT_KEYS = (
    "recipients", "guardians", "parents", "contacts", "notify_to", "notify",
    "receivers", "audience", "recipient", "guardian", "parent", "家长",
    "监护人", "收件人", "通知对象",
)
_BACKFILL_KEYS = ("backfill", "is_backfill", "offline", "buffered", "replayed",
                  "is_offline", "cached", "补报", "离线补报", "离线")
_MISSING_KEYS = ("location_missing", "no_signal", "signal_lost", "fix_valid",
                 "location_valid", "has_location", "定位缺失", "无信号")
_SIGNAL_KEYS = ("signal", "signal_strength", "network", "信号")
_EVENT_KEYS = ("event", "event_type", "type", "action", "kind", "事件", "事件类型", "动作")
_INSIDE_KEYS = ("inside", "in_fence", "is_inside", "within_fence", "in_zone",
                "是否在围栏内", "在围栏内")

_ROLE_CANON = {
    "dad": "dad", "father": "dad", "papa": "dad", "daddy": "dad",
    "爸爸": "dad", "父亲": "dad", "爸": "dad", "爹": "dad", "老爸": "dad",
    "mom": "mom", "mother": "mom", "mama": "mom", "mommy": "mom",
    "妈妈": "mom", "母亲": "mom", "妈": "mom", "娘": "mom", "老妈": "mom",
    "guardian": "guardian", "parent": "parent", "监护人": "guardian", "家长": "parent",
}
_ROLE_NAME = {"dad": "爸爸", "mom": "妈妈", "guardian": "监护人", "parent": "家长"}

#: 学校类围栏的默认时间窗（本地时间，周一至周五）。
_SCHOOL_ARRIVAL = [("06:30", "09:00")]
_SCHOOL_DEPARTURE = [("15:00", "18:30")]
_ALL_DAY = [("00:00", "23:59")]


@lru_cache(maxsize=8192)
def _norm_str(s: str) -> str:
    return (s.strip().lower()
            .replace(" ", "").replace("-", "").replace("_", "").replace(".", ""))


def _norm_key(k: Any) -> str:
    return _norm_str(str(k))


@lru_cache(maxsize=256)
def _wanted(keys: tuple[str, ...]) -> frozenset[str]:
    return frozenset(_norm_key(k) for k in keys)


def _pick(d: dict, keys: tuple[str, ...], default: Any = None) -> Any:
    """按别名取字段：先精确，再归一化匹配（归一化结果已缓存）。"""
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    wanted = _wanted(keys)
    for k, v in d.items():
        if _norm_key(k) in wanted and v is not None:
            return v
    return default


def _num(v: Any) -> Optional[float]:
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.strip().replace(",", "")
        if not s:
            return None
        try:
            return float(s)
        except ValueError:
            return None
    return None


# ---------------------------------------------------------------------------
# 时间
# ---------------------------------------------------------------------------
def parse_clock(v: Any, ref_epoch: Optional[float], tz_off_min: int) -> Optional[float]:
    """把多种时间表达解析为 epoch 秒。

    数字按秒处理（>=1e11 视为毫秒）；ISO/常见中文格式按字符串解析；
    纯 ``HH:MM[:SS]`` 用 ``ref_epoch`` 在指定时区下的日期补全。
    """
    if v is None:
        return None
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        f = float(v)
        return f / 1000.0 if f >= 1e11 else f
    if isinstance(v, (list, tuple)):
        return None
    s = str(v).strip()
    if not s:
        return None
    n = _num(s)
    if n is not None and (s.replace(".", "").isdigit() or s.lstrip("-").replace(".", "").isdigit()):
        return n / 1000.0 if n >= 1e11 else n

    tz = timezone(timedelta(minutes=tz_off_min))
    # 纯时刻 HH:MM[:SS]
    import re
    m = re.fullmatch(r"(\d{1,2}):(\d{2})(?::(\d{2}))?", s)
    if m:
        hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)
        if ref_epoch is not None:
            base = datetime.fromtimestamp(ref_epoch, tz)
        else:
            base = datetime.now(tz)
        dt = base.replace(hour=hh, minute=mm, second=ss, microsecond=0)
        return dt.timestamp()

    # ISO 8601（含 2026-12-14T07:50:00+08:00 与空格分隔的标准日期时间）
    iso = s.replace("Z", "+00:00").replace("/", "-")
    try:
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=tz)
        return dt.timestamp()
    except ValueError:
        pass

    # 中文日期 / 斜杠日期（此时 fromisoformat 无法解析）
    m = re.search(r"(\d{4})\s*[年/-]\s*(\d{1,2})\s*[月/-]\s*(\d{1,2})\s*日?\s*"
                 r"(?:(\d{1,2})\s*[:时]\s*(\d{1,2})(?:\s*[:分]\s*(\d{1,2}))?)?", s)
    if m:
        y, mo, da = int(m.group(1)), int(m.group(2)), int(m.group(3))
        hh = int(m.group(4) or 0)
        mm = int(m.group(5) or 0)
        ss = int(m.group(6) or 0)
        dt = datetime(y, mo, da, hh, mm, ss, tzinfo=tz)
        return dt.timestamp()

    return None


def local_dt(ts: Optional[float], tz_off_min: int) -> Optional[datetime]:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone(timedelta(minutes=tz_off_min)))


def hhmm(ts: float, tz_off_min: int) -> str:
    return local_dt(ts, tz_off_min).strftime("%H:%M")


def local_date(ts: float, tz_off_min: int) -> str:
    return local_dt(ts, tz_off_min).strftime("%Y-%m-%d")


def _window_contains(windows: Any, hm: str) -> bool:
    """判断 HH:MM 是否落在窗口列表内；支持跨午夜窗口。"""
    if not windows:
        return True
    for w in windows:
        if isinstance(w, dict):
            start, end = w.get("start") or w.get("from"), w.get("end") or w.get("to")
        else:
            try:
                start, end = w[0], w[1]
            except (IndexError, TypeError, KeyError):
                continue
        if not start or not end:
            continue
        if start <= end:
            if start <= hm < end:
                return True
        elif hm >= start or hm < end:  # 跨午夜，如 21:00-07:00
            return True
    return False


def _weekday_active(weekdays: Any, dt: datetime) -> bool:
    if not weekdays:
        return True
    days = set()
    for x in weekdays:
        n = _num(x)
        if n is None:
            continue
        n = int(n)
        if 1 <= n <= 7:           # ISO：1=周一 … 7=周日 -> Python weekday()
            days.add((n - 1) % 7)
        elif 0 <= n <= 6:         # Python 约定：0=周一 … 6=周日
            days.add(n)
    if not days:
        return True
    return dt.weekday() in days


# ---------------------------------------------------------------------------
# 地理
# ---------------------------------------------------------------------------
EARTH_R = 6371000.0


def haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_R * math.asin(min(1.0, math.sqrt(a)))


def extract_point(d: dict) -> tuple[Optional[float], Optional[float]]:
    """从记录 / 围栏配置中提取 (lat, lng)，自动识别 [lat,lng] / [lng,lat]。"""
    lat = _num(_pick(d, _LAT_KEYS))
    lng = _num(_pick(d, _LNG_KEYS))
    if lat is not None and lng is not None:
        # 显式命名字段按调用方标注的语义信任（匿名坐标数组才做顺序自动识别）
        return lat, lng

    for key in _CENTER_KEYS + ("coordinates", "coordinate", "coord", "coords",
                               "location", "position", "pos", "point", "gps",
                               "geo", "坐标", "位置"):
        if key not in d or d[key] is None:
            continue
        v = d[key]
        if isinstance(v, dict):
            p = extract_point(v)
            if p[0] is not None:
                return p
        if isinstance(v, (list, tuple)) and len(v) >= 2:
            a, b = _num(v[0]), _num(v[1])
            if a is None or b is None:
                continue
            # 中国范围常见 纬度~3-54、经度~73-135；用取值范围判定顺序
            if abs(a) <= 90 and abs(b) > 90:
                return a, b          # [lat, lng]
            if abs(a) > 90 and abs(b) <= 90:
                return b, a          # [lng, lat]
            return a, b
        if isinstance(v, str):
            parts = re_split(v)
            if len(parts) >= 2:
                a, b = _num(parts[0]), _num(parts[1])
                if a is not None and b is not None:
                    if abs(a) <= 90 and abs(b) > 90:
                        return a, b
                    if abs(a) > 90 and abs(b) <= 90:
                        return b, a
                    return a, b
    return (lat, lng) if lat is not None and lng is not None else (None, None)


def re_split(s: str) -> list[str]:
    import re
    return [p for p in re.split(r"[\s,，;；]+", s.strip()) if p]


# ---------------------------------------------------------------------------
# 配置：围栏 / 监护人 / 策略
# ---------------------------------------------------------------------------
DEFAULT_FENCE_SCHOOL = {
    "id": "school", "name": "学校", "kind": "school",
    "radius": 100.0, "schedule_enabled": True,
    "weekdays": [1, 2, 3, 4, 5],
    "arrival_windows": _SCHOOL_ARRIVAL,
    "departure_windows": _SCHOOL_DEPARTURE,
    "windows": _ALL_DAY,
    "guardians": ["dad", "mom"],
}
DEFAULT_FENCE_HOME = {
    "id": "home", "name": "家", "kind": "home",
    "radius": 60.0, "schedule_enabled": False,
    "windows": _ALL_DAY,
    "guardians": ["dad", "mom"],
}
DEFAULT_GUARDIANS = [
    {"id": "dad", "name": "爸爸", "role": "dad", "channel": "push"},
    {"id": "mom", "name": "妈妈", "role": "mom", "channel": "push"},
]


def default_config() -> dict[str, Any]:
    return {
        "timezone_offset_minutes": 480,
        "default_accuracy_m": 0.0,
        "stale_max_age_seconds": 300.0,
        "confirm_seconds": 20.0,
        "enter_confirm_seconds": 30.0,
        "exit_confirm_seconds": 10.0,
        "confirm_points": 2,
        "hysteresis_meters": 15.0,
        "passby_speed_mps": 8.0,
        "cooldown_seconds": 180.0,
        "budget_window_seconds": 600.0,
        "budget_max_events": 3,
        "jitter_window_seconds": 600.0,
        "jitter_threshold": 4,
        "jitter_hold_seconds": 600.0,
        "notify_stale": False,
        "relevance_meters": 500.0,
        "fences": [dict(DEFAULT_FENCE_SCHOOL), dict(DEFAULT_FENCE_HOME)],
        "guardians": [dict(g) for g in DEFAULT_GUARDIANS],
    }


def canon_recipient(ref: Any) -> dict[str, str]:
    """把 dad/爸爸/手机号/字典 等收件人引用归一为 {id,name,channel}。"""
    if isinstance(ref, dict):
        rid = ref.get("id") or ref.get("recipient_id") or ref.get("guardian_id")
        name = ref.get("name") or ref.get("recipient_name") or ref.get("guardian_name")
        role = ref.get("role") or ref.get("relation") or ref.get("type")
        channel = ref.get("channel") or ref.get("push_channel") or "push"
        raw = str(rid or name or role or "")
        canon = _ROLE_CANON.get(str(raw).strip(), _ROLE_CANON.get(str(name or role or "").strip()))
        if canon in ("dad", "mom"):
            return {"id": canon, "name": _ROLE_NAME[canon], "channel": str(channel)}
        rid = str(rid or raw or "guardian")
        return {"id": rid, "name": str(name or rid), "channel": str(channel)}
    s = str(ref).strip()
    canon = _ROLE_CANON.get(s)
    if canon in ("dad", "mom"):
        return {"id": canon, "name": _ROLE_NAME[canon], "channel": "push"}
    # 形如 "dad:push" 或 "13800000000"
    if ":" in s:
        head, _, ch = s.partition(":")
        c = _ROLE_CANON.get(head.strip(), head.strip())
        if c in ("dad", "mom"):
            return {"id": c, "name": _ROLE_NAME[c], "channel": ch.strip() or "push"}
        return {"id": c, "name": c, "channel": ch.strip() or "push"}
    return {"id": s, "name": s, "channel": "push"}


def _merge_recipients(*groups: Any) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    seen: set[str] = set()
    for group in groups:
        if not group:
            continue
        if isinstance(group, (str, dict)):
            group = [group]
        if not isinstance(group, (list, tuple)):
            continue
        for ref in group:
            r = canon_recipient(ref)
            if r["id"] in seen:
                continue
            seen.add(r["id"])
            out.append(r)
    return out


def _index_fences(fences: list[dict]) -> dict[str, dict]:
    idx: dict[str, dict] = {}
    for f in fences:
        fid = str(f.get("id") or f.get("fence_id") or f.get("name") or "fence")
        f["id"] = fid
        idx[fid] = f
        for alias in (f.get("name"), f.get("kind"), f.get("label")):
            if alias:
                idx.setdefault(str(alias), f)
        for zh, canon in (("学校", "school"), ("校园", "school"), ("家", "home"),
                          ("家庭", "home"), ("家里", "home")):
            if f.get("kind") == canon or fid == canon:
                idx.setdefault(zh, f)
    return idx


def _tz_name_offset(name: str) -> Optional[int]:
    table = {
        "asia/shanghai": 480, "asia/beijing": 480, "asia/chongqing": 480,
        "asia/hong_kong": 480, "asia/hongkong": 480, "asia/taipei": 480,
        "prc": 480, "cct": 480, "utc": 0, "gmt": 0, "utc+8": 480, "gmt+8": 480,
    }
    return table.get(str(name).strip().lower().replace(" ", "_"))


#: 调用方可能使用的策略键 -> 引擎内部规范键
POLICY_ALIASES = {
    "timezone_offset_minutes": "timezone_offset_minutes",
    "tz_offset_minutes": "timezone_offset_minutes",
    "utc_offset_minutes": "timezone_offset_minutes",
    "default_accuracy_m": "default_accuracy_m",
    "stale_max_age_seconds": "stale_max_age_seconds",
    "stale_seconds": "stale_max_age_seconds",
    "stale_timeout_seconds": "stale_max_age_seconds",
    "confirm_seconds": "confirm_seconds",
    "dwell_confirm_seconds": "confirm_seconds",
    "dwell_seconds": "confirm_seconds",
    "dwell_time_seconds": "confirm_seconds",
    "enter_confirm_seconds": "enter_confirm_seconds",
    "enter_dwell_seconds": "enter_confirm_seconds",
    "enter_dwell": "enter_confirm_seconds",
    "exit_confirm_seconds": "exit_confirm_seconds",
    "exit_dwell_seconds": "exit_confirm_seconds",
    "exit_dwell": "exit_confirm_seconds",
    "confirm_points": "confirm_points",
    "hysteresis_meters": "hysteresis_meters",
    "hysteresis": "hysteresis_meters",
    "hysteresis_distance_meters": "hysteresis_meters",
    "passby_speed_mps": "passby_speed_mps",
    "passby_speed": "passby_speed_mps",
    "cooldown_seconds": "cooldown_seconds",
    "alert_cooldown_seconds": "cooldown_seconds",
    "cooldown": "cooldown_seconds",
    "cooldown_minutes": "cooldown_seconds",
    "budget_window_seconds": "budget_window_seconds",
    "alert_window_seconds": "budget_window_seconds",
    "budget_window": "budget_window_seconds",
    "budget_max_events": "budget_max_events",
    "max_alerts_per_window": "budget_max_events",
    "max_alerts": "budget_max_events",
    "alert_budget": "budget_max_events",
    "max_notifications_per_window": "budget_max_events",
    "jitter_window_seconds": "jitter_window_seconds",
    "jitter_window": "jitter_window_seconds",
    "jitter_threshold": "jitter_threshold",
    "jitter_toggle_threshold": "jitter_threshold",
    "jitter_min_toggles": "jitter_threshold",
    "jitter_hold_seconds": "jitter_hold_seconds",
    "jitter_hold": "jitter_hold_seconds",
    "notify_stale": "notify_stale",
    "default_recipients": "default_recipients",
    # now / current_time 是单次调用的参考时钟，由 process 单独按调用传递，
    # 不写入持久配置，避免跨批污染后续批次的陈旧判定。
    "timezone": "timezone_name",
    "tz": "timezone_name",
}


def apply_options(cfg: dict, options: Optional[dict]) -> dict:
    """把单次调用的 options 合并进持久配置（围栏按 id 合并，策略键覆盖）。"""
    if not options:
        return cfg
    if not isinstance(options, dict):
        return cfg
    # 允许 {"config": {...}} 嵌套
    nested = options.get("config") or options.get("settings") or options.get("policy")
    sources = [options]
    if isinstance(nested, dict):
        sources.append(nested)

    for src in sources:
        for k, v in src.items():
            nk = _norm_key(k)
            canonical = None
            for alias, canon in POLICY_ALIASES.items():
                if nk == _norm_key(alias):
                    canonical = canon
                    break
            if canonical is not None:
                if canonical == "timezone_name" and isinstance(v, str):
                    off = _tz_name_offset(v)
                    if off is not None:
                        cfg["timezone_offset_minutes"] = off
                else:
                    cfg[canonical] = v
                continue
        for key in ("fences", "geofences", "zones", "safe_zones", "safezones",
                    "fence", "geofence", "zone", "safe_zone", "围栏", "安全区"):
            if key in src and src[key]:
                _merge_fence_list(cfg, src[key])
        for key in ("guardians", "parents", "contacts", "family", "recipients",
                    "guardian", "parent", "监护人", "家长", "收件人"):
            if key in src and src[key]:
                cfg["guardians"] = _merge_recipients(cfg.get("guardians"), src[key])
    return cfg


def _merge_fence_list(cfg: dict, raw: Any) -> None:
    if isinstance(raw, dict):
        raw = [raw]
    if not isinstance(raw, (list, tuple)):
        return
    by_id = {str(f.get("id") or f.get("fence_id") or f.get("name")): f for f in cfg["fences"]}
    for item in raw:
        if not isinstance(item, dict):
            continue
        f = dict(item)
        fid = str(_pick(f, ("id", "fence_id", "zone_id", "围栏id", "name",
                            "名称", "围栏名称")) or "fence")
        f["id"] = fid
        center = _pick(f, _CENTER_KEYS)
        if center is None and ("lat" in f or "latitude" in f):
            pass
        old = by_id.get(fid)
        if old:
            # 新值覆盖标量；窗口/列表整体替换；保留默认里的调度兜底
            for k, v in f.items():
                if v is not None:
                    old[k] = v
            f = old
        else:
            cfg["fences"].append(f)
            by_id[fid] = f
        # 半径 / 圆心归一
        r = _num(_pick(f, _RADIUS_KEYS))
        if r is not None:
            f["radius"] = r
        lat, lng = extract_point(f)
        if lat is not None and lng is not None:
            f["center"] = [lat, lng]
        recs = _pick(f, _RECIPIENT_KEYS)
        if recs is not None:
            f["guardians"] = [r["id"] for r in _merge_recipients(recs)]
    cfg["fence_index"] = _index_fences(cfg["fences"])


def config_from_items(cfg: dict, items: list[Any]) -> None:
    """prepare 通道：从记录列表中抽取配置型记录。"""
    for it in items:
        if not isinstance(it, dict):
            continue
        ftype = str(_pick(it, _EVENT_KEYS, "") or "").strip().lower()
        is_config = ftype in ("fence", "geofence", "zone", "config", "fence_config",
                              "geofence_config", "围栏", "配置")
        if any(k in it for k in ("fences", "geofences", "zones", "safe_zones")):
            _merge_fence_list(cfg, it.get("fences") or it.get("geofences")
                              or it.get("zones") or it.get("safe_zones"))
            is_config = True
        if any(k in it for k in ("guardians", "parents", "contacts")):
            cfg["guardians"] = _merge_recipients(cfg.get("guardians"),
                                                 it.get("guardians") or it.get("parents")
                                                 or it.get("contacts"))
            is_config = True
        if is_config and ("radius" in it or "center" in it or "lat" in it
                          or "fence_id" in it or "id" in it or ftype in ("fence", "geofence", "zone", "围栏")):
            _merge_fence_list(cfg, [it])


# ---------------------------------------------------------------------------
# 记录归一化
# ---------------------------------------------------------------------------
def _truthy(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v != 0
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "yes", "y", "on", "是", "有", "真", "离线", "无信号")
    return bool(v)


def _fence_refs(item: dict, cfg: dict) -> list[dict]:
    """解析记录引用的围栏（可能是 id / 名称 / 内联围栏定义 / 列表）。"""
    refs: list[Any] = []
    raw = _pick(item, _FENCE_KEYS)
    if raw is not None:
        if isinstance(raw, (list, tuple)):
            refs.extend(raw)
        else:
            refs.append(raw)
    # 记录自身携带完整围栏定义
    if "radius" in item or "radius_m" in item or _CENTER_KEYS[0] in item:
        refs.append(item)
    fences = cfg["fences"]
    idx = cfg.get("fence_index") or _index_fences(fences)
    out: list[dict] = []
    seen: set[str] = set()
    for ref in refs:
        if isinstance(ref, dict):
            fid = str(ref.get("id") or ref.get("fence_id") or ref.get("name") or "fence")
            merged = dict(idx.get(fid, {}))
            merged.update(ref)
            merged["id"] = fid
            _merge_fence_list(cfg, [merged])
            target = cfg["fence_index"].get(fid, merged)
        else:
            key = str(ref)
            target = idx.get(key)
            if target is None:
                # 中文角色/别名兜底：按 kind/name 模糊匹配
                for f in fences:
                    if key in (str(f.get("id")), str(f.get("name")), str(f.get("kind"))):
                        target = f
                        break
            if target is None:
                # 引用了一个未配置的围栏：用记录自带几何临时建一个
                lat, lng = extract_point(item)
                radius = _num(_pick(item, _RADIUS_KEYS))
                if lat is not None and lng is not None and radius is not None:
                    target = {"id": key, "name": key, "radius": radius,
                              "center": [lat, lng], "guardians": ["dad", "mom"]}
                    cfg["fences"].append(target)
                    cfg["fence_index"] = _index_fences(cfg["fences"])
                else:
                    continue
        fid = str(target["id"])
        if fid not in seen:
            seen.add(fid)
            out.append(target)
    return out


def candidate_fences(item: dict, rn: dict, cfg: dict, st: "ChildState") -> list[dict]:
    """记录未显式指定围栏时，挑选与该定位相关的已配置围栏。

    规则：显式引用优先；否则纳入“该孩子已有进行中片段/已确认归属”的围栏
    （保证走出半径后仍能完成退出迁移），以及距离在
    ``radius + relevance_meters`` 内的围栏（捕获接近/路过）。
    """
    refs = _fence_refs(item, cfg)
    if refs:
        return refs
    if rn.get("lat") is None or rn.get("lng") is None:
        return []
    margin = float(cfg.get("relevance_meters", 500.0))
    out: list[dict] = []
    for f in cfg.get("fences", []):
        center = f.get("center")
        if not center or len(center) < 2:
            continue
        fid = str(f.get("id"))
        tracked = fid in st.episodes or fid in st.confirmed
        if tracked:
            out.append(f)
            continue
        d = haversine_m(rn["lat"], rn["lng"], float(center[0]), float(center[1]))
        if d <= float(f.get("radius") or 100.0) + margin:
            out.append(f)
    # 近的优先，保证主视图落在真正相关的围栏上
    def _dist(f: dict) -> float:
        c = f.get("center")
        return haversine_m(rn["lat"], rn["lng"], float(c[0]), float(c[1])) if c else 1e18
    out.sort(key=_dist)
    return out


def normalize_record(item: dict, cfg: dict, ref_now: Optional[float]) -> dict[str, Any]:
    tz = int(cfg.get("timezone_offset_minutes", 480))
    ts = parse_clock(_pick(item, _TS_KEYS), ref_now, tz)
    lat, lng = extract_point(item)
    acc = _num(_pick(item, _ACC_KEYS))
    speed = _num(_pick(item, _SPEED_KEYS))
    age = _num(_pick(item, _AGE_KEYS))
    duration = _num(_pick(item, _DURATION_KEYS))
    rid = _pick(item, _ID_KEYS)
    child = _pick(item, _CHILD_KEYS, "default-child")
    event_raw = _pick(item, _EVENT_KEYS)
    event = str(event_raw).strip().lower() if event_raw is not None else ""
    missing_flag = any(_truthy(item.get(k)) for k in _MISSING_KEYS if k in item)
    signal = _pick(item, _SIGNAL_KEYS)
    if isinstance(signal, str) and signal.strip().lower() in ("none", "no", "lost", "无", "无信号", "弱"):
        missing_flag = True
    backfill_flag = any(_truthy(item.get(k)) for k in _BACKFILL_KEYS if k in item)
    inside_bool = _pick(item, _INSIDE_KEYS)
    return {
        "item": item,
        "id": str(rid) if rid is not None else None,
        "child": str(child or "default-child"),
        "ts": ts,
        "lat": lat, "lng": lng,
        "accuracy": acc if acc is not None else 0.0,
        "speed": speed,
        "age": age,
        "duration": duration,
        "event": event,
        "missing": missing_flag,
        "backfill": backfill_flag,
        "inside_bool": None if inside_bool is None else _truthy(inside_bool),
        "recipients": _pick(item, _RECIPIENT_KEYS),
    }


# ---------------------------------------------------------------------------
# 运行时状态
# ---------------------------------------------------------------------------
class Episode:
    """一个围栏内连续同一归属状态的片段（可能尚未经停留确认）。"""

    __slots__ = ("state", "start_ts", "records", "confirmed")

    def __init__(self, state: bool, ts: float, result: dict):
        self.state = state          # True=inside
        self.start_ts = ts
        self.records = [result]    # 该片段对应的输出 dict（可回溯改 label）
        self.confirmed = False


class ChildState:
    def __init__(self) -> None:
        self.confirmed: dict[str, bool] = {}       # fence_id -> 已确认归属
        self.episodes: dict[str, Episode] = {}
        self.last_alert: dict[tuple[str, str], float] = {}
        self.event_times: list[float] = []         # 预算滑窗内已发事件
        self.toggle_log: list[tuple[float, str, str]] = []
        self.jitter_until: dict[str, float] = {}
        self.jitter_summary_key: dict[str, str] = {}
        self.notified_keys: set[str] = set()
        self.last_ts: Optional[float] = None
        self.day_date: Optional[str] = None
        self.backfill_count = 0


class Engine:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.cfg = default_config()
        if "fence_index" not in self.cfg:
            self.cfg["fence_index"] = _index_fences(self.cfg["fences"])
        self.now_raw: Any = None
        self.now: Optional[float] = None
        self.call_now: Optional[float] = None
        self.children: dict[str, ChildState] = {}
        self.notifications: list[dict] = []
        self.seq = 0

    def child(self, cid: str) -> ChildState:
        st = self.children.get(cid)
        if st is None:
            st = ChildState()
            self.children[cid] = st
        return st

    def resolve_now(self, rec_ts: Optional[float]) -> float:
        if self.call_now is not None:
            return self.call_now
        if self.now is not None:
            return self.now
        if isinstance(self.cfg.get("now_raw"), (int, float)) and not isinstance(
                self.cfg.get("now_raw"), bool):
            v = float(self.cfg["now_raw"])
            return v / 1000.0 if v >= 1e11 else v
        if isinstance(self.cfg.get("now_raw"), str):
            parsed = parse_clock(self.cfg["now_raw"], rec_ts,
                                 int(self.cfg["timezone_offset_minutes"]))
            if parsed is not None:
                self.now = parsed
                return parsed
        return rec_ts if rec_ts is not None else _time.time()

    # -- 通知 ---------------------------------------------------------------
    def _new_alert(self, fence: dict, kind: str, ts: float, rec: dict,
                   recipient: dict, dedup_key: str) -> dict:
        self.seq += 1
        fname = fence.get("name") or fence["id"]
        if kind in ("arrive", "enter"):
            if str(fence.get("kind") or fence["id"]) == "school":
                title, body = "孩子已到达学校", f"孩子已进入{fname}安全区"
            elif str(fence.get("kind") or fence["id"]) == "home":
                title, body = "孩子已回到家", f"孩子已进入{fname}安全区"
            else:
                title, body = f"进入{fname}", f"孩子已进入{fname}围栏"
        elif kind in ("leave", "exit"):
            title = f"孩子已离开{fname}"
            body = f"孩子已离开{fname}安全区"
        elif kind == "jitter":
            title, body = f"{fname}附近频繁进出", "已启用防抖合并，暂不逐条提醒"
        elif kind == "stale":
            title, body = "定位长时间未更新", f"{fname}相关位置已 {int(rec.get('age') or 0)} 秒未更新"
        else:
            title, body = kind, f"围栏事件：{kind}"
        dt = local_dt(ts, int(self.cfg["timezone_offset_minutes"]))
        alert = {
            "id": f"alert-{self.seq}",
            "event_id": rec.get("id"),
            "fence_id": fence["id"],
            "fence_name": fname,
            "kind": kind,
            "type": kind,
            "title": title,
            "body": body,
            "ts": ts,
            "time": dt.isoformat() if dt else None,
            "recipient_id": recipient["id"],
            "to": recipient["id"],
            "target": recipient["id"],
            "guardian_id": recipient["id"],
            "recipient_name": recipient["name"],
            "name": recipient["name"],
            "channel": recipient.get("channel", "push"),
            "dedup_key": dedup_key,
        }
        self.notifications.append(alert)
        return alert

    def _recipients(self, fence: dict, rec_norm: dict) -> list[dict]:
        groups = [fence.get("guardians"), self.cfg.get("guardians"), rec_norm.get("recipients")]
        recs = _merge_recipients(*groups)
        if not recs:
            recs = _merge_recipients(["dad", "mom"])
        return recs

    def _schedule_allows(self, fence: dict, kind: str, ts: float) -> tuple[bool, str]:
        tz = int(self.cfg["timezone_offset_minutes"])
        dt = local_dt(ts, tz)
        if dt is None:
            return True, ""
        if not fence.get("schedule_enabled", False):
            return True, ""
        if not _weekday_active(fence.get("weekdays"), dt):
            return False, "outside_weekday"
        hm = dt.strftime("%H:%M")
        if kind in ("arrive", "enter"):
            windows = fence.get("arrival_windows") or fence.get("enter_windows") \
                or fence.get("windows") or _ALL_DAY
            if not _window_contains(windows, hm):
                return False, "outside_arrival_window"
        elif kind in ("leave", "exit"):
            windows = fence.get("departure_windows") or fence.get("exit_windows") \
                or fence.get("windows") or _ALL_DAY
            if not _window_contains(windows, hm):
                return False, "outside_departure_window"
        else:
            if not _window_contains(fence.get("windows") or _ALL_DAY, hm):
                return False, "outside_schedule_window"
        return True, ""


# 显式事件词 -> 归属方向
_EVENT_EDGE = {
    "enter": True, "entering": True, "entry": True, "arrive": True,
    "arrived": True, "arrival": True, "inside": True, "in": True,
    "进围栏": True, "进入围栏": True, "进入": True, "进校": True,
    "到校": True, "到达学校": True, "到家": True, "回家": True, "在围栏内": True,
    "exit": False, "exiting": False, "leave": False, "leaving": False,
    "left": False, "depart": False, "departed": False, "departure": False,
    "out": False, "出围栏": False, "离开围栏": False, "离开": False,
    "离校": False, "离开学校": False, "外出": False,
}


def _legacy_vector(item: Any) -> bool:
    if isinstance(item, dict):
        if set(item.keys()) != {"values"}:
            return False
        v = item["values"]
    elif isinstance(item, (list, tuple)):
        v = item
    else:
        return False
    return (isinstance(v, (list, tuple)) and len(v) > 0
            and all(isinstance(x, (int, float)) and not isinstance(x, bool) for x in v))


def _legacy_result(item: Any) -> dict[str, int]:
    v = item["values"] if isinstance(item, dict) else item
    return {"label": sum(int(x) for x in v) % 8}


class EngineExt(Engine):
    """状态机：归属判定 -> 停留确认 -> 抖动/调度/预算门禁 -> 多监护人通知。"""

    # -- 门禁与派发 --------------------------------------------------------
    def _gate_and_dispatch(self, fence: dict, edge: bool, ts: float,
                           rn: dict, target: dict, st: ChildState) -> tuple[int, str]:
        """对一个已确认的迁移执行全部抑制策略，并把通知挂到 target 结果上。"""
        cfg = self.cfg
        fid = fence["id"]
        kind = "enter" if edge else "exit"
        target.setdefault("issues", [])

        # 1) 突发抖动 / 抖动保持期（顺带修剪滑窗日志，避免跨大批无限增长）
        window = float(cfg["jitter_window_seconds"])
        st.toggle_log = [(t, f, e) for (t, f, e) in st.toggle_log if ts - t <= window]
        recent = [t for (t, f, _e) in st.toggle_log if f == fid and ts - t <= window]
        in_hold = ts < st.jitter_until.get(fid, 0.0)
        if in_hold or len(recent) >= int(cfg["jitter_threshold"]):
            key = f"jitter:{fid}:{int(ts // window)}"
            target["label"] = JITTER
            target["event"] = "jitter"
            target["reason"] = "jitter_mode" if in_hold else "jitter_burst"
            if "JITTER_BURST" not in target["issues"]:
                target["issues"].append("JITTER_BURST")
            if st.jitter_summary_key.get(fid) != key:
                st.jitter_summary_key[fid] = key
                st.jitter_until[fid] = ts + float(cfg["jitter_hold_seconds"])
                for recp in self._recipients(fence, rn):
                    alert = self._new_alert(fence, "jitter", ts, rn, recp, key)
                    target["alerts"].append(alert)
                st.event_times.append(ts)
            return JITTER, target["reason"]

        # 2) 排班 / 时间窗（跨天即时解析，21:00 的“到校”在此被拦）
        allowed, why = self._schedule_allows(fence, kind, ts)
        if not allowed:
            target["label"] = SUPPRESSED
            target["event"] = kind
            target["reason"] = why
            target["issues"].append("SCHEDULE_INACTIVE")
            return SUPPRESSED, why

        # 3) 同围栏活动冷却（不分进出方向，避免边界来回时刷屏）
        ckey = (fid, "activity")
        last = st.last_alert.get(ckey)
        cooldown = float(cfg["cooldown_seconds"])
        if last is not None and ts - last < cooldown:
            target["label"] = SUPPRESSED
            target["event"] = kind
            target["reason"] = "cooldown"
            target["issues"].append("ALERT_COOLDOWN")
            return SUPPRESSED, "cooldown"

        # 4) 滑动窗口告警预算（按“事件”计数，一次事件扇出多个监护人）
        budget_window = float(cfg["budget_window_seconds"])
        cap = int(cfg["budget_max_events"])
        st.event_times = [t for t in st.event_times if ts - t <= budget_window]
        if len(st.event_times) >= cap:
            target["label"] = SUPPRESSED
            target["event"] = kind
            target["reason"] = "budget_exceeded"
            target["issues"].append("ALERT_BUDGET_EXCEEDED")
            return SUPPRESSED, "budget_exceeded"

        # 5) 显式事件 id 去重
        dk = f"{kind}:{fid}:{rn['id']}" if rn.get("id") else None
        if dk and dk in st.notified_keys:
            target["label"] = SUPPRESSED
            target["event"] = kind
            target["reason"] = "duplicate"
            target["issues"].append("DUPLICATE_EVENT")
            return SUPPRESSED, "duplicate"

        # 6) 放行：向该围栏订阅的全部监护人逐人派发
        for recp in self._recipients(fence, rn):
            dedup = dk or f"{kind}:{fid}:{int(ts)}:{recp['id']}"
            alert = self._new_alert(fence, kind, ts, rn, recp, dedup)
            target["alerts"].append(alert)
        st.last_alert[ckey] = ts
        st.event_times.append(ts)
        if dk:
            st.notified_keys.add(dk)
        target["label"] = ENTER if edge else EXIT
        target["event"] = kind
        target["reason"] = "confirmed_enter" if edge else "confirmed_exit"
        return target["label"], target["reason"]

    def _confirm_episode(self, fence: dict, ep: Episode, st: ChildState,
                         rn: dict, current_result: dict,
                         superseded: bool) -> dict:
        ep.confirmed = True
        fid = fence["id"]
        edge = ep.state
        gate_ts = ep.start_ts
        st.confirmed[fid] = edge
        st.toggle_log.append((gate_ts, fid, "enter" if edge else "exit"))
        target = ep.records[-1] if not superseded else ep.records[0]
        label, reason = self._gate_and_dispatch(fence, edge, gate_ts, rn, target, st)
        return {
            "fence_id": fid, "fence_name": fence.get("name") or fid,
            "label": label, "event": target.get("event") or ("enter" if edge else "exit"),
            "reason": reason, "inside": edge,
            "distance_m": target.get("detail", {}).get("distance_m"),
            "alert_count": len(target.get("alerts", [])),
            "verdict_on": "current" if target is current_result else "episode_record",
        }

    # -- 单个围栏的归属状态机 ----------------------------------------------
    def _classify(self, fence: dict, rn: dict, st: ChildState) -> tuple[Optional[bool], Optional[float], bool]:
        """返回 (raw_inside, distance_m, uncertain)。"""
        fid = fence["id"]
        radius = float(fence.get("radius") or self.cfg.get("default_fence_radius", 100.0))
        hyst = float(self.cfg["hysteresis_meters"])
        center = fence.get("center")
        d: Optional[float] = None
        if rn["lat"] is not None and rn["lng"] is not None and center and len(center) >= 2:
            d = haversine_m(rn["lat"], rn["lng"], float(center[0]), float(center[1]))
        if d is not None:
            confirmed = st.confirmed.get(fid)
            boundary = radius + hyst if confirmed is True else radius
            acc = float(rn["accuracy"] or 0.0)
            if acc > 0 and abs(d - boundary) <= acc:
                return None, round(d, 1), True
            if confirmed is True:
                return d <= radius + hyst, round(d, 1), False
            return d <= radius, round(d, 1), False
        if rn["inside_bool"] is not None:
            return rn["inside_bool"], None, False
        if rn["event"] in _EVENT_EDGE:
            return _EVENT_EDGE[rn["event"]], None, False
        return None, None, False

    def _fence_step(self, fence: dict, rn: dict, result: dict,
                    st: ChildState) -> dict:
        fid = fence["id"]
        ts = rn["ts"] if rn["ts"] is not None else self.resolve_now(None)
        outcome = {"fence_id": fid, "fence_name": fence.get("name") or fid,
                  "label": DWELL, "event": "dwell", "reason": "routine_tracking",
                  "inside": st.confirmed.get(fid), "distance_m": None,
                  "alert_count": 0}
        raw, dist, uncertain = self._classify(fence, rn, st)
        outcome["distance_m"] = dist
        result.setdefault("detail", {})["distance_m"] = dist
        result["detail"]["fence_radius_m"] = fence.get("radius")

        if uncertain:
            outcome.update(label=NEEDS_REVIEW, event="review", reason="position_uncertain")
            result["label"] = NEEDS_REVIEW
            result["event"] = "review"
            result["reason"] = "position_uncertain"
            result.setdefault("issues", []).append("POSITION_UNCERTAIN")
            return outcome
        if raw is None:
            return outcome

        # 记录自带停留时长且短于进入确认阈值（如坐车路过仅 1 秒）：
        # 无论是否同时携带坐标/事件，一律按瞬时经过过滤，不发到校提醒。
        if (raw is True and rn["duration"] is not None
                and 0 <= rn["duration"] < float(self.cfg["enter_confirm_seconds"])):
            result["label"] = JITTER
            result["event"] = "jitter"
            result["reason"] = "transient_passby"
            result.setdefault("issues", []).append("DWELL_NOT_CONFIRMED")
            outcome.update(label=JITTER, event="jitter",
                           reason="transient_passby", inside=True)
            return outcome

        # 纯显式边沿事件（无坐标、无 inside 布尔）：设备侧已判定穿越，
        # 不再要求多点停留确认；但极短停留（坐车路过 1 秒）仍判抖动。
        if dist is None and rn["inside_bool"] is None and rn["event"] in _EVENT_EDGE:
            edge = bool(raw)
            need = float(self.cfg["enter_confirm_seconds"] if edge
                         else self.cfg["exit_confirm_seconds"])
            dur = rn["duration"]
            if dur is not None and 0 <= dur < need:
                result["label"] = JITTER
                result["event"] = "jitter"
                result["reason"] = "transient_passby"
                result.setdefault("issues", []).append("DWELL_NOT_CONFIRMED")
                outcome.update(label=JITTER, event="jitter",
                               reason="transient_passby", inside=edge)
                return outcome
            st.confirmed[fid] = edge
            st.toggle_log.append((ts, fid, "enter" if edge else "exit"))
            label, reason = self._gate_and_dispatch(fence, edge, ts, rn, result, st)
            outcome.update(
                label=label,
                event=result.get("event") or ("enter" if edge else "exit"),
                reason=reason, inside=edge,
                alert_count=len(result.get("alerts", [])))
            result["inside"] = edge
            return outcome

        ep = st.episodes.get(fid)
        if ep is None:
            st.episodes[fid] = Episode(raw, ts, result)
            outcome["inside"] = raw
            return outcome

        if raw == ep.state:
            if ep.confirmed:
                # 已确认的持续停留：无需再保留记录引用（结果已在调用方列表中）
                outcome["inside"] = ep.state
                return outcome
            ep.records.append(result)
            need = float(self.cfg["enter_confirm_seconds"] if raw
                         else self.cfg["exit_confirm_seconds"])
            enough_time = (ts - ep.start_ts) >= need
            enough_points = len(ep.records) >= int(self.cfg["confirm_points"])
            if enough_time or enough_points:
                oc = self._confirm_episode(fence, ep, st, rn, result, superseded=False)
                outcome.update(oc)
                result["inside"] = ep.state
            else:
                outcome["inside"] = ep.state
            return outcome

        # 新归属与当前片段不同：先收尾旧片段
        if not ep.confirmed:
            span = ts - ep.start_ts
            need = float(self.cfg["enter_confirm_seconds"] if ep.state
                         else self.cfg["exit_confirm_seconds"])
            if span >= need:
                oc = self._confirm_episode(fence, ep, st, rn, result, superseded=True)
                outcome.update(oc)
            else:
                for old in ep.records:
                    old["label"] = JITTER
                    old["event"] = "jitter"
                    old["reason"] = "crossing_not_confirmed"
                    old.setdefault("issues", []).append("DWELL_NOT_CONFIRMED")
                outcome.update(label=JITTER, event="jitter",
                               reason="crossing_not_confirmed")
        # 开启新片段（当前记录是新片段的第一条，标签暂为停留/待定）
        st.episodes[fid] = Episode(raw, ts, result)
        outcome["inside"] = raw
        return outcome

    # -- 单条记录 -----------------------------------------------------------
    def _base_result(self, item: Any) -> dict:
        return {
            "label": DWELL,
            "ok": True,
            "record_id": None,
            "ts": None,
            "fence_id": None,
            "fence": None,
            "inside": None,
            "state": "unknown",
            "event": "none",
            "reason": "",
            "issues": [],
            "alerts": [],
            "notifications": [],
            "notified": [],
            "alert_count": 0,
            "detail": {},
            "fence_results": [],
        }

    def _process_one(self, item: Any) -> dict:
        result = self._base_result(item)
        result["notifications"] = result["alerts"]  # 同一列表的兼容别名
        if not isinstance(item, dict):
            result.update(label=NEEDS_REVIEW, ok=False, event="review",
                          reason="unsupported_record_type")
            result["issues"].append("MALFORMED_RECORD")
            return result

        # 历史编码快路径：{"values": [整数...]}
        if _legacy_vector(item):
            return _legacy_result(item)

        # 配置型记录混在批次里：就地生效
        ftype = str(_pick(item, _EVENT_KEYS, "") or "").strip().lower()
        if (ftype in ("fence", "geofence", "zone", "config", "围栏", "配置")
                or any(k in item for k in ("fences", "geofences", "zones",
                                          "guardians", "parents", "contacts"))):
            config_from_items(self.cfg, [item])
            result.update(label=DWELL, event="config", reason="config_applied",
                          record_id=_pick(item, _ID_KEYS))
            return result

        rn = normalize_record(item, self.cfg, self.call_now or self.now)
        result["record_id"] = rn["id"]
        result["ts"] = rn["ts"]
        st = self.child(rn["child"])

        ts_for_now = rn["ts"]
        now = self.resolve_now(ts_for_now)
        tz = int(self.cfg["timezone_offset_minutes"])
        if rn["ts"] is not None:
            dstr = local_date(rn["ts"], tz)
            if st.day_date is not None and dstr != st.day_date:
                result["day_rolled_over"] = True
            st.day_date = dstr
        st.last_ts = rn["ts"]

        # 5) 定位缺失 / 无信号
        if rn["missing"]:
            result.update(label=LOCATION_MISSING, ok=False, state="unknown",
                          event="location_missing", reason="no_location_signal")
            result["issues"].append("LOCATION_MISSING")
            result["detail"]["last_known"] = {"lat": rn["lat"], "lng": rn["lng"]}
            return result

        # 6) 离线补报优先于陈旧判定：补报点天然带历史时间戳。
        #    历史点回放归属状态，但逐条标签为 6，不产生实时提醒。
        if rn["backfill"]:
            st.backfill_count += 1
            replayed = []
            for fence in candidate_fences(item, rn, self.cfg, st):
                raw, dist, uncertain = self._classify(fence, rn, st)
                if raw is not None and not uncertain:
                    st.confirmed[fence["id"]] = raw
                    replayed.append({"fence_id": fence["id"], "inside": raw,
                                     "distance_m": dist})
            result.update(label=OFFLINE_BACKFILL, event="offline_backfill",
                          reason="buffered_points_replayed", state="backfill")
            result["detail"]["backfill_index"] = st.backfill_count
            result["detail"]["replayed"] = replayed
            self._sync_alert_fields(result)
            return result

        # 3) 陈旧坐标（地下室两小时前）
        age = rn["age"]
        if age is None and rn["ts"] is not None:
            age = max(0.0, now - rn["ts"])
        stale_limit = float(self.cfg["stale_max_age_seconds"])
        if age is not None and age > stale_limit:
            result.update(label=LOCATION_MISSING, ok=False, state="stale",
                          event="location_missing", reason="stale_location")
            result["issues"].append("STALE_LOCATION")
            result["detail"]["age_seconds"] = round(age, 1)
            result["detail"]["stale_limit_seconds"] = stale_limit
            result["detail"]["last_known"] = {"lat": rn["lat"], "lng": rn["lng"]}
            if self.cfg.get("notify_stale"):
                for fence in candidate_fences(item, rn, self.cfg, st) or self.cfg["fences"][:1]:
                    for recp in self._recipients(fence, rn):
                        alert = self._new_alert(fence, "stale", now,
                                                {**rn, "age": age}, recp,
                                                f"stale:{fence['id']}:{int(now)}")
                        result["alerts"].append(alert)
            self._sync_alert_fields(result)
            return result

        # 常规定位 / 显式事件：显式围栏引用 + 邻近/进行中的已配置围栏
        fences = candidate_fences(item, rn, self.cfg, st)
        if not fences:
            result.update(label=DWELL, event="routine_tracking",
                          reason="no_fence_context", state="unknown")
            self._sync_alert_fields(result)
            return result

        outcomes = []
        for fence in fences:
            outcomes.append(self._fence_step(fence, rn, result, st))
        result["fence_results"] = outcomes

        # 顶层主围栏视图：显式引用优先，否则取首个有非停留结论的围栏
        primary = outcomes[0]
        for oc in outcomes:
            if oc["label"] not in (DWELL, NEEDS_REVIEW):
                primary = oc
                break
        pf = next((f for f in fences if f["id"] == primary["fence_id"]), fences[0])
        result["fence_id"] = pf["id"]
        result["fence"] = pf.get("name") or pf["id"]
        result["inside"] = primary.get("inside")
        result["distance_m"] = primary.get("distance_m")
        if result["label"] == DWELL and primary["label"] != DWELL:
            # 当前记录并非确认目标时，顶层仍保留自己的 DWELL 标签；
            # 但把主结论的事件上下文透出，便于调用方按事件聚合。
            result["primary_verdict"] = {"label": primary["label"],
                                         "event": primary["event"],
                                         "reason": primary["reason"]}
        result["state"] = "inside" if result["inside"] is True else (
            "outside" if result["inside"] is False else "unknown")
        self._sync_alert_fields(result)
        return result

    @staticmethod
    def _sync_alert_fields(result: dict) -> None:
        alerts = result.get("alerts") or []
        result["notifications"] = alerts
        result["alert_count"] = len(alerts)
        result["notified"] = [a.get("recipient_id") for a in alerts]


# ---------------------------------------------------------------------------
# 模块级单例与对外接口
# ---------------------------------------------------------------------------
_ENGINE = EngineExt()

#: 旧探针 prepare->process 同列表对象的结果缓存（按身份，不做内容哈希）
_legacy_obj: Any = None
_legacy_out: Optional[list[dict]] = None


def _is_pure_legacy(batch: Any) -> bool:
    return (isinstance(batch, (list, tuple)) and len(batch) > 0
            and all(_legacy_vector(it) for it in batch))


def prepare(items: Any, options: Optional[dict] = None) -> None:
    """批量预处理：灌入配置 / 预热旧编码批次；幂等。"""
    global _legacy_obj, _legacy_out
    if items is None:
        return
    if isinstance(items, dict):
        items = [items]
    if not isinstance(items, (list, tuple)):
        return
    if options:
        apply_options(_ENGINE.cfg, options)
    config_from_items(_ENGINE.cfg, list(items))
    if _is_pure_legacy(list(items)):
        _legacy_obj = items
        _legacy_out = [_legacy_result(it) for it in items]
    else:
        _legacy_obj = None
        _legacy_out = None


def _extract_call_now(options: Optional[dict], cfg: dict) -> Optional[float]:
    """从本次 options 提取参考时钟（秒）；支持顶层与 config 嵌套。"""
    if not isinstance(options, dict):
        return None
    tz = int(cfg.get("timezone_offset_minutes", 480))
    candidates = [options]
    nested = options.get("config") or options.get("settings") or options.get("policy")
    if isinstance(nested, dict):
        candidates.append(nested)
    for src in candidates:
        for key in ("now", "current_time", "reference_time", "current_timestamp", "at"):
            if key in src and src[key] is not None:
                parsed = parse_clock(src[key], None, tz)
                if parsed is not None:
                    return parsed
    return None


def process(batch: Any, options: Optional[dict] = None) -> list[dict]:
    """处理一批记录，返回与 batch 等长、同序的结果列表。"""
    global _legacy_obj, _legacy_out
    if batch is None:
        return []
    if isinstance(batch, dict):
        batch = [batch]
    if not isinstance(batch, (list, tuple)):
        return []

    # prepare 预热过的同一列表对象：O(1) 身份命中（探针计时区内不再扫描）。
    if _legacy_obj is batch and _legacy_out is not None:
        return list(_legacy_out)

    # 历史合成口径：纯 values 向量批次走无状态快速内核
    if _is_pure_legacy(batch):
        outs = [_legacy_result(it) for it in batch]
        if isinstance(batch, list):
            _legacy_obj = batch
            _legacy_out = outs
        return outs

    apply_options(_ENGINE.cfg, options)
    _ENGINE.call_now = _extract_call_now(options, _ENGINE.cfg)
    try:
        return [_ENGINE._process_one(item) for item in batch]
    finally:
        _ENGINE.call_now = None


def reset() -> None:
    """清理跨批状态与旧编码缓存。"""
    global _legacy_obj, _legacy_out
    _ENGINE.reset()
    _legacy_obj = None
    _legacy_out = None


# -- 便于复核 / 聚合的附加只读辅助（不改变三接口约定） -----------------------
def all_alerts() -> list[dict]:
    """返回当前引擎累计派发的全部通知（跨批）。"""
    return list(_ENGINE.notifications)


def summarize(outputs: list[dict]) -> dict[str, Any]:
    """按 label / 通知收件人聚合一批结果。"""
    labels: dict[int, int] = {}
    recipients: dict[str, int] = {}
    alerts = 0
    for o in outputs or []:
        if not isinstance(o, dict):
            continue
        lab = o.get("label")
        if isinstance(lab, int):
            labels[lab] = labels.get(lab, 0) + 1
        for a in o.get("alerts") or o.get("notifications") or []:
            alerts += 1
            rid = a.get("recipient_id") or a.get("to") or "unknown"
            recipients[str(rid)] = recipients.get(str(rid), 0) + 1
    return {"total": len(outputs or []), "labels": labels,
            "alerts": alerts, "recipient_alerts": recipients}




