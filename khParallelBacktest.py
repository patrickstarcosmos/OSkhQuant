# coding: utf-8
"""OSkhQuant 多核批量回测引擎（独立进程 + 参数网格 / 多情景）。

背景
----
OSkhQuant 2.2 的单次回测主循环是“逐 bar 单线程”的：账户、持仓、现金、挂单都依赖
上一根 bar 的结果，时间轴不能安全并行；它的多线程只用在 DuckDB 批量读取等 I/O 环节，
回测/策略主循环并不会吃满多核。真正可以无副作用并行的是**相互独立的多套回测**
（参数扫描、不同股票池/区间/成本假设、多策略对比）。

本模块把“多套独立回测”放进独立进程池并行执行：
  - 每个任务复制一份基础 .kh 配置，套用本任务的参数覆盖后拥有独立状态；
  - 每个进程独立加载 DuckDB、独立跑原生 KhQuantFramework，交易/撮合/结果口径不变；
  - 默认按物理核数开进程（本机 16 物理核 / 32 线程），任务少时按任务数收缩；
  - 某个情景失败不影响其他情景，结果写入 parallel_results.csv 和 manifest.json；
  - 策略若定义了模块级 `params = {...}` 字典，可用 `strategy_params.<key>` 覆盖参数。

用法示例
--------
1) 在命令行直接跑网格（`--sweep` 接受 JSON 文件）::

       python khParallelBacktest.py --config my.kh --sweep sweep.json --workers 16

   sweep.json::

       {
         "grid": {
           "strategy_params.ma_short": [5, 10, 20],
           "strategy_params.ma_long":  [20, 30, 60]
         }
       }

   也可以写显式情景列表（每项可带 name / overrides）::

       {"scenarios": [
           {"name": "宽松", "overrides": {"strategy_params.ma_short": 5}},
           {"name": "保守", "overrides": {"strategy_params.ma_short": 20}}
       ]}

   或命令行直接给网格::

       python khParallelBacktest.py --config my.kh \
           --grid '{"strategy_params.ma_short": [5,10,20]}'

2) 在 Python 中调用::

       from khParallelBacktest import run_parallel_backtests
       report = run_parallel_backtests("my.kh", {"grid": {...}}, workers=8)

3) GUI：工具栏「多核批量回测」，底层同样调用 run_parallel_backtests。

注意
----
* 单次回测内部是路径依赖的串行状态机，不能把 bar 拆到多核；本模块加速的是
  “多套独立回测”。一次只跑一套时不会凭空变快。
* 多进程会同时占用多份内存，股票池很大/周期很细时请减少 `--workers`。
* 仅支持 Windows 的 spawn 方式（与 OSkhQuant 本身一致）。
"""
from __future__ import annotations

import argparse
import copy
import csv
import datetime
import gc
import itertools
import json
import logging
import multiprocessing
import os
import random
import re
import sys
import time
import traceback
import uuid
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

# 让策略/框架内 set/dict 迭代顺序稳定（与 GUI 的 PYTHONHASHSEED=0 对齐）。
os.environ.setdefault("PYTHONHASHSEED", "0")

_MISSING = object()
DEFAULT_SEED = 0
_MAX_WORKERS_CAP = 64


# ---------------------------------------------------------------------------
# 配置与情景展开（纯函数，方便单测）
# ---------------------------------------------------------------------------
def _split_path(key: str) -> list[str]:
    if not isinstance(key, str) or not key.strip():
        raise ValueError(f"参数路径必须是非空字符串: {key!r}")
    return [part for part in key.strip().split(".") if part]


def get_by_path(data: dict, dotted_key: str, default=None):
    node = data
    for part in _split_path(dotted_key):
        if not isinstance(node, dict) or part not in node:
            return default
        node = node[part]
    return node


def set_by_path(data: dict, dotted_key: str, value):
    """按点号路径写值；中间缺少的字典自动创建。保留原 dict 类型。"""
    parts = _split_path(dotted_key)
    node = data
    for part in parts[:-1]:
        nxt = node.get(part)
        if not isinstance(nxt, dict):
            nxt = {}
            node[part] = nxt
        node = nxt
    node[parts[-1]] = copy.deepcopy(value)


def apply_overrides(base: dict, overrides: dict) -> dict:
    """深拷贝 base 后套用覆盖。overrides 支持点号键，也支持嵌套字典（递归合并）。"""
    out = copy.deepcopy(base)
    if not overrides:
        return out
    for key, value in overrides.items():
        if isinstance(value, dict) and "." not in str(key):
            existing = out.get(key)
            if isinstance(existing, dict):
                existing.update(copy.deepcopy(value))
            else:
                out[key] = copy.deepcopy(value)
        else:
            set_by_path(out, str(key), value)
    return out


def _scenario_items(raw) -> list[tuple[str, dict]]:
    """把 scenario 列表元素统一成 (显式名称或'', overrides dict)。"""
    items = []
    for i, item in enumerate(raw or []):
        if item is None:
            items.append(("", {}))
        elif isinstance(item, dict) and ("overrides" in item or "params" in item):
            overrides = item.get("overrides", item.get("params")) or {}
            if not isinstance(overrides, dict):
                raise ValueError(f"第 {i + 1} 个情景的 overrides 必须是对象")
            items.append((str(item.get("name") or ""), overrides))
        elif isinstance(item, dict):
            items.append(("", item))
        else:
            raise ValueError(f"第 {i + 1} 个情景必须是对象: {type(item).__name__}")
    return items


def _value_label(value) -> str:
    if isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, (int, float)):
        text = str(value)
    elif isinstance(value, str):
        text = value
    else:
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    text = re.sub(r"[^0-9A-Za-z_.\-\u4e00-\u9fff]+", "-", text).strip("-")
    return text[:32] or "v"


def _scenario_name(index: int, explicit: str, overrides: dict) -> str:
    if explicit:
        safe = re.sub(r'[\\/:*?"<>|\r\n\t]+', "_", explicit).strip()[:80] or "scenario"
        label = safe
    elif overrides:
        parts = []
        for key in sorted(overrides):
            leaf = str(key).split(".")[-1]
            parts.append(f"{leaf}={_value_label(overrides[key])}")
        label = "__".join(parts)[:80]
    else:
        label = "baseline"
    return f"s{index:03d}_{label}"


def build_scenarios(sweep) -> list[dict]:
    """把 sweep（grid / scenarios / 纯字典 / 列表）展开为 [{'name','overrides'}]。

    * {"grid": {key: [values...]}, "fixed": {...}} → 笛卡尔积；fixed 并入每个情景
    * {"scenarios": [...]} → 显式列表，可与 grid 同时给出（追加在网格后）
    * {key: [values...]} → 整个对象当作 grid
    * [...] → 当作 scenarios 列表
    空覆盖也保留（便于只跑一次 baseline）。
    """
    if sweep is None:
        sweep = {}
    fixed = {}
    grid = {}
    raw_explicit = None
    if isinstance(sweep, list):
        raw_explicit = sweep
    elif isinstance(sweep, dict):
        if "grid" in sweep or "scenarios" in sweep or "fixed" in sweep:
            grid = sweep.get("grid") or {}
            fixed = sweep.get("fixed") or {}
            raw_explicit = sweep.get("scenarios")
            if raw_explicit is not None and not isinstance(raw_explicit, list):
                raise ValueError("scenarios 必须是数组")
            if not isinstance(grid, dict) or not isinstance(fixed, dict):
                raise ValueError("grid / fixed 必须是对象")
        else:
            grid = sweep
    else:
        raise ValueError("sweep 必须是 JSON 对象或数组")
    if not isinstance(fixed, dict):
        raise ValueError("fixed 必须是对象")
    # fixed 里的点号键先展开成嵌套结构，才能和情景覆盖正确深合并。
    fixed_nested = apply_overrides({}, fixed) if fixed else {}
    scenarios = []
    if grid or raw_explicit is None:
        keys = list(grid.keys())
        for k in keys:
            vals = grid[k]
            if not isinstance(vals, (list, tuple)):
                grid[k] = [vals]
        combos = list(itertools.product(*[grid[k] for k in keys])) if keys else [()]
        for combo in combos:
            ov = {}
            for k, v in zip(keys, combo):
                set_by_path(ov, str(k), v)
            merged = apply_overrides(fixed_nested, ov) if fixed_nested else ov
            idx = len(scenarios)
            scenarios.append({"name": _scenario_name(idx, "", ov), "explicit_name": "", "overrides": merged})
    if raw_explicit is not None:
        for name, ov in _scenario_items(raw_explicit):
            ov_nested = apply_overrides({}, ov) if ov else {}
            merged = apply_overrides(fixed_nested, ov_nested) if fixed_nested else ov_nested
            idx = len(scenarios)
            scenarios.append({"name": _scenario_name(idx, name, ov_nested), "explicit_name": name, "overrides": merged})
    if not scenarios:
        scenarios = [{"name": "s000_baseline", "explicit_name": "", "overrides": dict(fixed)}]
    return scenarios


# ---------------------------------------------------------------------------
# 进程池 worker
# ---------------------------------------------------------------------------
def _configure_worker_logging(log_path: str):
    """把 worker 的 logging + print(stdout/stderr) 全部写进独立日志文件。"""
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    log_fh = open(log_path, "w", encoding="utf-8", buffering=1)
    root = logging.getLogger()
    for h in list(root.handlers):
        try:
            root.removeHandler(h)
            h.close()
        except Exception:
            pass
    handler = logging.StreamHandler(log_fh)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    old_out, old_err = sys.stdout, sys.stderr
    sys.stdout = log_fh
    sys.stderr = log_fh
    return log_fh, old_out, old_err


def _read_summary_csv(path: str) -> dict:
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            rows = list(csv.DictReader(f))
        if not rows:
            return {}
        row = rows[0]
        out = {}
        for k, v in row.items():
            if k is None:
                continue
            if v in ("", None):
                out[k] = v
                continue
            try:
                if re.fullmatch(r"[-+]?\d+(\.\d+)?([eE][-+]?\d+)?", v.strip()):
                    out[k] = float(v) if any(ch in v for ch in ".eE") else int(v)
                else:
                    out[k] = v
            except Exception:
                out[k] = v
        return out
    except Exception:
        return {}


def _atomic_write_text(path: str, text: str):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        f.write(text)
    os.replace(tmp, path)


def _run_one_task(task: dict) -> dict:
    """子进程入口：只跑一个独立回测，所有异常都转成结果对象而不是让进程池崩溃。"""
    index = int(task["index"])
    name = task["name"]
    overrides = task.get("overrides") or {}
    job_dir = task["job_dir"]
    log_path = task["log_path"]
    seed = int(task.get("seed", DEFAULT_SEED))
    started = time.perf_counter()
    log_fh = old_out = old_err = None
    result = {
        "index": index,
        "name": name,
        "overrides": overrides,
        "status": "error",
        "result_dir": "",
        "log_path": log_path,
        "elapsed_seconds": 0.0,
        "summary": {},
        "error": "",
        "worker_pid": os.getpid(),
    }
    try:
        log_fh, old_out, old_err = _configure_worker_logging(log_path)
        random.seed(seed)
        try:
            import numpy as _np
            _np.random.seed(seed)
        except Exception:
            pass

        # 延迟导入：父进程不加载 pandas/duckdb，启动快；spawn 子进程自己导入。
        from backtest_runtime_config import (
            apply_system_runtime_settings,
            build_headless_settings,
            stamp_memory_decision,
        )
        from khFrame import KhQuantFramework
        from khPathUtils import resolve_strategy_file
        import kh_settings

        base_config_path = task["base_config_path"]
        with open(base_config_path, "r", encoding="utf-8-sig") as f:
            base_cfg = json.load(f)
        cfg = apply_overrides(base_cfg, overrides)

        # 策略路径：相对路径以基础配置所在目录解析；写绝对路径避免 worker 工作目录差异。
        raw_strategy = cfg.get("strategy_file", "") or ""
        strategy_file = resolve_strategy_file(
            raw_strategy,
            config_path=base_config_path,
            extra_base_dirs=[os.path.dirname(os.path.abspath(__file__))],
        )
        if not strategy_file or not os.path.exists(strategy_file):
            raise FileNotFoundError(f"策略文件不存在: {raw_strategy!r}")
        cfg["strategy_file"] = strategy_file
        cfg["run_mode"] = "backtest"

        settings_cfg = kh_settings.load()
        data_path = task.get("data_path") or settings_cfg.get("duckdb_data_path", "")
        cfg = apply_system_runtime_settings(cfg, settings_cfg)
        cfg, eff_profile, _decision = stamp_memory_decision(cfg, config_path=base_config_path)
        # 可选：任务/父进程强制指定性能档。仅影响缓存/加载策略，不改交易结果。
        forced = task.get("performance_overrides") or {}
        if forced:
            cfg.setdefault("performance", {}).update(dict(forced))

        config_dir = os.path.join(job_dir, "configs")
        os.makedirs(config_dir, exist_ok=True)
        effective_config_path = os.path.join(config_dir, f"{name}_effective.kh")
        with open(effective_config_path, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)

        captured_dirs: list[str] = []
        ui_settings = build_headless_settings(
            settings_cfg=settings_cfg,
            duckdb_data_path=data_path,
            include_callbacks={
                "show_backtest_result_callback": lambda d: captured_dirs.append(str(d)),
            },
            include_runtime_settings={
                "init_data_enabled": False,
                "khhistory_missing_data_prompt": False,
            },
        )
        fw = KhQuantFramework(
            effective_config_path,
            strategy_file,
            trader_callback=None,
            ui_settings=ui_settings,
        )
        logging.info(
            "[khParallel] scenario start index=%s name=%s pid=%s data_path=%s workers_config=%s",
            index, name, os.getpid(), data_path, effective_config_path,
        )
        fw.run()
        result_dir = captured_dirs[-1] if captured_dirs else ""
        if result_dir and os.path.isdir(result_dir):
            summary = _read_summary_csv(os.path.join(result_dir, "summary.csv"))
            meta = {
                "index": index,
                "name": name,
                "overrides": overrides,
                "worker_pid": os.getpid(),
                "log_path": log_path,
                "effective_config_path": effective_config_path,
            }
            try:
                with open(os.path.join(result_dir, "parallel_meta.json"), "w", encoding="utf-8") as f:
                    json.dump(meta, f, ensure_ascii=False, indent=2)
            except Exception:
                pass
            result["summary"] = summary
            result["result_dir"] = result_dir
            result["status"] = "ok" if summary else "ok_no_summary"
            if not summary:
                result["error"] = "回测已结束但未生成 summary.csv（可能没有产生日统计或保存失败）"
        else:
            result["status"] = "error"
            result["error"] = "回测未返回结果目录（可能被中止或保存失败，详见日志）"
        logging.info("[khParallel] scenario done index=%s name=%s status=%s", index, name, result["status"])
    except BaseException as exc:  # noqa: BLE001 - worker 必须把异常交回父进程
        result["status"] = "error"
        result["error"] = f"{type(exc).__name__}: {str(exc)[:600]}"
        try:
            traceback.print_exc(file=log_fh or sys.stderr)
        except Exception:
            pass
    finally:
        result["elapsed_seconds"] = round(time.perf_counter() - started, 3)
        try:
            if log_fh is not None:
                log_fh.flush()
        except Exception:
            pass
        if old_out is not None:
            sys.stdout = old_out
        if old_err is not None:
            sys.stderr = old_err
        try:
            if log_fh is not None:
                log_fh.close()
        except Exception:
            pass
        gc.collect()
    return result


# ---------------------------------------------------------------------------
# 父进程调度
# ---------------------------------------------------------------------------
def resolve_workers(workers, task_count: int) -> int:
    """workers<=0/None = 自动：物理核数（psutil 不可用时按逻辑核一半），且不超过任务数。"""
    tasks = max(1, int(task_count))
    try:
        requested = int(workers or 0)
    except Exception:
        requested = 0
    if requested <= 0:
        physical = None
        try:
            import psutil
            physical = psutil.cpu_count(logical=False)
        except Exception:
            physical = None
        n = int(physical or max(1, (os.cpu_count() or 1) // 2))
    else:
        n = requested
    n = max(1, min(n, _MAX_WORKERS_CAP))
    return max(1, min(n, tasks))


def _load_base_config(base_config) -> tuple[dict, str | None, str]:
    """base_config 可为路径或已加载的 dict。返回 (dict, 原始路径或None, 配置文件基准目录)。"""
    if isinstance(base_config, dict):
        cfg = copy.deepcopy(base_config)
        raw_strategy = cfg.get("strategy_file", "")
        if raw_strategy and not os.path.isabs(str(raw_strategy)):
            try:
                from khPathUtils import resolve_strategy_file
                cfg["strategy_file"] = resolve_strategy_file(
                    raw_strategy, config_path=None, extra_base_dirs=[os.getcwd(), os.path.dirname(os.path.abspath(__file__))]
                )
            except Exception:
                pass
        return cfg, None, os.getcwd()
    path = os.path.abspath(os.path.expanduser(str(base_config)))
    with open(path, "r", encoding="utf-8-sig") as f:
        cfg = json.load(f)
    return cfg, path, os.path.dirname(path)


def _default_job_dir() -> str:
    try:
        from khPathUtils import get_backtest_results_dir
        base = get_backtest_results_dir(create=True)
    except Exception:
        base = os.path.join(os.path.dirname(os.path.abspath(__file__)), "backtest_results")
    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    return os.path.join(base, "parallel", f"parallel_{stamp}_{uuid.uuid4().hex[:6]}")


def default_job_dir() -> str:
    """给 GUI/调用方生成一个符合默认规则的批量输出目录（尚未创建）。"""
    return _default_job_dir()


def _flatten_row(result: dict) -> dict:
    s = result.get("summary") or {}
    return {
        "index": result.get("index"),
        "name": result.get("name"),
        "status": result.get("status"),
        "total_return": s.get("total_return", ""),
        "annual_return": s.get("annual_return", ""),
        "max_drawdown": s.get("max_drawdown", ""),
        "final_capital": s.get("final_capital", ""),
        "trade_days": s.get("trade_days", ""),
        "elapsed_seconds": result.get("elapsed_seconds", ""),
        "overrides": json.dumps(result.get("overrides") or {}, ensure_ascii=False, separators=(",", ":")),
        "result_dir": result.get("result_dir", ""),
        "log_path": result.get("log_path", ""),
        "error": result.get("error", ""),
    }


def _write_reports(job_dir: str, manifest: dict, results: list[dict]):
    results_sorted = sorted(results, key=lambda r: int(r.get("index", 0)))
    # 排名：只在成功且有 total_return 的情景中按总收益率降序（1 为最高）
    ok = [r for r in results_sorted if r.get("status") == "ok" and isinstance((r.get("summary") or {}).get("total_return"), (int, float))]
    ranking = sorted(ok, key=lambda r: float(r["summary"]["total_return"]), reverse=True)
    rank_by_index = {r["index"]: i + 1 for i, r in enumerate(ranking)}
    rows = []
    for r in results_sorted:
        row = _flatten_row(r)
        row["return_rank"] = rank_by_index.get(r.get("index"), "")
        rows.append(row)
    columns = ["index", "name", "status", "total_return", "annual_return", "max_drawdown",
               "final_capital", "trade_days", "elapsed_seconds", "return_rank", "overrides",
               "result_dir", "log_path", "error"]
    csv_path = os.path.join(job_dir, "parallel_results.csv")
    tmp = csv_path + ".tmp"
    with open(tmp, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        for row in rows:
            w.writerow(row)
    os.replace(tmp, csv_path)
    payload = dict(manifest)
    payload["results"] = results_sorted
    _atomic_write_text(os.path.join(job_dir, "manifest.json"), json.dumps(payload, ensure_ascii=False, indent=2))
    return rows, csv_path


def run_parallel_backtests(
    base_config,
    sweep=None,
    *,
    workers: int = 0,
    job_dir: str | None = None,
    data_path: str | None = None,
    fixed_overrides: dict | None = None,
    max_tasks: int = 0,
    seed: int = DEFAULT_SEED,
    progress_callback=None,
    performance_overrides: dict | None = None,
    keep_base_config_in_job: bool = True,
) -> dict:
    """多进程并行执行多套独立回测。

    Parameters
    ----------
    base_config : str | dict
        基础 .kh 路径或已加载的配置 dict（GUI 传当前界面快照）。
    sweep : dict | list | None
        参数网格 / 显式情景列表 / None（单任务 baseline）。
    workers : int
        0=自动（物理核数，≤任务数）。
    job_dir : str | None
        本次批量任务输出目录；None 自动放到 backtest_results/parallel/ 下。
    data_path : str | None
        DuckDB 数据根目录；None 用 ~/.khquant_os/settings.json 的配置。
    fixed_overrides : dict | None
        所有情景共享的覆盖（点号键或嵌套）。
    max_tasks : int
        只跑前 N 个情景（0=全部）。
    seed : int
        每个 worker 的 random / numpy 种子（默认 0，保证可复现）。
    progress_callback : callable | None
        每完成一个情景调用 callback(result_dict, done, total)。
    performance_overrides : dict | None
        强制写入每个任务 performance 的覆盖项（如 {"memory_profile": "low"}）。
    """
    t0 = time.perf_counter()
    base_cfg, base_path, base_dir = _load_base_config(base_config)
    if fixed_overrides:
        base_cfg = apply_overrides(base_cfg, fixed_overrides)
    scenarios = build_scenarios(sweep)
    if max_tasks and max_tasks > 0:
        scenarios = scenarios[:int(max_tasks)]
    if not scenarios:
        raise ValueError("没有可执行的回测情景")

    # 若传入 dict，先写成 job_dir 下的基础配置快照，worker 只读文件。
    auto_job_dir = job_dir is None or not str(job_dir).strip()
    job_dir = os.path.abspath(os.path.expanduser(str(job_dir))) if not auto_job_dir else _default_job_dir()
    os.makedirs(os.path.join(job_dir, "configs"), exist_ok=True)
    os.makedirs(os.path.join(job_dir, "logs"), exist_ok=True)
    # 始终把“已套用固定覆盖的基础配置”写成任务快照，worker 只读这份快照，
    # 这样 --set/fixed_overrides 才能对每个情景生效，也避免运行中修改原 .kh 影响任务。
    snapshot_path = os.path.join(job_dir, "base_config.kh")
    _atomic_write_text(snapshot_path, json.dumps(base_cfg, ensure_ascii=False, indent=2))
    base_path = snapshot_path

    tasks = []
    for i, sc in enumerate(scenarios):
        tasks.append({
            "index": i,
            "name": sc["name"],
            "overrides": sc["overrides"],
            "job_dir": job_dir,
            "base_config_path": base_path,
            "log_path": os.path.join(job_dir, "logs", f"{sc['name']}.log"),
            "data_path": data_path if data_path is not None else None,
            "seed": int(seed),
            "performance_overrides": dict(performance_overrides or {}),
        })
    n_workers = resolve_workers(workers, len(tasks))
    manifest = {
        "schema": "khParallelBacktest/1",
        "started_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "base_config_path": base_path,
        "job_dir": job_dir,
        "workers": n_workers,
        "task_count": len(tasks),
        "seed": int(seed),
        "data_path": data_path if data_path is not None else "",
        "tasks": [{"index": t["index"], "name": t["name"], "overrides": t["overrides"],
                   "log_path": t["log_path"]} for t in tasks],
        "status": "running",
    }
    _atomic_write_text(os.path.join(job_dir, "manifest.json"), json.dumps(manifest, ensure_ascii=False, indent=2))

    results: list[dict] = []
    ctx = multiprocessing.get_context("spawn")
    try:
        with ProcessPoolExecutor(max_workers=n_workers, mp_context=ctx) as pool:
            future_map = {pool.submit(_run_one_task, t): t for t in tasks}
            for future in as_completed(future_map):
                task = future_map[future]
                try:
                    res = future.result()
                except BaseException as exc:  # noqa: BLE001
                    res = {
                        "index": task["index"], "name": task["name"],
                        "overrides": task["overrides"], "status": "error", "result_dir": "",
                        "log_path": task["log_path"], "elapsed_seconds": 0.0, "summary": {},
                        "error": f"{type(exc).__name__}: {str(exc)[:600]}", "worker_pid": None,
                    }
                results.append(res)
                if progress_callback:
                    try:
                        progress_callback(res, len(results), len(tasks))
                    except Exception:
                        logging.getLogger(__name__).warning("progress_callback 异常（忽略）", exc_info=True)
                # 增量落盘，进程意外中断也能看到已完成任务
                manifest["status"] = "running"
                manifest["completed"] = len(results)
                try:
                    _write_reports(job_dir, manifest, results)
                except Exception:
                    pass
    except KeyboardInterrupt:
        manifest["status"] = "cancelled"
        manifest["finished_at"] = datetime.datetime.now().isoformat(timespec="seconds")
        _write_reports(job_dir, manifest, results)
        raise

    rows, csv_path = _write_reports(job_dir, manifest, results)
    wall = round(time.perf_counter() - t0, 3)
    ok_count = sum(1 for r in results if r["status"] == "ok")
    manifest.update({
        "status": "completed" if ok_count == len(tasks) else "partial",
        "finished_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "wall_seconds": wall,
        "ok_count": ok_count,
        "error_count": len(tasks) - ok_count,
        "results_csv": csv_path,
    })
    rows, csv_path = _write_reports(job_dir, manifest, results)
    return {
        "job_dir": job_dir,
        "results_csv": csv_path,
        "manifest_path": os.path.join(job_dir, "manifest.json"),
        "workers": n_workers,
        "task_count": len(tasks),
        "ok_count": ok_count,
        "error_count": len(tasks) - ok_count,
        "wall_seconds": wall,
        "results": sorted(results, key=lambda r: int(r.get("index", 0))),
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# 命令行入口
# ---------------------------------------------------------------------------
def _load_sweep_arg(args) -> dict | list:
    if args.sweep:
        try:
            with open(args.sweep, "r", encoding="utf-8-sig") as f:
                return json.load(f)
        except json.JSONDecodeError as exc:
            raise ValueError(f"--sweep 文件不是合法 JSON: {exc}") from None
    if args.grid:
        try:
            return {"grid": json.loads(args.grid)}
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"--grid 不是合法 JSON: {exc}。PowerShell 会吃掉内层双引号，建议改用 --sweep 文件。"
            ) from None
    return {}


def _parse_set_overrides(values) -> dict:
    out = {}
    for item in values or []:
        if "=" not in item:
            raise SystemExit(f"--set 需要 key=value 形式: {item!r}")
        key, raw = item.split("=", 1)
        raw = raw.strip()
        try:
            value = json.loads(raw)
        except Exception:
            value = raw
        out[key.strip()] = value
    return out


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="OSkhQuant 多核批量回测：用独立进程并行跑参数网格/多套独立回测",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "示例:\n"
            "  python khParallelBacktest.py --config my.kh --sweep sweep.json --workers 16\n"
            "  python khParallelBacktest.py --config my.kh --grid '{\"strategy_params.ma_short\":[5,10]}'\n"
        ),
    )
    parser.add_argument("--config", "-c", required=True, help="基础 .kh 回测配置")
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--sweep", help="情景/网格 JSON 文件（{\"grid\":...} 或 {\"scenarios\":[...]})")
    src.add_argument("--grid", help='命令行内联网格 JSON，例如 \'{"strategy_params.ma_short":[5,10]}\'')
    src.add_argument("--list-grid", action="store_true", help="只展开并列出情景（等同 --dry-run + 空扫描）")
    parser.add_argument("--set", action="append", default=[], metavar="KEY=VALUE",
                        help="对所有情景生效的固定覆盖，可重复；VALUE 按 JSON 解析，失败按字符串")
    parser.add_argument("--workers", "-j", type=int, default=0,
                        help="并行进程数；0/省略=自动（物理核数，且不超过任务数）")
    parser.add_argument("--data-path", default=None, help="DuckDB 数据目录；省略读取 ~/.khquant_os/settings.json")
    parser.add_argument("--output-dir", "-o", default=None, help="本次批量任务输出目录（默认自动建在 backtest_results/parallel/）")
    parser.add_argument("--max-tasks", type=int, default=0, help="最多只跑前 N 个情景（0=全部）")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="worker 内 random/numpy 种子（默认0=可复现）")
    parser.add_argument("--dry-run", action="store_true", help="只展开并打印，不启动回测")
    parser.add_argument("--no-progress", action="store_true", help="不打印每个情景的进度行")
    args = parser.parse_args(argv)

    fixed = _parse_set_overrides(args.set)
    try:
        sweep = _load_sweep_arg(args)
    except ValueError as exc:
        parser.error(str(exc))
        return 2
    base_cfg, _, _ = _load_base_config(args.config)
    if args.list_grid:
        sweep = {"grid": sweep} if sweep and "grid" not in sweep and "scenarios" not in sweep else sweep
    if fixed:
        base_cfg = apply_overrides(base_cfg, fixed)
    scenarios = build_scenarios(sweep)
    if args.max_tasks:
        scenarios = scenarios[:args.max_tasks]
    n_workers = resolve_workers(args.workers, len(scenarios))
    if args.dry_run or args.list_grid:
        print(f"基础配置: {os.path.abspath(args.config)}")
        print(f"共 {len(scenarios)} 个情景，计划并行进程数: {n_workers}")
        for sc in scenarios:
            print(f"  {sc['name']}: {json.dumps(sc['overrides'], ensure_ascii=False)}")
        return 0

    print(f"[khParallel] 基础配置: {os.path.abspath(args.config)}")
    print(f"[khParallel] 情景数: {len(scenarios)} | 并行进程数: {n_workers} | 输出: 自动确定")
    if args.no_progress:
        cb = None
    else:
        def cb(res, done, total):
            s = res.get("summary") or {}
            if res.get("status") == "ok":
                print(f"  [{done}/{total}] OK   {res['name']} | 总收益 {s.get('total_return', '')}% | "
                      f"最大回撤 {s.get('max_drawdown', '')}% | {res.get('elapsed_seconds', '')}s", flush=True)
            else:
                print(f"  [{done}/{total}] FAIL {res['name']} | {res.get('error', '')[:160]} | {res.get('elapsed_seconds', '')}s", flush=True)
    report = run_parallel_backtests(
        args.config, sweep, workers=args.workers, job_dir=args.output_dir,
        data_path=args.data_path, fixed_overrides=fixed, max_tasks=args.max_tasks, seed=args.seed,
        progress_callback=cb,
    )
    print(f"\n[khParallel] 完成: 成功 {report['ok_count']}/{report['task_count']} | 墙钟 {report['wall_seconds']}s | "
          f"进程数 {report['workers']}")
    print(f"[khParallel] 结果汇总: {report['results_csv']}")
    print(f"[khParallel] 输出目录: {report['job_dir']}")
    return 0 if report["error_count"] == 0 else 1


if __name__ == "__main__":
    multiprocessing.freeze_support()
    sys.exit(main())
