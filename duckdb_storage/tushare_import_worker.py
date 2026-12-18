# -*- coding: utf-8 -*-
"""
Tushare 导入工作线程

负责在后台线程中执行 tushare 数据下载，并将结果存入 DuckDB。
信号接口与 BaoStockImportThread 保持一致，便于 viewer.py 统一处理。
"""

from __future__ import annotations

import logging
import os
import queue
import threading
import time
import traceback
from collections import deque
from datetime import datetime, timedelta
from threading import Event, Lock
from typing import List, Dict, Any

from PyQt5.QtCore import QThread, pyqtSignal

from .tushare_importer import (
    TushareImporter,
    is_tushare_index_code,
    is_convertible_bond_code,
)
from .manager import DuckDBManager
from .lock_retry import is_duckdb_lock_error, parse_duckdb_lock_error
from .incremental import (
    ADJUSTMENT_COLUMNS,
    FRONT_ADJUSTMENT_COLUMNS,
    RAW_COMPLETENESS_COLUMNS,
    RAW_PRICE_COLUMNS,
    build_incremental_plan,
    expected_trade_dates,
    full_range,
    group_missing_trade_dates,
    normalize_date8,
    required_price_columns,
    validate_adjustment_coverage,
    validate_overwrite_frame,
    validate_overwrite_frame_with_daily_evidence,
)

logger = logging.getLogger(__name__)


class _SkipLockedTask(RuntimeError):
    """用户选择跳过当前被占用的数据库文件。"""

    def __init__(self, info: dict):
        super().__init__(info.get("error") or "数据库文件被占用")
        self.info = info


class _AbortImport(RuntimeError):
    """用户选择终止 Tushare 补充任务。"""


class _NoWritePlanManager:
    """扫描规划代理：抑制逐股日线归一化写事务，只做只读覆盖检查。"""

    read_only = True
    normalize_daily_timestamps = None

    def __init__(self, manager):
        self._manager = manager

    def __getattr__(self, name):
        return getattr(self._manager, name)


class _PerInterfaceRateLimiter:
    """线程安全的按接口令牌桶（Tushare 实测单接口约 500 次/分，默认 450 留余量）。

    并发线程共享同一个实例；同一接口的请求按固定间隔放行，不同接口各自计时。
    顺带统计总请求数与最近 60 秒请求数，供进度显示。
    """

    def __init__(self, rpm: int = 450):
        self.rpm = max(1, int(rpm or 450))
        self.interval = 60.0 / self.rpm
        self._lock = Lock()
        self._next_at: Dict[str, float] = {}
        self._total = 0
        self._times = deque()

    def acquire(self, api_name: str = "_"):
        key = str(api_name or "_")
        while True:
            with self._lock:
                now = time.monotonic()
                nxt = self._next_at.get(key, 0.0)
                if now >= nxt:
                    self._next_at[key] = now + self.interval
                    self._total += 1
                    self._times.append(now)
                    while self._times and now - self._times[0] > 60.0:
                        self._times.popleft()
                    return
                wait = nxt - now
            time.sleep(min(max(wait, 0.0), 0.25))

    def stats(self):
        with self._lock:
            return self._total, len(self._times)


class TushareImportThread(QThread):
    """
    Tushare 数据下载线程

    下载完成后自动调用 DuckDBManager.save_kline_data() 存入本地库。

    Signals:
        progress(completed, total)  : 已完成/总任务数
        status(msg)                 : 当前状态文本（显示在状态标签）
        log(msg)                    : 日志行（追加到日志框）
        finished(ok, summary)       : 全部完成，ok=True/False，summary=摘要文本
    """

    _TS_FREQ_MAP = {"1d": "D", "1m": "1min", "5m": "5min"}

    progress = pyqtSignal(int, int, int, int)  # (已完成, 总数, 总请求数, 最近一分钟请求数)
    status   = pyqtSignal(str)            # 状态文本
    log      = pyqtSignal(str)            # 日志行
    finished = pyqtSignal(bool, str)      # (成功, 摘要)
    lock_conflict = pyqtSignal(dict)      # 自动重试耗尽后的数据库占用详情

    def __init__(
        self,
        token:           str,
        use_proxy:       bool,
        proxy_url:       str,
        stock_list:      List[str],
        periods:         List[Dict[str, Any]],
        manager:         DuckDBManager,
        api_url:         str = "",
        force_overwrite: bool = False,
        num_workers:     int = 1,
        rate_limit_rpm:  int = 450,
        parent=None,
    ):
        """
        Args:
            token           : tushare token
            use_proxy       : 是否使用代理
            proxy_url       : 代理地址
            stock_list      : 股票代码列表，格式 ['000001.SZ', ...]
            periods         : 下载任务列表，每项形如：
                              {
                                'period':     '1d' / '1m' / '5m',
                                'start_date': 'YYYYMMDD'（日线）或 'YYYY-MM-DD HH:MM:SS'（分钟），
                                'end_date':   同上，
                                'adj_front':  bool  # 是否同时下载前复权
                                'adj_back':   bool  # 是否同时下载后复权
                              }
            manager         : DuckDBManager 实例（共享主线程连接缓存以防冲突）
            api_url         : API 地址，留空使用默认值
            force_overwrite : True = 强制覆写（跳过缺口检测，全量重新下载）
                              False = 增量模式（默认，仅下载缺失数据段）
        """
        super().__init__(parent)
        self.token           = token
        self.use_proxy       = use_proxy
        self.proxy_url       = proxy_url
        self.api_url         = api_url
        self.stock_list      = stock_list
        self.periods         = periods
        self.manager         = manager
        self.force_overwrite = force_overwrite
        try:
            self.num_workers = max(1, min(64, int(num_workers or 1)))
        except Exception:
            self.num_workers = 1
        try:
            self.rate_limit_rpm = max(60, min(500, int(rate_limit_rpm or 450)))
        except Exception:
            self.rate_limit_rpm = 450
        self._worker_local = threading.local()
        self._lock_request_guard = Lock()
        self._stop_flag      = False
        self._lock_decision_event = Event()
        self._lock_decision_guard = Lock()
        self._lock_decision = None
        self._lock_prompt_enabled = False
        self._benchmark_unresolved: List[str] = []
        self._benchmark_error = ""
        self.last_results: Dict[str, Any] = {}

    def _make_importer(self, limiter=None):
        return TushareImporter(
            token=self.token,
            use_proxy=self.use_proxy,
            proxy_url=self.proxy_url,
            api_url=self.api_url,
            rate_limiter=limiter,
        )

    def _get_thread_importer(self, limiter):
        importer = getattr(self._worker_local, "importer", None)
        if importer is None:
            importer = self._make_importer(limiter)
            self._worker_local.importer = importer
        return importer

    def stop(self):
        """请求停止（线程检查此标志后会在下一个股票处退出）。"""
        self._stop_flag = True
        self.set_lock_resolution("abort")

    def enable_lock_prompt(self):
        """GUI 调用时启用交互；无 GUI 调用默认跳过而不会永久等待。"""
        self._lock_prompt_enabled = True

    def set_lock_resolution(self, resolution: str):
        value = str(resolution or "skip").strip().lower()
        if value not in ("retry", "skip", "abort"):
            value = "skip"
        with self._lock_decision_guard:
            self._lock_decision = value
            self._lock_decision_event.set()

    def _request_lock_resolution(self, info: dict) -> str:
        # 多个下载线程同时撞到外部占用时，弹窗决策一次只处理一个，避免并发弹窗串回答。
        with self._lock_request_guard:
            if not self._lock_prompt_enabled:
                return "skip"
            with self._lock_decision_guard:
                self._lock_decision = None
                self._lock_decision_event.clear()
            self.lock_conflict.emit(info)
            while not self._stop_flag:
                if self._lock_decision_event.wait(0.2):
                    break
            with self._lock_decision_guard:
                return self._lock_decision or ("abort" if self._stop_flag else "skip")

    def _release_lock_target(self, mgr: DuckDBManager, stock_code: str, info: dict):
        """重试前丢弃本进程缓存的失效连接，避免一直复用同一个锁状态。"""
        try:
            if os.path.basename(info.get("db_path") or "").lower() == "metadata.db":
                mgr.close_metadata_connection()
            elif stock_code:
                mgr.close_stock_connection(stock_code, skip_checkpoint=True)
        except Exception:
            pass

    def _run_lockable(
        self,
        operation,
        mgr: DuckDBManager,
        stock_code: str,
        period: str,
        operation_name: str,
        allow_when_stopped: bool = False,
    ):
        """执行数据库操作；收尾写入可在停止信号后继续完成。"""
        while allow_when_stopped or not self._stop_flag:
            try:
                return operation()
            except Exception as exc:
                if not is_duckdb_lock_error(exc):
                    raise
                info = parse_duckdb_lock_error(
                    exc,
                    stock_code=stock_code,
                    period=period,
                    operation=operation_name,
                    attempts=5,
                )
                self.log.emit(
                    f"[数据库占用] {stock_code or '元数据'} {period}，自动重试后仍未释放"
                )
                if allow_when_stopped and self._stop_flag:
                    # 用户已经要求停止时不能再弹出阻塞式选择框；底层自动重试耗尽后
                    # 记录为待修复元数据，保证线程可以及时、安全退出。
                    raise _SkipLockedTask(info)
                decision = self._request_lock_resolution(info)
                if decision == "retry":
                    self.log.emit(f"[重试] {stock_code or '元数据'} {period}")
                    self._release_lock_target(mgr, stock_code, info)
                    continue
                if decision == "skip":
                    raise _SkipLockedTask(info)
                self._stop_flag = True
                raise _AbortImport("用户停止任务")
        raise _AbortImport("任务已停止")

    def _normalize_benchmark_dataframe(self, df):
        """指数没有复权，补齐前后复权列，避免基线读取时出现空值。"""
        if df is None or df.empty:
            return df

        df = df.copy()
        for suffix in ("front", "back", "front_ratio", "back_ratio"):
            for field in ("open", "high", "low", "close"):
                src = field
                dst = f"{field}_{suffix}"
                if src in df.columns and dst not in df.columns:
                    df[dst] = df[src]
        return df

    @staticmethod
    def _plan_download_specs(plan, period: str) -> list:
        """把普通缺口与超额条数异常拆开；后者必须逐日覆写清理。"""

        anomalous = set(plan.anomalous_dates)
        normal_unresolved = (
            set(plan.missing_dates) | set(plan.partial_dates)
        ) - anomalous
        grouped_ranges = list(group_missing_trade_dates(
            normal_unresolved, plan.expected_dates,
        ))
        if period == "1d" and grouped_ranges:
            # 日线接口一次可取较长区间。很多基金/ETF历史里零星缺口被拆成
            # 几十个请求，会直接打满接口限速；合并为最早缺口~最晚缺口一次取回，
            # 写库仍由 merge_missing 只补缺失行。
            specs = [(*full_range(period, grouped_ranges[0][0], grouped_ranges[-1][1]), False)]
        else:
            specs = [
                (*full_range(period, start, end), False)
                for start, end in grouped_ranges
            ]
        specs.extend(
            (*full_range(period, date8, date8), True)
            for date8 in sorted(anomalous)
        )
        return specs

    def _ensure_benchmark_data(
        self,
        importer: TushareImporter,
        mgr: DuckDBManager,
        latest_trade_date: str | None,
    ) -> int:
        """增量补齐 000300.SH 日线基准，并在写入后复核。"""
        benchmark_code = "000300.SH"
        self._benchmark_unresolved = []
        self._benchmark_error = ""

        try:
            self.status.emit("检查基准指数 000300.SH 数据...")
            end_date = latest_trade_date or datetime.now().strftime("%Y%m%d")
            end_dt = datetime.strptime(end_date[:8], "%Y%m%d")
            start_date = (end_dt - timedelta(days=365 * 20)).strftime("%Y%m%d")
            plan_expected_dates = ()

            # 旧的测试替身/第三方 manager 可能还没有完整度接口。
            # 对真实 DuckDBManager 必须走下面的精确交易日规划。
            if not hasattr(mgr, "get_existing_date_completeness"):
                stocks_db = self._run_lockable(
                    lambda: mgr.get_available_stocks(period="1d"),
                    mgr, benchmark_code, "1d", "检查基准元数据",
                )
                try:
                    mgr.close_metadata_connection()
                except Exception:
                    pass
                if benchmark_code in stocks_db:
                    self.log.emit("[基线] 000300.SH 日线数据已存在（兼容检查）")
                    return 0
                download_specs = [(start_date, end_date, False)]
            else:
                plan = self._run_lockable(
                    lambda: build_incremental_plan(
                        mgr,
                        benchmark_code,
                        "1d",
                        start_date,
                        end_date,
                        required_columns=RAW_COMPLETENESS_COLUMNS,
                    ),
                    mgr, benchmark_code, "1d", "扫描基准增量缺口",
                )
                plan_expected_dates = plan.expected_dates
                self._benchmark_unresolved = list(plan.unresolved_dates)
                download_specs = self._plan_download_specs(plan, "1d")
                if plan.partial_dates:
                    self.log.emit(
                        f"[基线] 发现 {len(plan.partial_dates)} 个不完整交易日，将重新请求"
                    )
                if plan.ignored_open_dates:
                    self.log.emit("[基线] 当日尚未收盘，暂不纳入缺口复核")
                if not download_specs:
                    self.log.emit("[基线] 000300.SH 日线数据已是最新")
                    return 0

            try:
                mgr.close_stock_connection(benchmark_code, skip_checkpoint=True)
            except Exception:
                pass

            records = 0
            for range_start, range_end, overwrite_range in download_specs:
                if self._stop_flag:
                    raise _AbortImport("任务已停止")
                self.log.emit(
                    f"[基线] 通过 Tushare 增量下载 {range_start} ~ {range_end}"
                )
                df = importer.download_index_daily(
                    benchmark_code, range_start, range_end,
                )
                df = self._normalize_benchmark_dataframe(df)
                if df is None or df.empty:
                    self.log.emit(
                        f"[警告] 000300.SH {range_start} ~ {range_end} 返回为空"
                    )
                    continue
                if overwrite_range:
                    range_start8 = normalize_date8(range_start)
                    range_end8 = normalize_date8(range_end)
                    validate_overwrite_frame(
                        df,
                        "1d",
                        [
                            date8 for date8 in plan_expected_dates
                            if range_start8 <= date8 <= range_end8
                        ],
                    )
                saved = self._run_lockable(
                    lambda frame=df: mgr.save_kline_data(
                        frame,
                        benchmark_code,
                        "1d",
                        "none",
                        skip_metadata=True,
                        overwrite=overwrite_range,
                        merge_missing=not overwrite_range,
                        **(
                            {"overwrite_trade_dates": True}
                            if overwrite_range else {}
                        ),
                    ),
                    mgr, benchmark_code, "1d", "写入基准数据",
                )
                records += int(saved or 0)
                try:
                    mgr.close_stock_connection(benchmark_code, skip_checkpoint=True)
                except Exception:
                    pass

            if hasattr(mgr, "get_existing_date_completeness"):
                post_plan = self._run_lockable(
                    lambda: build_incremental_plan(
                        mgr,
                        benchmark_code,
                        "1d",
                        start_date,
                        end_date,
                        required_columns=RAW_COMPLETENESS_COLUMNS,
                    ),
                    mgr, benchmark_code, "1d", "复核基准数据",
                )
                self._benchmark_unresolved = list(post_plan.unresolved_dates)
                if self._benchmark_unresolved:
                    self.log.emit(
                        f"[基线][待核验] 仍有 {len(self._benchmark_unresolved)} 个交易日"
                        "未完整（数据源空返或日历差异）"
                    )

            if records > 0:
                self.log.emit(f"[基线] 已写入 000300.SH 日线 {records} 条")
            return records
        except (_SkipLockedTask, _AbortImport):
            raise
        except Exception as e:
            self._benchmark_error = str(e)
            self.log.emit(f"[警告] 检查/下载 000300.SH 基线数据失败: {e}")
            return 0
        finally:
            try:
                mgr.close_stock_connection(benchmark_code, skip_checkpoint=True)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 主逻辑
    # ------------------------------------------------------------------

    @staticmethod
    def _new_result_delta() -> Dict[str, Any]:
        return {
            "success": 0, "up_to_date": 0, "failed": 0, "no_data": 0,
            "partial": 0, "skipped": 0, "total_records": 0,
            "adjustment_updated": 0, "adjustment_failed": 0,
            "adjustment_errors": [], "unresolved": [], "lock_skipped": [], "errors": [],
        }

    def _prepare_batch_daily_cache(self, importer, latest_trade_date):
        """一次性拉取最新交易日全市场股票日线/因子，供逐股快速增量使用。"""
        self._batch_latest_date = None
        self._batch_daily_map = {}
        self._batch_factor_latest = {}
        self._batch_factor_prev = {}
        try:
            import pandas as pd

            if not latest_trade_date or not hasattr(importer, "_call"):
                return
            if not any(str(p.get("period")) == "1d" for p in (self.periods or [])):
                return
            latest8 = normalize_date8(latest_trade_date)
            df_all = importer._call("daily", trade_date=latest8)
            if df_all is None or df_all.empty or "ts_code" not in df_all.columns:
                return
            df_all = TushareImporter._normalize_daily(df_all, amount_scale=1000)
            if df_all is None or df_all.empty or "ts_code" not in df_all.columns:
                return
            daily_map = {}
            for code, group in df_all.groupby("ts_code", sort=False):
                daily_map[str(code)] = group.drop(columns=["ts_code"], errors="ignore").reset_index(drop=True)
            if not daily_map:
                return
            df_latest = importer._call("adj_factor", trade_date=latest8)
            df_prev = None
            # 上一交易日因子单独批量请求，用于确认今日是否发生除权除息。
            from khQTTools import get_trade_days_set
            probe_start = (
                datetime.strptime(latest8, "%Y%m%d") - timedelta(days=35)
            ).strftime("%Y%m%d")
            days = sorted(
                normalize_date8(d) for d in (get_trade_days_set(probe_start, latest8) or ())
                if normalize_date8(d) < latest8
            )
            if days:
                df_prev = importer._call("adj_factor", trade_date=days[-1])
            factor_latest = {}
            factor_prev = {}
            if df_latest is not None and not df_latest.empty and "ts_code" in df_latest.columns:
                for _, row in df_latest.iterrows():
                    code = str(row.get("ts_code") or "")
                    try:
                        factor_latest[code] = float(row.get("adj_factor"))
                    except Exception:
                        pass
            if df_prev is not None and not df_prev.empty and "ts_code" in df_prev.columns:
                for _, row in df_prev.iterrows():
                    code = str(row.get("ts_code") or "")
                    try:
                        factor_prev[code] = float(row.get("adj_factor"))
                    except Exception:
                        pass
            self._batch_daily_map = daily_map
            self._batch_factor_latest = factor_latest
            self._batch_factor_prev = factor_prev
            self._batch_latest_date = latest8
            self.log.emit(
                f"[批量] 已预取 {latest8} 全市场日线 {len(daily_map)} 只，"
                f"因子 {len(factor_latest)} 只；股票日线走批量快速通道"
            )
        except Exception as e:
            self._batch_latest_date = None
            self._batch_daily_map = {}
            self._batch_factor_latest = {}
            self._batch_factor_prev = {}
            self.log.emit(f"[提示] 批量日线预取不可用，回退逐股下载：{e}")

    def _back_adjusted_from_previous(self, mgr, stock_code, period, pre_date, new_raw):
        """因子未变时用上一有效行的 back/raw 比例算新行后复权，保持历史基准一致。"""
        import pandas as pd
        date_text = f"{str(pre_date)[:4]}-{str(pre_date)[4:6]}-{str(pre_date)[6:8]}"
        prev = self._run_lockable(
            lambda: mgr.get_kline_data(
                stock_code,
                period,
                start_time=date_text + " 00:00:00",
                end_time=date_text + " 23:59:59",
                fields=[
                    "time", "open", "high", "low", "close",
                    "open_back", "high_back", "low_back", "close_back",
                ],
            ),
            mgr, stock_code, period, "读取上一有效行后复权比例",
        )
        if prev is None or prev.empty:
            raise RuntimeError(f"{stock_code} {period} 缺少上一有效行，无法保持后复权基准")
        prev = prev.sort_values("time").reset_index(drop=True)
        last = None
        for idx in range(len(prev) - 1, -1, -1):
            row = prev.iloc[idx]
            try:
                if float(row.get("close_back")) > 0 and float(row.get("close")) > 0:
                    last = row
                    break
            except Exception:
                continue
        if last is None:
            raise RuntimeError(f"{stock_code} {period} 上一有效行后复权列为空")
        out = pd.DataFrame({"time": new_raw["time"].values})
        for field in ("open", "high", "low", "close"):
            raw_prev = float(last.get(field))
            back_prev = float(last.get(f"{field}_back"))
            if raw_prev <= 0 or back_prev <= 0:
                raise RuntimeError(f"{stock_code} {period} 上一有效行 {field} 比例无效")
            ratio = back_prev / raw_prev
            out[f"{field}_back"] = (
                pd.to_numeric(new_raw[field], errors="coerce") * ratio
            ).round(3)
        return out

    def _process_one_period(self, importer, mgr, stock_code, period_info,
                            latest_trade_date, slot, total, factor_cache):
        """处理一只股票的一个周期任务（线程内运行；只操作该股票自己的库与本地 delta）。"""
        results = self._new_result_delta()
        imported_totals: Dict[tuple, int] = {}
        if self._stop_flag:
            return results, imported_totals
        period     = period_info["period"]
        start_date = period_info["start_date"]
        end_date   = period_info.get("end_date", "")
        do_none    = period_info.get("adj_none",  True)
        do_front   = period_info.get("adj_front", period_info.get("adj", False))
        do_back    = period_info.get("adj_back",  False)
        if is_convertible_bond_code(stock_code) and (do_front or do_back):
            self.log.emit(
                f"[提示] {stock_code} 可转债仅支持不复权日线，自动取消前/后复权扫描"
            )
            do_front = False
            do_back = False
        # 前复权以最新因子为基准，任何价格时间轴变化都可能影响整段。
        # Tushare 后复权使用接口返回的全证券历史最早因子作为固定基准，
        # 本地向前扩展不会改变旧行口径，只需失效实际变化的输入行。
        selected_full_history_invalidation = (
            FRONT_ADJUSTMENT_COLUMNS if (do_front or do_back) else ()
        )

        # 日线 end_date：若用户指定日期超过最新交易日（如填了未来日期）则截断，否则保留用户设定
        if period == "1d" and latest_trade_date and end_date > latest_trade_date:
            end_date = latest_trade_date

        try:
            # 先只以 raw OHLC 生成行情缺口。复权列单独规划，
            # 不能因子失败就让已下载的 raw 行情无法落库。
            raw_plan = None
            adjustment_plan = None
            if self.force_overwrite:
                plan_expected_dates, ignored_open = expected_trade_dates(
                    start_date, end_date,
                )
                download_specs = (
                    [(*full_range(period, start_date, end_date), True)]
                    if plan_expected_dates else []
                )
                if ignored_open:
                    self.log.emit(
                        f"[{slot}/{total}] [扫描] {stock_code} {period} "
                        "尚未收盘/未来交易日不执行强制覆写"
                    )
            else:
                raw_plan = self._run_lockable(
                    lambda: self._get_incremental_plan(
                        mgr,
                        stock_code,
                        period,
                        start_date,
                        end_date,
                        required_columns=RAW_COMPLETENESS_COLUMNS,
                    ),
                    mgr, stock_code, period, "扫描增量缺口",
                )
                if self._stop_flag:
                    raise _AbortImport("任务已停止")
                download_specs = self._plan_download_specs(raw_plan, period)
                plan_expected_dates = raw_plan.expected_dates
                legacy_dates = tuple(getattr(raw_plan, "legacy_label_dates", ()) or ())
                if legacy_dates:
                    self.log.emit(
                        f"[{slot}/{total}] [提示] {stock_code} {period} 有 "
                        f"{len(legacy_dates)} 个交易日是按开始时间标注的旧分钟数据"
                        f"（{legacy_dates[0]} ~ {legacy_dates[-1]}），本次不重新下载；"
                        "如需统一为收盘时刻标注，请勾选「强制覆写已有数据」重新下载这段时间"
                    )
                if do_front or do_back:
                    # 当日 raw 已有缺口时，复权列必然需要刷新；不要再为同一只
                    # 股票执行第二次全历史覆盖扫描。只有 raw 完整时才单独检查复权列。
                    if not download_specs:
                        adjustment_plan = self._run_lockable(
                            lambda: self._get_incremental_plan(
                                mgr,
                                stock_code,
                                period,
                                start_date,
                                end_date,
                                required_columns=required_price_columns(
                                    front=do_front,
                                    back=do_back,
                                ),
                            ),
                            mgr, stock_code, period, "扫描复权列缺口",
                        )
                if self._stop_flag:
                    raise _AbortImport("任务已停止")
                adjustment_needed = bool(
                    adjustment_plan and adjustment_plan.needs_download
                )
                if not download_specs and not adjustment_needed:
                    results["up_to_date"] += 1
                    return results, imported_totals
                partial_dates = set(raw_plan.partial_dates)
                if adjustment_plan:
                    partial_dates.update(adjustment_plan.partial_dates)
                if partial_dates:
                    preview = "、".join(sorted(partial_dates)[:5])
                    suffix = "..." if len(partial_dates) > 5 else ""
                    self.log.emit(
                        f"[{slot}/{total}] [扫描] {stock_code} {period} "
                        f"发现 {len(partial_dates)} 个不完整交易日：{preview}{suffix}"
                    )
                if len(download_specs) > 1:
                    self.log.emit(
                        f"[{slot}/{total}] [扫描] {stock_code} {period} "
                        f"raw 行情有 {len(download_specs)} 段缺口"
                    )

            adjustment_needed = bool(
                (do_front or do_back)
                and (
                    download_specs
                    or (adjustment_plan and adjustment_plan.needs_download)
                )
            )
            # 正常“只新增最新交易日”的更新：先探测最近因子是否变化。
            # 若累计因子未变，只重算新增行的前/后复权，不再每只股票都下载
            # 全历史 adj_factor、再重写整段历史复权列。
            incremental_adjust_ctx = None
            batch_raw_ok = False
            batch_latest = str(getattr(self, "_batch_latest_date", "") or "")
            batch_daily_map = getattr(self, "_batch_daily_map", {}) or {}
            batch_factor_latest = getattr(self, "_batch_factor_latest", {}) or {}
            batch_factor_prev = getattr(self, "_batch_factor_prev", {}) or {}
            if (
                period == "1d"
                and download_specs
                and len(download_specs) == 1
                and not download_specs[0][2]
                and batch_latest
                and stock_code in batch_daily_map
                and normalize_date8(download_specs[0][0]) == batch_latest
                and normalize_date8(download_specs[0][1]) == batch_latest
            ):
                if do_front or do_back:
                    fl = batch_factor_latest.get(stock_code)
                    fp = batch_factor_prev.get(stock_code)
                    if fl is not None and fp is not None and abs(float(fl) - float(fp)) < 1e-12:
                        batch_raw_ok = True
                else:
                    batch_raw_ok = True
            if (
                adjustment_needed
                and not self.force_overwrite
                and download_specs
                and (do_front or do_back)
            ):
                try:
                    pre_range = mgr.get_kline_data_range(stock_code, period)
                    pre_last = pre_range[1] if pre_range else None
                    pre_date = None
                    if pre_last is not None:
                        pre_date = (
                            pre_last.strftime("%Y%m%d")
                            if hasattr(pre_last, "strftime")
                            else normalize_date8(str(pre_last)[:10])
                        )
                    if batch_raw_ok and pre_date:
                        # 批量通道：已用交易日全市场接口确认今日因子未变化。
                        incremental_adjust_ctx = {
                            "batch_use": True,
                            "pre_date": pre_date,
                        }
                    elif batch_raw_ok and (do_front or do_back):
                        # 首日无历史行，不强行推断后复权，走逐股兜底。
                        batch_raw_ok = False
                    elif pre_date and all(
                        normalize_date8(item[0]) > pre_date for item in download_specs
                    ):
                        probe_start = (
                            datetime.strptime(pre_date, "%Y%m%d") - timedelta(days=15)
                        ).strftime("%Y%m%d")
                        cache_key = (stock_code, "recent_adj", pre_date, end_date)
                        recent = factor_cache.get(cache_key) if factor_cache is not None else None
                        if recent is None:
                            recent = importer.download_adj_factor(
                                stock_code, start_date=probe_start, end_date=end_date
                            )
                            if factor_cache is not None and recent is not None and not recent.empty:
                                factor_cache[cache_key] = recent
                        if recent is not None and not recent.empty:
                            old_part = recent[recent["trade_date"] <= pre_date].sort_values("trade_date")
                            new_part = recent[recent["trade_date"] > pre_date].sort_values("trade_date")
                            if not old_part.empty and not new_part.empty:
                                old_factor = float(old_part["adj_factor"].iloc[-1])
                                new_factors = [
                                    float(x) for x in new_part["adj_factor"].dropna().tolist()
                                ]
                                if new_factors and all(
                                    abs(v - old_factor) < 1e-12 for v in new_factors
                                ):
                                    incremental_adjust_ctx = {
                                        "factors": recent,
                                        "pre_date": pre_date,
                                    }
                except Exception:
                    incremental_adjust_ctx = None
            if self._stop_flag:
                raise _AbortImport("任务已停止")

            try:
                mgr.close_stock_connection(stock_code, skip_checkpoint=True)
            except Exception:
                pass

            self.status.emit(f"[{slot}/{total}] {stock_code} [{period}]...")
            if period == "1d" and download_specs:
                # 仅在确实要写入时才做旧日线时间迁移；扫描阶段不再每只股票
                # 开写事务、提交空事务并争抢 DuckDB 写锁。
                try:
                    mgr.normalize_daily_timestamps(stock_code)
                except Exception:
                    pass
            adj_parts = [x for x, f in [("前复权", do_front), ("后复权", do_back)] if f]
            adj_note  = f"（含{'/'.join(adj_parts)}）" if adj_parts else ""
            total_saved = 0
            empty_ranges = 0
            new_raw_frames = []
            for r_start, r_end, overwrite_range in download_specs:
                if self._stop_flag:
                    raise _AbortImport("任务已停止")
                if batch_raw_ok:
                    cached = batch_daily_map.get(stock_code)
                    df_batch = cached.copy() if cached is not None else None
                else:
                    df_batch = self._download_raw_frame(
                        importer, stock_code, period, r_start, r_end,
                    )
                if df_batch is None or df_batch.empty:
                    saved = 0
                else:
                    short_day_evidence = {}
                    if overwrite_range:
                        range_start8 = normalize_date8(r_start)
                        range_end8 = normalize_date8(r_end)
                        # 分钟帧缺根时用同区间日线成交量核对停牌，停牌日不再
                        # 让 --force 整日覆写被拒绝。
                        short_day_evidence = validate_overwrite_frame_with_daily_evidence(
                            df_batch,
                            period,
                            [
                                date8 for date8 in plan_expected_dates
                                if range_start8 <= date8 <= range_end8
                            ],
                            fetch_daily=(
                                lambda s=r_start, e=r_end: self._download_raw_frame(
                                    importer, stock_code, "1d", s, e,
                                )
                            ),
                        )
                    # 重试仅重复写库，不重复消耗 Tushare API 请求。
                    saved = self._run_lockable(
                        lambda frame=df_batch: mgr.save_kline_data(
                            df=frame,
                            stock_code=stock_code,
                            period=period,
                            dividend_type="none",
                            skip_metadata=True,
                            overwrite=overwrite_range,
                            merge_missing=not overwrite_range,
                            invalidate_adjustment_columns=ADJUSTMENT_COLUMNS,
                            invalidate_adjustment_columns_full_history=(
                                ()
                                if incremental_adjust_ctx is not None
                                else selected_full_history_invalidation
                            ),
                            **(
                                {"overwrite_trade_dates": True}
                                if overwrite_range else {}
                            ),
                            **(
                                {"verified_short_trade_dates": short_day_evidence}
                                if short_day_evidence else {}
                            ),
                        ),
                        mgr, stock_code, period, "写入行情数据",
                    )
                saved = int(saved or 0)
                if (
                    incremental_adjust_ctx is not None
                    and df_batch is not None
                    and not df_batch.empty
                ):
                    new_raw_frames.append(df_batch.copy())
                if saved > 0:
                    total_saved += saved
                    key = (stock_code, period)
                    imported_totals[key] = imported_totals.get(key, 0) + saved
                else:
                    empty_ranges += 1
                try:
                    mgr.close_stock_connection(stock_code, skip_checkpoint=True)
                except Exception:
                    pass

            # raw 先落库。之后再基于本地 raw 刷新复权列。
            # 前复权的基准因子可随新除权日改变，因此一旦需要
            # 刷新就重算用户所选整段，避免库内混用两套基准。
            adjustment_updated = 0
            adjustment_error = ""
            if adjustment_needed and incremental_adjust_ctx is not None:
                try:
                    import pandas as _pd

                    if not new_raw_frames:
                        raise RuntimeError("没有可计算的新增 raw 数据")
                    new_raw = _pd.concat(new_raw_frames, ignore_index=True)
                    recent = incremental_adjust_ctx.get("factors")
                    batch_use = bool(incremental_adjust_ctx.get("batch_use"))
                    df_f = None
                    df_b = None
                    if do_front:
                        if batch_use:
                            df_f = _pd.DataFrame({"time": new_raw["time"].values})
                            for field in ("open", "high", "low", "close"):
                                df_f[f"{field}_front"] = _pd.to_numeric(
                                    new_raw[field], errors="coerce"
                                ).round(3)
                        else:
                            df_f = TushareImporter._apply_adj(new_raw, recent, mode="qfq")
                    if do_back:
                        # 后复权基准不是最近窗口的最早因子，必须沿用历史 back/raw 比例。
                        df_b = self._back_adjusted_from_previous(
                            mgr, stock_code, period,
                            incremental_adjust_ctx["pre_date"], new_raw,
                        )
                    result = new_raw[["time"]].copy()
                    cols = []
                    for adjusted, suffix, enabled in (
                        (df_f, "front", do_front),
                        (df_b, "back", do_back),
                    ):
                        if not enabled or adjusted is None:
                            continue
                        for field in RAW_PRICE_COLUMNS:
                            column = f"{field}_{suffix}"
                            result[column] = adjusted[column].values
                            cols.append(column)
                    if cols:
                        updated = self._run_lockable(
                            lambda: mgr.update_kline_columns(result, stock_code, period, cols),
                            mgr, stock_code, period, "更新新增行复权列",
                        )
                        adjustment_updated += int(updated or 0)
                        results["adjustment_updated"] += int(updated or 0)
                    adjustment_needed = False
                except (_SkipLockedTask, _AbortImport):
                    raise
                except Exception as exc:
                    self.log.emit(
                        f"[提示] {stock_code} {period} 增量补复权失败，回退全历史刷新：{exc}"
                    )
                    adjustment_needed = True
            if adjustment_needed:
                try:
                    adjustment_updated = self._refresh_adjustment_columns(
                        importer,
                        mgr,
                        stock_code,
                        period,
                        start_date,
                        end_date,
                        do_front=do_front,
                        do_back=do_back,
                        factor_cache=factor_cache,
                    )
                    results["adjustment_updated"] += int(adjustment_updated or 0)
                except (_SkipLockedTask, _AbortImport):
                    raise
                except Exception as exc:
                    adjustment_error = str(exc)
                    results["adjustment_failed"] += 1
                    results["adjustment_errors"].append(
                        f"{stock_code} {period}: {adjustment_error}"
                    )
                    self.log.emit(
                        f"[{slot}/{total}] [复权待补] {stock_code} {period}: "
                        f"{adjustment_error}；raw 行情已保留，"
                        "受 raw 影响的复权列已在同一事务标记待补"
                    )

            # 导入结束后用同一套交易日/根数规则复核。
            can_verify = any(
                hasattr(mgr, method_name)
                for method_name in (
                    "get_existing_date_completeness",
                    "get_existing_date_counts",
                    "get_existing_dates_batch",
                )
            )
            raw_unresolved = []
            adjustment_unresolved = []
            if can_verify:
                verify_start, verify_end = start_date, end_date
                if download_specs:
                    try:
                        verify_start = min(item[0] for item in download_specs)
                        verify_end = max(item[1] for item in download_specs)
                    except Exception:
                        verify_start, verify_end = start_date, end_date
                # 全历史复权刷新才需要全范围复核；正常新增一天只复核新增区间，
                # 并把 raw/复权检查合并为一次只读扫描。
                if (
                    (do_front or do_back)
                    and adjustment_updated > 0
                    and incremental_adjust_ctx is None
                ):
                    verify_start, verify_end = start_date, end_date
                combined_columns = list(dict.fromkeys(
                    list(RAW_COMPLETENESS_COLUMNS)
                    + list(required_price_columns(front=do_front, back=do_back))
                ))
                post_plan = self._run_lockable(
                    lambda: self._get_incremental_plan(
                        mgr,
                        stock_code,
                        period,
                        verify_start,
                        verify_end,
                        required_columns=combined_columns,
                    ),
                    mgr, stock_code, period, "复核导入结果",
                )
                if post_plan is not None:
                    raw_unresolved = list(post_plan.unresolved_dates)
            if raw_unresolved or adjustment_unresolved:
                unresolved_entry = {
                    "stock": stock_code,
                    "period": period,
                    "raw_dates": raw_unresolved,
                    "adjustment_dates": adjustment_unresolved,
                }
                results["unresolved"].append(unresolved_entry)
                self.log.emit(
                    f"[{slot}/{total}] [待核验] {stock_code} {period}: "
                    f"raw {len(raw_unresolved)} 日，复权 {len(adjustment_unresolved)} 日"
                )

            results["total_records"] += total_saved
            has_progress = bool(total_saved > 0 or adjustment_updated > 0)
            has_unresolved = bool(raw_unresolved or adjustment_unresolved)
            task_partial = bool(empty_ranges or has_unresolved or adjustment_error)
            if empty_ranges:
                results["no_data"] += int(empty_ranges)
                results["errors"].append(
                    f"{stock_code} {period}: {empty_ranges} 个请求区间返回空数据"
                )

            if has_progress:
                results["success"] += 1
                if task_partial:
                    results["partial"] += 1
                    if empty_ranges:
                        results["failed"] += 1
                    self.log.emit(
                        f"[{slot}/{total}] [部分完成] {stock_code} {period}: "
                        f"raw 写入 {total_saved} 条，复权更新 {adjustment_updated} 条{adj_note}"
                    )
                else:
                    self.log.emit(
                        f"[{slot}/{total}] [OK] {stock_code} {period}: "
                        f"raw 写入 {total_saved} 条，复权更新 {adjustment_updated} 条{adj_note}"
                    )
            elif adjustment_error or empty_ranges or (download_specs and raw_unresolved):
                results["failed"] += 1
                results["partial"] += 1
                message = (
                    f"{stock_code} {period} 导入后仍未完整"
                    + (f"：{adjustment_error}" if adjustment_error else "")
                )
                results["errors"].append(message)
                self.log.emit(f"[{slot}/{total}] [未完成] {message}")
            elif has_unresolved:
                results["partial"] += 1
            else:
                # 理论上只会在并发任务已经补齐时到达这里。
                results["up_to_date"] += 1
        except _SkipLockedTask as skipped:
            results["skipped"] += 1
            results["lock_skipped"].append(skipped.info)
            self.log.emit(
                f"[{slot}/{total}] [跳过] {stock_code} {period} 因数据库文件被占用"
            )
        except _AbortImport:
            self._stop_flag = True
            self.log.emit("用户已停止")
        except Exception as e:
            results["failed"] += 1
            results["errors"].append(f"{stock_code} {period}: {e}")
            self.log.emit(f"[{slot}/{total}] [错误] {stock_code} {period}: {e}")
            logger.debug(traceback.format_exc())
        finally:
            try:
                mgr.close_stock_connection(stock_code, skip_checkpoint=True)
            except Exception:
                pass
        return results, imported_totals

    def run(self):
        results: Dict[str, Any] = {
            "total": 0,
            "completed": 0,
            "success": 0,
            "up_to_date": 0,
            "failed": 0,
            "no_data": 0,
            "partial": 0,
            "skipped": 0,
            "total_records": 0,
            "adjustment_updated": 0,
            "adjustment_failed": 0,
            "adjustment_errors": [],
            "unresolved": [],
            "benchmark_unresolved": [],
            "benchmark_error": "",
            "lock_skipped": [],
            "errors": [],
            "cancelled": False,
            "metadata_updated": 0,
            "metadata_refresh_skipped": False,
        }
        self.last_results = results
        limiter = _PerInterfaceRateLimiter(self.rate_limit_rpm)
        importer = self._make_importer(limiter)

        # 验证连接
        self.status.emit("正在验证 token...")
        ok, msg = importer.test_connection()
        if not ok:
            self.log.emit(f"[错误] {msg}")
            results["failed"] = 1
            results["errors"].append(msg)
            self.finished.emit(False, f"token 验证失败: {msg}")
            return

        self.log.emit(f"[OK] {msg}")

        # 使用传入的 manager，避免"Database is already open"锁冲突
        mgr = self.manager
        imported_totals: Dict[tuple, int] = {}
        short_lock_enabled = False
        try:
            if hasattr(mgr, "enable_short_lock_write"):
                mgr.enable_short_lock_write()
                short_lock_enabled = True
                self.log.emit("[数据库] 已启用短锁写入，元数据将在任务结束后统一刷新")
        except Exception as e:
            self.log.emit(f"[警告] 启用短锁写入失败，将继续执行: {e}")

        # 预查最新交易日（供日线使用，避免传未来日期）
        self.status.emit("查询最新交易日...")
        try:
            latest_trade_date = importer.get_latest_trade_date()
            self.log.emit(f"最新交易日: {latest_trade_date}")
        except Exception as e:
            latest_trade_date = None
            self.log.emit(f"[警告] 获取最新交易日失败: {e}，将使用设定的 end_date")

        # 日线全市场更新优先用 trade_date 批量接口预取，随后逐股写本地库；
        # 批量接口失败自动回退逐股，不影响原有路径。
        self._prepare_batch_daily_cache(importer, latest_trade_date)

        try:
            benchmark_saved = self._ensure_benchmark_data(importer, mgr, latest_trade_date)
            if benchmark_saved > 0:
                imported_totals[("000300.SH", "1d")] = benchmark_saved
            results["benchmark_unresolved"] = list(self._benchmark_unresolved)
            results["benchmark_error"] = self._benchmark_error
        except _SkipLockedTask as skipped:
            info = dict(skipped.info)
            info["scope"] = "benchmark"
            results["lock_skipped"].append(info)
            self.log.emit("[基线] 000300.SH 因数据库占用暂未补充，不影响后续股票任务")
        except _AbortImport:
            results["cancelled"] = True

        # ===== 并发调度：不同股票分给多个线程同时下载/解析/写各自独立的 DuckDB =====
        # 同一只股票的多个周期仍由同一个 worker 顺序处理（该股票库只有一个连接锁）；
        # 每个工作线程用自己独立的 TushareImporter/requests.Session，避免共享 HTTP 会话。
        work_items = []
        slot_counter = 0
        for stock_code in self.stock_list:
            entries = []
            for period_info in self.periods:
                slot_counter += 1
                entries.append((slot_counter, period_info))
            if entries:
                work_items.append((stock_code, entries))
        total = slot_counter
        results["total"] = total
        self.progress.emit(0, total, 0, 0)
        worker_count = max(1, min(int(getattr(self, "num_workers", 1) or 1), len(work_items) or 1))
        self.log.emit(
            f"[并发] 工作线程 {worker_count} 个，接口限速 {getattr(self, 'rate_limit_rpm', 450)} 次/分/接口；"
            f"共 {total} 个任务（按股票分组，同股多周期顺序执行）"
        )
        self.status.emit(f"开始下载，共 {total} 个任务（{worker_count} 线程并发）...")

        state_lock = Lock()
        progress_state = {"completed": 0}

        def _merge_delta(delta, imported):
            with state_lock:
                for key, value in delta.items():
                    if isinstance(value, list):
                        results[key].extend(value)
                    else:
                        results[key] += value
                for key, value in imported.items():
                    imported_totals[key] = imported_totals.get(key, 0) + value
                progress_state["completed"] += 1
                completed_now = progress_state["completed"]
                results["completed"] = completed_now
                total_req, recent_req = limiter.stats()
            self.progress.emit(completed_now, total, total_req, recent_req)

        def _run_stock_worker(worker_importer, q):
            if worker_importer is None:
                # 在工作线程内部创建，thread-local 才是本线程专属的 importer/session。
                worker_importer = self._get_thread_importer(limiter)
            while not self._stop_flag:
                try:
                    stock_code, entries = q.get_nowait()
                except queue.Empty:
                    break
                factor_cache = {}
                for slot, period_info in entries:
                    if self._stop_flag:
                        break
                    delta, imported = self._process_one_period(
                        worker_importer, mgr, stock_code, period_info,
                        latest_trade_date, slot, total, factor_cache,
                    )
                    _merge_delta(delta, imported)

        q = queue.Queue()
        for item in work_items:
            q.put(item)
        if worker_count <= 1 or len(work_items) <= 1:
            # 单线程时在主线程直接跑，保持原有调用栈/测试替身兼容
            _run_stock_worker(importer, q)
        else:
            worker_threads = []
            for i in range(worker_count):
                t = threading.Thread(
                    target=_run_stock_worker, args=(None, q),
                    name=f"khTushareWorker-{i + 1}", daemon=True,
                )
                worker_threads.append(t)
                t.start()
            for t in worker_threads:
                t.join()
        results["completed"] = progress_state["completed"]

        # 数据已经写入各股票库；在收尾阶段短暂刷新 metadata.db。
        if imported_totals:
            metadata_records = [
                (stock, period, records)
                for (stock, period), records in imported_totals.items()
            ]
            try:
                results["metadata_updated"] = int(self._run_lockable(
                    lambda: mgr.batch_update_metadata(metadata_records),
                    mgr, "metadata", "", "刷新元数据",
                    allow_when_stopped=True,
                ) or 0)
                self.log.emit(
                    f"[元数据] 刷新完成: {results['metadata_updated']}/{len(metadata_records)}"
                )
            except _SkipLockedTask as skipped:
                info = dict(skipped.info)
                info["scope"] = "metadata"
                results["lock_skipped"].append(info)
                results["metadata_refresh_skipped"] = True
                self.log.emit("[警告] 数据已写入，但 metadata.db 被占用；可稍后扫描修复元数据")
            except _AbortImport:
                results["cancelled"] = True
            except Exception as e:
                results["metadata_refresh_skipped"] = True
                results["errors"].append(f"元数据刷新失败: {e}")
                self.log.emit(f"[警告] 数据已写入，但元数据刷新失败: {e}")

        try:
            mgr.close_metadata_connection()
        except Exception:
            pass
        if short_lock_enabled:
            try:
                mgr.disable_short_lock_write()
            except Exception:
                pass

        results["cancelled"] = bool(self._stop_flag or results["cancelled"])
        summary_parts = [
            f"完成 {results['completed']}/{results['total']} 个任务",
            f"成功 {results['success']} 个",
            f"已是最新 {results['up_to_date']} 个",
            f"写入 {results['total_records']} 条",
        ]
        if results["failed"]:
            summary_parts.append(f"失败 {results['failed']} 个")
        if results["skipped"]:
            summary_parts.append(f"占用跳过 {results['skipped']} 个")
        if len(results["lock_skipped"]) > results["skipped"]:
            summary_parts.append(f"其他占用 {len(results['lock_skipped']) - results['skipped']} 项")
        if results["partial"]:
            summary_parts.append(f"部分完成 {results['partial']} 个")
        if results["adjustment_updated"]:
            summary_parts.append(f"复权刷新 {results['adjustment_updated']} 条")
        if results["adjustment_failed"]:
            summary_parts.append(f"复权待补 {results['adjustment_failed']} 个")
        if results["unresolved"]:
            unresolved_days = sum(
                len(set(item.get("raw_dates", ())) | set(item.get("adjustment_dates", ())))
                for item in results["unresolved"]
            )
            summary_parts.append(
                f"导入后待核验 {len(results['unresolved'])} 个任务/"
                f"{unresolved_days} 个交易日"
            )
        if results["benchmark_unresolved"]:
            summary_parts.append(
                f"基准待核验 {len(results['benchmark_unresolved'])} 个交易日"
            )
        if results["benchmark_error"]:
            summary_parts.append("基准检查失败")
        if results["metadata_refresh_skipped"]:
            summary_parts.append("元数据待刷新")
        if results["cancelled"]:
            summary_parts.append("任务已停止")
        summary = "，".join(summary_parts)
        self.status.emit(summary)
        ok = not (
            results["failed"]
            or results["adjustment_failed"]
            or results["unresolved"]
            or results["benchmark_unresolved"]
            or results["benchmark_error"]
            or results["lock_skipped"]
            or results["metadata_refresh_skipped"]
            or results["cancelled"]
        )
        self.finished.emit(ok, summary)

    # ------------------------------------------------------------------
    # 内部：raw 先落库，复权列再独立刷新
    # ------------------------------------------------------------------

    def _download_raw_frame(
        self,
        importer: TushareImporter,
        stock_code: str,
        period: str,
        start_date: str,
        end_date: str,
    ):
        """仅下载原始行情，不请求复权因子。"""

        freq = self._TS_FREQ_MAP.get(period, "D")
        is_index = is_tushare_index_code(stock_code)
        if period == "1d" and is_index:
            return importer.download_index_daily(stock_code, start_date, end_date)
        if period == "1d":
            return importer.download_daily(
                stock_code, start_date, end_date, adj="none",
            )
        if is_index:
            raise RuntimeError(
                f"{stock_code} 是指数；Tushare 当前仅支持指数日线，"
                "不能按股票分钟接口下载"
            )
        return importer.download_minutes(
            stock_code, freq, start_date, end_date,
        )

    def _refresh_adjustment_columns(
        self,
        importer: TushareImporter,
        mgr: DuckDBManager,
        stock_code: str,
        period: str,
        start_date: str,
        end_date: str,
        *,
        do_front: bool,
        do_back: bool,
        factor_cache: Dict[str, Any] | None = None,
    ) -> int:
        """从库内全部 raw 历史重算所选复权列，其它字段不变。

        ``start_date``/``end_date`` 仅表示触发本次导入的用户区间。前复权
        以最新因子为基准，真正刷新时必须覆盖该证券/周期已存的完整时间轴，
        否则区间外旧行会继续使用上一套基准。
        """

        if not (do_front or do_back):
            return 0

        df_raw = self._run_lockable(
            lambda: mgr.get_kline_data(
                stock_code,
                period,
                fields=list(RAW_PRICE_COLUMNS),
            ),
            mgr, stock_code, period, "读取本地 raw 行情",
        )
        try:
            # 下一步可能需要网络请求因子；不在等网络时占用 DB。
            mgr.close_stock_connection(stock_code, skip_checkpoint=True)
        except Exception:
            pass

        if df_raw is None or df_raw.empty:
            raise RuntimeError(f"{stock_code} {period} 本地 raw 行情为空，无法计算复权")

        result = df_raw[["time"]].copy()
        selected_columns: List[str] = []
        is_index = is_tushare_index_code(stock_code)
        if is_index:
            for suffix, enabled in (("front", do_front), ("back", do_back)):
                if not enabled:
                    continue
                for field in RAW_PRICE_COLUMNS:
                    column = f"{field}_{suffix}"
                    result[column] = df_raw[field]
                    selected_columns.append(column)
        else:
            if factor_cache is not None and stock_code in factor_cache:
                df_factor = factor_cache[stock_code]
            else:
                df_factor = importer.download_adj_factor(stock_code)
                if factor_cache is not None and df_factor is not None and not df_factor.empty:
                    factor_cache[stock_code] = df_factor
            if df_factor is None or df_factor.empty:
                raise RuntimeError(f"{stock_code} 复权因子为空，无法刷新所选复权列")

            def _compute(raw_frame):
                if do_front and do_back:
                    return TushareImporter._apply_both_adj(raw_frame, df_factor)
                if do_front:
                    return TushareImporter._apply_adj(raw_frame, df_factor, mode="qfq"), None
                return None, TushareImporter._apply_adj(raw_frame, df_factor, mode="hfq")

            try:
                df_front, df_back = _compute(df_raw)
            except Exception as first_exc:
                # 本地 raw 可能比 Tushare 因子历史更早（例如旧库保留 2000 年
                # 数据而 Tushare 因子从较晚日期开始）。不要因此让整任务失败或
                # 反复全历史重试；回退为只计算用户本次选择的日期范围。
                import pandas as _pd
                try:
                    start8 = normalize_date8(start_date)
                    end8 = normalize_date8(end_date)
                    start_dt = datetime.strptime(start8, "%Y%m%d")
                    end_dt = datetime.strptime(end8, "%Y%m%d") + timedelta(days=1)
                    times = _pd.to_datetime(df_raw["time"], errors="coerce")
                    filtered = df_raw[(times >= start_dt) & (times < end_dt)].copy()
                    if filtered.empty or len(filtered) >= len(df_raw):
                        raise first_exc
                    df_front, df_back = _compute(filtered)
                    df_raw = filtered
                    result = df_raw[["time"]].copy()
                except Exception:
                    raise first_exc

            for adjusted, suffix, enabled, label in (
                (df_front, "front", do_front, "前复权"),
                (df_back, "back", do_back, "后复权"),
            ):
                if not enabled:
                    continue
                if adjusted is None or adjusted.empty:
                    raise RuntimeError(
                        f"{stock_code} {label}计算失败，复权因子与行情日期不匹配"
                    )
                for field in RAW_PRICE_COLUMNS:
                    column = f"{field}_{suffix}"
                    if column not in adjusted.columns or adjusted[column].isna().all():
                        raise RuntimeError(f"{stock_code} {label}列 {column} 无有效数据")
                    result[column] = adjusted[column].values
                    selected_columns.append(column)

        if not selected_columns:
            return 0
        suffixes = []
        if do_front:
            suffixes.append("front")
        if do_back:
            suffixes.append("back")
        expected_updates = validate_adjustment_coverage(
            df_raw,
            result,
            suffixes,
            period=period,
        )
        updated = int(self._run_lockable(
            lambda: mgr.update_kline_columns(
                result,
                stock_code,
                period,
                columns=selected_columns,
            ),
            mgr, stock_code, period, "刷新复权列",
        ) or 0)
        if updated != expected_updates:
            raise RuntimeError(
                f"{stock_code} {period} 复权刷新仅匹配 "
                f"{updated}/{expected_updates} 行，"
                "已保留 raw 并标记为待核验"
            )
        return updated

    def _download_and_save_batch(
        self,
        importer:   TushareImporter,
        mgr:        DuckDBManager,
        stock_code: str,
        period:     str,
        start_date: str,
        end_date:   str,
        do_none:    bool,
        do_front:   bool,
        do_back:    bool,
    ) -> tuple:
        """
        兼容旧调用方：先保存 raw，再独立刷新复权列。

        表主键为 time（单列），同一时间戳只允许一行。所有复权类型通过不同的列
        （open_front/open_back 等）存在同一行里，而非用 dividend_type 区分多行。

        返回 (saved, saved if do_front else 0, saved if do_back else 0)。
        """
        df_raw = self._download_raw_frame(
            importer, stock_code, period, start_date, end_date,
        )
        if df_raw is None or df_raw.empty:
            return 0, 0, 0

        short_day_evidence = {}
        if self.force_overwrite:
            overwrite_expected_dates, _ignored_open = expected_trade_dates(
                start_date, end_date,
            )
            short_day_evidence = validate_overwrite_frame_with_daily_evidence(
                df_raw,
                period,
                overwrite_expected_dates,
                fetch_daily=lambda: self._download_raw_frame(
                    importer, stock_code, "1d", start_date, end_date,
                ),
            )

        saved = mgr.save_kline_data(
            df=df_raw, stock_code=stock_code, period=period, dividend_type="none",
            **(
                {"verified_short_trade_dates": short_day_evidence}
                if short_day_evidence else {}
            ),
            skip_metadata=True,
            overwrite=self.force_overwrite,
            merge_missing=not self.force_overwrite,
            invalidate_adjustment_columns=ADJUSTMENT_COLUMNS,
            **(
                {
                    "invalidate_adjustment_columns_full_history": (
                        FRONT_ADJUSTMENT_COLUMNS
                    )
                }
            ),
            **(
                {"overwrite_trade_dates": True}
                if self.force_overwrite else {}
            ),
        )
        if do_front or do_back:
            self._refresh_adjustment_columns(
                importer,
                mgr,
                stock_code,
                period,
                start_date,
                end_date,
                do_front=do_front,
                do_back=do_back,
                factor_cache={},
            )
        return saved, saved if do_front else 0, saved if do_back else 0

    def _download_batch_frame(
        self,
        importer: TushareImporter,
        stock_code: str,
        period: str,
        start_date: str,
        end_date: str,
        do_front: bool,
        do_back: bool,
        factor_cache: Dict[str, Any] | None = None,
    ):
        """下载并计算复权列，但不打开 DuckDB，便于写锁重试复用同一批数据。"""
        # 1. 下载原始数据
        is_index = is_tushare_index_code(stock_code)
        df_raw = self._download_raw_frame(
            importer, stock_code, period, start_date, end_date,
        )

        if df_raw is None or df_raw.empty:
            return df_raw

        # 2. 计算复权价，将结果列合并到 df_raw（单行包含全部数据）
        _front_cols = ["open_front", "high_front", "low_front", "close_front"]
        _back_cols  = ["open_back",  "high_back",  "low_back",  "close_back"]

        if is_index and (do_front or do_back):
            # 指数没有股票复权因子。为兼容 KH 的统一字段选择逻辑，将原始价
            # 复制到所选复权列，数值不做任何变换。
            for suffix, enabled in (("front", do_front), ("back", do_back)):
                if enabled:
                    for field in ("open", "high", "low", "close"):
                        if field in df_raw.columns:
                            df_raw[f"{field}_{suffix}"] = df_raw[field]
        elif do_front or do_back:
            if factor_cache is not None and stock_code in factor_cache:
                df_factor = factor_cache[stock_code]
            else:
                df_factor = importer.download_adj_factor(stock_code)
                if factor_cache is not None and df_factor is not None and not df_factor.empty:
                    factor_cache[stock_code] = df_factor
            if df_factor is None or df_factor.empty:
                raise RuntimeError(f"{stock_code} 复权因子为空，无法生成所选复权行情")

            if do_front and do_back:
                df_f, df_b = TushareImporter._apply_both_adj(df_raw, df_factor)
            elif do_front:
                df_f = TushareImporter._apply_adj(df_raw, df_factor, mode="qfq")
                df_b = None
            else:
                df_f = None
                df_b = TushareImporter._apply_adj(df_raw, df_factor, mode="hfq")

            expected_frames = []
            if do_front:
                expected_frames.append((df_f, _front_cols, "前复权"))
            if do_back:
                expected_frames.append((df_b, _back_cols, "后复权"))
            for adjusted, columns, label in expected_frames:
                if adjusted is None or adjusted.empty:
                    raise RuntimeError(f"{stock_code} {label}计算失败，复权因子与行情日期不匹配")
                required_columns = [
                    column for column in columns
                    if column.rsplit("_", 1)[0] in df_raw.columns
                ]
                for column in required_columns:
                    if column not in adjusted.columns or adjusted[column].isna().all():
                        raise RuntimeError(f"{stock_code} {label}列 {column} 无有效数据")
                    df_raw[column] = adjusted[column].values

        return df_raw

    # ------------------------------------------------------------------
    # 增量辅助：复用全局交易日/根数/必需字段规则
    # ------------------------------------------------------------------

    def _get_incremental_plan(
        self,
        mgr: DuckDBManager,
        stock_code: str,
        period: str,
        start_date: str,
        end_date: str,
        *,
        required_columns=RAW_COMPLETENESS_COLUMNS,
        now: datetime | None = None,
    ):
        """生成增量计划；对旧 manager 替身保留最小兼容。"""

        planning_manager = mgr
        trade_days = None
        if not hasattr(mgr, "get_existing_date_completeness"):
            start8 = normalize_date8(start_date)
            end8 = normalize_date8(end_date)

            class _LegacyCoverageAdapter:
                def get_existing_date_completeness(
                    self,
                    _stock_code,
                    _period,
                    required_columns=None,
                    raise_on_error=True,
                    start_date=None,
                    end_date=None,
                ):
                    del required_columns, raise_on_error
                    if hasattr(mgr, "get_existing_date_counts"):
                        counts = mgr.get_existing_date_counts(
                            _stock_code,
                            _period,
                            raise_on_error=True,
                            start_date=start_date,
                            end_date=end_date,
                        )
                        return {
                            str(date_value): {
                                "total_rows": int(count or 0),
                                "valid_rows": int(count or 0),
                            }
                            for date_value, count in (counts or {}).items()
                        }
                    existing = mgr.get_existing_dates_batch(
                        _stock_code, [_period], raise_on_error=True,
                    ).get(_period, set())
                    return {
                        str(date_value): {"total_rows": 1, "valid_rows": 1}
                        for date_value in (existing or set())
                        if start_date <= str(date_value) <= end_date
                    }

            planning_manager = _LegacyCoverageAdapter()
            # 旧单元测会替换 is_trade_day；仅在兼容路径枚举。
            from khQTTools import is_trade_day

            cursor = datetime.strptime(start8, "%Y%m%d")
            end_dt = datetime.strptime(end8, "%Y%m%d")
            trade_days = []
            while cursor <= end_dt:
                date8 = cursor.strftime("%Y%m%d")
                if is_trade_day(date8):
                    trade_days.append(date8)
                cursor += timedelta(days=1)

        return build_incremental_plan(
            _NoWritePlanManager(planning_manager),
            stock_code,
            period,
            start_date,
            end_date,
            required_columns=required_columns,
            trade_days=trade_days,
            now=now,
        )

    def _get_missing_ranges(
        self,
        mgr:        DuckDBManager,
        stock_code: str,
        period:     str,
        start_date: str,
        end_date:   str,
    ) -> list:
        """兼容旧调用方；新代码优先使用 ``_get_incremental_plan``。"""
        try:
            plan = self._get_incremental_plan(
                mgr,
                stock_code,
                period,
                start_date,
                end_date,
                required_columns=RAW_COMPLETENESS_COLUMNS,
            )
            return list(plan.download_ranges)
        except Exception:
            logger.debug(
                f"_get_missing_ranges failed for {stock_code} {period}",
                exc_info=True,
            )
            raise
