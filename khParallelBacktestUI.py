# coding: utf-8
"""OSkhQuant「多核批量回测」对话框（PyQt5）。

从主工具栏进入：基于当前界面配置做参数网格 / 多情景扫描，由独立进程池并行回测。
真正的并行调度和结果落盘在 khParallelBacktest.py（同一套实现也支持纯命令行运行）。
"""
from __future__ import annotations

import ast
import copy
import json
import os
import traceback

from PyQt5.QtCore import Qt, QThread, QUrl, pyqtSignal
from PyQt5.QtGui import QDesktopServices
from PyQt5.QtWidgets import (
    QAbstractItemView,
    QDialog,
    QFileDialog,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMessageBox,
    QPlainTextEdit,
    QProgressBar,
    QPushButton,
    QSpinBox,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
)

from khParallelBacktest import (
    build_scenarios,
    default_job_dir,
    resolve_workers,
    run_parallel_backtests,
)


class ParallelBatchThread(QThread):
    """在 QThread 中等待进程池完成，把每个情景的完成事件转成 Qt 信号。"""
    progress_signal = pyqtSignal(object, int, int)
    finished_signal = pyqtSignal(object)
    failed_signal = pyqtSignal(str)

    def __init__(self, base_config, sweep, workers, job_dir, data_path, seed=0, parent=None):
        super().__init__(parent)
        self.base_config = copy.deepcopy(base_config)
        self.sweep = sweep
        self.workers = workers
        self.job_dir = job_dir
        self.data_path = data_path
        self.seed = seed

    def run(self):
        try:
            def on_progress(result, done, total):
                self.progress_signal.emit(result, done, total)

            report = run_parallel_backtests(
                self.base_config, self.sweep,
                workers=self.workers, job_dir=self.job_dir,
                data_path=self.data_path, seed=self.seed,
                progress_callback=on_progress,
            )
            self.finished_signal.emit(report)
        except BaseException:
            self.failed_signal.emit(traceback.format_exc())


def _detect_strategy_param_keys(strategy_path: str) -> list[str]:
    """静态读取策略模块级 params = {...} 的键名（不导入执行策略，避免副作用）。"""
    if not strategy_path or not os.path.isfile(strategy_path):
        return []
    try:
        with open(strategy_path, "r", encoding="utf-8-sig") as f:
            tree = ast.parse(f.read(), filename=strategy_path)
    except Exception:
        return []
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Dict):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "params":
                    keys = []
                    for k in node.value.keys:
                        if isinstance(k, ast.Constant) and isinstance(k.value, str):
                            keys.append(k.value)
                    return keys
    return []


_COMMON_PARAM_SAMPLES = {
    "ma_short": [3, 5, 10, 20],
    "ma_long": [20, 30, 60],
    "rsi_period": [6, 14, 24],
    "buy_threshold": [20, 30, 40],
    "sell_threshold": [60, 70, 80],
}


def _fmt_num(value, digits=2):
    try:
        if value in ("", None):
            return "—"
        return f"{float(value):.{digits}f}"
    except Exception:
        return str(value)


class ParallelBacktestDialog(QDialog):
    """多核批量回测设置 + 进度 + 结果汇总。"""

    def __init__(self, parent=None, base_config=None, data_path=""):
        super().__init__(parent)
        self.setWindowTitle("多核批量回测（参数网格 / 多情景并行）")
        self.resize(1040, 780)
        self.base_config = copy.deepcopy(base_config or {})
        self.data_path = data_path or ""
        self.batch_thread = None
        self.report = None
        self._running = False
        self.setWindowModality(Qt.ApplicationModal)

        layout = QVBoxLayout(self)
        layout.setSpacing(8)

        # ── 顶部说明 ──
        strategy_file = str(self.base_config.get("strategy_file", "") or "")
        data_cfg = self.base_config.get("data", {}) or {}
        bt_cfg = self.base_config.get("backtest", {}) or {}
        info = QLabel(
            f"基础策略：{os.path.basename(strategy_file) or '（未选择）'}\n"
            f"区间：{bt_cfg.get('start_time', '')} ~ {bt_cfg.get('end_time', '')}　"
            f"股票数：{len(data_cfg.get('stock_list', data_cfg.get('stock_pool', [])) or [])}　"
            f"数据目录：{self.data_path or '（读取系统设置）'}\n"
            "每个情景是一套独立回测，在独立进程中运行；单次回测内部仍按时间顺序串行（账户/持仓有路径依赖）。"
        )
        info.setWordWrap(True)
        info.setStyleSheet("color: #CFCFCF; padding: 4px 2px;")
        layout.addWidget(info)

        # ── 参数网格 / 情景 JSON ──
        grid_group = QGroupBox("参数网格 / 情景 JSON")
        grid_layout = QVBoxLayout(grid_group)
        self.param_keys = _detect_strategy_param_keys(strategy_file)
        if self.param_keys:
            hint_text = "检测到策略模块级 params 键：" + "、".join(self.param_keys) + \
                        "。用 strategy_params.<键> 覆盖；值写数组表示做网格，写单值表示固定。"
        else:
            hint_text = ("未检测到模块级 params={...} 的策略键；仍可扫描配置项（如 backtest.init_capital、"
                         "backtest.start_time、data.stock_list 等）。支持 {\"grid\":{...}} 或 {\"scenarios\":[...]}。")
        hint = QLabel(hint_text)
        hint.setWordWrap(True)
        hint.setStyleSheet("color: #A9C4E4;")
        grid_layout.addWidget(hint)
        self.template_edit = QPlainTextEdit()
        self.template_edit.setPlaceholderText('例如：{"grid": {"strategy_params.ma_short": [5, 10, 20], "strategy_params.ma_long": [20, 30, 60]}}')
        self.template_edit.setMinimumHeight(150)
        self.template_edit.setStyleSheet(
            "QPlainTextEdit { font-family: Consolas, 'Courier New', monospace; font-size: 12px; "
            "background: #1E1E1E; color: #E6E6E6; border: 1px solid #555; }"
        )
        grid_layout.addWidget(self.template_edit)
        layout.addWidget(grid_group)

        # ── 并行设置 ──
        opt_row = QHBoxLayout()
        opt_row.addWidget(QLabel("并行进程数："))
        self.workers_spin = QSpinBox()
        self.workers_spin.setRange(1, 64)
        try:
            import psutil
            physical = psutil.cpu_count(logical=False) or max(1, (os.cpu_count() or 1) // 2)
        except Exception:
            physical = max(1, (os.cpu_count() or 1) // 2)
        self.workers_spin.setValue(max(1, min(64, int(physical))))
        self.workers_spin.setFixedWidth(70)
        self.workers_spin.setToolTip("默认=物理核数。任务少于进程数时会自动收缩；内存不够时请调小。")
        opt_row.addWidget(self.workers_spin)
        opt_row.addWidget(QLabel(f"（本机逻辑线程 {os.cpu_count() or '?'}，物理核 {physical}；实际进程数 ≤ 情景数）"))
        opt_row.addStretch(1)
        layout.addLayout(opt_row)

        out_row = QHBoxLayout()
        out_row.addWidget(QLabel("输出目录："))
        self.output_edit = QLineEdit()
        try:
            self.output_edit.setText(default_job_dir())
        except Exception:
            self.output_edit.setText("")
        self.output_edit.setPlaceholderText("留空自动生成 backtest_results/parallel/...")
        out_row.addWidget(self.output_edit, 1)
        self.browse_btn = QPushButton("浏览...")
        self.browse_btn.clicked.connect(self._browse_output)
        out_row.addWidget(self.browse_btn)
        layout.addLayout(out_row)

        # ── 进度 ──
        prog_row = QHBoxLayout()
        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 1)
        self.progress_bar.setValue(0)
        prog_row.addWidget(self.progress_bar, 1)
        self.progress_label = QLabel("就绪")
        self.progress_label.setMinimumWidth(190)
        prog_row.addWidget(self.progress_label)
        layout.addLayout(prog_row)

        # ── 结果表 ──
        self.table = QTableWidget(0, 7)
        self.table.setHorizontalHeaderLabels(["情景", "状态", "总收益率%", "年化%", "最大回撤%", "耗时(s)", "结果目录"])
        self.table.setEditTriggers(QAbstractItemView.NoEditTriggers)
        self.table.setSelectionBehavior(QAbstractItemView.SelectRows)
        self.table.verticalHeader().setVisible(False)
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeToContents)
        header.setSectionResizeMode(1, QHeaderView.ResizeToContents)
        for col in (2, 3, 4, 5):
            header.setSectionResizeMode(col, QHeaderView.ResizeToContents)
        header.setSectionResizeMode(6, QHeaderView.Stretch)
        self.table.setMinimumHeight(170)
        self.table.cellDoubleClicked.connect(self._open_row_result)
        layout.addWidget(self.table, 1)

        # ── 日志 ──
        self.log_edit = QPlainTextEdit()
        self.log_edit.setReadOnly(True)
        self.log_edit.setMaximumHeight(110)
        self.log_edit.setStyleSheet("background: #1B1B1B; color: #CFCFCF; border: 1px solid #444;")
        layout.addWidget(self.log_edit)

        # ── 按钮 ──
        btn_row = QHBoxLayout()
        btn_row.addStretch(1)
        self.open_dir_btn = QPushButton("打开输出目录")
        self.open_dir_btn.clicked.connect(self._open_output_dir)
        btn_row.addWidget(self.open_dir_btn)
        self.start_btn = QPushButton("开始多核回测")
        self.start_btn.setDefault(True)
        self.start_btn.clicked.connect(self._start)
        btn_row.addWidget(self.start_btn)
        self.close_btn = QPushButton("关闭")
        self.close_btn.clicked.connect(self.close)
        btn_row.addWidget(self.close_btn)
        layout.addLayout(btn_row)

        self._prefill_template()

    # ------------------------------------------------------------------ UI 助手
    def _prefill_template(self):
        if self.param_keys:
            grid = {}
            for key in self.param_keys[:4]:
                grid[f"strategy_params.{key}"] = _COMMON_PARAM_SAMPLES.get(key, [1, 2, 3])
            obj = {"grid": grid}
        else:
            obj = {"grid": {"backtest.init_capital": [500000, 1000000]}}
        self.template_edit.setPlainText(json.dumps(obj, ensure_ascii=False, indent=2))

    def _append_log(self, text: str):
        self.log_edit.appendPlainText(text)

    def _browse_output(self):
        start_dir = self.output_edit.text().strip() or os.path.expanduser("~")
        d = QFileDialog.getExistingDirectory(self, "选择多核批量回测输出目录", start_dir)
        if d:
            self.output_edit.setText(d)

    def _open_output_dir(self):
        d = self.output_edit.text().strip()
        if not d:
            return
        try:
            os.makedirs(d, exist_ok=True)
            QDesktopServices.openUrl(QUrl.fromLocalFile(os.path.abspath(d)))
        except Exception as e:
            QMessageBox.warning(self, "打开失败", str(e))

    def _open_row_result(self, row, _col):
        item = self.table.item(row, 6)
        if not item:
            return
        p = item.text().strip()
        if p and os.path.isdir(p):
            QDesktopServices.openUrl(QUrl.fromLocalFile(os.path.abspath(p)))

    def _set_running(self, running: bool):
        self._running = running
        for w in (self.template_edit, self.workers_spin, self.output_edit, self.browse_btn, self.start_btn):
            w.setEnabled(not running)
        self.close_btn.setEnabled(True)

    # ------------------------------------------------------------------ 运行
    def _start(self):
        if self._running:
            return
        text = self.template_edit.toPlainText().strip()
        if not text:
            QMessageBox.warning(self, "参数为空", "请在文本框里填写参数网格或情景 JSON。")
            return
        try:
            sweep = json.loads(text)
            scenarios = build_scenarios(sweep)
        except Exception as e:
            QMessageBox.warning(self, "参数 JSON 错误", f"无法解析参数网格/情景：\n{e}")
            return
        if not scenarios:
            QMessageBox.warning(self, "没有情景", "参数网格展开后没有任何回测情景。")
            return
        if len(scenarios) > 10000:
            QMessageBox.warning(self, "情景过多", f"展开后有 {len(scenarios)} 个情景，请减少网格组合数（建议 ≤ 1000）。")
            return
        if not str(self.base_config.get("strategy_file", "") or "").strip():
            QMessageBox.warning(self, "缺少策略", "当前没有可用的策略配置，请先加载策略配置。")
            return
        job_dir = self.output_edit.text().strip() or default_job_dir()
        self.output_edit.setText(job_dir)
        workers = resolve_workers(self.workers_spin.value(), len(scenarios))

        self.table.setRowCount(0)
        self.log_edit.clear()
        self.progress_bar.setRange(0, len(scenarios))
        self.progress_bar.setValue(0)
        self.progress_label.setText(f"0/{len(scenarios)} 完成")
        self._set_running(True)
        self._append_log(f"开始：{len(scenarios)} 个情景，{workers} 个并行进程；输出目录 {job_dir}")

        self.batch_thread = ParallelBatchThread(
            base_config=self.base_config, sweep=sweep, workers=self.workers_spin.value(),
            job_dir=job_dir, data_path=self.data_path, parent=self,
        )
        self.batch_thread.progress_signal.connect(self._on_progress)
        self.batch_thread.finished_signal.connect(self._on_finished)
        self.batch_thread.failed_signal.connect(self._on_failed)
        self.batch_thread.start()

    def _on_progress(self, result, done, total):
        self.progress_bar.setValue(done)
        self.progress_label.setText(f"{done}/{total} 完成")
        s = result.get("summary") or {}
        status = result.get("status", "")
        row = self.table.rowCount()
        self.table.insertRow(row)
        vals = [
            result.get("name", ""),
            "成功" if status == "ok" else ("完成(无汇总)" if status == "ok_no_summary" else "失败"),
            _fmt_num(s.get("total_return")),
            _fmt_num(s.get("annual_return")),
            _fmt_num(s.get("max_drawdown")),
            _fmt_num(result.get("elapsed_seconds"), 2),
            result.get("result_dir", ""),
        ]
        for col, val in enumerate(vals):
            item = QTableWidgetItem(str(val))
            if col in (2, 3, 4, 5):
                item.setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
            if col == 6 and val:
                item.setToolTip(str(val) + "\n双击打开该情景的结果目录")
            self.table.setItem(row, col, item)
        if status == "ok":
            self._append_log(
                f"[{done}/{total}] 成功 {result.get('name')} | 总收益 {_fmt_num(s.get('total_return'))}% | "
                f"最大回撤 {_fmt_num(s.get('max_drawdown'))}% | {_fmt_num(result.get('elapsed_seconds'), 2)}s"
            )
        else:
            self._append_log(
                f"[{done}/{total}] 失败 {result.get('name')} | {result.get('error', '')[:300]} | 日志 {result.get('log_path', '')}"
            )

    def _on_finished(self, report):
        self.report = report
        self._set_running(False)
        self.progress_bar.setValue(self.progress_bar.maximum())
        total = report.get("task_count", 0)
        ok = report.get("ok_count", 0)
        wall = report.get("wall_seconds", 0.0)
        serial_sum = sum(float(r.get("elapsed_seconds") or 0.0) for r in report.get("results", []))
        speed = (serial_sum / wall) if wall and wall > 0 else 0.0
        self.progress_label.setText(f"完成 {ok}/{total}")
        self._append_log(
            f"完成：成功 {ok}/{total}，失败 {report.get('error_count', 0)}；并行墙钟 {wall:.2f}s，"
            f"各任务耗时合计 {serial_sum:.2f}s（约 {speed:.2f}× 并行收益）。"
        )
        self._append_log(f"汇总 CSV：{report.get('results_csv', '')}")

    def _on_failed(self, traceback_text: str):
        self._set_running(False)
        self.progress_label.setText("失败")
        self._append_log(traceback_text[-3000:])
        QMessageBox.critical(self, "多核批量回测失败", traceback_text[-2000:])

    def closeEvent(self, event):
        if self._running:
            QMessageBox.information(self, "正在运行", "多核批量回测正在运行，请等待当前批量任务完成后再关闭。")
            event.ignore()
            return
        event.accept()
