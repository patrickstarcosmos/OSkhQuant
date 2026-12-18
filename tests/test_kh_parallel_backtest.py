# coding: utf-8
"""多核批量回测：网格展开/覆盖/参数注入的单元测试。"""
import copy
import types

import pytest

import khParallelBacktest as kpb


def test_apply_overrides_dotted_and_nested():
    base = {"backtest": {"start_time": "20240101", "trade_cost": {"commission_rate": 0.0001}},
            "strategy_params": {"ma_short": 5, "ma_long": 20}}
    out = kpb.apply_overrides(base, {"backtest.start_time": "20250101",
                                     "strategy_params": {"ma_short": 10}, "data.stock_list": ["000001.SZ"]})
    assert out["backtest"]["start_time"] == "20250101"
    assert out["backtest"]["trade_cost"]["commission_rate"] == 0.0001
    assert out["strategy_params"] == {"ma_short": 10, "ma_long": 20}
    assert out["data"]["stock_list"] == ["000001.SZ"]
    # 原配置不能被污染
    assert base["strategy_params"]["ma_short"] == 5
    assert "data" not in base


def test_grid_expands_cartesian_product():
    sc = kpb.build_scenarios({"grid": {"strategy_params.ma_short": [5, 10],
                                       "strategy_params.ma_long": [20, 30, 60]}})
    assert len(sc) == 6
    assert sc[0]["overrides"]["strategy_params"] == {"ma_short": 5, "ma_long": 20}
    assert sc[-1]["overrides"]["strategy_params"] == {"ma_short": 10, "ma_long": 60}
    assert len({s["name"] for s in sc}) == 6
    assert all("strategy_params.ma_short" not in s["overrides"] for s in sc)


def test_scalar_grid_value_and_fixed():
    sc = kpb.build_scenarios({"fixed": {"backtest.start_time": "20240101", "strategy_params.ma_short": 10},
                              "grid": {"strategy_params.ma_long": [20, 30]}})
    assert len(sc) == 2
    for s in sc:
        assert s["overrides"]["backtest"]["start_time"] == "20240101"
        assert s["overrides"]["strategy_params"]["ma_short"] == 10
    assert [s["overrides"]["strategy_params"]["ma_long"] for s in sc] == [20, 30]


def test_explicit_scenarios_and_grid_append():
    sweep = {"grid": {"strategy_params.ma_short": [5]},
             "scenarios": [{"name": "宽松", "overrides": {"strategy_params.ma_short": 20}},
                           {"name": "更多资金", "overrides": {"backtest.init_capital": 2000000}}]}
    sc = kpb.build_scenarios(sweep)
    assert len(sc) == 3
    assert sc[1]["overrides"]["strategy_params"]["ma_short"] == 20
    assert sc[1]["name"].startswith("s001_")
    assert sc[2]["overrides"]["backtest"]["init_capital"] == 2000000
    assert len({s["name"] for s in sc}) == 3


def test_plain_dict_treated_as_grid_and_none_gives_baseline():
    sc = kpb.build_scenarios({"backtest.init_capital": [100000, 200000]})
    assert len(sc) == 2
    assert kpb.build_scenarios(None)[0]["overrides"] == {}
    assert kpb.build_scenarios({})[0]["name"] == "s000_baseline"


def test_resolve_workers_auto_and_cap():
    assert kpb.resolve_workers(4, 2) == 2
    assert kpb.resolve_workers(4, 20) == 4
    assert kpb.resolve_workers(0, 1) == 1
    assert 1 <= kpb.resolve_workers(0, 1000) <= 64


def test_set_by_path_validation():
    with pytest.raises(ValueError):
        kpb.set_by_path({}, "", 1)
    cfg = {}
    kpb.set_by_path(cfg, "a.b.c", 3)
    assert cfg == {"a": {"b": {"c": 3}}}
    assert kpb.get_by_path(cfg, "a.b.c") == 3
    assert kpb.get_by_path(cfg, "a.x", "default") == "default"


def test_strategy_params_injection_into_module_params():
    from khFrame import KhQuantFramework
    fw = KhQuantFramework.__new__(KhQuantFramework)
    fw.config = types.SimpleNamespace(config_dict={"strategy_params": {"ma_short": 10, "ma_long": 30, "nope": 1}})
    fw.strategy_module = types.SimpleNamespace(params={"ma_short": 5, "ma_long": 20})
    fw.strategy_file = "demo.py"
    fw._apply_strategy_params_from_config()
    assert fw.strategy_module.params == {"ma_short": 10, "ma_long": 30}
    assert fw._unknown_strategy_params == ["nope"]
    assert fw._applied_strategy_params == ["ma_short=10", "ma_long=30"]


def test_strategy_params_noop_when_not_configured():
    from khFrame import KhQuantFramework
    fw = KhQuantFramework.__new__(KhQuantFramework)
    fw.config = types.SimpleNamespace(config_dict={})
    fw.strategy_module = types.SimpleNamespace(params={"ma_short": 5})
    fw.strategy_file = "demo.py"
    fw._apply_strategy_params_from_config()
    assert fw.strategy_module.params == {"ma_short": 5}


def test_worker_error_result_shape(tmp_path):
    """不存在的基础配置：worker 不抛异常，返回 error 结果和独立日志。"""
    task = {"index": 0, "name": "s000_bad", "overrides": {}, "job_dir": str(tmp_path),
            "base_config_path": str(tmp_path / "missing.kh"),
            "log_path": str(tmp_path / "logs" / "bad.log"), "seed": 0}
    res = kpb._run_one_task(task)
    assert res["status"] == "error"
    assert "FileNotFoundError" in res["error"] or "No such file" in res["error"]
    assert res["name"] == "s000_bad"
    assert res["elapsed_seconds"] >= 0
