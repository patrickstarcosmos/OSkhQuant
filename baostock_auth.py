# coding: utf-8
"""BaoStock 新版 API Key 认证与连接初始化（v0.9.4+）。

API Key 存储在 ~/.khquant_os/settings.json 的 ``baostock_api_key``（与 Tushare Token 一样
用 base64 本地混淆保存），也可通过环境变量 ``BAOSTOCK_API_KEY`` 临时覆盖。
所有 Baostock 登录入口（GUI/子进程/交易日历/股票列表）统一调用 ``configure_baostock``，
避免旧代码只调用 ``bs.login()`` 导致新版 API Key 未生效、被旧公共服务器当成黑名单/限流。
"""
from __future__ import annotations

import base64
import json
import os
import socket

# v0.9.4 公共入口默认每页 10000 行，一只 5m 股票 2020-2026 需要翻 9 页；
# 官方私有分页入口接受更大的 per_page_count，可一次取回整只股票历史，实测约快 7 倍。
_BULK_PAGE_SIZE = int(os.environ.get("KHQUANT_BAOSTOCK_PAGE_SIZE", "200000") or 200000)


def _decode_api_key(raw: object) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    if text.startswith("bs-"):
        return text
    # 与 Tushare Token 一致：设置界面写 base64；兼容手工直接写的明文。
    try:
        decoded = base64.b64decode(text.encode("ascii"), validate=True).decode("utf-8").strip()
        if decoded.startswith("bs-"):
            return decoded
    except Exception:
        pass
    return text


def get_baostock_api_key() -> str:
    env_key = os.environ.get("BAOSTOCK_API_KEY", "").strip()
    if env_key:
        return _decode_api_key(env_key)
    try:
        settings_file = os.path.join(os.path.expanduser("~"), ".khquant_os", "settings.json")
        with open(settings_file, "r", encoding="utf-8-sig") as f:
            data = json.load(f)
        return _decode_api_key(data.get("baostock_api_key", ""))
    except Exception:
        return ""


def configure_baostock(bs=None, *, socket_timeout: float = 20.0, enable_proxy: bool = True):
    """为 baostock 设置 API Key + 超时/代理补丁；返回 baostock 模块。"""
    if bs is None:
        import baostock as bs
    key = get_baostock_api_key()
    if key:
        setter = getattr(bs, "set_API_key", None)
        if callable(setter):
            setter(key)
    if enable_proxy:
        try:
            from baostock_proxy import enable_baostock_proxy
            enable_baostock_proxy()
        except Exception:
            pass
    try:
        socket.setdefaulttimeout(float(socket_timeout))
    except Exception:
        pass
    return bs


def query_history_k_data_plus_bulk(
    bs,
    code,
    fields,
    start_date=None,
    end_date=None,
    frequency="d",
    adjustflag="3",
    page_size=None,
):
    """优先一次取回整段 K 线（v0.9.4 内部分页参数）；失败时回退官方公开入口。"""
    public = getattr(bs, "query_history_k_data_plus", None)
    if public is None:
        raise AttributeError("baostock module has no query_history_k_data_plus")
    size = int(page_size or _BULK_PAGE_SIZE)
    try:
        private = public.__globals__.get("__query_history_k_data_plus_page")
    except Exception:
        private = None
    if private is not None and size > 10000:
        try:
            result = private(
                1, size, code, fields, start_date, end_date, frequency, adjustflag
            )
            if str(getattr(result, "error_code", "")) == "0":
                return result
        except Exception:
            pass
    return public(
        code,
        fields,
        start_date=start_date,
        end_date=end_date,
        frequency=frequency,
        adjustflag=adjustflag,
    )
