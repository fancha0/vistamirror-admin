from __future__ import annotations

from .outbound_network import open_request

import json
import math
import os
import re
from .ai_protocols import PROTOCOLS, AUTH_MODES, build_request, headers, extract_text, stream_events
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Iterator


AI_ENV_FIELD_MAP: dict[str, str] = {
    "baseUrl": "APP_AI_BASE_URL",
    "apiKey": "APP_AI_API_KEY",
    "model": "APP_AI_MODEL",
}


def default_ai_config() -> dict[str, Any]:
    return {
        "protocol": "chat",
        "authMode": "auto",
        "temperatureMode": "custom",
        "tokenLimitMode": "custom",
        "chatTokenField": "max_tokens",
        "reasoningEffort": "default",
        "streamEnabled": True,
        "agentEnabled": False,
        "agentMaxSteps": 6,
        "extraHeaders": {},
        "enabled": False,
        "baseUrl": "https://api.openai.com/v1",
        "apiKey": "",
        "model": "gpt-4o-mini",
        "temperature": 0.4,
        "maxTokens": 800,
        "contextTokensK": 64,
    }


def normalize_ai_config(raw: Any) -> dict[str, Any]:
    source = raw if isinstance(raw, dict) else {}
    defaults = default_ai_config()
    try:
        temperature = float(source.get("temperature", defaults["temperature"]))
    except (TypeError, ValueError):
        temperature = float(defaults["temperature"])
    temperature = max(0.0, min(2.0, temperature))
    try:
        max_tokens = int(source.get("maxTokens", defaults["maxTokens"]))
    except (TypeError, ValueError):
        max_tokens = int(defaults["maxTokens"])
    max_tokens = max(128, min(131072, max_tokens))
    try:
        context_tokens_k = int(source.get("contextTokensK", defaults["contextTokensK"]))
    except (TypeError, ValueError):
        context_tokens_k = int(defaults["contextTokensK"])
    context_tokens_k = max(4, min(1024, context_tokens_k))
    try:
        agent_steps = max(2, min(10, int(source.get("agentMaxSteps", 6))))
    except (TypeError, ValueError, OverflowError):
        agent_steps = 6
    return {
        "agentEnabled": bool(source.get("agentEnabled", False)),
        "agentMaxSteps": agent_steps,
        "protocol": source.get("protocol") if source.get("protocol") in PROTOCOLS else "chat",
        "authMode": source.get("authMode") if source.get("authMode") in AUTH_MODES else "auto",
        "temperatureMode": "default" if source.get("temperatureMode") == "default" else "custom",
        "tokenLimitMode": "default" if source.get("tokenLimitMode") == "default" else "custom",
        "chatTokenField": "max_completion_tokens" if source.get("chatTokenField") == "max_completion_tokens" else "max_tokens",
        "reasoningEffort": str(source.get("reasoningEffort") or "default"),
        "streamEnabled": bool(source.get("streamEnabled", True)),
        "extraHeaders": dict(source.get("extraHeaders")) if isinstance(source.get("extraHeaders"), dict) else {},
        "enabled": bool(source.get("enabled", defaults["enabled"])),
        "baseUrl": str(source.get("baseUrl") or defaults["baseUrl"]).strip().rstrip("/"),
        "apiKey": str(source.get("apiKey") or "").strip(),
        "model": str(source.get("model") or defaults["model"]).strip() or defaults["model"],
        "temperature": temperature,
        "maxTokens": max_tokens,
        "contextTokensK": context_tokens_k,
    }


def env_managed_ai_fields() -> list[str]:
    managed: list[str] = []
    for field, env_name in AI_ENV_FIELD_MAP.items():
        if str(os.environ.get(env_name) or "").strip():
            managed.append(field)
    return managed


def apply_ai_env_overrides(raw: Any) -> dict[str, Any]:
    merged = normalize_ai_config(raw)
    for field, env_name in AI_ENV_FIELD_MAP.items():
        value = str(os.environ.get(env_name) or "").strip()
        if value:
            merged[field] = value.rstrip("/") if field == "baseUrl" else value
    return normalize_ai_config(merged)


def validate_ai_config(raw: Any) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(raw, dict):
        return None, "AI 配置必须是对象"
    if raw.get("protocol", "chat") not in PROTOCOLS or raw.get("authMode", "auto") not in AUTH_MODES:
        return None, "不支持的协议或鉴权方式"
    for field in ("temperatureMode", "tokenLimitMode"):
        if raw.get(field, "custom") not in {"custom", "default"}:
            return None, "参数模式无效"
    if raw.get("chatTokenField", "max_tokens") not in {"max_tokens", "max_completion_tokens"}:
        return None, "回复长度参数无效"
    effort = raw.get("reasoningEffort", "default")
    if effort not in {"default", "none", "minimal", "low", "medium", "high", "xhigh"}:
        return None, "思考深度无效"
    if raw.get("protocol", "chat") in {"anthropic", "gemini"} and effort != "default":
        return None, "原生 Claude/Gemini 暂使用模型默认思考策略，请将思考深度设为服务商默认"
    extra = raw.get("extraHeaders", {})
    if not isinstance(extra, dict) or len(extra) > 20:
        return None, "自定义请求头须为最多 20 项的 JSON 对象"
    blocked = {"authorization", "x-api-key", "x-goog-api-key", "host", "content-length", "content-type", "accept", "connection", "transfer-encoding", "cookie"}
    for name, value in extra.items():
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9!#$%&'*+.^_`|~-]{1,100}", name) or name.lower() in blocked:
            return None, "请求头名称无效；鉴权请使用鉴权方式与 API Key 字段"
        if not isinstance(value, str) or len(value) > 4096 or any(ord(c) < 32 or ord(c) > 126 for c in value):
            return None, "请求头值须为不含换行的 ASCII 文本（最多 4096 字符）"
    for field, low, high in (("temperature", 0, 2), ("maxTokens", 128, 131072), ("contextTokensK", 4, 1024), ("agentMaxSteps", 2, 10)):
        if field not in raw:
            continue
        try:
            value = float(raw[field])
            if not math.isfinite(value) or not low <= value <= high or (field != "temperature" and value != int(value)):
                raise ValueError()
        except (ValueError, TypeError, OverflowError):
            return None, f"{field} 必须在 {low}–{high} 范围内"
    if raw.get("enabled"):
        for field, label in (("baseUrl", "Base URL"), ("model", "模型名称")):
            if field in raw and not str(raw[field] or "").strip():
                return None, f"请填写 {label}"
    base_url = str(raw.get("baseUrl") or "").strip().rstrip("/")
    if base_url:
        try:
            parsed = urllib.parse.urlsplit(base_url)
            parsed.port
        except ValueError:
            return None, "AI Base URL 的主机或端口无效"
        if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.query or parsed.fragment or parsed.username:
            return None, "Base URL 须为不含账号、查询参数的 HTTP(S) 接口根地址"
        if parsed.path.endswith(("/chat/completions", "/responses", "/models", "/messages")):
            return None, "请填写接口根地址（如 /v1），不要包含 /chat/completions、/responses 或 /models"
    config = normalize_ai_config(raw)
    if config["enabled"]:
        if not config["baseUrl"]:
            return None, "启用 AI 后必须填写 Base URL"
        if config["authMode"] != "none" and not config["apiKey"]:
            return None, "启用 AI 后必须填写 API Key"
        if not config["model"]:
            return None, "启用 AI 后必须填写模型名称"
        parsed = urllib.parse.urlsplit(config["baseUrl"])
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            return None, "AI Base URL 必须是 http 或 https 地址"
    return config, None


def public_ai_config(config: dict[str, Any]) -> dict[str, Any]:
    public = normalize_ai_config(config)
    public["hasApiKey"] = bool(public.pop("apiKey", ""))
    public["hasExtraHeaders"] = bool(public.pop("extraHeaders", {}))
    public["extraHeaderNames"] = list(config.get("extraHeaders", {}))
    return public


def merge_ai_draft(current: dict[str, Any], draft: dict[str, Any]) -> dict[str, Any]:
    """Blank credentials retain the server secret, including environment overrides."""
    merged = {**current, **draft}
    if not str(draft.get("apiKey") or "").strip():
        merged["apiKey"] = current.get("apiKey", "")
    if draft.get("clearExtraHeaders"):
        merged["extraHeaders"] = {}
    elif "extraHeaders" not in draft:
        merged["extraHeaders"] = current.get("extraHeaders", {})
    for field in env_managed_ai_fields():
        merged[field] = current.get(field)
    return merged


def list_ai_models(config: dict[str, Any]) -> list[str]:
    config = normalize_ai_config(config)
    request = urllib.request.Request(f"{config['baseUrl'].rstrip('/')}/models", headers=headers(config))
    try:
        with open_request(request, timeout=15) as response:
            payload = json.loads(response.read(2_000_000))
        rows = payload.get("models" if config["protocol"] == "gemini" else "data") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            raise ValueError("模型列表返回格式不受支持")
        return sorted({str(row.get('id') or row.get('name')).removeprefix('models/') for row in rows if isinstance(row, dict) and (row.get('id') or row.get('name'))})[:500]
    except urllib.error.HTTPError as error:
        # Keep the upstream reason instead of collapsing permission/gateway errors.
        # Redact before truncating so even a partially displayed key cannot leak.
        raw = error.read(16_384).decode("utf-8", errors="replace")
        raw = redact_ai_error(raw, config)
        reason = ""
        try:
            payload = json.loads(raw)
        except (ValueError, TypeError):
            payload = None
        if isinstance(payload, dict):
            nested = payload.get("error")
            candidates = ([nested.get("message")] if isinstance(nested, dict) else [nested])
            candidates += [payload.get("message"), payload.get("detail"), payload.get("code")]
            reason = next((value.strip() for value in candidates if isinstance(value, str) and value.strip()), "")
        elif raw.strip() and "<" not in raw:
            reason = raw.strip()
        elif "<" in raw:
            reason = "服务端返回了网页拦截响应，未返回模型列表"
        if not reason:
            reason = {401: "密钥缺失或鉴权未通过", 403: "服务端拒绝列出模型，需核对 Key 权限或网关限制",
                      404: "服务端未提供此模型列表接口", 429: "请求受到限流"}.get(error.code, "服务端未提供具体原因")
        reason = " ".join(reason.split())[:300]
        raise ValueError(f"模型列表读取失败（HTTP {error.code}）：{reason}") from None


def mask_ai_config(config: dict[str, Any]) -> dict[str, Any]:
    masked = dict(normalize_ai_config(config))
    raw = str(masked.get("apiKey") or "")
    if raw:
        masked["apiKey"] = f"{raw[:4]}***{raw[-4:]}" if len(raw) > 8 else "***"
    masked["extraHeaders"] = {name: "***" for name in masked.get("extraHeaders", {})}
    return masked


class AIRequestError(RuntimeError):
    def __init__(self, message, *, status=0, allow_stream_fallback=False):
        super().__init__(message)
        self.status = status
        self.allow_stream_fallback = allow_stream_fallback


def redact_ai_error(text, config):
    text = str(text)
    for secret in [config.get("apiKey", ""), *config.get("extraHeaders", {}).values()]:
        if secret:
            text = text.replace(str(secret), "[redacted]")
    return text


def _ready_config(config):
    cfg = apply_ai_env_overrides(config)
    if not cfg.get("enabled"):
        raise RuntimeError("AI 助手未启用")
    _, error = validate_ai_config(cfg)
    if error: raise RuntimeError(error)
    return cfg


def _open_completion(cfg, messages, stream, timeout_seconds, *, request_override=None):
    url, payload, request_headers = request_override or build_request(cfg, messages, stream)
    request = urllib.request.Request(url, data=json.dumps(payload, ensure_ascii=False).encode("utf-8"), method="POST", headers=request_headers)
    try:
        return open_request(request, timeout=max(5, int(timeout_seconds)))
    except urllib.error.HTTPError as error:
        raw = redact_ai_error(error.read(16_384).decode("utf-8", errors="replace"), cfg)
        reason = _extract_error(raw)
        labels = {401: "鉴权失败", 402: "余额或额度不足", 403: "权限不足或网关拒绝", 404: "模型或接口不存在", 429: "请求限流"}
        label = labels.get(error.code, "请求失败")
        fallback = stream and error.code in {400, 422} and "stream" in reason.lower() and any(x in reason.lower() for x in ("not support", "unsupported", "unknown parameter"))
        raise AIRequestError(f"AI {label}：HTTP {error.code} {reason}", status=error.code, allow_stream_fallback=fallback) from None
    except Exception as error:
        raise AIRequestError(f"AI 网络请求失败：{redact_ai_error(error, cfg)}") from None


def chat_completion(*, config: dict[str, Any], messages: list[dict[str, str]], timeout_seconds: int = 45) -> str:
    cfg = _ready_config(config)
    try:
        with _open_completion(cfg, messages, False, timeout_seconds) as response:
            parsed = json.loads(response.read().decode("utf-8", errors="replace"))
    except AIRequestError:
        raise
    except Exception as error:
        raise AIRequestError(f"AI 返回内容读取失败：{redact_ai_error(error, cfg)}") from None
    if isinstance(parsed, dict) and (parsed.get("error") or parsed.get("status") in {"failed", "incomplete"}):
        raise AIRequestError("AI 返回失败：" + _extract_error(redact_ai_error(json.dumps(parsed), cfg)))
    content = extract_text(cfg['protocol'], parsed).strip()
    if not content: raise AIRequestError("AI 返回内容为空，可能达到输出上限、触发内容限制或模型不支持文字回复")
    return content


def stream_chat_completion(*, config: dict[str, Any], messages: list[dict[str, str]], timeout_seconds: int = 45) -> Iterator[str]:
    cfg = _ready_config(config)
    if not cfg.get('streamEnabled', True):
        yield chat_completion(config=cfg, messages=messages, timeout_seconds=timeout_seconds)
        return
    yielded = False
    try:
        with _open_completion(cfg, messages, True, timeout_seconds) as response:
            for event in stream_events(response):
                if event.get('error') or event.get('type') in {'error', 'response.failed', 'response.incomplete'}:
                    raise AIRequestError('AI 流式返回失败：' + _extract_error(redact_ai_error(json.dumps(event), cfg)))
                content = extract_text(cfg['protocol'], event, True)
                if content:
                    yielded = True
                    yield content
    except AIRequestError:
        raise
    except Exception as error:
        raise AIRequestError(f"AI 流式读取失败：{redact_ai_error(error, cfg)}") from None
    if not yielded:
        raise AIRequestError("AI 流式返回内容为空")


def _extract_error(raw: str) -> str:
    try:
        parsed = json.loads(raw)
    except Exception:
        return str(raw or "").strip()[:240]
    if isinstance(parsed, dict):
        error = parsed.get("error")
        if isinstance(error, dict):
            msg = str(error.get("message") or "").strip()
            if msg:
                return msg[:240]
        for key in ("message", "detail", "description"):
            msg = str(parsed.get(key) or "").strip()
            if msg:
                return msg[:240]
    return str(raw or "").strip()[:240]
