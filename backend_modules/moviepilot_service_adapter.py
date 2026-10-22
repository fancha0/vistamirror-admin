from __future__ import annotations

import json
import hashlib
import math
import re
from datetime import datetime, timezone
from typing import Any, Callable, Iterable
from urllib import error, parse, request


class MoviePilotServiceError(RuntimeError):
    """A safe, user-facing error raised by the MoviePilot HTTP adapter."""


class MoviePilotHttpError(MoviePilotServiceError):
    """HTTP failure with a status code for safe compatibility fallbacks."""

    def __init__(self, status_code: int) -> None:
        self.status_code = int(status_code)
        super().__init__(f"MoviePilot 返回 HTTP {self.status_code}。")


class MoviePilotServiceAdapter:
    """Small read-only adapter for MoviePilot's MCP tool gateway."""

    RESOURCE_SORTS = {"original", *(f"{field}_{direction}" for field in ("seeders", "peers", "size", "published", "resolution") for direction in ("asc", "desc"))}

    _READ_PREFIXES = (
        "get",
        "list",
        "query",
        "search",
        "find",
        "lookup",
        "status",
        "inspect",
        "show",
        "fetch",
        "read",
    )
    _WRITE_MARKERS = (
        "delete",
        "remove",
        "add",
        "create",
        "update",
        "edit",
        "transfer",
        "unsubscribe",
        "add_subscribe",
        "update_subscribe",
        "delete_subscribe",
        # MoviePilot's search_subscribe starts an automatic resource search.
        "search_subscribe",
        "start",
        "stop",
        "execute",
        "run",
        "删除",
        "移除",
        "添加",
        "创建",
        "更新",
        "编辑",
        "转存",
        "取消订阅",
        "搜索订阅",
    )
    def __init__(
        self,
        config: dict[str, Any],
        *,
        transport: Callable[[str, str, dict[str, str], dict[str, Any] | None, int], Any] | None = None,
    ) -> None:
        self._config = dict(config or {})
        self._transport = transport

    @property
    def api_base_url(self) -> str:
        base = str(self._config.get("baseUrl") or "").strip().rstrip("/")
        if base.endswith("/api/v1/mcp"):
            return base[: -len("/mcp")]
        if base.endswith("/api/v1"):
            return base
        return f"{base}/api/v1"

    def discover_tools(self) -> list[dict[str, Any]]:
        payload = self._request("GET", "/mcp/tools")
        rows = self._extract_rows(payload)
        tools: list[dict[str, Any]] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            name = str(row.get("name") or row.get("toolName") or row.get("id") or "").strip()
            if not name:
                continue
            description = str(row.get("description") or row.get("title") or "").strip()
            tools.append(
                {
                    "name": name,
                    "description": description,
                    "readOnly": self.is_read_tool(name, description, row),
                    "inputSchema": self._tool_input_schema(row),
                }
            )
        return tools

    def get_recommendations(self, source: str, *, media_type: str = "all", page: int = 1, count: int = 30) -> dict[str, Any]:
        """Read one concrete MoviePilot recommendation source.

        MoviePilot exposes these lists as first-class REST endpoints under
        ``/recommend``.  Calling the endpoint directly is important: several
        MCP bridge versions accept a ``source`` argument but silently return
        TMDB trending for every value.  Older deployments can still use the
        generic MCP tool through the narrow 404 fallback.
        """
        source_name = str(source or "").strip()
        query = parse.urlencode({"page": max(1, int(page or 1)), "count": max(1, min(100, int(count or 30)))})
        try:
            return {"result": self._request("GET", f"/recommend/{source_name}?{query}"), "transport": "rest"}
        except MoviePilotHttpError as exc:
            if exc.status_code != 404:
                raise
        fallback = self.query_named_read_tool(
            "get_recommendations",
            {"source": source_name, "media_type": str(media_type or "all"), "page": max(1, int(page or 1))},
        )
        if not fallback.get("ok"):
            raise MoviePilotServiceError(str(fallback.get("message") or "MoviePilot 未返回探索内容。"))
        return {"result": fallback.get("result"), "transport": "mcp"}

    def get_discover_feed(self, endpoint: str, *, page: int = 1, count: int = 30, parameters: dict[str, Any] | None = None) -> dict[str, Any]:
        """Read a built-in MoviePilot Explore feed with its native filters.

        ``discover`` and ``recommend`` are intentionally separate MoviePilot
        APIs.  In particular, the Douban Explore page uses ``sort`` and
        ``tags`` on ``/discover/douban_*``; using the recommendation feed
        produces a different list even when both screens are labelled 豆瓣.
        """
        allowed_endpoints = {"douban_movies", "douban_tvs", "tmdb_movies", "tmdb_tvs", "bangumi"}
        endpoint_name = str(endpoint or "").strip().lower()
        if endpoint_name not in allowed_endpoints:
            raise MoviePilotServiceError("不支持的 MoviePilot 探索来源。")
        query_params = {
            key: str(value)
            for key, value in dict(parameters or {}).items()
            if value is not None and str(value).strip()
        }
        query_params["page"] = str(max(1, int(page or 1)))
        query_params["count"] = str(max(1, min(100, int(count or 30))))
        query = parse.urlencode(query_params)
        return {
            "result": self._request("GET", f"/discover/{endpoint_name}?{query}"),
            "transport": "discover-rest",
        }

    def get_discovery_source(self, source_names: tuple[str, ...], *, page: int = 1, count: int = 30) -> dict[str, Any]:
        """Read a configured MoviePilot discovery plugin without exposing its API path.

        MoviePilot v2 plugins register discovery sources dynamically.  The
        returned ``api_path`` can include a plugin key, so it stays server-side
        and is selected by its human-readable source name only.
        """
        wanted = {str(name or "").strip().casefold() for name in source_names if str(name or "").strip()}
        rows = self._extract_rows(self._request("GET", "/discover/source"))
        selected: dict[str, Any] | None = None
        for row in rows:
            if not isinstance(row, dict):
                continue
            if str(row.get("name") or "").strip().casefold() in wanted:
                selected = row
                break
        if not selected:
            readable = " / ".join(source_names)
            raise MoviePilotServiceError(f"MoviePilot 未启用“{readable}”探索插件。")
        raw_path = str(selected.get("api_path") or "").strip()
        parsed = parse.urlsplit(raw_path)
        path = parsed.path.lstrip("/")
        if parsed.scheme or parsed.netloc or not path.startswith("plugin/"):
            raise MoviePilotServiceError("MoviePilot 返回了不安全的探索插件路径。")
        parameters = dict(parse.parse_qsl(parsed.query, keep_blank_values=True))
        parameters.update({"page": str(max(1, int(page or 1))), "count": str(max(1, min(100, int(count or 30))) )})
        return {
            "result": self._request("GET", f"/{path}?{parse.urlencode(parameters)}"),
            "transport": "discover-plugin",
            "sourceName": str(selected.get("name") or ""),
        }

    @classmethod
    def is_read_tool(
        cls,
        name: str,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        """Accept read-only MCP tools without treating all subscriptions as writes."""
        normalized = str(name or "").strip().lower()
        if not normalized:
            return False
        if any(marker in normalized for marker in cls._WRITE_MARKERS):
            return False

        explicit_read_only = cls._read_only_hint(metadata)
        if explicit_read_only is not None:
            return explicit_read_only

        # Tool names are the reliable safety boundary. Descriptions are only
        # used for matching a requested domain after this classification.
        return normalized.startswith(cls._READ_PREFIXES)

    @staticmethod
    def _read_only_hint(metadata: dict[str, Any] | None) -> bool | None:
        if not isinstance(metadata, dict):
            return None
        annotations = metadata.get("annotations")
        candidates = (metadata, annotations) if isinstance(annotations, dict) else (metadata,)
        for source in candidates:
            for key in ("readOnly", "readonly", "read_only", "readOnlyHint"):
                value = source.get(key)
                if isinstance(value, bool):
                    return value
                if isinstance(value, str) and value.strip().lower() in {"true", "false"}:
                    return value.strip().lower() == "true"
        return None

    def capabilities(self) -> dict[str, Any]:
        tools = self.discover_tools()
        return {
            "ok": True,
            "toolCount": len(tools),
            "readToolCount": sum(1 for tool in tools if tool["readOnly"]),
            "tools": tools,
        }

    def query_first_read_tool(self, terms: Iterable[str]) -> dict[str, Any]:
        normalized_terms = tuple(str(term or "").strip().lower() for term in terms if str(term or "").strip())
        tools = self.discover_tools()
        for tool in tools:
            name = str(tool["name"])
            text = f"{name} {tool.get('description') or ''}".lower()
            if tool["readOnly"] and any(term in text for term in normalized_terms):
                result = self._call_read_tool(name)
                return {"ok": True, "tool": name, "result": result}
        available = [str(tool.get("name") or "") for tool in tools if tool.get("readOnly")]
        detail = "、".join(name for name in available[:8] if name)
        suffix = f" 当前已识别只读工具：{detail}。" if detail else ""
        return {
            "ok": False,
            "message": "MoviePilot 未发现可用于本次查询的只读工具，请确认已启用 MCP 并暴露订阅/任务查询工具。" + suffix,
        }

    def search_catalog(self, query: str) -> dict[str, Any]:
        """Use MoviePilot's catalog API independently of MCP tool naming."""
        keyword = str(query or "").strip()
        if not keyword:
            return {"ok": False, "message": "请输入影视名称。"}
        try:
            result = self._request("GET", "/media/search?" + parse.urlencode({"title": keyword, "type": "media", "page": 1, "count": 80}))
            if isinstance(result, dict) and result.get("success") is False:
                return {"ok": False, "message": "MoviePilot 作品搜索失败。"}
            return {"ok": True, "tool": "media.search", "query": keyword, "result": result}
        except MoviePilotHttpError as error:
            if error.status_code == 404:
                return self.query_search_tool(keyword)
            raise

    def query_search_tool(self, query: str) -> dict[str, Any]:
        keyword = str(query or "").strip()
        if not keyword:
            return {"ok": False, "message": "请提供要在 MoviePilot 中搜索的影视名称。"}

        ranked = sorted(
            (
                (self._search_tool_score(tool), tool)
                for tool in self.discover_tools()
                if tool.get("readOnly")
            ),
            key=lambda item: item[0],
            reverse=True,
        )
        if not ranked or ranked[0][0] <= 0:
            return {
                "ok": False,
                "message": "MoviePilot 未发现可安全调用的媒体搜索工具，请确认已启用 MCP 并暴露搜索工具。",
            }

        _, tool = ranked[0]
        tool_name = str(tool.get("name") or "")
        try:
            result = self._call_read_tool(
                tool_name,
                self._build_search_arguments(tool.get("inputSchema"), keyword),
            )
        except MoviePilotServiceError as exc:
            return {"ok": False, "tool": tool_name, "message": str(exc)}
        return {"ok": True, "tool": tool_name, "query": keyword, "result": result}

    def resolve_media_identity(
        self,
        title: str,
        *,
        year: str = "",
        media_type: str = "",
    ) -> dict[str, Any]:
        """Resolve a catalog card to the TMDB identity MoviePilot needs for PT search.

        Discovery feeds from video platforms often contain only the platform's
        own IDs.  ``search_torrents`` cannot use those IDs, so resolve the
        title through MoviePilot's safe metadata-search tool first.  This is a
        read-only operation and deliberately never falls back to
        ``search_subscribe``.
        """
        query = str(title or "").strip()
        if not query:
            return {"ok": False, "message": "缺少作品标题，无法确认 MoviePilot 媒体身份。"}
        searched = self.search_catalog(query)
        if not searched.get("ok"):
            return {"ok": False, "message": str(searched.get("message") or "MoviePilot 媒体识别失败。")}

        requested_year = str(year or "").strip()
        requested_type = self._normalize_media_type(str(media_type or ""))
        query_key = self._identity_title_key(query)
        candidates: list[tuple[int, dict[str, Any]]] = []
        for row in self.normalize_search_results(searched.get("result")):
            tmdb_id = str(row.get("tmdbId") or "").strip()
            if not tmdb_id.isdigit():
                continue
            candidate_type = self._normalize_media_type(str(row.get("mediaType") or ""))
            score = 0
            titles = (str(row.get("title") or ""), str(row.get("originalTitle") or ""))
            title_keys = [self._identity_title_key(value) for value in titles if value]
            if query_key and query_key in title_keys:
                score += 100
            elif query_key and any(query_key in value or value in query_key for value in title_keys if value):
                score += 35
            if requested_year and str(row.get("year") or "") == requested_year:
                score += 20
            if requested_type and candidate_type:
                if requested_type == candidate_type or {requested_type, candidate_type} <= {"tv", "anime"}:
                    score += 12
                else:
                    score -= 20
            candidates.append((score, row))

        if not candidates:
            return {"ok": False, "message": f"MoviePilot 未能为《{query}》找到带 TMDB ID 的媒体信息。"}
        candidates.sort(key=lambda value: value[0], reverse=True)
        _, best = candidates[0]
        best_type = self._normalize_media_type(str(best.get("mediaType") or ""))
        if best_type == "anime":
            best_type = "tv"
        if best_type not in {"movie", "tv"}:
            return {"ok": False, "message": f"MoviePilot 已找到《{query}》，但未能识别电影或电视剧类型。"}
        return {
            "ok": True,
            "tool": str(searched.get("tool") or ""),
            "identity": {
                "title": str(best.get("title") or query),
                "year": str(best.get("year") or requested_year),
                "mediaType": best_type,
                "tmdbId": str(best.get("tmdbId") or ""),
            },
        }

    def query_named_read_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Call one explicitly named, discovered read-only MCP tool."""
        requested = str(name or "").strip()
        tool = next((row for row in self.discover_tools() if row.get("name") == requested), None)
        if not tool and requested in {"query_subscribes", "query_download_tasks", "query_transfer_history", "get_search_results"}:
            return self._invoke_legacy_operation(requested, dict(arguments or {}))
        if not tool or not tool.get("readOnly"):
            return {"ok": False, "message": "MoviePilot 未暴露可安全调用的探索推荐工具。"}
        try:
            result = self._call_read_tool(requested, dict(arguments or {}))
        except MoviePilotServiceError as exc:
            return {"ok": False, "tool": requested, "message": str(exc)}
        return {"ok": True, "tool": requested, "result": result}

    def invoke_named_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Invoke any capability currently exposed by MoviePilot MCP."""
        requested = str(name or "").strip()
        tool = next((row for row in self.discover_tools() if row.get("name") == requested), None)
        if not tool:
            return self._invoke_legacy_operation(requested, dict(arguments or {}))
        is_read_only = bool(tool.get("readOnly"))
        call_arguments = dict(arguments or {})
        if requested == "get_search_results":
            # These fields only belong to our v3 cache facade.
            call_arguments.pop("tmdb_id", None)
            call_arguments.pop("media_type", None)
            call_arguments.pop("sort", None)
            # Older MCP servers paginate their cache. Collect every page before
            # sorting, so ordering is consistent when the UI changes pages.
            if arguments and arguments.get("sort"):
                call_arguments["page"] = 1
        try:
            result = self._call_read_tool(requested, call_arguments, timeout_seconds=180 if requested == "search_torrents" else None)
            if requested == "get_search_results" and arguments and arguments.get("sort"):
                source = self._torrent_result_source(result)
                pages = max(1, int(source.get("total_pages") or 1))
                if pages > 100:
                    raise MoviePilotServiceError("资源过多，请先缩小筛选范围再排序。")
                rows = list(source.get("results") or [])
                for page in range(2, pages + 1):
                    next_source = self._torrent_result_source(self._call_read_tool(requested, {**call_arguments, "page": page}))
                    rows.extend(next_source.get("results") or [])
                result = self._filter_cached_torrents({**source, "results": rows}, arguments)
        except MoviePilotServiceError as exc:
            return {"ok": False, "tool": requested, "message": str(exc)}
        return {"ok": True, "tool": requested, "readOnly": is_read_only, "result": result}

    def _invoke_legacy_operation(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        """Translate only existing workbench operations to the v3 MCP gateway.

        Mixed read/write gateway tools remain classified as writable globally;
        this narrow facade checks the exact discovered operation branch instead.
        """
        gateway, operation, parameters, read_only = "moviepilot_api", "", {}, True
        if name == "add_subscribe":
            media_id = args.get("tmdb_id") or args.get("douban_id")
            if not str(media_id or "").isdigit() or args.get("media_type") not in {"movie", "tv"}:
                return {"ok": False, "message": "订阅需要已确认的媒体编号与类型。"}
            operation, read_only = "subscription.add", False
            body = {"name": args.get("title"), "year": args.get("year"), "type": "电影" if args["media_type"] == "movie" else "电视剧", "media_id": str(media_id), "media_source": "themoviedb" if args.get("tmdb_id") else "douban"}
            if args.get("season") is not None:
                body["season"] = args["season"]
            parameters = {"body": body}
        elif name == "search_torrents":
            if not str(args.get("tmdb_id") or "").isdigit() or args.get("media_type") not in {"movie", "tv"}:
                return {"ok": False, "message": "资源搜索需要已确认的 TMDB 编号与类型。"}
            operation = "search.torrents"
            parameters = {"path_params": {"media_id": str(args["tmdb_id"])}, "query": {"media_source": "themoviedb", "mtype": "电影" if args["media_type"] == "movie" else "电视剧"}}
        elif name == "get_search_results":
            operation = "search.results"
        elif name == "add_download_tasks":
            # v3 requires the original candidate. Never turn an arbitrary URL
            # into a download request, or reuse a candidate from a stale list.
            cached = self._invoke_legacy_operation("get_search_results", {})
            reference = str(args.get("torrent_url") or "")
            rows = (cached.get("result") or {}).get("results", []) if isinstance(cached.get("result"), dict) else []
            candidate = next((row for row in rows if isinstance(row, dict) and isinstance(row.get("torrent_info"), dict) and self._torrent_reference(row["torrent_info"]) == reference), None)
            if not cached.get("ok") or not reference or not candidate:
                return {"ok": False, "message": "资源列表已失效，请重新搜索并选择资源。"}
            operation, read_only = "download.add", False
            body = {"torrent_in": dict(candidate["torrent_info"])}
            media = candidate.get("media_info") if isinstance(candidate.get("media_info"), dict) else {}
            if media.get("media_id") and media.get("media_source"):
                body.update(media_id=str(media["media_id"]), media_source=media["media_source"])
            for key in ("downloader", "save_path"):
                if args.get(key):
                    body[key] = args[key]
            parameters = {"body": body}
        elif name == "query_subscribes":
            operation = "subscription.list"
            parameters = {"query": {"page": max(1, int(args.get("page") or 1)), "count": 100}}
        elif name == "query_subscribe_history":
            operation = "subscription.history"
            parameters = {"path_params": {"mtype": "电影" if args.get("media_type") == "movie" else "电视剧"}, "query": {"page": 1, "count": 30}}
        elif name in {"search_subscribe", "delete_subscribe", "update_subscribe"}:
            read_only = False
            operation = {"search_subscribe": "subscription.search", "delete_subscribe": "subscription.delete", "update_subscribe": "subscription.status.update"}[name]
            parameters = {"path_params": {"subid" if name == "update_subscribe" else "subscribe_id": args.get("subscribe_id")}}
            if name == "update_subscribe":
                if args.get("state") not in {"R", "S"}:
                    return {"ok": False, "message": "订阅状态无效。"}
                parameters["query"] = {"state": args["state"]}
        elif name in {"query_download_tasks", "update_download_tasks", "delete_download_tasks"}:
            gateway = "downloader_operation"
            if name == "query_download_tasks":
                operation = "tasks.list"
                parameters = {"arguments": {"limit": 100, **({"status": args["status"]} if args.get("status") not in {None, "all"} else {})}}
            else:
                read_only = False
                operation = "tasks.delete" if name == "delete_download_tasks" else {"start": "tasks.start", "stop": "tasks.stop"}.get(args.get("action"), "")
                parameters = {"arguments": {"task_id": args.get("hash")}}
                if name == "delete_download_tasks":
                    parameters["arguments"]["delete_files"] = bool(args.get("delete_files"))
            if args.get("downloader"):
                parameters["client"] = args["downloader"]
        elif name == "query_transfer_history":
            operation = "transfer.history"
            parameters = {"query": {"page": max(1, int(args.get("page") or 1)), "count": 30}}
            if args.get("status") in {"success", "failed"}:
                parameters["query"]["status"] = args["status"] == "success"
        if not operation:
            return {"ok": False, "message": "当前 MoviePilot 未提供此功能。"}
        tool = next((row for row in self.discover_tools() if row.get("name") == gateway), None)
        branch = next((row for row in (tool or {}).get("inputSchema", {}).get("oneOf", []) if row.get("title") == operation), None)
        if not branch or (read_only and "safe_read" not in branch.get("description", "")):
            return {"ok": False, "message": "当前 MoviePilot 未提供此功能。"}
        selector = "action" if gateway == "downloader_operation" else "operation_id"
        try:
            # Large resource lists are truncated by v3's MCP gateway. Use the
            # matching REST endpoint only after verifying its discovered branch.
            if operation == "search.torrents":
                path = "/search/media/" + parse.quote(parameters["path_params"]["media_id"], safe="")
                result = self._request("GET", path + "?" + parse.urlencode(parameters["query"]), timeout_seconds=180)
            elif operation == "search.results":
                result = self._request("GET", "/search/last/context")
            elif operation == "download.add":
                result = self._request("POST", "/download/add", parameters["body"])
            else:
                result = self._call_read_tool(gateway, {selector: operation, **parameters})
            # Current gateways wrap data.result; failures must not look like empty lists.
            for _ in range(8):
                if isinstance(result, str):
                    try:
                        result = json.loads(result)
                    except ValueError:
                        break
                if not isinstance(result, dict):
                    break
                if result.get("tool_result_truncated"):
                    return {"ok": False, "message": "MoviePilot 返回的数据被截断，请减少筛选范围后重试。"}
                if result.get("success") is False or result.get("isError") is True:
                    return {"ok": False, "message": "MoviePilot 操作失败，请检查对应服务配置。"}
                if "result" in result:
                    result = result["result"]
                elif "data" in result:
                    result = result["data"]
                else:
                    break
            if name == "query_subscribes" and isinstance(result, list):
                status = str(args.get("status") or "all").upper()
                kind = args.get("media_type", "all")
                result = [row for row in result if isinstance(row, dict) and (status == "ALL" or str(row.get("state", "")).upper() == status) and (kind == "all" or self._normalize_media_type(row.get("type")) == kind) and (not args.get("tmdb_id") or str(row.get("tmdb_id") or (row.get("media_id") if row.get("media_source") == "themoviedb" else "")) == str(args["tmdb_id"])) and (not args.get("douban_id") or str(row.get("douban_id") or (row.get("media_id") if row.get("media_source") == "douban" else "")) == str(args["douban_id"]))]
            if name == "get_search_results" and isinstance(result, dict):
                result = self._filter_cached_torrents(result, args)
            return {"ok": True, "tool": gateway, "readOnly": read_only, "result": result}
        except MoviePilotServiceError as error:
            return {"ok": False, "message": str(error)}

    @classmethod
    def _filter_cached_torrents(cls, result: dict[str, Any], args: dict[str, Any]) -> dict[str, Any]:
        """Keep the legacy resource filters and pagination for v3 full lists."""
        rows = result.get("results") if isinstance(result.get("results"), list) else []
        aliases = {"site": ("site_name", "site"), "season": ("season", "season_episode"), "free_state": ("free_state", "volume_factor"), "resolution": ("resolution", "resource_pix"), "edition": ("edition",), "video_code": ("video_encode", "videoCodec"), "release_group": ("resource_team", "release_group")}
        selected, identity_rows = [], []
        seen: set[str] = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            torrent = row.get("torrent_info") if isinstance(row.get("torrent_info"), dict) else {}
            fields = {key: value for field in ("media_info", "meta_info", "torrent_info") if isinstance(row.get(field), dict) for key, value in row[field].items()}
            media = row.get("media_info") if isinstance(row.get("media_info"), dict) else {}
            row_id = cls._first_text(media, "tmdb_id", "tmdbId") or (cls._first_text(media, "media_id") if media.get("media_source") == "themoviedb" else "")
            if args.get("tmdb_id") and str(args["tmdb_id"]) != row_id:
                continue
            kind = cls._normalize_media_type(media.get("type") or media.get("media_type"))
            if args.get("media_type") and kind in {"movie", "tv"} and args["media_type"] != kind:
                continue
            reference = cls._torrent_reference(torrent)
            if not reference or reference in seen:
                continue
            seen.add(reference)
            identity_rows.append(row)
            fields["free_state"] = cls._resource_free_state(torrent)
            if any(str(args[key]) != (fields["free_state"] if key == "free_state" else cls._first_text(fields, *keys)) for key, keys in aliases.items() if args.get(key) not in (None, "")):
                continue
            if args.get("title_pattern") and str(args["title_pattern"]).casefold() not in cls._first_text(fields, "title").casefold():
                continue
            selected.append(row)
        sort = str(args.get("sort") or "original")
        if sort in cls.RESOURCE_SORTS and sort != "original":
            field, direction = sort.rsplit("_", 1)
            def value(row: dict[str, Any]) -> int | float | None:
                torrent = row.get("torrent_info") if isinstance(row.get("torrent_info"), dict) else {}
                meta = row.get("meta_info") if isinstance(row.get("meta_info"), dict) else {}
                if field == "size":
                    return cls._resource_size_bytes(torrent.get("size"))
                if field == "published":
                    return cls._resource_timestamp(cls._first_text(torrent, "pubdate", "publish_time", "published_at"))
                if field == "resolution":
                    return cls._resource_resolution(cls._first_text(meta, "resource_pix", "resolution"))
                return cls._resource_count(cls._first_text(torrent, "seeders") if field == "seeders" else cls._first_text(torrent, "peers", "leechers"))
            known = [(row, value(row)) for row in selected]
            selected = [row for row, _ in sorted((pair for pair in known if pair[1] is not None), key=lambda pair: pair[1], reverse=direction == "desc")] + [row for row, number in known if number is None]
        # An internal download lookup omits page and needs the complete list.
        page = max(1, int(args.get("page") or 1))
        paged = selected[(page - 1) * 50:page * 50] if "page" in args else selected
        options = {label: sorted({cls._resource_free_state(row.get("torrent_info") or {}) if key == "free_state" else cls._first_text({k:v for field in ("torrent_info", "media_info", "meta_info") if isinstance(row.get(field), dict) for k,v in row[field].items()}, *aliases[key]) for row in identity_rows} - {""}) for label, key in (("site", "site"), ("freeState", "free_state"), ("resolution", "resolution"), ("edition", "edition"))}
        return {**result, "results": paged, "total_count": len(selected), "page": page, "total_pages": max(1, (len(selected) + 49) // 50), "filter_options": options, "verified_tmdb_id": str(args.get("tmdb_id") or ""), "sort": sort}

    @staticmethod
    def _resource_size_bytes(value: Any) -> int | None:
        if isinstance(value, bool) or value is None:
            return None
        match = re.fullmatch(r"([\d,]+(?:\.\d+)?)\s*(B|bytes?|[KMGTPE]i?B|字节)?", str(value).strip(), re.IGNORECASE)
        if not match:
            return None
        try:
            number = float(match[1].replace(",", ""))
        except ValueError:
            return None
        unit = (match[2] or "B").upper()
        power = "KMGTPE".find(unit[0]) + 1 if unit[0] in "KMGTPE" else 0
        size = number * 1024 ** power
        return int(size) if math.isfinite(size) and size >= 0 else None

    @staticmethod
    def _resource_count(value: Any) -> int | None:
        if isinstance(value, bool) or value is None:
            return None
        match = re.fullmatch(r"([\d,]+(?:\.\d+)?)\s*([KM])?", str(value).strip(), re.IGNORECASE)
        if not match:
            return None
        try:
            number = float(match[1].replace(",", "")) * {"K": 1000, "M": 1000000, "": 1}[(match[2] or "").upper()]
        except ValueError:
            return None
        return int(number) if math.isfinite(number) and number >= 0 else None

    @staticmethod
    def _resource_timestamp(value: Any) -> float | None:
        try:
            text = str(value or "").strip()
            if re.fullmatch(r"\d+(?:\.\d+)?", text):
                stamp = float(text)
                return (stamp / 1000 if stamp > 100000000000 else stamp) if math.isfinite(stamp) else None
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            return parsed.replace(tzinfo=timezone.utc).timestamp() if parsed.tzinfo is None else parsed.timestamp()
        except (TypeError, ValueError, OverflowError):
            return None

    @staticmethod
    def _resource_resolution(value: str) -> int | None:
        match = re.search(r"(\d{3,4})[pi]", value, re.IGNORECASE)
        if match:
            return int(match[1])
        return {"8K": 4320, "4K": 2160, "2K": 1080}.get(value.upper())

    @classmethod
    def _resource_free_state(cls, torrent: dict[str, Any]) -> str:
        text = cls._first_text(torrent, "free_state", "freeState", "volume_factor")
        try:
            factor = float(text)
            if 0 <= factor <= 1:
                return "免费" if factor == 0 else "正常" if factor == 1 else f"{factor * 100:g}%"
        except ValueError:
            pass
        return {"FREE": "免费", "NORMAL": "正常"}.get(text.upper(), text)

    @classmethod
    def _torrent_result_source(cls, value: Any) -> dict[str, Any]:
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                return {}
        if isinstance(value, dict):
            if isinstance(value.get("results"), list):
                return value
            for key in ("result", "data", "content", "text"):
                found = cls._torrent_result_source(value.get(key))
                if found:
                    return found
        elif isinstance(value, list):
            for child in value:
                found = cls._torrent_result_source(child)
                if found:
                    return found
        return {}

    @classmethod
    def _torrent_reference(cls, torrent: dict[str, Any]) -> str:
        legacy = cls._first_text(torrent, "torrent_url", "torrentUrl", "download_url", "downloadUrl")
        if legacy:
            return legacy
        enclosure = cls._first_text(torrent, "enclosure")
        # v3 enclosures can contain site passkeys. The browser only gets an
        # opaque reference; the original candidate stays on the server.
        return "mp:" + hashlib.sha256((str(torrent.get("site") or "") + "|" + enclosure).encode()).hexdigest() if enclosure else ""

    @classmethod
    def public_result(cls, payload: Any, *, max_depth: int = 7, max_items: int = 120) -> Any:
        """Keep useful MCP results while never reflecting credentials to the UI."""
        secret_markers = ("password", "passwd", "cookie", "token", "apikey", "api_key", "authorization", "secret", "rss", "passkey")

        def clean(value: Any, depth: int = 0) -> Any:
            if depth >= max_depth:
                return "…"
            if isinstance(value, dict):
                result: dict[str, Any] = {}
                for index, (key, child) in enumerate(value.items()):
                    if index >= max_items:
                        result["truncated"] = True
                        break
                    text_key = str(key)
                    if any(marker in text_key.lower() for marker in secret_markers):
                        result[text_key] = "[已隐藏]"
                    else:
                        result[text_key] = clean(child, depth + 1)
                return result
            if isinstance(value, (list, tuple)):
                rows = [clean(child, depth + 1) for child in value[:max_items]]
                return rows + (["…"] if len(value) > max_items else [])
            if isinstance(value, str):
                text = value[:12000]
                # Several MoviePilot tools wrap JSON in an MCP text/result
                # string. Parse it before returning so nested credentials do
                # not bypass the dict-key redaction above.
                if text[:1] in {"{", "["}:
                    try:
                        decoded = json.loads(text)
                    except (TypeError, ValueError):
                        decoded = None
                    if isinstance(decoded, (dict, list)):
                        return clean(decoded, depth + 1)
                text = re.sub(
                    r'(?i)("?(?:password|passwd|cookie|token|apikey|api_key|authorization|secret)"?\s*[:=]\s*["\']?)([^,\s"\'}\]]+)',
                    r"\1[已隐藏]",
                    text,
                )
                return text + ("…" if len(value) > 12000 else "")
            if value is None or isinstance(value, (bool, int, float)):
                return value
            return str(value)[:12000]

        return clean(payload)

    @classmethod
    def normalize_search_results(cls, payload: Any) -> list[dict[str, Any]]:
        """Turn MoviePilot MCP's varied search payloads into safe catalog cards."""
        rows = cls._search_rows_from_payload(payload)
        results: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in rows:
            item = cls._normalize_search_row(row)
            if not item:
                continue
            key = f"{item['mediaType']}|{item['tmdbId'] or item['imdbId'] or (item['title'], item['year'])}"
            if key in seen:
                continue
            seen.add(key)
            results.append(item)
        return results[:80]

    @classmethod
    def normalize_torrent_results(cls, payload: Any, *, tmdb_id: str = "") -> dict[str, Any]:
        """Normalize MoviePilot's cached ``get_search_results`` response."""
        source = cls._torrent_result_source(payload)
        requested_id = str(tmdb_id or "").strip()
        items: list[dict[str, Any]] = []
        for index, row in enumerate(source.get("results") if isinstance(source.get("results"), list) else []):
            if not isinstance(row, dict):
                continue
            torrent = row.get("torrent_info") if isinstance(row.get("torrent_info"), dict) else {}
            media = row.get("media_info") if isinstance(row.get("media_info"), dict) else {}
            meta = row.get("meta_info") if isinstance(row.get("meta_info"), dict) else {}
            row_tmdb = cls._first_text(media, "tmdb_id", "tmdbId")
            if not row_tmdb and media.get("media_source") == "themoviedb":
                row_tmdb = cls._first_text(media, "media_id")
            if requested_id and row_tmdb != requested_id:
                continue
            reference = cls._torrent_reference(torrent)
            if not reference:
                continue
            items.append({
                "id": f"{reference}|{index}",
                "reference": reference,
                "title": cls._first_text(torrent, "title") or cls._first_text(media, "title"),
                "site": cls._first_text(torrent, "site_name", "site", "siteName"),
                "size": cls._first_text(torrent, "size"),
                "sizeBytes": cls._resource_size_bytes(torrent.get("size")),
                "seeders": cls._first_text(torrent, "seeders"),
                "seedersCount": cls._resource_count(torrent.get("seeders")),
                "peers": cls._first_text(torrent, "peers", "leechers"),
                "peersCount": cls._resource_count(cls._first_text(torrent, "peers", "leechers")),
                "freeState": cls._resource_free_state(torrent),
                "freeUntil": cls._first_text(torrent, "freedate_diff", "free_until", "freeUntil"),
                "publishedAt": cls._first_text(torrent, "pubdate", "publish_time", "published_at"),
                "publishedTimestamp": cls._resource_timestamp(cls._first_text(torrent, "pubdate", "publish_time", "published_at")),
                "resolution": cls._first_text(meta, "resource_pix", "resolution"),
                "videoCodec": cls._first_text(meta, "video_encode", "videoCodec"),
                "edition": cls._first_text(meta, "edition"),
                "releaseGroup": cls._first_text(meta, "resource_team", "release_group", "releaseGroup"),
                "season": cls._first_text(media, "season") or cls._first_text(meta, "season_episode"),
                "pageUrl": cls._safe_url(cls._first_text(torrent, "page_url", "pageUrl", "details")),
            })
        filters = source.get("filter_options") if isinstance(source.get("filter_options"), dict) else {}
        return {
            "items": items,
            # MoviePilot's cached total covers the entire previous search.  Once
            # a caller asks for one TMDB item, that raw number can describe a
            # different title and must not be presented as its result count.
            "totalCount": int(source.get("total_count") or 0) if requested_id and source.get("verified_tmdb_id") == requested_id else len(items) if requested_id else int(source.get("total_count") or len(items) or 0),
            "page": int(source.get("page") or 1),
            "totalPages": int(source.get("total_pages") or 1),
            "filters": cls.public_result(filters),
        }

    @classmethod
    def normalize_media_detail(cls, payload: Any, fallback: dict[str, Any] | None = None) -> dict[str, Any]:
        """Normalize ``query_media_detail`` output without leaking provider payloads.

        MoviePilot versions return either a media object directly or a JSON text
        MCP content block.  Keeping this conversion here lets the browser use a
        stable, deliberately read-only detail model.
        """
        rows = cls._search_rows_from_payload(payload)
        row = dict(rows[0]) if rows else {}
        fallback = dict(fallback or {})
        base = cls._normalize_search_row(row) or {}
        for key, value in fallback.items():
            if value not in (None, "", [], {}) and base.get(key) in (None, "", [], {}):
                base[key] = value
        if not base.get("title"):
            base["title"] = cls._first_text(row, "title", "name") or str(fallback.get("title") or "")
        if not base.get("mediaType") or base.get("mediaType") == "other":
            base["mediaType"] = cls._normalize_media_type(cls._first_text(row, "media_type", "mediaType", "type")) or str(fallback.get("mediaType") or "other")
        base["tagline"] = cls._first_text(row, "tagline", "tag_line", "slogan")
        base["runtime"] = cls._first_text(row, "runtime", "run_time", "duration", "runtime_minutes")
        base["genres"] = cls._text_list(row.get("genres") or row.get("genre_names") or row.get("genre"))
        base["status"] = cls._first_text(row, "status", "release_status")
        base["releaseDate"] = cls._first_text(row, "release_date", "releaseDate", "premiere_date", "premiereDate", "first_air_date")
        base["digitalReleaseDate"] = cls._first_text(row, "digital_release_date", "digitalReleaseDate")
        base["originalLanguage"] = cls._first_text(row, "original_language", "originalLanguage", "language")
        base["countries"] = cls._text_list(row.get("production_countries") or row.get("countries") or row.get("country"))
        base["productionCompanies"] = cls._text_list(row.get("production_companies") or row.get("productionCompanies") or row.get("companies"))
        credits = row.get("credits") if isinstance(row.get("credits"), dict) else {}
        base["credits"] = {
            "directors": cls._text_list(row.get("directors") or row.get("director") or credits.get("directors")),
            "writers": cls._text_list(row.get("writers") or row.get("writer") or credits.get("writers")),
            "creators": cls._text_list(row.get("creators") or row.get("creator") or credits.get("creators")),
            "cast": cls._text_list(row.get("actors") or row.get("cast") or credits.get("cast")),
        }
        seasons = row.get("seasons") or row.get("season_list") or []
        base["seasons"] = [
            {
                "number": cls._first_text(season, "season_number", "seasonNumber", "number"),
                "name": cls._first_text(season, "name", "title"),
                "episodeCount": cls._first_text(season, "episode_count", "episodeCount", "episodes"),
            }
            for season in seasons if isinstance(season, dict)
        ][:30] if isinstance(seasons, list) else []
        return base

    @classmethod
    def normalize_tmdb_media_detail(cls, payload: Any, *, media_type: str = "") -> dict[str, Any]:
        """Return the presentation-safe fields used by the MoviePilot detail view.

        MoviePilot's MCP response is useful for its library state, but some
        versions intentionally return only a small media card.  TMDB is the
        richer metadata source for localized title, original title, overview,
        artwork and credits.  This method keeps the browser independent of
        TMDB's wire format.
        """
        row = payload if isinstance(payload, dict) else {}
        is_tv = str(media_type or "").lower() in {"tv", "anime", "series"}
        release_date = cls._first_text(row, "first_air_date", "release_date") if is_tv else cls._first_text(row, "release_date", "first_air_date")
        year_match = re.search(r"(?:19|20)\d{2}", release_date)
        vote_average = cls._first_text(row, "vote_average")
        try:
            rating = round(float(vote_average), 1) if vote_average else None
        except (TypeError, ValueError):
            rating = None
        external_ids = row.get("external_ids") if isinstance(row.get("external_ids"), dict) else {}
        countries = cls._text_list(row.get("production_countries"))
        if not countries:
            countries = cls._text_list(row.get("origin_country"))
        credits = row.get("credits") if isinstance(row.get("credits"), dict) else {}
        crew = credits.get("crew") if isinstance(credits.get("crew"), list) else []
        cast = credits.get("cast") if isinstance(credits.get("cast"), list) else []

        def people(job: str) -> list[str]:
            return [cls._first_text(member, "name") for member in crew if isinstance(member, dict) and cls._first_text(member, "job") == job and cls._first_text(member, "name")]

        def image_url(value: str) -> str:
            url = cls._safe_url(value)
            if url:
                return url
            return f"https://image.tmdb.org/t/p/original{value}" if str(value or "").startswith("/") else ""

        seasons = row.get("seasons") if isinstance(row.get("seasons"), list) else []
        return {
            "title": cls._first_text(row, "name", "title"),
            "originalTitle": cls._first_text(row, "original_name", "original_title"),
            "year": year_match.group(0) if year_match else "",
            "mediaType": "tv" if is_tv else "movie",
            "rating": rating,
            "overview": cls._first_text(row, "overview"),
            "tagline": cls._first_text(row, "tagline"),
            "posterUrl": image_url(cls._first_text(row, "poster_path", "posterUrl")),
            "backdropUrl": image_url(cls._first_text(row, "backdrop_path", "backdropUrl")),
            "tmdbId": cls._first_text(row, "id", "tmdb_id", "tmdbId"),
            "imdbId": cls._first_text(external_ids, "imdb_id", "imdbId"),
            "runtime": cls._first_text(row, "episode_run_time", "runtime"),
            "genres": cls._text_list(row.get("genres")),
            "status": cls._first_text(row, "status"),
            "releaseDate": release_date,
            "originalLanguage": cls._first_text(row, "original_language"),
            "countries": countries,
            "productionCompanies": cls._text_list(row.get("production_companies")),
            "credits": {
                "directors": people("Director"),
                "writers": people("Writer") + people("Screenplay"),
                "creators": cls._text_list(row.get("created_by")),
                "cast": cls._text_list(cast),
            },
            "seasons": [
                {
                    "number": cls._first_text(season, "season_number"),
                    "name": cls._first_text(season, "name"),
                    "episodeCount": cls._first_text(season, "episode_count"),
                }
                for season in seasons if isinstance(season, dict)
            ][:30],
        }

    @staticmethod
    def merge_media_details(base: dict[str, Any], preferred: dict[str, Any]) -> dict[str, Any]:
        """Merge non-empty TMDB fields over MoviePilot fields, including credits."""
        merged = dict(base or {})
        for key, value in (preferred or {}).items():
            if key == "credits":
                current = dict(merged.get("credits") or {})
                for credit_key, credit_value in (value or {}).items():
                    if credit_value:
                        current[credit_key] = credit_value
                merged["credits"] = current
            elif value not in (None, "", [], {}):
                merged[key] = value
        return merged

    @staticmethod
    def _text_list(value: Any) -> list[str]:
        if isinstance(value, str):
            return [part.strip() for part in re.split(r"[,、/|]", value) if part.strip()]
        if isinstance(value, dict):
            value = [value]
        if not isinstance(value, list):
            return []
        output: list[str] = []
        for row in value:
            text = MoviePilotServiceAdapter._first_text(row, "name", "title", "person_name", "personName") if isinstance(row, dict) else str(row or "").strip()
            if text and text not in output:
                output.append(text)
        return output

    @classmethod
    def _search_rows_from_payload(cls, payload: Any) -> list[dict[str, Any]]:
        def decode(value: Any) -> Any:
            if not isinstance(value, str):
                return value
            text = value.strip()
            if not text:
                return value
            try:
                return json.loads(text)
            except (TypeError, ValueError):
                match = re.search(r"(\[[\s\S]*\]|\{[\s\S]*\})", text)
                if not match:
                    return value
                try:
                    return json.loads(match.group(1))
                except (TypeError, ValueError):
                    return value

        def visit(value: Any, output: list[dict[str, Any]]) -> None:
            value = decode(value)
            if isinstance(value, list):
                for child in value:
                    visit(child, output)
                return
            if not isinstance(value, dict):
                return
            if cls._looks_like_search_row(value):
                output.append(value)
                return
            for key in ("result", "data", "items", "results", "medias", "media", "content"):
                child = value.get(key)
                if child is not None:
                    visit(child, output)
            text = value.get("text")
            if text is not None:
                visit(text, output)

        output: list[dict[str, Any]] = []
        visit(payload, output)
        return output

    @staticmethod
    def _looks_like_search_row(row: dict[str, Any]) -> bool:
        return any(
            str(row.get(key) or "").strip()
            for key in ("title", "name", "media_name", "mediaName", "title_zh", "title_cn", "original_title")
        )

    @classmethod
    def _normalize_search_row(cls, row: dict[str, Any]) -> dict[str, Any] | None:
        title = cls._first_text(row, "title", "name", "media_name", "mediaName", "title_zh", "title_cn")
        if not title:
            return None
        providers = row.get("provider_ids") or row.get("providerIds") or row.get("providers") or {}
        providers = providers if isinstance(providers, dict) else {}
        media_type = cls._normalize_media_type(cls._first_text(row, "media_type", "mediaType", "type", "category", "kind"))
        year = cls._first_text(row, "year", "release_year", "releaseYear", "production_year", "productionYear", "date")
        year_match = re.search(r"(?:19|20)\d{2}", year)
        rating = cls._first_text(row, "rating", "vote_average", "voteAverage", "score", "tmdb_rating")
        try:
            rating_number = round(float(rating), 1) if rating else None
        except (TypeError, ValueError):
            rating_number = None
        return {
            "title": title,
            "originalTitle": cls._first_text(row, "original_title", "originalTitle", "title_original", "en_title"),
            "year": year_match.group(0) if year_match else "",
            "mediaType": media_type,
            "rating": rating_number,
            "overview": cls._first_text(row, "overview", "description", "summary", "plot", "intro"),
            "genres": cls._text_list(row.get("genres") or row.get("genre_names") or row.get("genre")),
            "posterUrl": cls._safe_url(cls._first_text(row, "poster_path", "posterPath", "poster", "poster_url", "posterUrl", "image", "image_url", "imageUrl")),
            "backdropUrl": cls._safe_url(cls._first_text(row, "backdrop_path", "backdropPath", "backdrop", "backdrop_url", "backdropUrl")),
            "tmdbId": cls._first_text(row, "tmdb_id", "tmdbId") or cls._first_text(providers, "tmdb", "Tmdb", "TMDB") or (cls._first_text(row, "media_id") if row.get("media_source") == "themoviedb" else ""),
            "imdbId": cls._first_text(row, "imdb_id", "imdbId") or cls._first_text(providers, "imdb", "Imdb", "IMDB"),
            "externalUrl": cls._safe_url(cls._first_text(row, "url", "link", "web_url", "webUrl", "detail_url", "detailUrl")),
        }

    @staticmethod
    def _first_text(row: dict[str, Any], *keys: str) -> str:
        for key in keys:
            value = row.get(key)
            if value is not None and str(value).strip():
                return str(value).strip()
        return ""

    @staticmethod
    def _safe_url(value: str) -> str:
        url = str(value or "").strip()
        return url if re.match(r"^https?://", url, flags=re.IGNORECASE) else ""

    @staticmethod
    def _identity_title_key(value: str) -> str:
        return re.sub(r"[^\w\u4e00-\u9fff]+", "", str(value or "").casefold())

    @staticmethod
    def _normalize_media_type(value: str) -> str:
        raw = str(value or "").strip().lower()
        if any(token in raw for token in ("anime", "animation", "动漫", "动画")):
            return "anime"
        if any(token in raw for token in ("tv", "series", "show", "电视剧", "剧集")):
            return "tv"
        if any(token in raw for token in ("movie", "film", "电影")):
            return "movie"
        return "other"

    def _call_read_tool(self, name: str, arguments: dict[str, Any] | None = None, *, timeout_seconds: int | None = None) -> Any:
        """Call a read-only MCP tool across MoviePilot REST payload variants.

        MoviePilot releases have used both ``name`` and ``tool_name`` in their
        REST gateway models. Only a validation failure may trigger the next
        shape, so this never retries a failed read for authentication, network,
        or tool-execution reasons.
        """
        call_arguments = dict(arguments or {})
        payloads = (
            {"name": name, "arguments": call_arguments},
            {"tool_name": name, "arguments": call_arguments},
            {"name": name, "params": call_arguments},
            {"tool_name": name, "params": call_arguments},
        )
        last_error: MoviePilotHttpError | None = None
        for payload in payloads:
            try:
                return self._request("POST", "/mcp/tools/call", payload, **({"timeout_seconds": timeout_seconds} if timeout_seconds is not None else {}))
            except MoviePilotHttpError as exc:
                if exc.status_code != 422:
                    raise
                last_error = exc
        raise MoviePilotServiceError(
            "MoviePilot MCP 工具调用格式不兼容（HTTP 422）。请升级 MoviePilot 后重试。"
        ) from last_error

    @classmethod
    def _search_tool_score(cls, tool: dict[str, Any]) -> int:
        name = str(tool.get("name") or "").lower()
        description = str(tool.get("description") or "").lower()
        text = f"{name} {description}"
        if any(marker in text for marker in cls._WRITE_MARKERS):
            return -1

        score = 0
        if name in {"search_media", "search_medias", "search_media_info"}:
            score += 100
        if any(token in text for token in ("search", "query", "find", "lookup", "搜索", "查找")):
            score += 20
        if any(token in text for token in ("media", "movie", "tv", "影视", "电影", "电视剧")):
            score += 10
        return score

    @staticmethod
    def _build_search_arguments(input_schema: Any, keyword: str) -> dict[str, Any]:
        schema = input_schema if isinstance(input_schema, dict) else {}
        properties = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
        for field_name in (
            "keyword",
            "query",
            "search",
            "title",
            "name",
            "media_name",
            "mediaName",
        ):
            if field_name in properties:
                return {field_name: keyword}
        if properties:
            return {str(next(iter(properties))): keyword}
        return {"query": keyword}

    @staticmethod
    def _tool_input_schema(row: dict[str, Any]) -> dict[str, Any]:
        for key in ("inputSchema", "input_schema", "parameters", "paramsSchema"):
            value = row.get(key)
            if isinstance(value, str):
                try:
                    value = json.loads(value)
                except (TypeError, ValueError):
                    continue
            if isinstance(value, dict):
                nested = value.get("inputSchema")
                return nested if isinstance(nested, dict) else value
        function = row.get("function")
        if isinstance(function, dict):
            return MoviePilotServiceAdapter._tool_input_schema(function)
        return {}

    def _request(self, method: str, path: str, payload: dict[str, Any] | None = None, *, timeout_seconds: int | None = None) -> Any:
        base = self.api_base_url
        token = str(self._config.get("apiToken") or "").strip()
        if not base or not token:
            raise MoviePilotServiceError("MoviePilot 地址或 API Token 未配置。")
        url = f"{base}{path}"
        headers = {"X-API-KEY": token, "Accept": "application/json"}
        timeout = int(timeout_seconds or self._config.get("timeoutSeconds") or 12)
        if self._transport:
            return self._transport(method, url, headers, payload, timeout)
        body = None
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = request.Request(url, data=body, headers=headers, method=method)
        try:
            with request.urlopen(req, timeout=timeout) as response:  # nosec B310 - user-managed private service endpoint
                raw = response.read().decode("utf-8", errors="replace")
        except error.HTTPError as exc:
            raise MoviePilotHttpError(exc.code) from exc
        except TimeoutError as exc:
            raise MoviePilotServiceError(f"MoviePilot 请求超时（已等待 {timeout} 秒），请稍后重试或检查站点响应。") from exc
        except error.URLError as exc:
            raise MoviePilotServiceError("无法连接 MoviePilot，请检查地址、网络和反向代理。") from exc
        except OSError as exc:
            raise MoviePilotServiceError("MoviePilot 请求失败，请检查服务是否可访问。") from exc
        try:
            return json.loads(raw) if raw else {}
        except json.JSONDecodeError as exc:
            raise MoviePilotServiceError("MoviePilot 返回了非 JSON 响应。") from exc

    @staticmethod
    def _extract_rows(payload: Any) -> list[Any]:
        if isinstance(payload, list):
            return payload
        if not isinstance(payload, dict):
            return []
        for key in ("tools", "data", "items", "result"):
            value = payload.get(key)
            if isinstance(value, list):
                return value
            if isinstance(value, dict):
                nested = value.get("tools") or value.get("items")
                if isinstance(nested, list):
                    return nested
        return []
