"""Bounded, read-only discovery filters and exact media-library matching."""
from __future__ import annotations

import re
import concurrent.futures
import urllib.error
import urllib.parse

from backend_modules.moviepilot_service_adapter import MoviePilotServiceAdapter

MOVIE_GENRES = {"动作": 28, "冒险": 12, "动画": 16, "喜剧": 35, "犯罪": 80, "纪录": 99, "剧情": 18, "家庭": 10751, "奇幻": 14, "历史": 36, "恐怖": 27, "音乐": 10402, "悬疑": 9648, "爱情": 10749, "科幻": 878, "惊悚": 53, "战争": 10752, "西部": 37}
TV_GENRES = {"动作冒险": 10759, "动画": 16, "喜剧": 35, "犯罪": 80, "纪录": 99, "剧情": 18, "家庭": 10751, "儿童": 10762, "悬疑": 9648, "真人秀": 10764, "科幻奇幻": 10765, "战争政治": 10768, "西部": 37}


def tmdb_discovery_path(payload):
    media_type = str(payload.get("mediaType") or "movie")
    if media_type not in {"movie", "tv"}:
        raise ValueError("请选择电影或电视剧。")
    page = int(payload.get("page") or 1)
    if not 1 <= page <= 500:
        raise ValueError("页码需要在 1–500 之间。")
    query = str(payload.get("query") or "").strip()[:100]
    filters = payload.get("filters", {})
    if not isinstance(filters, dict):
        raise ValueError("筛选条件无效。")
    params = {"language": "zh-CN", "page": page, "include_adult": "false"}
    if query:
        if re.fullmatch(r"[1-9]\d{0,8}", query):
            return f"/{media_type}/{query}?language=zh-CN", media_type, page, True
        params["query"] = query
        year = str(filters.get("year") or "")
        if re.fullmatch(r"(?:19|20)\d{2}", year):
            params["year" if media_type == "movie" else "first_air_date_year"] = year
        return f"/search/{media_type}?{urllib.parse.urlencode(params)}", media_type, page, False
    sort = str(filters.get("sortBy") or "popularity.desc")
    if sort not in {f"{key}.{direction}" for key in ("popularity", "vote_average", "date") for direction in ("asc", "desc")}:
        raise ValueError("排序方式无效。")
    params["sort_by"] = sort.replace("date.", "primary_release_date." if media_type == "movie" else "first_air_date.")
    genre = str(filters.get("genre") or "")
    genres = TV_GENRES if media_type == "tv" else MOVIE_GENRES
    if genre:
        if genre not in genres:
            raise ValueError("所选风格不适用于当前类型。")
        params["with_genres"] = genres[genre]
    language = str(filters.get("language") or "")
    if language:
        if language not in {"zh", "en", "ja", "ko", "fr", "de", "es", "it", "ru", "pt", "hi", "th"}:
            raise ValueError("语言筛选无效。")
        params["with_original_language"] = language
    year = str(filters.get("year") or "")
    if year:
        if not re.fullmatch(r"(?:19|20)\d{2}", year):
            raise ValueError("年份无效。")
        prefix = "primary_release_date" if media_type == "movie" else "first_air_date"
        params[f"{prefix}.gte"] = f"{year}-01-01"
        params[f"{prefix}.lte"] = f"{year}-12-31"
    rating = float(filters.get("rating") or 0)
    votes = int(filters.get("votes") or 10)
    if not 0 <= rating <= 10 or not 0 <= votes <= 10000:
        raise ValueError("评分或评分人数无效。")
    params["vote_average.gte"] = rating
    params["vote_count.gte"] = votes
    return f"/discover/{media_type}?{urllib.parse.urlencode(params)}", media_type, page, False


def library_status(items, rows, complete):
    identities = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        kind = {"Movie": "movie", "Series": "tv"}.get(row.get("Type"))
        providers = row.get("ProviderIds") or {}
        tmdb_id = str(providers.get("Tmdb") or providers.get("tmdb") or "")
        if kind and tmdb_id:
            identities[(kind, tmdb_id)] = str(row.get("Id") or "")
    results = []
    for item in items:
        kind = "tv" if item.get("mediaType") in {"tv", "anime"} else item.get("mediaType")
        identity = (kind, str(item.get("tmdbId") or ""))
        match = identities.get(identity)
        status = "owned" if match else "missing" if complete and identity[1] and kind in {"movie", "tv"} else "unknown"
        results.append({**item, "libraryStatus": status, "libraryId": match or ""})
    return results


def bangumi_request(payload):
    page = int(payload.get("page") or 1)
    if not 1 <= page <= 500:
        raise ValueError("页码无效。")
    filters = payload.get("filters", {})
    if not isinstance(filters, dict):
        raise ValueError("筛选条件无效。")
    if payload.get("source") == "bangumi_calendar":
        return "/calendar", None
    query = str(payload.get("query") or "").strip()[:100]
    sort = str(filters.get("sort") or "rank")
    year = str(filters.get("year") or "")
    if year and not re.fullmatch(r"(?:19|20)\d{2}", year):
        raise ValueError("年份无效。")
    if query:
        body = {"keyword": query, "sort": "rank", "filter": {"type": [2], "nsfw": False}}
        if year:
            body["filter"]["air_date"] = [f">={year}-01-01", f"<={year}-12-31"]
        return f"/v0/search/subjects?limit=24&offset={(page - 1) * 24}", body
    if sort not in {"date", "rank"}:
        raise ValueError("排序无效。")
    params = {"type": 2, "sort": sort, "limit": 24, "offset": (page - 1) * 24}
    cat = str(filters.get("category") or "")
    if cat:
        if cat not in {"0", "1", "2", "3", "5"}:
            raise ValueError("分类无效。")
        params["cat"] = cat
    if year:
        params["year"] = year
    return f"/v0/subjects?{urllib.parse.urlencode(params)}", None


def normalize_bangumi(row):
    images = row.get("images") or {}
    platform = str(row.get("platform") or "")
    return {"title": str(row.get("name_cn") or row.get("name") or ""), "originalTitle": str(row.get("name") or ""), "year": str(row.get("date") or row.get("air_date") or "")[:4], "mediaType": "movie" if platform in {"3", "剧场版", "Movie", "映画"} else "tv", "rating": (row.get("rating") or {}).get("score"), "posterUrl": images.get("large") or images.get("common") or "", "overview": str(row.get("summary") or ""), "bangumiId": str(row.get("id") or ""), "tmdbId": "", "genres": [platform] if platform else [], "sourceUrl": f"https://bgm.tv/subject/{row.get('id')}"}


def normalize_discovery_detail(row, media_type):
    """Reuse media artwork normalization; keep people and related works separate."""
    if not isinstance(row, dict):
        raise ValueError("影视详情无效。")
    detail = MoviePilotServiceAdapter.normalize_tmdb_media_detail(row, media_type=media_type)
    credits = row.get("aggregate_credits") if media_type == "tv" else None
    if not isinstance(credits, dict) or not isinstance(credits.get("cast"), list):
        credits = row.get("credits") or {}
    cast = credits.get("cast") if isinstance(credits, dict) else []
    people, seen_people = [], set()
    for person in cast or []:
        if not isinstance(person, dict) or not person.get("name"):
            continue
        identity = str(person.get("id") or person["name"])
        if identity in seen_people:
            continue
        seen_people.add(identity)
        profile = str(person.get("profile_path") or "")
        roles = person.get("roles") if isinstance(person.get("roles"), list) else []
        character = str(person.get("character") or " / ".join(str(role.get("character") or "") for role in roles if isinstance(role, dict))).strip(" / ")
        people.append({"id": str(person.get("id") or ""), "name": str(person["name"]), "character": character, "profileUrl": f"https://image.tmdb.org/t/p/w185{profile}" if re.fullmatch(r"/[A-Za-z0-9_-]+\.(?:jpg|jpeg|png|webp)", profile) else ""})
        if len(people) == 30:
            break
    detail["castMembers"] = people
    for field in ("recommendations", "similar"):
        section = row.get(field)
        rows = section.get("results", []) if isinstance(section, dict) else []
        items, seen = [], {str(detail.get("tmdbId"))}
        for related in rows if isinstance(rows, list) else []:
            if not isinstance(related, dict) or related.get("adult"):
                continue
            identity = str(related.get("id") or "")
            if not re.fullmatch(r"[1-9]\d{0,8}", identity) or identity in seen:
                continue
            seen.add(identity)
            items.append(MoviePilotServiceAdapter.normalize_tmdb_media_detail(related, media_type=media_type))
            if len(items) == 18:
                break
        detail[field] = items
        detail[f"{field}Available"] = isinstance(section, dict) and isinstance(section.get("results"), list)
    return detail


def unified_discovery_search(payload, *, moviepilot_search, tmdb_fetch):
    """One catalog search; never invoke torrent search or subscription writes."""
    query = str(payload.get("query") or "").strip()
    kind = str(payload.get("mediaType") or "all")
    page = int(payload.get("page") or 1)
    provider = str(payload.get("provider") or "auto")
    if not query or len(query) > 100 or kind not in {"all", "movie", "tv"} or not 1 <= page <= 500 or provider not in {"auto", "tmdb"}:
        raise ValueError("搜索条件无效，请输入片名、片名加年份或 TMDB 编号。")
    match = re.fullmatch(r"(?:tmdb\s*[:：#]\s*)?([1-9]\d{0,8})", query, re.I)
    identity = match.group(1) if match else ""
    year_match = re.fullmatch(r"(.+?)\s*(?:[（(]\s*((?:19|20)\d{2})\s*[）)]|\s+((?:19|20)\d{2}))", query)
    title = year_match.group(1).strip() if year_match else query
    year = (year_match.group(2) or year_match.group(3)) if year_match else ""

    def clean(items):
        identities = {}
        titles = {}
        result = []
        for original in items:
            item = dict(original)
            # Animation is a genre; its TMDB identity still has a movie/TV type.
            item["mediaType"] = "tv" if item.get("mediaType") == "anime" else item.get("mediaType")
            media_type = item.get("mediaType")
            if media_type not in {"movie", "tv"} or (kind != "all" and media_type != kind) or (year and str(item.get("year")) != year):
                continue
            identity = item.get("tmdbId") or item.get("imdbId")
            title_key = (media_type, str(item.get("title") or "").strip().casefold(), str(item.get("year") or ""))
            key = (media_type, identity) if identity else None
            index = identities.get(key) if key else None
            same_title = titles.get(title_key, [])
            if index is None:
                index = next((i for i in same_title if not identity or not (result[i].get("tmdbId") or result[i].get("imdbId"))), None)
            if index is not None:
                # MoviePilot may return one title from multiple catalog sources.
                # Enrich that card with its confirmed identity, while preserving
                # genuinely distinct TMDB works with the same title and year.
                result[index] = {**result[index], **{k: v for k, v in item.items() if v not in (None, "", [], {})}}
                if key:
                    identities[key] = index
                continue
            if key:
                identities[key] = len(result)
            titles.setdefault(title_key, []).append(len(result))
            result.append(item)
        return result

    fallback = ""
    if not identity and provider == "auto" and page == 1 and moviepilot_search:
        try:
            response = moviepilot_search(title)
            if not response.get("ok"):
                raise RuntimeError("MoviePilot catalog search unavailable")
            items = clean(MoviePilotServiceAdapter.normalize_search_results(response.get("result")))
            return {"ok": True, "items": items, "page": 1, "hasMore": False, "provider": "moviepilot", "note": "MoviePilot 作品搜索 · 最多返回 80 部作品"}
        except Exception:
            # Do not expose service credentials, upstream URLs or exception bodies.
            fallback = "MoviePilot 作品搜索暂不可用，已切换到 TMDB。"

    kinds = [kind] if kind != "all" else ["movie", "tv"]
    def fetch(media_type):
        path, _, _, single = tmdb_discovery_path({"mediaType": media_type, "query": identity or title, "page": page, "filters": {"year": year}})
        try:
            data = tmdb_fetch(path)
        except urllib.error.HTTPError as error:
            if single and error.code == 404:
                return [], False
            raise
        if not isinstance(data, dict) or (single and str(data.get("id")) != identity):
            raise RuntimeError("Invalid TMDB response")
        rows = [data] if single else data.get("results", [])
        items = [MoviePilotServiceAdapter.normalize_tmdb_media_detail(row, media_type=media_type) for row in rows if isinstance(row, dict) and not row.get("adult")]
        return items, not single and page < min(500, int(data.get("total_pages") or 0))

    items, has_more, successes, failures = [], False, 0, 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(kinds)) as executor:
        futures = [executor.submit(fetch, media_type) for media_type in kinds]
        for future in futures:
            try:
                rows, more = future.result()
                items.extend(rows); has_more |= more; successes += 1
            except Exception:
                failures += 1
    if not successes:
        raise RuntimeError("MoviePilot 与 TMDB 搜索暂时无法读取，请检查连接设置后重试。" if fallback else "TMDB 搜索暂时无法读取，请检查网络与服务中的连接设置后重试。")
    note = "TMDB 编号查询" if identity else "TMDB 作品搜索"
    if fallback:
        note = fallback
    if failures:
        note += " · 部分类型读取失败，当前显示已读取的结果。"
    return {"ok": True, "items": clean(items), "page": page, "hasMore": has_more, "provider": "tmdb", "note": note}
