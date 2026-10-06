"""Independent AI directory configuration; never writes media or invitation settings."""
from pathlib import PurePosixPath


def validate_directory_config(raw):
    if not isinstance(raw, dict) or not isinstance(raw.get("roots"), list):
        raise ValueError("目录配置必须包含 roots 列表")
    for root in raw["roots"]:
        if not isinstance(root, dict) or not str(root.get("path") or "").startswith("/"):
            raise ValueError("请填写服务器容器内的绝对目录路径")
        depth = root.get("maxDepth", 4)
        if isinstance(depth, bool) or not isinstance(depth, int) or not 1 <= depth <= 8:
            raise ValueError("扫描层级须为 1–8 的整数")
        categories = root.get("categories", [])
        if not isinstance(categories, list):
            raise ValueError("分类映射必须是列表")
        labels = set()
        for category in categories:
            if not isinstance(category, dict):
                raise ValueError("分类映射格式无效")
            label = str(category.get("label") or "").strip()
            path = str(category.get("path") or "").strip()
            if not label or label in labels:
                raise ValueError("分类名称不能为空或重复")
            if not path or PurePosixPath(path).is_absolute() or ".." in PurePosixPath(path).parts:
                raise ValueError("分类路径须位于媒体根目录下，请使用相对路径")
            labels.add(label)


def handle_directory_config(handler, *, save, lock, read_store, write_store, normalize):
    if save:
        payload = handler._read_json_body()
        if payload is None:
            return
        raw = payload.get("config") if isinstance(payload, dict) else None
        try:
            validate_directory_config(raw)
        except ValueError as error:
            handler._send_json(400, {"ok": False, "error": str(error)})
            return
        config = normalize(raw)
        with lock:
            store = read_store()
            store["libraryDirectoryConfig"] = config
            write_store(store)
    else:
        with lock:
            config = normalize(read_store().get("libraryDirectoryConfig"))
    handler._send_json(200, {"ok": True, "config": config})
