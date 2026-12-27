#!/usr/bin/env python3
"""
ChatGPT Plus Batch Image Queue Manager for GhepClip (Mac & Windows).
Works together with the local Chrome Extension (GhepClip-ChatGPT-Extension)
running inside the user's own logged-in chatgpt.com tab — $0 API cost.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".heic", ".avif"}


def _natural_key(name: str) -> List[Any]:
    return [int(p) if p.isdigit() else p.lower() for p in re.split(r"(\d+)", name)]


def scan_image_folder(folder_path: str) -> List[Dict[str, str]]:
    folder = Path(folder_path).expanduser().resolve()
    if not folder.is_dir():
        raise FileNotFoundError(f"Không tìm thấy thư mục ảnh: {folder}")
    items: List[Path] = []
    for entry in folder.iterdir():
        if not entry.is_file() or entry.name.startswith("."):
            continue
        if entry.suffix.lower() not in IMAGE_EXTENSIONS:
            continue
        items.append(entry)
    items.sort(key=lambda p: _natural_key(p.name))
    return [{"path": str(p), "name": p.name, "stem": p.stem} for p in items]


class ChatGPTImageQueue:
    def __init__(
        self,
        notify_fn: Optional[Callable[[str, str], None]] = None,
        state_file: Optional[str | Path] = None,
        default_engine: str = "chatgpt",
    ) -> None:
        self._lock = threading.Lock()
        self._notify_fn = notify_fn
        self._state_file: Optional[Path] = Path(state_file).expanduser() if state_file else None
        self._default_engine: str = "flow" if str(default_engine or "").strip().lower() == "flow" else "chatgpt"
        self._last_ext_ping: float = 0.0
        self._ext_url: str = ""
        self._last_flow_ping: float = 0.0
        self._flow_url: str = ""
        self._reset_state()
        self._load_state()

    def _reset_state(self) -> None:
        self._running = False
        self._paused = False
        self._done = False
        self._cancelled = False
        self._pause_reason = ""
        self._prompt = ""
        self._output_dir = ""
        self._delay_sec = 10
        self._new_chat_every = 8
        self._auto_retry_end = True
        self._started_at = 0.0
        self._finished_at = 0.0
        self._current_idx = -1
        self._items: List[Dict[str, Any]] = []
        self._logs: List[str] = []
        self._saved_hashes: Dict[str, str] = {}
        self._force_new_chat_next = False
        self._active_worker_id = ""
        self._active_worker_seen = 0.0
        self._active_worker_visible = True
        self._consec_errors = 0
        self._engine = getattr(self, "_default_engine", "chatgpt")

    def _save_state_locked(self, auto_resume: bool = False) -> None:
        """Persist current ChatGPT/Flow queue to disk so closing/updating app NEVER loses rows."""
        if self._state_file is None:
            return
        try:
            if not self._items:
                if self._state_file.is_file():
                    self._state_file.unlink()
                return
            saved_items = []
            for it in self._items:
                row = dict(it)
                if row.get("status") == "running":
                    row["status"] = "pending"
                    row["started_at"] = 0.0
                    row["message"] = (
                        "🔄 Đang tự nối lại sau khi cập nhật..."
                        if auto_resume
                        else "⏳ Chờ chạy lại..."
                    )
                saved_items.append(row)
            payload = {
                "engine": self._engine,
                "prompt": self._prompt,
                "output_dir": self._output_dir,
                "delay_sec": self._delay_sec,
                "new_chat_every": self._new_chat_every,
                "auto_retry_end": self._auto_retry_end,
                "auto_resume": bool(auto_resume),
                "saved_hashes": dict(self._saved_hashes),
                "logs": list(self._logs[-80:]),
                "items": saved_items,
            }
            self._state_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_file.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self._state_file)
        except Exception:
            pass

    def _load_state(self) -> None:
        if self._state_file is None or not self._state_file.is_file():
            return
        try:
            d = json.loads(self._state_file.read_text(encoding="utf-8"))
            raw_items = d.get("items") or []
            if not isinstance(raw_items, list) or not raw_items:
                return
            restored: List[Dict[str, Any]] = []
            for idx, r in enumerate(raw_items):
                if not isinstance(r, dict) or not r.get("image_path"):
                    continue
                st = str(r.get("status") or "pending")
                if st == "running":
                    st = "pending"
                restored.append(
                    {
                        "task_id": str(r.get("task_id") or f"restored_{idx}"),
                        "index": idx,
                        "image_path": str(r.get("image_path") or ""),
                        "image_name": str(r.get("image_name") or ""),
                        "prompt": str(r.get("prompt") or ""),
                        "batch_no": int(r.get("batch_no") or 0),
                        "output_name": str(r.get("output_name") or ""),
                        "output_path": str(r.get("output_path") or ""),
                        "status": st,
                        "message": str(r.get("message") or "Đang chờ..."),
                        "started_at": 0.0,
                        "elapsed_sec": float(r.get("elapsed_sec") or 0.0),
                        "retries": int(r.get("retries") or 0),
                        "force_new_chat": bool(r.get("force_new_chat", False)),
                    }
                )
            if not restored:
                return
            eng = str(d.get("engine") or self._default_engine).strip().lower()
            self._engine = "flow" if eng == "flow" else "chatgpt"
            self._prompt = str(d.get("prompt") or "")
            self._output_dir = str(d.get("output_dir") or "")
            self._delay_sec = max(3, min(120, int(d.get("delay_sec") or 10)))
            self._new_chat_every = max(0, min(50, int(d.get("new_chat_every") if d.get("new_chat_every") is not None else 8)))
            self._auto_retry_end = bool(d.get("auto_retry_end", True))
            self._saved_hashes = dict(d.get("saved_hashes") or {})
            self._logs = [str(x) for x in (d.get("logs") or [])][-80:]
            self._items = restored

            want_resume = bool(d.get("auto_resume", False))
            pending_cnt = sum(1 for it in restored if it["status"] == "pending")
            if want_resume and pending_cnt > 0:
                self._running = True
                self._paused = False
                self._done = False
                self._cancelled = False
                self._started_at = time.time()
                self._force_new_chat_next = True
                self._log(f"🔄 Đã cập nhật xong — tự động chạy tiếp {pending_cnt} ảnh còn lại!")
                self._save_state_locked(auto_resume=False)
            else:
                self._running = False
                self._done = all(it["status"] in ("done", "skipped", "error") for it in restored)
                self._log(f"📂 Đã tự khôi phục danh sách {len(restored)} ảnh từ phiên trước!")
        except Exception:
            pass

    def prepare_for_restart(self) -> None:
        """Flush exact queue progress to disk and mark auto_resume if currently running."""
        with self._lock:
            if not self._items:
                return
            should_resume = bool(self._running and not self._paused and not self._cancelled)
            self._save_state_locked(auto_resume=should_resume)

    def resume_pending(self) -> Dict[str, Any]:
        """Resume any restored pending items after an app restart without losing finished images."""
        with self._lock:
            pending_n = 0
            for it in self._items:
                if it["status"] == "running":
                    it["status"] = "pending"
                    it["started_at"] = 0.0
                    it["message"] = "Đang chờ tiếp tục..."
                if it["status"] == "pending":
                    pending_n += 1
            if pending_n == 0:
                return self._snapshot_locked()
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._consec_errors = 0
            self._done = False
            self._cancelled = False
            self._started_at = time.time()
            self._finished_at = 0.0
            self._force_new_chat_next = True
            self._log(f"▶ Tiếp tục chạy {pending_n} ảnh còn lại!")
            self._save_state_locked()
            return self._snapshot_locked()

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self._logs.append(f"[{ts}] {msg}")
        if len(self._logs) > 250:
            self._logs = self._logs[-250:]

    def heartbeat(self, tab_url: str = "", worker_id: str = "", visible: bool = True, engine: str = "chatgpt") -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            eng = "flow" if str(engine or "").strip().lower() == "flow" or "flow.google.com" in str(tab_url or "").lower() else "chatgpt"
            if eng == "flow":
                self._last_flow_ping = now
                if tab_url:
                    self._flow_url = tab_url
            else:
                self._last_ext_ping = now
                if tab_url:
                    self._ext_url = tab_url
            wid = str(worker_id or "").strip()
            if wid and wid == self._active_worker_id:
                self._active_worker_seen = now
                self._active_worker_visible = bool(visible)
            return self._snapshot_locked()

    def is_extension_connected(self) -> bool:
        return (time.time() - self._last_ext_ping) <= 12.0

    def is_flow_connected(self) -> bool:
        return (time.time() - self._last_flow_ping) <= 12.0

    def start(
        self,
        images: List[Dict[str, str]],
        prompt: str,
        output_dir: str,
        delay_sec: int = 10,
        new_chat_every: int = 8,
        skip_existing: bool = True,
        auto_retry_end: bool = True,
        engine: str = "chatgpt",
    ) -> Dict[str, Any]:
        clean_prompt = (prompt or "").strip()
        if not images:
            raise ValueError("Hãy chọn ít nhất 1 ảnh sản phẩm.")
        if not clean_prompt and not any(str(im.get("prompt") or "").strip() for im in images):
            raise ValueError("Hãy nhập Prompt trước khi bắt đầu.")
        out_dir = Path(output_dir).expanduser().resolve()
        out_dir.mkdir(parents=True, exist_ok=True)

        with self._lock:
            self._reset_state()
            self._running = True
            self._engine = "flow" if str(engine or "").strip().lower() == "flow" else "chatgpt"
            self._prompt = clean_prompt
            self._output_dir = str(out_dir)
            self._delay_sec = max(3, min(120, int(delay_sec or 10)))
            self._new_chat_every = max(0, min(50, int(new_chat_every if new_chat_every is not None else 8)))
            self._auto_retry_end = bool(auto_retry_end)
            self._started_at = time.time()

            def _is_ugly_machine_stem(stem: str) -> bool:
                s = (stem or "").strip()
                if len(s) < 20:
                    return False
                if any(ord(ch) > 127 for ch in s):
                    return False
                if " " not in s and len(s) >= 24 and s.count("_") >= 2 and sum(ch.isdigit() for ch in s) >= 10:
                    return True
                tokens = [t for t in re.split(r"[\s_\-.]+", s) if t]
                for tok in tokens:
                    if re.fullmatch(r"[0-9a-fA-F]+", tok) and (len(tok) >= 6 or tok.isdigit()):
                        continue
                    if re.fullmatch(r"[zg]\d{6,}", tok, re.IGNORECASE):
                        continue
                    if tok.lower() in ("n", "o", "s", "img", "image", "photo", "fb", "zalo", "tt"):
                        continue
                    if re.search(r"[a-zA-Z]{3,}", tok):
                        return False
                return True

            def _stem_taken_on_disk(folder: Path, stem: str) -> bool:
                for _ext in (".png", ".jpg", ".jpeg", ".webp"):
                    _fp = folder / f"{stem}{_ext}"
                    if _fp.is_file() and _fp.stat().st_size > 1024:
                        return True
                return False

            batch_stamp = time.strftime("%d%m_%H%M", time.localtime(self._started_at))
            used: Dict[str, int] = {}
            used_paths: set = set()
            short_seq = 1
            for idx, img in enumerate(images):
                src_path = str(img.get("path") or "").strip()
                if not src_path or not os.path.isfile(src_path):
                    continue
                item_prompt = str(img.get("prompt") or "").strip() or clean_prompt
                p = Path(src_path)
                raw_base = re.sub(r'[\\/:*?"<>|]+', "_", p.stem).strip() or f"anh_{idx + 1:02d}"
                if _is_ugly_machine_stem(raw_base):
                    while True:
                        cand_stem = f"anh_{batch_stamp}_{short_seq:02d}" if not skip_existing else f"anh_{short_seq:02d}"
                        cand_path = out_dir / f"{cand_stem}.png"
                        cand_key = str(cand_path).lower()
                        short_seq += 1
                        if skip_existing or (cand_key not in used_paths and not _stem_taken_on_disk(out_dir, cand_stem)):
                            base = cand_stem
                            break
                else:
                    base = raw_base if skip_existing else f"{raw_base}_{batch_stamp}"
                kl = base.lower()
                if skip_existing:
                    if kl in used:
                        used[kl] += 1
                        out_stem = f"{base}_{used[kl]}"
                    else:
                        used[kl] = 1
                        out_stem = base
                    out_name = f"{out_stem}.png"
                    out_path = out_dir / out_name
                else:
                    seq = max(1, used.get(kl, 0) + 1)
                    while True:
                        cand_stem = base if seq == 1 else f"{base}_{seq}"
                        cand_name = f"{cand_stem}.png"
                        cand_path = out_dir / cand_name
                        cand_key = str(cand_path).lower()
                        if cand_key not in used_paths and not _stem_taken_on_disk(out_dir, cand_stem):
                            out_name = cand_name
                            out_path = cand_path
                            used[kl] = seq
                            used_paths.add(cand_key)
                            break
                        seq += 1
                already = skip_existing and out_path.is_file() and out_path.stat().st_size > 1024
                self._items.append(
                    {
                        "task_id": f"cgpt_{int(self._started_at * 1000)}_{idx}",
                        "index": idx,
                        "image_path": str(p),
                        "image_name": p.name,
                        "prompt": item_prompt,
                        "batch_no": int(img.get("batch_no") or 0),
                        "output_name": out_name,
                        "output_path": str(out_path),
                        "status": "skipped" if already else "pending",
                        "message": "Đã tạo sẵn (bỏ qua)" if already else "Đang chờ...",
                        "started_at": 0.0,
                        "elapsed_sec": 0.0,
                        "retries": 0,
                        "force_new_chat": False,
                    }
                )

            if not self._items:
                self._running = False
                raise ValueError("Không tìm thấy file ảnh hợp lệ nào.")

            if all(it["status"] == "skipped" for it in self._items):
                self._running = False
                self._done = True
                self._finished_at = time.time()
                self._log("Tất cả ảnh đã được tạo sẵn trong thư mục lưu!")
            else:
                eng_label = "Google Flow" if self._engine == "flow" else "ChatGPT Plus"
                extra = "" if self._engine == "flow" else f", chat mới sau mỗi {self._new_chat_every or 'không đổi'} ảnh"
                self._log(
                    f"Bắt đầu hàng đợi {eng_label}: {len(self._items)} ảnh "
                    f"(giãn cách {self._delay_sec}s{extra})."
                )
            self._save_state_locked()
            return self._snapshot_locked()

    def takeover_worker(self, worker_id: str = "") -> Dict[str, Any]:
        """Explicitly switch active ChatGPT generation to another Chrome profile/account smoothly."""
        with self._lock:
            now = time.time()
            wid = str(worker_id or "").strip()
            if not wid:
                return self._snapshot_locked()
            prev = self._active_worker_id
            self._active_worker_id = wid
            self._active_worker_seen = now
            self._active_worker_visible = True
            self._force_new_chat_next = True
            self._consec_errors = 0
            released = 0
            if prev and prev != wid:
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["force_new_chat"] = True
                        it["message"] = "🔄 Đang chuyển sang tài khoản ChatGPT mới..."
                        released += 1
            self._log(
                f"⚡ Đã chuyển quyền tạo ảnh sang cửa sổ/tài khoản ChatGPT mới"
                + (f" (tự chạy tiếp {released} ảnh đang dở)!" if released else "!")
            )
            return self._snapshot_locked()

    def release_worker(self, worker_id: str = "") -> Dict[str, Any]:
        """Called when a Chrome tab closes so a 2nd Chrome account takes over immediately without waiting."""
        with self._lock:
            wid = str(worker_id or "").strip()
            if wid and wid == self._active_worker_id:
                self._active_worker_id = ""
                self._active_worker_seen = 0.0
                self._force_new_chat_next = True
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["force_new_chat"] = True
                        it["message"] = "🔄 Tab cũ đã đóng — chờ tab/tài khoản khác nhận tiếp..."
            return {"ok": True}

    def claim_next(self, worker_id: str = "", visible: bool = True, engine: str = "chatgpt") -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            eng = "flow" if str(engine or "").strip().lower() == "flow" else "chatgpt"
            if eng == "flow":
                self._last_flow_ping = now
            else:
                self._last_ext_ping = now
            if not self._running or self._paused or self._cancelled or eng != self._engine:
                return {"action": "idle", "paused": self._paused, "pause_reason": self._pause_reason}

            wid = str(worker_id or "").strip()
            has_running = any(it["status"] == "running" for it in self._items)
            if wid:
                if self._active_worker_id and self._active_worker_id != wid:
                    age = now - self._active_worker_seen
                    # Smooth 2-Chrome account switch:
                    # - If old Chrome closed/stopped pinging >= 12s -> take over & rescue any orphaned running item!
                    # - If idle (no item running) & old Chrome is hidden while new Chrome is visible >= 6s -> hand off!
                    can_takeover = (age >= 12.0) or (not has_running and bool(visible) and not self._active_worker_visible and age >= 6.0)
                    if not can_takeover:
                        return {"action": "standby", "owner": self._active_worker_id}
                    self._active_worker_id = wid
                    self._active_worker_seen = now
                    self._active_worker_visible = bool(visible)
                    self._force_new_chat_next = True
                    if has_running:
                        for it in self._items:
                            if it["status"] == "running":
                                it["status"] = "pending"
                                it["force_new_chat"] = True
                                it["message"] = "🔄 Đổi tài khoản ChatGPT — chạy lại ảnh đang dở..."
                        self._log("🔄 Tài khoản/cửa sổ ChatGPT trước đã đóng → tự chuyển sang cửa sổ hiện tại và chạy tiếp ngay!")
                else:
                    self._active_worker_id = wid
                    self._active_worker_seen = now
                    self._active_worker_visible = bool(visible)

            # If a task is already marked running on the SAME active worker, wait
            for it in self._items:
                if it["status"] == "running":
                    return {"action": "busy", "task_id": it["task_id"]}

            next_item = None
            done_or_err_cnt = 0
            for it in self._items:
                if it["status"] in ("done", "error"):
                    done_or_err_cnt += 1
                elif it["status"] == "pending" and next_item is None:
                    next_item = it

            if next_item is None:
                if self._maybe_trigger_end_retry_locked():
                    next_item = next((it for it in self._items if it["status"] == "pending"), None)
            if next_item is None:
                self._running = False
                self._done = True
                self._finished_at = time.time()
                self._current_idx = -1
                ok_cnt = sum(1 for x in self._items if x["status"] == "done")
                skip_cnt = sum(1 for x in self._items if x["status"] == "skipped")
                err_cnt = sum(1 for x in self._items if x["status"] == "error")
                summary = f"Đã tạo xong {ok_cnt} ảnh"
                if skip_cnt:
                    summary += f", bỏ qua {skip_cnt}"
                if err_cnt:
                    summary += f", {err_cnt} lỗi"
                self._log(f"✓ Hoàn tất hàng đợi ChatGPT! {summary}.")
                self._save_state_locked()
                if self._notify_fn:
                    try:
                        self._notify_fn("GhepClip ChatGPT đã xong!", summary)
                    except Exception:
                        pass
                return {"action": "finished", "summary": summary}

            next_item["status"] = "running"
            next_item["started_at"] = time.time()
            is_retry = int(next_item.get("retries", 0)) > 0
            next_item["message"] = (
                f"↻ Đang tự thử lại trên chat mới (lần {next_item['retries']}/1)..."
                if is_retry
                else "Đang gửi ảnh & tạo trên ChatGPT..."
            )
            self._current_idx = next_item["index"]

            forced_new = bool(next_item.get("force_new_chat")) or bool(self._force_new_chat_next)
            next_item["force_new_chat"] = False
            self._force_new_chat_next = False
            # If user explicitly chose "1 đoạn chat" (new_chat_every == 0), NEVER jump to a new chat!
            need_new_chat = False if self._new_chat_every == 0 else (
                forced_new or bool(done_or_err_cnt > 0 and (done_or_err_cnt % self._new_chat_every == 0))
            )
            self._log(
                f"[{next_item['index'] + 1}/{len(self._items)}] "
                + ("↻ Thử lại ảnh: " if is_retry else "Gửi ảnh: ")
                + f"{next_item['image_name']}"
                + (" (tự mở đoạn chat mới)" if need_new_chat else "")
            )
            return {
                "action": "run",
                "task_id": next_item["task_id"],
                "index": next_item["index"],
                "total": len(self._items),
                "image_path": next_item["image_path"],
                "image_name": next_item["image_name"],
                "output_name": next_item["output_name"],
                "prompt": str(next_item.get("prompt") or "").strip() or self._prompt,
                "delay_sec": self._delay_sec,
                "need_new_chat": need_new_chat,
            }

    def update_stage(self, task_id: str, message: str) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
            for it in self._items:
                if it["task_id"] == task_id and it["status"] == "running":
                    it["message"] = message
                    break
            return {"ok": True}

    def claim_downloaded_image(self, task_id: str, since_ts: float = 0.0) -> Dict[str, Any]:
        """Move the newest full-res 1K image downloaded by Chrome (~/Downloads) straight into output_dir."""
        dl_dir = Path.home() / "Downloads"
        if not dl_dir.is_dir():
            return {"ok": False, "waiting": True}
        cutoff = float(since_ts or (time.time() - 20.0))
        cands = []
        try:
            for p in dl_dir.iterdir():
                if not p.is_file() or p.name.startswith("."):
                    continue
                if p.suffix.lower() not in (".png", ".jpg", ".jpeg", ".webp"):
                    continue
                # Skip Chrome in-progress files
                if (dl_dir / (p.name + ".crdownload")).exists():
                    continue
                st = p.stat()
                if st.st_mtime >= cutoff and st.st_size >= 40000:
                    cands.append((st.st_mtime, p))
        except Exception:
            return {"ok": False, "waiting": True}
        if not cands:
            return {"ok": False, "waiting": True}
        cands.sort(key=lambda x: x[0], reverse=True)
        src_file = cands[0][1]
        raw = src_file.read_bytes()
        b64 = base64.b64encode(raw).decode("ascii")
        ext = src_file.suffix.lower()
        mime = "image/jpeg" if ext in (".jpg", ".jpeg") else ("image/webp" if ext == ".webp" else "image/png")
        res = self.submit_result(task_id=task_id, data_b64=b64, mime=mime)
        if res.get("ok"):
            try:
                src_file.unlink()
            except Exception:
                pass
        return res

    def submit_result(self, task_id: str, data_b64: str, mime: str = "image/png", diag: str = "") -> Dict[str, Any]:
        if not data_b64:
            raise ValueError("Không nhận được dữ liệu ảnh từ ChatGPT.")
        if "," in data_b64[:80]:
            header, data_b64 = data_b64.split(",", 1)
            if "webp" in header.lower():
                mime = "image/webp"
            elif "jpeg" in header.lower() or "jpg" in header.lower():
                mime = "image/jpeg"
        raw = base64.b64decode(data_b64)
        if len(raw) < 1024:
            raise ValueError("Ảnh trả về quá nhỏ hoặc bị lỗi.")

        with self._lock:
            self._last_ext_ping = time.time()
            target = None
            for it in self._items:
                if it["task_id"] == task_id:
                    target = it
                    break
            if target is None:
                raise ValueError("Không tìm thấy tác vụ tương ứng.")
            if target["status"] == "done":
                return {"ok": True, "already_done": True, "output_path": str(target["output_path"]), "output_name": target["output_name"]}

            img_sha = hashlib.sha256(raw).hexdigest()
            prev_owner = self._saved_hashes.get(img_sha)
            if prev_owner and prev_owner != target["output_name"]:
                # Duplicate output detected (stale/shifted turn from ChatGPT) -> reject & force fresh chat!
                target["status"] = "error"
                target["force_new_chat"] = True
                self._force_new_chat_next = True
                target["message"] = f"Phát hiện ảnh trùng {prev_owner} — tự mở chat mới vẽ lại cuối lượt!"
                self._log(f"⚠ Chặn lưu nhầm {target['output_name']} (trùng dữ liệu với {prev_owner}) — sẽ vẽ lại ở chat mới!")
                return {"ok": False, "error": f"Ảnh trùng {prev_owner}, đã chặn lưu nhầm để vẽ lại ở chat mới."}

            out_path = Path(target["output_path"])
            ext = ".png"
            if "webp" in mime.lower() or raw[:4] == b"RIFF":
                ext = ".webp"
            elif "jpeg" in mime.lower() or "jpg" in mime.lower() or raw[:2] == b"\xff\xd8":
                ext = ".jpg"
            if out_path.suffix.lower() != ext:
                out_path = out_path.with_suffix(ext)
                target["output_path"] = str(out_path)
                target["output_name"] = out_path.name

            out_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = out_path.parent / f".tmp_{out_path.name}"
            tmp_path.write_bytes(raw)
            os.replace(tmp_path, out_path)
            self._saved_hashes[img_sha] = out_path.name

            elapsed = round(max(0.1, time.time() - (target["started_at"] or time.time())), 1)
            size_kb = round(len(raw) / 1024.0, 1)
            target["status"] = "done"
            self._consec_errors = 0
            target["elapsed_sec"] = elapsed
            target["message"] = f"Xong ({size_kb} KB • {elapsed}s)"
            extra_d = f" [{diag}]" if (diag and size_kb < 90) else ""
            self._log(f"✓ Đã lưu {out_path.name} ({size_kb} KB • {elapsed}s){extra_d}")

            # Check if all items are finished now (or trigger end-of-batch auto-retry pass!)
            if not any(x["status"] in ("pending", "running") for x in self._items):
                if not self._maybe_trigger_end_retry_locked():
                    self._running = False
                    self._done = True
                    self._finished_at = time.time()
                    self._current_idx = -1
                    ok_cnt = sum(1 for x in self._items if x["status"] == "done")
                    err_cnt = sum(1 for x in self._items if x["status"] == "error")
                    summary = f"Hoàn tất tạo {ok_cnt}/{len(self._items)} ảnh ChatGPT" + (f" ({err_cnt} lỗi)" if err_cnt else "")
                    self._log(f"✓ {summary}!")
                    if self._notify_fn:
                        try:
                            self._notify_fn("GhepClip ChatGPT đã xong!", summary)
                        except Exception:
                            pass

            self._save_state_locked()
            return {"ok": True, "output_path": str(out_path), "output_name": out_path.name}

    def _maybe_trigger_end_retry_locked(self) -> bool:
        """After Round 1 finishes all items, automatically requeue failed items ONCE on a fresh chat!"""
        if not self._auto_retry_end or self._cancelled:
            return False
        retryable = [it for it in self._items if it["status"] == "error" and int(it.get("retries", 0)) < 1]
        if not retryable:
            return False
        for it in retryable:
            it["retries"] = int(it.get("retries", 0)) + 1
            it["force_new_chat"] = True
            it["status"] = "pending"
            it["started_at"] = 0.0
            it["message"] = "↻ Tự tạo lại lượt 2 (chat mới)..."
        self._log(f"↻ Đã chạy hết lượt 1! Tự động tạo lại {len(retryable)} ảnh bị lỗi (tự mở đoạn chat mới)...")
        return True

    def report_error(self, task_id: str, error_msg: str, pause_queue: bool = False, worker_id: str = "") -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
            wid = str(worker_id or "").strip()
            if wid and self._active_worker_id and self._active_worker_id != wid:
                return self._snapshot_locked()
            for it in self._items:
                if it["task_id"] == task_id:
                    if pause_queue:
                        it["status"] = "pending"
                        it["message"] = f"Tạm dừng: {error_msg}"
                    else:
                        it["status"] = "error"
                        will_retry_end = self._auto_retry_end and not self._cancelled and int(it.get("retries", 0)) < 1
                        it["message"] = (
                            f"Lỗi ({error_msg}) • Sẽ tự tạo lại cuối lượt"
                            if will_retry_end
                            else f"Lỗi: {error_msg}"
                        )
                    break
            if pause_queue:
                self._paused = True
                self._pause_reason = error_msg
                self._log(f"⏸ Tạm dừng tự động: {error_msg}")
                if self._notify_fn:
                    try:
                        self._notify_fn("⚠️ GhepClip ChatGPT gặp lỗi — Đã dừng!", error_msg)
                    except Exception:
                        pass
            else:
                self._force_new_chat_next = True
                self._consec_errors = int(getattr(self, "_consec_errors", 0)) + 1
                self._log(f"✗ Tấm lỗi: {error_msg} (tấm kế sẽ tự mở chat mới để không bao giờ lệch mẫu!)")
                if self._consec_errors >= 3 and any(x["status"] == "pending" for x in self._items):
                    self._paused = True
                    self._pause_reason = "3 tấm liên tiếp bị lỗi — nick ChatGPT này có thể đã hết lượt tạm thời. Hãy bấm ⚡ trên Chrome nick 2 rồi bấm Tiếp tục!"
                    self._log(f"⏸ Tự tạm dừng: {self._pause_reason}")
                    if self._notify_fn:
                        try:
                            self._notify_fn("⚠️ GhepClip ChatGPT tạm dừng!", self._pause_reason)
                        except Exception:
                            pass
                if not any(x["status"] in ("pending", "running") for x in self._items):
                    if not self._maybe_trigger_end_retry_locked():
                        self._running = False
                        self._done = True
                        self._finished_at = time.time()
                        self._current_idx = -1
                        ok_cnt = sum(1 for x in self._items if x["status"] == "done")
                        err_cnt = sum(1 for x in self._items if x["status"] == "error")
                        summary = f"Hoàn tất {ok_cnt}/{len(self._items)} ảnh ChatGPT ({err_cnt} lỗi)"
                        self._log(f"✓ {summary} — bấm '↻ Chạy lại ảnh lỗi' nếu muốn thử tiếp.")
                        if self._notify_fn:
                            try:
                                self._notify_fn("GhepClip ChatGPT đã xong!", summary)
                            except Exception:
                                pass
            self._save_state_locked()
            return self._snapshot_locked()

    def retry_single(self, task_id: str, new_prompt: str = "") -> Dict[str, Any]:
        with self._lock:
            target = next((it for it in self._items if it["task_id"] == task_id), None)
            if target is None:
                raise ValueError("Không tìm thấy dòng ảnh cần chạy lại.")
            if new_prompt.strip():
                target["prompt"] = new_prompt.strip()
            target["status"] = "pending"
            target["retries"] = 1
            target["force_new_chat"] = True
            target["started_at"] = 0.0
            target["message"] = "↻ Đang chờ tạo lại..."
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._consec_errors = 0
            self._done = False
            self._cancelled = False
            self._finished_at = 0.0
            self._log(f"↻ Chạy lại riêng tấm #{target['index'] + 1}: {target['image_name']}...")
            self._save_state_locked()
            return self._snapshot_locked()

    def delete_item(self, task_id: str) -> Dict[str, Any]:
        with self._lock:
            target = next((it for it in self._items if it["task_id"] == task_id), None)
            if target is None:
                return self._snapshot_locked()
            self._items = [it for it in self._items if it["task_id"] != task_id]
            for idx, it in enumerate(self._items):
                it["index"] = idx
            if not self._items:
                self._running = False
                self._done = False
                self._paused = False
            self._log(f"🗑 Đã xoá bỏ tấm: {target['image_name']}")
            self._save_state_locked()
            return self._snapshot_locked()

    def retry_failed(self) -> Dict[str, Any]:
        with self._lock:
            failed_items = [it for it in self._items if it["status"] == "error"]
            if not failed_items:
                return self._snapshot_locked()
            for it in failed_items:
                it["status"] = "pending"
                it["retries"] = 1
                it["force_new_chat"] = True
                it["started_at"] = 0.0
                it["message"] = "↻ Đang chờ chạy lại (chat mới)..."
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._consec_errors = 0
            self._done = False
            self._cancelled = False
            self._finished_at = 0.0
            self._log(f"↻ Đang chạy lại {len(failed_items)} tấm ảnh bị lỗi (tự mở đoạn chat mới)...")
            self._save_state_locked()
            return self._snapshot_locked()

    def update_prompt(self, prompt: str) -> Dict[str, Any]:
        clean = (prompt or "").strip()
        if not clean:
            raise ValueError("Prompt không được để trống.")
        with self._lock:
            self._prompt = clean
            for it in self._items:
                if it["status"] in ("pending", "error"):
                    it["prompt"] = clean
            self._log("✎ Đã cập nhật Prompt mới (áp dụng ngay cho các ảnh chưa chạy).")
            self._save_state_locked()
            return self._snapshot_locked()

    def recover_stuck(self, worker_id: str = "") -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            self._last_ext_ping = now
            wid = str(worker_id or "").strip()
            if wid and self._active_worker_id and self._active_worker_id != wid and (now - self._active_worker_seen) < 12.0:
                return self._snapshot_locked()
            if self._running:
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["message"] = "Tự động nối lại sau khi tải lại trang..."
            return self._snapshot_locked()

    def pause(self, reason: str = "Người dùng tạm dừng") -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._paused = True
                self._pause_reason = reason
                self._log(f"⏸ {reason}")
                self._save_state_locked()
            return self._snapshot_locked()

    def resume(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._paused = False
                self._pause_reason = ""
                # Reset any stuck running item back to pending so extension picks it cleanly
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["message"] = "Đang chờ tiếp tục..."
                self._log("▶ Tiếp tục chạy hàng đợi ChatGPT...")
                self._save_state_locked()
            return self._snapshot_locked()

    def skip_current(self) -> Dict[str, Any]:
        with self._lock:
            for it in self._items:
                if it["status"] == "running":
                    it["status"] = "skipped"
                    it["message"] = "Đã bỏ qua"
                    self._log(f"⏭ Bỏ qua: {it['image_name']}")
                    self._save_state_locked()
                    break
            return self._snapshot_locked()

    def cancel(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._running = False
                self._paused = False
                self._cancelled = True
                self._finished_at = time.time()
                for it in self._items:
                    if it["status"] in ("pending", "running"):
                        it["status"] = "cancelled"
                        it["message"] = "Đã dừng"
                self._log("⏹ Đã dừng hàng đợi tạo ảnh ChatGPT.")
                self._save_state_locked()
            return self._snapshot_locked()

    def update_item_prompt(self, task_id: str, prompt: str) -> Dict[str, Any]:
        clean = (prompt or "").strip()
        with self._lock:
            for it in self._items:
                if it["task_id"] == task_id:
                    it["prompt"] = clean
                    self._save_state_locked()
                    break
            return {"ok": True}

    def clear_done(self) -> Dict[str, Any]:
        """Remove completed/skipped rows from the visible queue when not running (never deletes files)."""
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo ảnh — hãy đợi xong hoặc bấm Dừng trước.")
            self._items = [it for it in self._items if it["status"] not in ("done", "skipped")]
            for i, it in enumerate(self._items):
                it["index"] = i
            if not self._items:
                self._reset_state()
            self._save_state_locked()
            return self._snapshot_locked()

    def clear_session(self) -> Dict[str, Any]:
        """Clear completed queue history from UI without touching any files on disk."""
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo ảnh — hãy bấm Dừng trước khi dọn danh sách.")
            self._reset_state()
            self._save_state_locked()
            return self._snapshot_locked()

    def trash_completed_sources(self) -> Dict[str, Any]:
        """Safely move ONLY completed source input images to OS Trash / Recycle Bin (never deletes outputs)."""
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo ảnh — hãy đợi xong hoặc bấm Dừng trước khi xoá ảnh cũ.")
            targets: List[str] = []
            seen: set[str] = set()
            for it in self._items:
                if it["status"] in ("done", "skipped"):
                    p = str(it.get("image_path") or "").strip()
                    out_p = str(it.get("output_path") or "").strip()
                    if p and p != out_p and p not in seen and os.path.isfile(p):
                        seen.add(p)
                        targets.append(p)

        trashed = 0
        failed = 0
        is_win = os.name == "nt" or sys.platform == "win32"
        if is_win and targets:
            # Batch-send all files to Windows Recycle Bin in one fast PowerShell call
            escaped = ",".join("'" + t.replace("'", "''") + "'" for t in targets)
            ps = (
                "Add-Type -AssemblyName Microsoft.VisualBasic; "
                f"$files = @({escaped}); "
                "foreach ($f in $files) { "
                "if (Test-Path -LiteralPath $f) { "
                "[Microsoft.VisualBasic.FileIO.FileSystem]::DeleteFile($f, 'OnlyErrorDialogs', 'SendToRecycleBin') "
                "} }"
            )
            try:
                cf = getattr(subprocess, "CREATE_NO_WINDOW", 0)
                subprocess.run(
                    ["powershell", "-NoProfile", "-Command", ps],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    creationflags=cf,
                    timeout=30,
                    check=False,
                )
            except Exception:
                pass
            for t in targets:
                if not os.path.exists(t):
                    trashed += 1
                else:
                    failed += 1
        elif targets:
            # macOS: move safely to ~/.Trash (collision-safe, zero permission popups, 100% recoverable!)
            trash_dir = Path.home() / ".Trash"
            trash_dir.mkdir(parents=True, exist_ok=True)
            for t in targets:
                try:
                    src = Path(t)
                    dst = trash_dir / src.name
                    if dst.exists():
                        stem, suf = src.stem, src.suffix
                        idx = 1
                        while (trash_dir / f"{stem}_{idx}{suf}").exists():
                            idx += 1
                        dst = trash_dir / f"{stem}_{idx}{suf}"
                    shutil.move(str(src), str(dst))
                    trashed += 1
                except Exception:
                    failed += 1

        with self._lock:
            self._reset_state()
            self._save_state_locked()
            snap = self._snapshot_locked()
        return {"ok": True, "trashed": trashed, "failed": failed, "snapshot": snap}

    def _snapshot_locked(self) -> Dict[str, Any]:
        total = len(self._items)
        done = sum(1 for x in self._items if x["status"] == "done")
        skipped = sum(1 for x in self._items if x["status"] == "skipped")
        failed = sum(1 for x in self._items if x["status"] == "error")
        completed = done + skipped + failed
        pct = round((completed / total) * 100.0, 1) if total > 0 else 0.0
        elapsed = 0.0
        if self._started_at > 0:
            end_t = self._finished_at if self._finished_at > 0 else time.time()
            elapsed = round(max(0.0, end_t - self._started_at), 1)
        return {
            "engine": self._engine,
            "extension_connected": self.is_extension_connected(),
            "extension_url": self._ext_url,
            "flow_connected": self.is_flow_connected(),
            "flow_url": self._flow_url,
            "running": self._running,
            "paused": self._paused,
            "pause_reason": self._pause_reason,
            "done": self._done,
            "cancelled": self._cancelled,
            "output_dir": self._output_dir,
            "delay_sec": self._delay_sec,
            "new_chat_every": self._new_chat_every,
            "auto_retry_end": self._auto_retry_end,
            "total": total,
            "completed": completed,
            "succeeded": done,
            "skipped": skipped,
            "failed": failed,
            "overall_progress": pct,
            "elapsed_sec": elapsed,
            "items": [dict(x) for x in self._items],
            "logs": list(self._logs),
        }

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

def _sync_bundled_extension_v183() -> None:
    try:
        candidates = [
            Path(__file__).resolve().parent / "GhepClip-ChatGPT-Extension",
            Path.home() / "Desktop" / "GhepClip-ChatGPT-Extension",
            Path.home() / "Downloads" / "GhepClip-ChatGPT-Extension",
        ]
        import base64 as _b64
        b_bytes = _b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciAodjEuMi4xKQovLyBCcmlkZ2VzIGxvY2FsIEdoZXBDbGlwIEFQSSBjYWxscyBjbGVhbmx5IGZyb20gaHR0cHM6Ly9jaGF0Z3B0LmNvbQovLyBBdXRvLWRpc2NvdmVycyBhY3RpdmUgR2hlcENsaXAgcG9ydCBhY3Jvc3MgODc2NS4uODc3MiBzbyByZXN0YXJ0cyBuZXZlciBsb3NlIGNvbm5lY3Rpb24uCgpjb25zdCBDQU5ESURBVEVfUE9SVFMgPSBbODc2NSwgODc2NiwgODc2NywgODc2OCwgODc2OSwgODc3MCwgODc3MSwgODc3Ml07CmxldCBhY3RpdmVPcmlnaW4gPSAiaHR0cDovLzEyNy4wLjAuMTo4NzY1IjsKbGV0IGRpc2NvdmVyUHJvbWlzZSA9IG51bGw7CgpmdW5jdGlvbiBhcnJheUJ1ZmZlclRvQmFzZTY0KGJ1ZmZlcikgewogIGNvbnN0IGJ5dGVzID0gbmV3IFVpbnQ4QXJyYXkoYnVmZmVyKTsKICBjb25zdCBjaHVua1NpemUgPSAweDgwMDA7CiAgbGV0IGJpbmFyeSA9ICIiOwogIGZvciAobGV0IGkgPSAwOyBpIDwgYnl0ZXMubGVuZ3RoOyBpICs9IGNodW5rU2l6ZSkgewogICAgYmluYXJ5ICs9IFN0cmluZy5mcm9tQ2hhckNvZGUuYXBwbHkobnVsbCwgYnl0ZXMuc3ViYXJyYXkoaSwgaSArIGNodW5rU2l6ZSkpOwogIH0KICByZXR1cm4gYnRvYShiaW5hcnkpOwp9Cgphc3luYyBmdW5jdGlvbiBmZXRjaFdpdGhUaW1lb3V0KHVybCwgb3B0cyA9IHt9LCB0aW1lb3V0TXMgPSAyMDAwMCkgewogIGNvbnN0IGN0cmwgPSBuZXcgQWJvcnRDb250cm9sbGVyKCk7CiAgY29uc3QgdGlkID0gc2V0VGltZW91dCgoKSA9PiBjdHJsLmFib3J0KCksIHRpbWVvdXRNcyk7CiAgdHJ5IHsKICAgIHJldHVybiBhd2FpdCBmZXRjaCh1cmwsIHsgLi4ub3B0cywgc2lnbmFsOiBjdHJsLnNpZ25hbCB9KTsKICB9IGZpbmFsbHkgewogICAgY2xlYXJUaW1lb3V0KHRpZCk7CiAgfQp9Cgphc3luYyBmdW5jdGlvbiBwcm9iZU9yaWdpbihvcmlnaW4pIHsKICB0cnkgewogICAgY29uc3QgciA9IGF3YWl0IGZldGNoV2l0aFRpbWVvdXQob3JpZ2luICsgIi9hcGkvY2dwdC9zdGF0dXMiLCB7IG1ldGhvZDogIkdFVCIgfSwgMTUwMCk7CiAgICBpZiAoIXIub2spIHJldHVybiBudWxsOwogICAgY29uc3QgZGF0YSA9IGF3YWl0IHIuanNvbigpOwogICAgaWYgKGRhdGEgJiYgdHlwZW9mIGRhdGEgPT09ICJvYmplY3QiICYmICJleHRlbnNpb25fY29ubmVjdGVkIiBpbiBkYXRhKSB7CiAgICAgIHJldHVybiBvcmlnaW47CiAgICB9CiAgfSBjYXRjaCAoX2UpIHt9CiAgcmV0dXJuIG51bGw7Cn0KCmFzeW5jIGZ1bmN0aW9uIGRpc2NvdmVyQWN0aXZlT3JpZ2luKCkgewogIGlmIChkaXNjb3ZlclByb21pc2UpIHJldHVybiBkaXNjb3ZlclByb21pc2U7CiAgZGlzY292ZXJQcm9taXNlID0gKGFzeW5jICgpID0+IHsKICAgIGNvbnN0IHJlc3VsdHMgPSBhd2FpdCBQcm9taXNlLmFsbCgKICAgICAgQ0FORElEQVRFX1BPUlRTLm1hcCgocCkgPT4gcHJvYmVPcmlnaW4oYGh0dHA6Ly8xMjcuMC4wLjE6JHtwfWApKQogICAgKTsKICAgIGNvbnN0IGZvdW5kID0gcmVzdWx0cy5maW5kKEJvb2xlYW4pOwogICAgaWYgKGZvdW5kKSBhY3RpdmVPcmlnaW4gPSBmb3VuZDsKICAgIHJldHVybiBmb3VuZCB8fCBudWxsOwogIH0pKCk7CiAgdHJ5IHsKICAgIHJldHVybiBhd2FpdCBkaXNjb3ZlclByb21pc2U7CiAgfSBmaW5hbGx5IHsKICAgIGRpc2NvdmVyUHJvbWlzZSA9IG51bGw7CiAgfQp9Cgphc3luYyBmdW5jdGlvbiBmZXRjaEdoZXBDbGlwKHBhdGgsIG9wdHMgPSB7fSwgdGltZW91dE1zID0gMjUwMDApIHsKICB0cnkgewogICAgcmV0dXJuIGF3YWl0IGZldGNoV2l0aFRpbWVvdXQoYWN0aXZlT3JpZ2luICsgcGF0aCwgb3B0cywgdGltZW91dE1zKTsKICB9IGNhdGNoIChlcnIpIHsKICAgIGNvbnN0IGZvdW5kID0gYXdhaXQgZGlzY292ZXJBY3RpdmVPcmlnaW4oKTsKICAgIGlmIChmb3VuZCkgewogICAgICByZXR1cm4gYXdhaXQgZmV0Y2hXaXRoVGltZW91dChmb3VuZCArIHBhdGgsIG9wdHMsIHRpbWVvdXRNcyk7CiAgICB9CiAgICB0aHJvdyBlcnI7CiAgfQp9CgpjaHJvbWUucnVudGltZS5vbk1lc3NhZ2UuYWRkTGlzdGVuZXIoKG1zZywgX3NlbmRlciwgc2VuZFJlc3BvbnNlKSA9PiB7CiAgaWYgKCFtc2cgfHwgIW1zZy50eXBlKSByZXR1cm4gZmFsc2U7CgogIGlmIChtc2cudHlwZSA9PT0gIkdIRVBDTElQX1NMRUVQIikgewogICAgY29uc3QgbXMgPSBNYXRoLm1pbigyNTAwMCwgTWF0aC5tYXgoMTAsIE51bWJlcihtc2cubXMpIHx8IDEwMCkpOwogICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgIHRyeSB7IHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOyB9IGNhdGNoIChfZSkge30KICAgIH0sIG1zKTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfQVBJIikgewogICAgY29uc3Qgb3B0cyA9IHsgbWV0aG9kOiBtc2cubWV0aG9kIHx8ICJHRVQiLCBoZWFkZXJzOiB7fSB9OwogICAgaWYgKG1zZy5ib2R5ICE9PSB1bmRlZmluZWQpIHsKICAgICAgb3B0cy5tZXRob2QgPSBtc2cubWV0aG9kIHx8ICJQT1NUIjsKICAgICAgb3B0cy5oZWFkZXJzWyJDb250ZW50LVR5cGUiXSA9ICJhcHBsaWNhdGlvbi9qc29uIjsKICAgICAgb3B0cy5ib2R5ID0gSlNPTi5zdHJpbmdpZnkobXNnLmJvZHkpOwogICAgfQogICAgZmV0Y2hHaGVwQ2xpcChtc2cucGF0aCwgb3B0cywgMjUwMDApCiAgICAgIC50aGVuKGFzeW5jIChyKSA9PiB7CiAgICAgICAgY29uc3QgdGV4dCA9IGF3YWl0IHIudGV4dCgpOwogICAgICAgIGxldCBkYXRhID0ge307CiAgICAgICAgdHJ5IHsgZGF0YSA9IEpTT04ucGFyc2UodGV4dCk7IH0gY2F0Y2ggKGUpIHsgZGF0YSA9IHsgcmF3OiB0ZXh0IH07IH0KICAgICAgICBzZW5kUmVzcG9uc2UoeyBvazogci5vaywgc3RhdHVzOiByLnN0YXR1cywgZGF0YSwgb3JpZ2luOiBhY3RpdmVPcmlnaW4gfSk7CiAgICAgIH0pCiAgICAgIC5jYXRjaCgoZXJyKSA9PiBzZW5kUmVzcG9uc2UoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZXJyKSB9KSk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGlmIChtc2cudHlwZSA9PT0gIkdIRVBDTElQX0ZFVENIX0lOUFVUX0lNQUdFIikgewogICAgY29uc3QgcGF0aCA9ICIvYXBpL2ltYWdlP3BhdGg9IiArIGVuY29kZVVSSUNvbXBvbmVudChtc2cucGF0aCk7CiAgICBmZXRjaEdoZXBDbGlwKHBhdGgsIHt9LCAyMDAwMCkKICAgICAgLnRoZW4oYXN5bmMgKHIpID0+IHsKICAgICAgICBpZiAoIXIub2spIHRocm93IG5ldyBFcnJvcigiSFRUUCAiICsgci5zdGF0dXMpOwogICAgICAgIGNvbnN0IG1pbWUgPSByLmhlYWRlcnMuZ2V0KCJjb250ZW50LXR5cGUiKSB8fCAiaW1hZ2UvanBlZyI7CiAgICAgICAgY29uc3QgYnVmID0gYXdhaXQgci5hcnJheUJ1ZmZlcigpOwogICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlLCBtaW1lLCBiNjQ6IGFycmF5QnVmZmVyVG9CYXNlNjQoYnVmKSB9KTsKICAgICAgfSkKICAgICAgLmNhdGNoKChlcnIpID0+IHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6IFN0cmluZyhlcnIpIH0pKTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfRkVUQ0hfRVhURVJOQUxfSU1HIikgewogICAgZmV0Y2hXaXRoVGltZW91dChtc2cudXJsLCB7IGNyZWRlbnRpYWxzOiAiaW5jbHVkZSIgfSwgMjUwMDApCiAgICAgIC50aGVuKGFzeW5jIChyKSA9PiB7CiAgICAgICAgaWYgKCFyLm9rKSB0aHJvdyBuZXcgRXJyb3IoIkhUVFAgIiArIHIuc3RhdHVzKTsKICAgICAgICBjb25zdCBtaW1lID0gci5oZWFkZXJzLmdldCgiY29udGVudC10eXBlIikgfHwgImltYWdlL3BuZyI7CiAgICAgICAgY29uc3QgYnVmID0gYXdhaXQgci5hcnJheUJ1ZmZlcigpOwogICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlLCBtaW1lLCBiNjQ6IGFycmF5QnVmZmVyVG9CYXNlNjQoYnVmKSB9KTsKICAgICAgfSkKICAgICAgLmNhdGNoKChlcnIpID0+IHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6IFN0cmluZyhlcnIpIH0pKTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfVFJVU1RFRF9SSUdIVF9DTElDSyIpIHsKICAgIGNvbnN0IHRhYklkID0gX3NlbmRlciAmJiBfc2VuZGVyLnRhYiAmJiBfc2VuZGVyLnRhYi5pZDsKICAgIGNvbnN0IHggPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueCkgfHwgMCk7CiAgICBjb25zdCB5ID0gTWF0aC5yb3VuZChOdW1iZXIobXNnLnkpIHx8IDApOwogICAgaWYgKCF0YWJJZCB8fCAhY2hyb21lLmRlYnVnZ2VyKSB7CiAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6ICJkZWJ1Z2dlciB1bmF2YWlsYWJsZSIgfSk7CiAgICAgIHJldHVybiBmYWxzZTsKICAgIH0KICAgIGNvbnN0IHRhcmdldCA9IHsgdGFiSWQgfTsKICAgIGNocm9tZS5kZWJ1Z2dlci5hdHRhY2godGFyZ2V0LCAiMS4zIiwgKCkgPT4gewogICAgICBpZiAoY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yKSB7CiAgICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yLm1lc3NhZ2UgfSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICAgIGNocm9tZS5kZWJ1Z2dlci5zZW5kQ29tbWFuZCh0YXJnZXQsICJJbnB1dC5kaXNwYXRjaE1vdXNlRXZlbnQiLCB7IHR5cGU6ICJtb3VzZU1vdmVkIiwgeCwgeSB9LCAoKSA9PiB7CiAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICBjaHJvbWUuZGVidWdnZXIuc2VuZENvbW1hbmQodGFyZ2V0LCAiSW5wdXQuZGlzcGF0Y2hNb3VzZUV2ZW50IiwgeyB0eXBlOiAibW91c2VQcmVzc2VkIiwgeCwgeSwgYnV0dG9uOiAicmlnaHQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlUmVsZWFzZWQiLCB4LCB5LCBidXR0b246ICJyaWdodCIsIGNsaWNrQ291bnQ6IDEgfSwgKCkgPT4gewogICAgICAgICAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgICAgICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IHRydWUgfSk7CiAgICAgICAgICAgICAgICAgIH0pOwogICAgICAgICAgICAgICAgfSwgMTIwKTsKICAgICAgICAgICAgICB9KTsKICAgICAgICAgICAgfSwgNjApOwogICAgICAgICAgfSk7CiAgICAgICAgfSwgMTIwKTsKICAgICAgfSk7CiAgICB9KTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfSE9WRVJfQU5EX0NMSUNLIikgewogICAgY29uc3QgdGFiSWQgPSBfc2VuZGVyICYmIF9zZW5kZXIudGFiICYmIF9zZW5kZXIudGFiLmlkOwogICAgY29uc3QgaHggPSBNYXRoLnJvdW5kKE51bWJlcihtc2cuaHgpIHx8IDApOwogICAgY29uc3QgaHkgPSBNYXRoLnJvdW5kKE51bWJlcihtc2cuaHkpIHx8IDApOwogICAgY29uc3QgeCA9IE1hdGgucm91bmQoTnVtYmVyKG1zZy54KSB8fCAwKTsKICAgIGNvbnN0IHkgPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueSkgfHwgMCk7CiAgICBpZiAoIXRhYklkIHx8ICFjaHJvbWUuZGVidWdnZXIpIHsKICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogImRlYnVnZ2VyIHVuYXZhaWxhYmxlIiB9KTsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfQogICAgY29uc3QgdGFyZ2V0ID0geyB0YWJJZCB9OwogICAgY2hyb21lLmRlYnVnZ2VyLmF0dGFjaCh0YXJnZXQsICIxLjMiLCAoKSA9PiB7CiAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICBzZW5kUmVzcG9uc2UoeyBvazogZmFsc2UsIGVycm9yOiBjaHJvbWUucnVudGltZS5sYXN0RXJyb3IubWVzc2FnZSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlTW92ZWQiLCB4OiBoeCwgeTogaHkgfSwgKCkgPT4gewogICAgICAgIHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlTW92ZWQiLCB4LCB5IH0sICgpID0+IHsKICAgICAgICAgICAgc2V0VGltZW91dCgoKSA9PiB7CiAgICAgICAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlUHJlc3NlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgICAgIHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgICAgICAgICAgICBjaHJvbWUuZGVidWdnZXIuc2VuZENvbW1hbmQodGFyZ2V0LCAiSW5wdXQuZGlzcGF0Y2hNb3VzZUV2ZW50IiwgeyB0eXBlOiAibW91c2VSZWxlYXNlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgICAgICAgICBzZXRUaW1lb3V0KCgpID0+IHsKICAgICAgICAgICAgICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgICAgICAgICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOwogICAgICAgICAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgICAgICAgfSwgMTIwKTsKICAgICAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgICB9LCA2MCk7CiAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgIH0sIDE0MCk7CiAgICAgICAgICB9KTsKICAgICAgICB9LCAzODApOwogICAgICB9KTsKICAgIH0pOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBpZiAobXNnLnR5cGUgPT09ICJHSEVQQ0xJUF9UUlVTVEVEX0hPVkVSIikgewogICAgY29uc3QgdGFiSWQgPSBfc2VuZGVyICYmIF9zZW5kZXIudGFiICYmIF9zZW5kZXIudGFiLmlkOwogICAgY29uc3QgeCA9IE1hdGgucm91bmQoTnVtYmVyKG1zZy54KSB8fCAwKTsKICAgIGNvbnN0IHkgPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueSkgfHwgMCk7CiAgICBpZiAoIXRhYklkIHx8ICFjaHJvbWUuZGVidWdnZXIpIHsKICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogImRlYnVnZ2VyIHVuYXZhaWxhYmxlIiB9KTsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfQogICAgY29uc3QgdGFyZ2V0ID0geyB0YWJJZCB9OwogICAgY2hyb21lLmRlYnVnZ2VyLmF0dGFjaCh0YXJnZXQsICIxLjMiLCAoKSA9PiB7CiAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICBzZW5kUmVzcG9uc2UoeyBvazogZmFsc2UsIGVycm9yOiBjaHJvbWUucnVudGltZS5sYXN0RXJyb3IubWVzc2FnZSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlTW92ZWQiLCB4LCB5IH0sICgpID0+IHsKICAgICAgICBzZXRUaW1lb3V0KCgpID0+IHsKICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOwogICAgICAgICAgfSk7CiAgICAgICAgfSwgMTIwKTsKICAgICAgfSk7CiAgICB9KTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgaWYgKG1zZy50eXBlID09PSAiR0hFUENMSVBfVFJVU1RFRF9DTElDSyIpIHsKICAgIGNvbnN0IHRhYklkID0gX3NlbmRlciAmJiBfc2VuZGVyLnRhYiAmJiBfc2VuZGVyLnRhYi5pZDsKICAgIGNvbnN0IHggPSBNYXRoLnJvdW5kKE51bWJlcihtc2cueCkgfHwgMCk7CiAgICBjb25zdCB5ID0gTWF0aC5yb3VuZChOdW1iZXIobXNnLnkpIHx8IDApOwogICAgaWYgKCF0YWJJZCB8fCAhY2hyb21lLmRlYnVnZ2VyKSB7CiAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiBmYWxzZSwgZXJyb3I6ICJkZWJ1Z2dlciB1bmF2YWlsYWJsZSIgfSk7CiAgICAgIHJldHVybiBmYWxzZTsKICAgIH0KICAgIGNvbnN0IHRhcmdldCA9IHsgdGFiSWQgfTsKICAgIGNocm9tZS5kZWJ1Z2dlci5hdHRhY2godGFyZ2V0LCAiMS4zIiwgKCkgPT4gewogICAgICBpZiAoY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yKSB7CiAgICAgICAgc2VuZFJlc3BvbnNlKHsgb2s6IGZhbHNlLCBlcnJvcjogY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yLm1lc3NhZ2UgfSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICAgIGNocm9tZS5kZWJ1Z2dlci5zZW5kQ29tbWFuZCh0YXJnZXQsICJJbnB1dC5kaXNwYXRjaE1vdXNlRXZlbnQiLCB7IHR5cGU6ICJtb3VzZU1vdmVkIiwgeCwgeSB9LCAoKSA9PiB7CiAgICAgICAgY2hyb21lLmRlYnVnZ2VyLnNlbmRDb21tYW5kKHRhcmdldCwgIklucHV0LmRpc3BhdGNoTW91c2VFdmVudCIsIHsgdHlwZTogIm1vdXNlUHJlc3NlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgIHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgICAgICBjaHJvbWUuZGVidWdnZXIuc2VuZENvbW1hbmQodGFyZ2V0LCAiSW5wdXQuZGlzcGF0Y2hNb3VzZUV2ZW50IiwgeyB0eXBlOiAibW91c2VSZWxlYXNlZCIsIHgsIHksIGJ1dHRvbjogImxlZnQiLCBjbGlja0NvdW50OiAxIH0sICgpID0+IHsKICAgICAgICAgICAgICBzZXRUaW1lb3V0KCgpID0+IHsKICAgICAgICAgICAgICAgIGNocm9tZS5kZWJ1Z2dlci5kZXRhY2godGFyZ2V0LCAoKSA9PiB7CiAgICAgICAgICAgICAgICAgIHNlbmRSZXNwb25zZSh7IG9rOiB0cnVlIH0pOwogICAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgfSwgMTIwKTsKICAgICAgICAgICAgfSk7CiAgICAgICAgICB9LCA2MCk7CiAgICAgICAgfSk7CiAgICAgIH0pOwogICAgfSk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIHJldHVybiBmYWxzZTsKfSk7Cg==")
        c_bytes = _b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQ29udGVudCBTY3JpcHQgKHYxLjEpCi8vIFJ1bnMgT05MWSBpbnNpZGUgdGhlIHVzZXIncyBvd24gbG9nZ2VkLWluIGh0dHBzOi8vY2hhdGdwdC5jb20gdGFiLgovLyBCdWxsZXRwcm9vZiBnZW5lcmF0ZWQtaW1hZ2UgZGV0ZWN0aW9uICsgaW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCArIGZldGNoIHRpbWVvdXRzLgoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fZ2hlcGNsaXBDZ3B0SW5pdCkgcmV0dXJuOwogIHdpbmRvdy5fX2doZXBjbGlwQ2dwdEluaXQgPSB0cnVlOwoKICBsZXQgYnVzeSA9IGZhbHNlOwogIGxldCBjb25uZWN0ZWQgPSBmYWxzZTsKICBsZXQgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICBsZXQgcGlsbEVsID0gbnVsbDsKICBsZXQgcGlsbFRleHRFbCA9IG51bGw7CiAgbGV0IHBpbGxCdG5FbCA9IG51bGw7CgogIGZ1bmN0aW9uIHNsZWVwKG1zKSB7CiAgICAvLyBVc2UgYmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciB0aW1lciB3aGVuIHRhYi93aW5kb3cgaXMgaGlkZGVuIHNvIENocm9tZSBORVZFUiB0aHJvdHRsZXMgc2V0VGltZW91dCB0byA2MHMhCiAgICBpZiAoZG9jdW1lbnQuaGlkZGVuICYmIG1zID49IDEwMCAmJiBtcyA8PSAyNTAwMCkgewogICAgICByZXR1cm4gYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSkudGhlbigoKSA9PiB1bmRlZmluZWQpOwogICAgfQogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKSk7CiAgfQoKICBmdW5jdGlvbiBiZ1NlbmQocGF5bG9hZCkgewogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiB7CiAgICAgIGxldCBzZXR0bGVkID0gZmFsc2U7CiAgICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogIkV4dGVuc2lvbiBtZXNzYWdlIHRpbWVvdXQiIH0pOwogICAgICAgIH0KICAgICAgfSwgMjgwMDApOwogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoc2V0dGxlZCkgcmV0dXJuOwogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IGNocm9tZS5ydW50aW1lLmxhc3RFcnJvci5tZXNzYWdlIH0pOwogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgcmVzb2x2ZShyZXNwIHx8IHsgb2s6IGZhbHNlLCBlcnJvcjogIkVtcHR5IHJlc3BvbnNlIiB9KTsKICAgICAgICAgIH0KICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoZSkgewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZSkgfSk7CiAgICAgICAgfQogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWNncHQtcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgYm90dG9tOiAiODRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI4cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTgsIDI0LCAxNywgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDE5NSwgMjM1LCAxNTEsIDAuNTUpIiwKICAgICAgY29sb3I6ICIjZjFmNWVlIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MvyBHaGVwQ2xpcCB2MS44LjI6IMSQYW5nIGvhur90IG7hu5FpLi4uIjsKICAgIHBpbGxCdG5FbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImJ1dHRvbiIpOwogICAgcGlsbEJ0bkVsLnRleHRDb250ZW50ID0gIuKPuCI7CiAgICBwaWxsQnRuRWwudGl0bGUgPSAiVOG6oW0gZOG7q25nIC8gVGnhur9wIHThu6VjIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDE5NSwyMzUsMTUxLDAuMzUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTk1LDIzNSwxNTEsMC4xNCkiLAogICAgICBjb2xvcjogIiNjM2ViOTciLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIHBhZGRpbmc6ICIycHggOHB4IiwKICAgICAgY3Vyc29yOiAicG9pbnRlciIsCiAgICAgIGZvbnRTaXplOiAiMTFweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI3MDAiLAogICAgfSk7CiAgICBwaWxsQnRuRWwuYWRkRXZlbnRMaXN0ZW5lcigiY2xpY2siLCBhc3luYyAoKSA9PiB7CiAgICAgIGlmIChwaWxsQnRuRWwudGV4dENvbnRlbnQgPT09ICLimqEiKSB7CiAgICAgICAgc2V0UGlsbCgi4pqhIMSQYW5nIGNodXnhu4NuIHNhbmcgbmljayBDaGF0R1BUIG7DoHkuLi4iLCAi4o+4Iik7CiAgICAgICAgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC90YWtlb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgbG9jYWxQYXVzZWQgPSAhbG9jYWxQYXVzZWQ7CiAgICAgIGlmIChsb2NhbFBhdXNlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3BhdXNlIiwgYm9keTogeyByZWFzb246ICJU4bqhbSBk4burbmcgdOG7qyB0YWIgQ2hhdEdQVCIgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggR2hlcENsaXA6IMSQw6MgdOG6oW0gZOG7q25nIiwgIuKWtiIpOwogICAgICB9IGVsc2UgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3Jlc3VtZSIsIGJvZHk6IHt9IH0pOwogICAgICAgIHNldFBpbGwoIvCfjL8gR2hlcENsaXA6IMSQw6MgdGnhur9wIHThu6VjLi4uIiwgIuKPuCIpOwogICAgICB9CiAgICB9KTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsVGV4dEVsKTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsQnRuRWwpOwogICAgZG9jdW1lbnQuYm9keS5hcHBlbmRDaGlsZChwaWxsRWwpOwogIH0KCiAgZnVuY3Rpb24gc2V0UGlsbCh0ZXh0LCBidG5UZXh0KSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBpZiAocGlsbFRleHRFbCkgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9IHRleHQ7CiAgICBpZiAoYnRuVGV4dCAmJiBwaWxsQnRuRWwpIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9IGJ0blRleHQ7CiAgfQoKICBmdW5jdGlvbiBiYXNlNjRUb0Jsb2IoYjY0LCBtaW1lKSB7CiAgICBjb25zdCBiaW4gPSBhdG9iKGI2NCk7CiAgICBjb25zdCBhcnIgPSBuZXcgVWludDhBcnJheShiaW4ubGVuZ3RoKTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgYmluLmxlbmd0aDsgaSsrKSBhcnJbaV0gPSBiaW4uY2hhckNvZGVBdChpKTsKICAgIHJldHVybiBuZXcgQmxvYihbYXJyXSwgeyB0eXBlOiBtaW1lIH0pOwogIH0KCiAgZnVuY3Rpb24gYmxvYlRvQmFzZTY0KGJsb2IpIHsKICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSwgcmVqZWN0KSA9PiB7CiAgICAgIGNvbnN0IHJlYWRlciA9IG5ldyBGaWxlUmVhZGVyKCk7CiAgICAgIHJlYWRlci5vbmxvYWRlbmQgPSAoKSA9PiByZXNvbHZlKFN0cmluZyhyZWFkZXIucmVzdWx0IHx8ICIiKSk7CiAgICAgIHJlYWRlci5vbmVycm9yID0gcmVqZWN0OwogICAgICByZWFkZXIucmVhZEFzRGF0YVVSTChibG9iKTsKICAgIH0pOwogIH0KCiAgZnVuY3Rpb24gZ2V0Q29tcG9zZXJFbCgpIHsKICAgIHJldHVybiAoCiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoIiNwcm9tcHQtdGV4dGFyZWEiKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdkaXZbY29udGVudGVkaXRhYmxlPSJ0cnVlIl1bcm9sZT0idGV4dGJveCJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigidGV4dGFyZWEiKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGdldEZpbGVJbnB1dEVsKCkgewogICAgY29uc3QgYWxsID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdpbnB1dFt0eXBlPSJmaWxlIl0nKSk7CiAgICByZXR1cm4gYWxsLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQgJiYgKCFlbC5hY2NlcHQgfHwgZWwuYWNjZXB0LmluY2x1ZGVzKCJpbWFnZSIpIHx8IGVsLmFjY2VwdC5pbmNsdWRlcygiKiIpKSkgfHwgYWxsWzBdIHx8IG51bGw7CiAgfQoKICBmdW5jdGlvbiBnZXRTZW5kQnV0dG9uKCkgewogICAgY29uc3QgY29tcCA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZvcm0gPSAoY29tcCAmJiBjb21wLmNsb3Nlc3QoImZvcm0iKSkgfHwgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpIHx8IGRvY3VtZW50OwogICAgcmV0dXJuICgKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9InNlbmQtYnV0dG9uIl0nKSB8fAogICAgICBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblt0eXBlPSJzdWJtaXQiXTpub3QoW2FyaWEtbGFiZWwqPSJ2b2ljZSJdKTpub3QoW2FyaWEtbGFiZWwqPSJ0aG/huqFpIl0pJykgfHwKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9IlNlbmQiXScpIHx8CiAgICAgIGZvcm0ucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJH4butaSJdJykKICAgICk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBjbGVhckNvbXBvc2VyQXR0YWNobWVudHMoKSB7CiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoIWZvcm0pIHJldHVybjsKICAgIC8vIENsaWNrIGFueSBsZWZ0b3ZlciAicmVtb3ZlIGF0dGFjaG1lbnQiIGJ1dHRvbnMgc28gZmFpbGVkIGltYWdlcyBORVZFUiBwaWxlIHVwIQogICAgZm9yIChsZXQgcm91bmQgPSAwOyByb3VuZCA8IDEwOyByb3VuZCsrKSB7CiAgICAgIGNvbnN0IHJtQnRuID0gZm9ybS5xdWVyeVNlbGVjdG9yKAogICAgICAgICdidXR0b25bYXJpYS1sYWJlbCo9IlJlbW92ZSJdLCBidXR0b25bYXJpYS1sYWJlbCo9IljDs2EiXSwgYnV0dG9uW2FyaWEtbGFiZWwqPSJYb8OhIl0sIGJ1dHRvblthcmlhLWxhYmVsKj0iRGVsZXRlIl0nCiAgICAgICk7CiAgICAgIGlmICghcm1CdG4pIGJyZWFrOwogICAgICBybUJ0bi5jbGljaygpOwogICAgICBhd2FpdCBzbGVlcCgyMjApOwogICAgfQogIH0KCiAgZnVuY3Rpb24gaXNBY3RpdmVseUdlbmVyYXRpbmcoKSB7CiAgICAvLyBPTkxZIGNoZWNrIHN0b3AtYnV0dG9uIGluc2lkZSBjb21wb3NlciBmb3JtIChhdm9pZHMgZmFsc2UgcG9zaXRpdmVzIGZyb20gYXVkaW8vc2lkZWJhciBpY29ucyEpCiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoZm9ybSAmJiBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ic3RvcC1idXR0b24iXScpKSB7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpIHsKICAgIGNvbnN0IGJvZHlUZXh0ID0gKGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5pbm5lclRleHQpID8gZG9jdW1lbnQuYm9keS5pbm5lclRleHQuc2xpY2UoLTIyMDApLnRvTG93ZXJDYXNlKCkgOiAiIjsKICAgIGlmIChkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdpZnJhbWVbc3JjKj0iY2hhbGxlbmdlcy5jbG91ZGZsYXJlLmNvbSJdJykgfHwgYm9keVRleHQuaW5jbHVkZXMoInZlcmlmeSB5b3UgYXJlIGh1bWFuIikpIHsKICAgICAgcmV0dXJuICJDaGF0R1BUIHnDqnUgY+G6p3UgeMOhYyBtaW5oIHRyw6puIHRyw6xuaCBkdXnhu4d0IOKAlCBow6N5IHjhu60gbMO9IHLhu5NpIGLhuqVtIFRp4bq/cCB04bulYy4iOwogICAgfQogICAgaWYgKAogICAgICBib2R5VGV4dC5pbmNsdWRlcygieW91J3ZlIHJlYWNoZWQgeW91ciBpbWFnZSBjcmVhdGlvbiBsaW1pdCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJpbWFnZSBnZW5lcmF0aW9uIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImNyZWF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnZW5lcmF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyZWFjaGVkIHRoZSBjdXJyZW50IHVzYWdlIGNhcCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ0b28gbWFueSByZXF1ZXN0cyIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyYXRlIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCDEkeG6v24gZ2nhu5tpIGjhuqFuIHThuqFvIGjDrG5oIOG6o25oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImdp4bubaSBo4bqhbiB04bqhbyBow6xuaCDhuqNuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmgiKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidOG6oW8gaMOsbmgg4bqjbmggcXXDoSBuaGFuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ04bqhbyDhuqNuaCBxdcOhIG5oYW5oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoInF1w6Egbmhp4buBdSB5w6p1IGPhuqd1IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCBnaeG7m2kgaOG6oW4iKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidnVpIGzDsm5nIHRo4butIGzhuqFpIHNhdSIpCiAgICApIHsKICAgICAgcmV0dXJuICJOaWNrIENoYXRHUFQgbsOgeSDEkcOjIGNo4bqhbSBnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmggdOG6oW0gdGjhu51pIOKAlCBow6N5IGLhuqVtIOKaoSB0csOqbiBDaHJvbWUgbmljayAyIMSR4buDIMSR4buVaSBuaWNrIChob+G6t2MgxJHhu6NpIHbDoGkgcGjDunQgcuG7k2kgYuG6pW0gVGnhur9wIHThu6VjKS4iOwogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpIHsKICAgIGNvbnN0IHNldCA9IG5ldyBTZXQoKTsKICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpLmZvckVhY2goKGltZykgPT4gewogICAgICBpZiAoaW1nLnNyYykgc2V0LmFkZChpbWcuc3JjKTsKICAgIH0pOwogICAgcmV0dXJuIHNldDsKICB9CgogIGZ1bmN0aW9uIGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpIHsKICAgIGNvbnN0IHJlY3QgPSBpbWcuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIHJldHVybiB7IG53LCBuaCwgcnc6IHJlY3Qud2lkdGggfHwgMCwgcmg6IHJlY3QuaGVpZ2h0IHx8IDAgfTsKICB9CgogIGZ1bmN0aW9uIGlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykgewogICAgaWYgKCFpbWcgfHwgIWltZy5zcmMpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImRhdGE6aW1hZ2Uvc3ZnIikgfHwgc3JjLmluY2x1ZGVzKCJmYXZpY29uIikgfHwgc3JjLmluY2x1ZGVzKCJhdmF0YXIiKSkgcmV0dXJuIGZhbHNlOwogICAgLy8gRXhjbHVkZSBjb21wb3NlciBhdHRhY2htZW50IHByZXZpZXdzLCBzaWRlYmFyLCBhbmQgdXNlcidzIG93biB1cGxvYWRlZCBwcm9tcHQgaW1hZ2UhCiAgICBpZiAoaW1nLmNsb3Nlc3QoImZvcm0iKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCJuYXYiKSB8fCBpbWcuY2xvc2VzdCgiYXNpZGUiKSkgcmV0dXJuIGZhbHNlOwoKICAgIGNvbnN0IHsgbncsIG5oLCBydywgcmggfSA9IGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpOwogICAgLy8gTXVzdCBiZSBhIHJlYWwgZ2VuZXJhdGVkIGltYWdlICg+PSAyNTZweCBuYXR1cmFsIEFORCA+PSAxNjBweCByZW5kZXJlZCDigJQgc2tpcHMgNzJweCB1c2VyIHVwbG9hZCB0aHVtYm5haWxzISkKICAgIGlmIChudyA8IDI1NiB8fCBuaCA8IDI1NikgcmV0dXJuIGZhbHNlOwogICAgaWYgKHJ3IDwgMTYwIHx8IHJoIDwgMTYwKSByZXR1cm4gZmFsc2U7CgogICAgLy8gRXhjbHVkZSBDaGF0R1BUJ3MgdGVtcG9yYXJ5IGJsdXJyZWQgcHJvZ3Jlc3Mgb3ZlcmxheQogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwoKICAgIHJldHVybiB0cnVlOwogIH0KCiAgZnVuY3Rpb24gZ2V0QXNzaXN0YW50VHVybkVscygpIHsKICAgIGNvbnN0IHR1cm5zID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJhc3Npc3RhbnQiXScpKTsKICAgIGlmICh0dXJucy5sZW5ndGgpIHJldHVybiB0dXJuczsKICAgIHJldHVybiBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2FydGljbGVbZGF0YS10ZXN0aWRePSJjb252ZXJzYXRpb24tdHVybi0iXScpKS5maWx0ZXIoCiAgICAgIChhKSA9PiAhYS5xdWVyeVNlbGVjdG9yKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcoZXhpc3RpbmdTcmNzLCBtaW5Bc3Npc3RhbnRUdXJuSWR4ID0gMCkgewogICAgbGV0IGFsbCA9IFtdOwogICAgaWYgKG1pbkFzc2lzdGFudFR1cm5JZHggPiAwKSB7CiAgICAgIC8vIFNUUklDVCBUVVJOIFNDT1BJTkc6IE9OTFkgaW5zcGVjdCBpbWFnZXMgaW5zaWRlIGJyYW5kLW5ldyBhc3Npc3RhbnQgcmVwbGllcyBjcmVhdGVkIEFGVEVSIHRoaXMgcHJvbXB0IQogICAgICAvLyBFbGltaW5hdGVzIDEwMCUgb2Ygc2hpZnRlZC9kdXBsaWNhdGUgb3V0Zml0cyBmcm9tIG9sZGVyIHR1cm5zIG9yIGRlbGF5ZWQgcHJldmlvdXMgcmVuZGVycy4KICAgICAgY29uc3QgdHVybnMgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgIGlmICh0dXJucy5sZW5ndGggPD0gbWluQXNzaXN0YW50VHVybklkeCkgcmV0dXJuIG51bGw7CiAgICAgIGZvciAobGV0IGkgPSBtaW5Bc3Npc3RhbnRUdXJuSWR4OyBpIDwgdHVybnMubGVuZ3RoOyBpKyspIHsKICAgICAgICB0dXJuc1tpXS5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKS5mb3JFYWNoKChpbWcpID0+IGFsbC5wdXNoKGltZykpOwogICAgICB9CiAgICB9IGVsc2UgewogICAgICBhbGwgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpKTsKICAgIH0KICAgIGNvbnN0IGZyZXNoID0gW107CiAgICBmb3IgKGNvbnN0IGltZyBvZiBhbGwpIHsKICAgICAgaWYgKCFpbWcgfHwgIWltZy5zcmMgfHwgZXhpc3RpbmdTcmNzLmhhcyhpbWcuc3JjKSkgY29udGludWU7CiAgICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICAgIGNvbnN0IGlzQ2dwdEdlblVybCA9IHNyYy5pbmNsdWRlcygiL2JhY2tlbmQtYXBpL2VzdHVhcnkvIikgfHwgc3JjLmluY2x1ZGVzKCJvYWl1c2VyY29udGVudC5jb20vIik7CiAgICAgIC8vIEZvcmNlIENocm9tZSB0byBkZWNvZGUgbGF6eS9iYWNrZ3JvdW5kIGltYWdlcyB3aGVuIHdpbmRvdyBpcyB0dWNrZWQgYmVoaW5kIG9yIGhpZGRlbiEKICAgICAgaWYgKGlzQ2dwdEdlblVybCAmJiAoIWltZy5jb21wbGV0ZSB8fCAoaW1nLm5hdHVyYWxXaWR0aCB8fCAwKSA9PT0gMCkpIHsKICAgICAgICB0cnkgewogICAgICAgICAgaW1nLmxvYWRpbmcgPSAiZWFnZXIiOwogICAgICAgICAgaW1nLnNjcm9sbEludG9WaWV3KHsgYmxvY2s6ICJjZW50ZXIiIH0pOwogICAgICAgICAgaWYgKHR5cGVvZiBpbWcuZGVjb2RlID09PSAiZnVuY3Rpb24iKSBpbWcuZGVjb2RlKCkuY2F0Y2goKCkgPT4ge30pOwogICAgICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgICB9CiAgICAgIGlmICghaW1nLmNvbXBsZXRlKSBjb250aW51ZTsKICAgICAgaWYgKCFpc0xpa2VseUdlbmVyYXRlZEltZyhpbWcpKSB7CiAgICAgICAgLy8gRmFsbGJhY2sgZm9yIGhpZGRlbi9vY2NsdWRlZCBDaHJvbWUgd2luZG93IHdoZXJlIHJ3L3JoIG1heSBiZSAwIGV2ZW4gdGhvdWdoIGZ1bGwtcmVzIGVzdHVhcnkgaW1hZ2UgbG9hZGVkIQogICAgICAgIGNvbnN0IG9rSGlkZGVuID0KICAgICAgICAgIGlzQ2dwdEdlblVybCAmJgogICAgICAgICAgIWltZy5jbG9zZXN0KCJmb3JtIikgJiYKICAgICAgICAgICFpbWcuY2xvc2VzdCgnW2RhdGEtbWVzc2FnZS1hdXRob3Itcm9sZT0idXNlciJdJykgJiYKICAgICAgICAgICFpbWcuY2xvc2VzdCgibmF2IikgJiYKICAgICAgICAgICFpbWcuY2xvc2VzdCgiYXNpZGUiKSAmJgogICAgICAgICAgKChpbWcubmF0dXJhbFdpZHRoIHx8IDApID49IDI1NiB8fCAoaW1nLm5hdHVyYWxIZWlnaHQgfHwgMCkgPj0gMjU2KTsKICAgICAgICBpZiAoIW9rSGlkZGVuKSBjb250aW51ZTsKICAgICAgfQogICAgICBmcmVzaC5wdXNoKGltZyk7CiAgICB9CiAgICBpZiAoIWZyZXNoLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyBBbHdheXMgcGljayB0aGUgbmV3ZXN0IChib3R0b20tbW9zdCkgaGlnaC1yZXMgZ2VuZXJhdGVkIGltYWdlIGluIHRoZSBjaGF0IQogICAgY29uc3QgaGlnaFJlcyA9IGZyZXNoLmZpbHRlcigoaW1nKSA9PiAoaW1nLm5hdHVyYWxXaWR0aCB8fCAwKSA+PSA0MDAgJiYgKGltZy5uYXR1cmFsSGVpZ2h0IHx8IDApID49IDQwMCk7CiAgICBjb25zdCBwb29sID0gaGlnaFJlcy5sZW5ndGggPyBoaWdoUmVzIDogZnJlc2g7CiAgICByZXR1cm4gcG9vbFtwb29sLmxlbmd0aCAtIDFdOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gZmV0Y2hMb2NhbFRpbWVvdXQodXJsLCBvcHRzLCB0aW1lb3V0TXMgPSAxNTAwMCkgewogICAgY29uc3QgY3RybCA9IG5ldyBBYm9ydENvbnRyb2xsZXIoKTsKICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gY3RybC5hYm9ydCgpLCB0aW1lb3V0TXMpOwogICAgdHJ5IHsKICAgICAgcmV0dXJuIGF3YWl0IGZldGNoKHVybCwgeyAuLi5vcHRzLCBzaWduYWw6IGN0cmwuc2lnbmFsIH0pOwogICAgfSBmaW5hbGx5IHsKICAgICAgY2xlYXJUaW1lb3V0KHRpZCk7CiAgICB9CiAgfQoKICBhc3luYyBmdW5jdGlvbiBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoaW1nKSB7CiAgICBjb25zdCBzcmMgPSBpbWcuc3JjOwogICAgLy8gTWV0aG9kIDE6IFNhbWUtb3JpZ2luIGZldGNoIHdpdGggY3JlZGVudGlhbHMgKGZhc3QgJiBmdWxsLXJlc29sdXRpb24gZm9yIGNoYXRncHQuY29tL2JhY2tlbmQtYXBpL2VzdHVhcnkpCiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vY2hhdGdwdC5jb20vIikgfHwgc3JjLnN0YXJ0c1dpdGgoImJsb2I6IikpIHsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCByID0gYXdhaXQgZmV0Y2hMb2NhbFRpbWVvdXQoc3JjLCB7IGNyZWRlbnRpYWxzOiAiaW5jbHVkZSIgfSwgMTgwMDApOwogICAgICAgIGlmIChyLm9rKSB7CiAgICAgICAgICBjb25zdCBibG9iID0gYXdhaXQgci5ibG9iKCk7CiAgICAgICAgICBpZiAoYmxvYi5zaXplID4gNDA5NikgcmV0dXJuIGF3YWl0IGJsb2JUb0Jhc2U2NChibG9iKTsKICAgICAgICB9CiAgICAgIH0gY2F0Y2ggKGUpIHt9CiAgICB9CiAgICAvLyBNZXRob2QgMjogQmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciBmZXRjaCAoaGFuZGxlcyAqLm9haXVzZXJjb250ZW50LmNvbSBjbGVhbmx5KQogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJodHRwczovLyIpKSB7CiAgICAgIGNvbnN0IHIgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfRVhURVJOQUxfSU1HIiwgdXJsOiBzcmMgfSk7CiAgICAgIGlmIChyICYmIHIub2sgJiYgci5iNjQgJiYgci5iNjQubGVuZ3RoID4gNDAwMCkgewogICAgICAgIHJldHVybiBgZGF0YToke3IubWltZSB8fCAiaW1hZ2UvcG5nIn07YmFzZTY0LCR7ci5iNjR9YDsKICAgICAgfQogICAgfQogICAgLy8gTWV0aG9kIDM6IENhbnZhcyBzbmFwc2hvdCBvZiB0aGUgYWxyZWFkeS1yZW5kZXJlZCBmdWxsLXJlc29sdXRpb24gRE9NIGltYWdlCiAgICB0cnkgewogICAgICBjb25zdCBjID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgiY2FudmFzIik7CiAgICAgIGMud2lkdGggPSBpbWcubmF0dXJhbFdpZHRoIHx8IGltZy53aWR0aDsKICAgICAgYy5oZWlnaHQgPSBpbWcubmF0dXJhbEhlaWdodCB8fCBpbWcuaGVpZ2h0OwogICAgICBjb25zdCBjdHggPSBjLmdldENvbnRleHQoIjJkIik7CiAgICAgIGN0eC5kcmF3SW1hZ2UoaW1nLCAwLCAwKTsKICAgICAgY29uc3QgZHUgPSBjLnRvRGF0YVVSTCgiaW1hZ2UvcG5nIik7CiAgICAgIGlmIChkdSAmJiBkdS5sZW5ndGggPiA0MDAwKSByZXR1cm4gZHU7CiAgICB9IGNhdGNoIChlKSB7fQogICAgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgdHLDrWNoIMSRxrDhu6NjIGThu68gbGnhu4d1IOG6o25oIHThu6sgQ2hhdEdQVCAoQ09SUy904bqjaSBjaOG6rW0pLiIpOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gYXR0YWNoRmlsZVRvQ29tcG9zZXIoZmlsZSkgewogICAgY29uc3QgY29tcG9zZXIgPSBnZXRDb21wb3NlckVsKCk7CiAgICBjb25zdCBmaWxlSW5wdXQgPSBnZXRGaWxlSW5wdXRFbCgpOwogICAgaWYgKGZpbGVJbnB1dCkgewogICAgICBjb25zdCBkdCA9IG5ldyBEYXRhVHJhbnNmZXIoKTsKICAgICAgZHQuaXRlbXMuYWRkKGZpbGUpOwogICAgICBmaWxlSW5wdXQuZmlsZXMgPSBkdC5maWxlczsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGZpbGVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiY2hhbmdlIiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgYXdhaXQgc2xlZXAoOTAwKTsKICAgICAgY29uc3QgZm9ybSA9IGNvbXBvc2VyID8gY29tcG9zZXIuY2xvc2VzdCgiZm9ybSIpIDogZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpOwogICAgICBpZiAoZm9ybSAmJiAoZm9ybS5xdWVyeVNlbGVjdG9yKCdpbWdbc3JjXj0iYmxvYjoiXScpIHx8IGZvcm0ucXVlcnlTZWxlY3RvcignaW1nW3NyY149Imh0dHBzOi8vIl0nKSB8fCBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ1thcmlhLWxhYmVsKj0iUmVtb3ZlIl0nKSkpIHsKICAgICAgICByZXR1cm4gdHJ1ZTsKICAgICAgfQogICAgfQogICAgaWYgKGNvbXBvc2VyKSB7CiAgICAgIGNvbXBvc2VyLmZvY3VzKCk7CiAgICAgIGNvbnN0IGR0ID0gbmV3IERhdGFUcmFuc2ZlcigpOwogICAgICBkdC5pdGVtcy5hZGQoZmlsZSk7CiAgICAgIGNvbnN0IHBhc3RlRXYgPSBuZXcgQ2xpcGJvYXJkRXZlbnQoInBhc3RlIiwgewogICAgICAgIGJ1YmJsZXM6IHRydWUsCiAgICAgICAgY2FuY2VsYWJsZTogdHJ1ZSwKICAgICAgICBjbGlwYm9hcmREYXRhOiBkdCwKICAgICAgfSk7CiAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQocGFzdGVFdik7CiAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICByZXR1cm4gdHJ1ZTsKICAgIH0KICAgIHJldHVybiBmYWxzZTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHdhaXRVcGxvYWRSZWFkeShtYXhXYWl0TXMgPSAyNTAwMCkgewogICAgY29uc3QgdDAgPSBEYXRlLm5vdygpOwogICAgd2hpbGUgKERhdGUubm93KCkgLSB0MCA8IG1heFdhaXRNcykgewogICAgICBjb25zdCBzZW5kQnRuID0gZ2V0U2VuZEJ1dHRvbigpOwogICAgICBjb25zdCBmb3JtID0gZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpOwogICAgICBjb25zdCB1cGxvYWRpbmcgPSBmb3JtICYmIGZvcm0ucXVlcnlTZWxlY3RvcignW3JvbGU9InByb2dyZXNzYmFyIl0sIC5hbmltYXRlLXNwaW4nKTsKICAgICAgaWYgKCF1cGxvYWRpbmcgJiYgc2VuZEJ0biAmJiAhc2VuZEJ0bi5kaXNhYmxlZCkgcmV0dXJuIHRydWU7CiAgICAgIGF3YWl0IHNsZWVwKDUwMCk7CiAgICB9CiAgICByZXR1cm4gZmFsc2U7CiAgfQoKICBmdW5jdGlvbiBzZXRQcm9tcHRUZXh0KGNvbXBvc2VyLCB0ZXh0KSB7CiAgICBjb21wb3Nlci5mb2N1cygpOwogICAgaWYgKGNvbXBvc2VyLnRhZ05hbWUgPT09ICJURVhUQVJFQSIpIHsKICAgICAgY29uc3Qgc2V0dGVyID0gT2JqZWN0LmdldE93blByb3BlcnR5RGVzY3JpcHRvcih3aW5kb3cuSFRNTFRleHRBcmVhRWxlbWVudC5wcm90b3R5cGUsICJ2YWx1ZSIpLnNldDsKICAgICAgc2V0dGVyLmNhbGwoY29tcG9zZXIsIHRleHQpOwogICAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICByZXR1cm47CiAgICB9CiAgICAvLyBQcm9zZU1pcnJvciBjb250ZW50ZWRpdGFibGUgZGl2OiBleGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIpIHVwZGF0ZXMgUmVhY3QvUHJvc2VNaXJyb3IgaW50ZXJuYWwgc3RhdGUgY2xlYW5seSEKICAgIHRyeSB7CiAgICAgIGNvbnN0IHNlbCA9IHdpbmRvdy5nZXRTZWxlY3Rpb24oKTsKICAgICAgY29uc3QgcmFuZ2UgPSBkb2N1bWVudC5jcmVhdGVSYW5nZSgpOwogICAgICByYW5nZS5zZWxlY3ROb2RlQ29udGVudHMoY29tcG9zZXIpOwogICAgICBzZWwucmVtb3ZlQWxsUmFuZ2VzKCk7CiAgICAgIHNlbC5hZGRSYW5nZShyYW5nZSk7CiAgICAgIGRvY3VtZW50LmV4ZWNDb21tYW5kKCJkZWxldGUiLCBmYWxzZSk7CiAgICAgIGNvbnN0IG9rID0gZG9jdW1lbnQuZXhlY0NvbW1hbmQoImluc2VydFRleHQiLCBmYWxzZSwgdGV4dCk7CiAgICAgIGlmIChvayAmJiAoY29tcG9zZXIuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkubGVuZ3RoID49IE1hdGgubWluKDEwLCB0ZXh0Lmxlbmd0aCkpIHsKICAgICAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICAgIHJldHVybjsKICAgICAgfQogICAgfSBjYXRjaCAoZSkge30KICAgIC8vIEZhbGxiYWNrCiAgICBjb21wb3Nlci5pbm5lckhUTUwgPSAiIjsKICAgIGNvbnN0IHAgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJwIik7CiAgICBwLnRleHRDb250ZW50ID0gdGV4dDsKICAgIGNvbXBvc2VyLmFwcGVuZENoaWxkKHApOwogICAgY29tcG9zZXIuZGlzcGF0Y2hFdmVudChuZXcgSW5wdXRFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUsIGlucHV0VHlwZTogImluc2VydFRleHQiLCBkYXRhOiB0ZXh0IH0pKTsKICB9CgogIGZ1bmN0aW9uIGdldEFsbFNpZGViYXJDaGF0TGlua3MoKSB7CiAgICBjb25zdCBhbGwgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2FbaHJlZio9Ii9jLyJdJykpOwogICAgY29uc3QgdmlzaWJsZSA9IGFsbC5maWx0ZXIoKGEpID0+IGEub2Zmc2V0UGFyZW50ICE9PSBudWxsKTsKICAgIHJldHVybiB2aXNpYmxlLmxlbmd0aCA/IHZpc2libGUgOiBhbGw7CiAgfQoKICBmdW5jdGlvbiBnZXRUb3BTaWRlYmFyQ2hhdExpbmsocHJldlRvcEhyZWYgPSAiIikgewogICAgY29uc3QgbGlua3MgPSBnZXRBbGxTaWRlYmFyQ2hhdExpbmtzKCk7CiAgICBpZiAoIWxpbmtzLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyAxLiBQcmVmZXIgYSBzaWRlYmFyIGl0ZW0gdGhhdCBpcyBhY3RpdmVseSBzcGlubmluZy9nZW5lcmF0aW5nIHJpZ2h0IG5vdyEKICAgIGNvbnN0IHNwaW5uaW5nID0gbGlua3MuZmluZCgoYSkgPT4KICAgICAgYS5xdWVyeVNlbGVjdG9yKCcuYW5pbWF0ZS1zcGluLCBbY2xhc3MqPSJzcGluIl0sIGNpcmNsZSwgW2RhdGEtdGVzdGlkKj0ibG9hZGluZyJdLCBbYXJpYS1idXN5PSJ0cnVlIl0nKQogICAgKTsKICAgIGlmIChzcGlubmluZykgcmV0dXJuIHNwaW5uaW5nOwogICAgLy8gMi4gUHJlZmVyIGEgYnJhbmQtbmV3IHRvcCBjaGF0IHdob3NlIGhyZWYgZGlmZmVycyBmcm9tIGJlZm9yZSBTZW5kIQogICAgaWYgKHByZXZUb3BIcmVmKSB7CiAgICAgIGNvbnN0IG5ld2VyID0gbGlua3MuZmluZCgoYSkgPT4gKGEuZ2V0QXR0cmlidXRlKCJocmVmIikgfHwgIiIpICE9PSBwcmV2VG9wSHJlZik7CiAgICAgIGlmIChuZXdlcikgcmV0dXJuIG5ld2VyOwogICAgfQogICAgcmV0dXJuIGxpbmtzWzBdOwogIH0KCiAgZnVuY3Rpb24gZ2V0VG9wU2lkZWJhckNoYXRIcmVmKCkgewogICAgY29uc3QgbGlua3MgPSBnZXRBbGxTaWRlYmFyQ2hhdExpbmtzKCk7CiAgICByZXR1cm4gbGlua3MubGVuZ3RoID8gKGxpbmtzWzBdLmdldEF0dHJpYnV0ZSgiaHJlZiIpIHx8ICIiKSA6ICIiOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gZW5zdXJlU2lkZWJhck9wZW5JZk5lZWRlZCgpIHsKICAgIGNvbnN0IHZpcyA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnYVtocmVmKj0iL2MvIl0nKSkuZmlsdGVyKChhKSA9PiBhLm9mZnNldFBhcmVudCAhPT0gbnVsbCk7CiAgICBpZiAodmlzLmxlbmd0aCkgcmV0dXJuIHRydWU7CiAgICBjb25zdCBvcGVuU2IgPQogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9Im9wZW4tc2lkZWJhci1idXR0b24iXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZCo9InNpZGViYXIiIGldJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJvcGVuIHNpZGViYXIiIGldJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJzaWRlYmFyIiBpXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblthcmlhLWxhYmVsKj0idGhhbmggYsOqbiIgaV0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9Im5hdmlnYXRpb24iIGldJyk7CiAgICBpZiAob3BlblNiICYmIG9wZW5TYi5vZmZzZXRQYXJlbnQgIT09IG51bGwpIHsKICAgICAgb3BlblNiLmNsaWNrKCk7CiAgICAgIGF3YWl0IHNsZWVwKDkwMCk7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gdHJ5UmVqb2luQm91bmNlZENoYXQocHJldlRvcEhyZWYpIHsKICAgIC8vIE9ubHkgYWN0IGlmIHdlIGdvdCBib3VuY2VkIGJhY2sgdG8gdGhlIGVtcHR5IGhvbWUgc2NyZWVuIChjaGF0Z3B0LmNvbS8pIHdpdGggMCBhc3Npc3RhbnQgdHVybnMhCiAgICBpZiAod2luZG93LmxvY2F0aW9uLnBhdGhuYW1lLnN0YXJ0c1dpdGgoIi9jLyIpIHx8IGdldEFzc2lzdGFudFR1cm5FbHMoKS5sZW5ndGggPiAwKSByZXR1cm4gZmFsc2U7CiAgICBhd2FpdCBlbnN1cmVTaWRlYmFyT3BlbklmTmVlZGVkKCk7CiAgICBjb25zdCB0YXJnZXQgPSBnZXRUb3BTaWRlYmFyQ2hhdExpbmsocHJldlRvcEhyZWYpOwogICAgaWYgKCF0YXJnZXQpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IGhyZWYgPSB0YXJnZXQuZ2V0QXR0cmlidXRlKCJocmVmIikgfHwgIiI7CiAgICBjb25zdCBpc1NwaW5uaW5nID0gQm9vbGVhbigKICAgICAgdGFyZ2V0LnF1ZXJ5U2VsZWN0b3IoJy5hbmltYXRlLXNwaW4sIFtjbGFzcyo9InNwaW4iXSwgY2lyY2xlLCBbZGF0YS10ZXN0aWQqPSJsb2FkaW5nIl0sIFthcmlhLWJ1c3k9InRydWUiXScpCiAgICApOwogICAgaWYgKCFpc1NwaW5uaW5nICYmIHByZXZUb3BIcmVmICYmIGhyZWYgPT09IHByZXZUb3BIcmVmKSByZXR1cm4gZmFsc2U7CiAgICB0cnkgeyB0YXJnZXQuc2Nyb2xsSW50b1ZpZXcoeyBibG9jazogIm5lYXJlc3QiIH0pOyB9IGNhdGNoIChlKSB7fQogICAgdGFyZ2V0LmNsaWNrKCk7CiAgICBhd2FpdCBzbGVlcCg5MDApOwogICAgaWYgKCF3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikpIHsKICAgICAgdGFyZ2V0LmRpc3BhdGNoRXZlbnQobmV3IE1vdXNlRXZlbnQoImNsaWNrIiwgeyBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlLCB2aWV3OiB3aW5kb3cgfSkpOwogICAgICBhd2FpdCBzbGVlcCgxMTAwKTsKICAgIH0KICAgIHJldHVybiB3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIik7CiAgfQoKICBhc3luYyBmdW5jdGlvbiB0cnlPcGVuTmV3Q2hhdCgpIHsKICAgIGNvbnN0IGJ0biA9CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2FbZGF0YS10ZXN0aWQ9ImNyZWF0ZS1uZXctY2hhdC1idXR0b24iXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0iY3JlYXRlLW5ldy1jaGF0LWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYVtocmVmPSIvIl0nKTsKICAgIGlmIChidG4pIHsKICAgICAgYnRuLmNsaWNrKCk7CiAgICAgIGF3YWl0IHNsZWVwKDI1MDApOwogICAgICAvLyBXYWl0IHVwIHRvIDhzIGZvciBmcmVzaCBjb21wb3NlciB0byBmaW5pc2ggbW91bnRpbmcKICAgICAgY29uc3QgdDAgPSBEYXRlLm5vdygpOwogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHQwIDwgODAwMCkgewogICAgICAgIGlmIChnZXRDb21wb3NlckVsKCkpIGJyZWFrOwogICAgICAgIGF3YWl0IHNsZWVwKDMwMCk7CiAgICAgIH0KICAgICAgYXdhaXQgc2xlZXAoNjAwKTsKICAgIH0KICB9CgogIGFzeW5jIGZ1bmN0aW9uIHJ1bk9uZVRhc2sodGFzaykgewogICAgYnVzeSA9IHRydWU7CiAgICBjb25zdCBsYWJlbCA9IGBbJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfV0gJHt0YXNrLmltYWdlX25hbWUuc2xpY2UoMCwgMjIpfWA7CgogICAgdHJ5IHsKICAgICAgY29uc3QgYmxvY2tlZCA9IGRldGVjdEJsb2NrT3JSYXRlTGltaXQoKTsKICAgICAgaWYgKGJsb2NrZWQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogYmxvY2tlZCwgcGF1c2VfcXVldWU6IHRydWUgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggQ+G6p24ga2nhu4NtIHRyYSB0YWIgQ2hhdEdQVCIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIGlmICh0YXNrLm5lZWRfbmV3X2NoYXQpIHsKICAgICAgICBzZXRQaWxsKGDwn4y/ICR7bGFiZWx9IOKAoiBN4bufIGNoYXQgbeG7m2kuLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgdHJ5T3Blbk5ld0NoYXQoKTsKICAgICAgfQoKICAgICAgY29uc3QgY29tcG9zZXIgPSBnZXRDb21wb3NlckVsKCk7CiAgICAgIGlmICghY29tcG9zZXIpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogIkNoxrBhIHRo4bqleSDDtCBuaOG6rXAgQ2hhdEdQVCAoaMOjeSDEkcSDbmcgbmjhuq1wIENoYXRHUFQgUGx1cyB0csaw4bubYykuIiwgcGF1c2VfcXVldWU6IHRydWUgfSwKICAgICAgICB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggSMOjeSDEkcSDbmcgbmjhuq1wIENoYXRHUFQgUGx1cyIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIHNldFBpbGwoYPCfk6QgJHtsYWJlbH0g4oCiIMSQYW5nIHThuqNpIOG6o25oIGzDqm4uLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICLEkGFuZyB04bqjaSDhuqNuaCBsw6puIENoYXRHUFQuLi4iIH0gfSk7CgogICAgICBjb25zdCBpbWdSZXNwID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0ZFVENIX0lOUFVUX0lNQUdFIiwgcGF0aDogdGFzay5pbWFnZV9wYXRoIH0pOwogICAgICBpZiAoIWltZ1Jlc3AgfHwgIWltZ1Jlc3Aub2sgfHwgIWltZ1Jlc3AuYjY0KSB7CiAgICAgICAgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgxJHhu41jIMSRxrDhu6NjIGZpbGUg4bqjbmggZ+G7kWM6ICIgKyAoaW1nUmVzcCAmJiBpbWdSZXNwLmVycm9yKSk7CiAgICAgIH0KICAgICAgY29uc3QgYmxvYiA9IGJhc2U2NFRvQmxvYihpbWdSZXNwLmI2NCwgaW1nUmVzcC5taW1lIHx8ICJpbWFnZS9qcGVnIik7CiAgICAgIGNvbnN0IGZpbGUgPSBuZXcgRmlsZShbYmxvYl0sIHRhc2suaW1hZ2VfbmFtZSwgeyB0eXBlOiBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciIH0pOwoKICAgICAgLy8gQWx3YXlzIGNsZWFyIGFueSBzdGFsZSBhdHRhY2htZW50cyBsZWZ0IG92ZXIgZnJvbSBhIHByZXZpb3VzIGZhaWxlZCBhdHRlbXB0CiAgICAgIGF3YWl0IGNsZWFyQ29tcG9zZXJBdHRhY2htZW50cygpOwoKICAgICAgY29uc3QgZXhpc3RpbmdJbWdzID0gc25hcHNob3RFeGlzdGluZ0ltZ1NyY3MoKTsKICAgICAgY29uc3QgYXR0YWNoZWQgPSBhd2FpdCBhdHRhY2hGaWxlVG9Db21wb3NlcihmaWxlKTsKICAgICAgaWYgKCFhdHRhY2hlZCkgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgxJHDrW5oIGvDqG0gxJHGsOG7o2Mg4bqjbmggdsOgbyDDtCBjaGF0IENoYXRHUFQuIik7CgogICAgICAvLyBSZS1xdWVyeSBjb21wb3NlciBBRlRFUiBhdHRhY2hpbmcgZmlsZSAoUmVhY3QgbWF5IHJlbW91bnQgY29tcG9zZXIgb24gZmlyc3QgYXR0YWNobWVudCEpCiAgICAgIGNvbnN0IGFjdGl2ZUNvbXBvc2VyID0gZ2V0Q29tcG9zZXJFbCgpIHx8IGNvbXBvc2VyOwogICAgICBzZXRQcm9tcHRUZXh0KGFjdGl2ZUNvbXBvc2VyLCB0YXNrLnByb21wdCk7CiAgICAgIGF3YWl0IHNsZWVwKDgwMCk7CiAgICAgIC8vIERvdWJsZS1jaGVjayBwcm9tcHQgdGV4dCBhY3R1YWxseSBzdHVjayBpbnNpZGUgUHJvc2VNaXJyb3IKICAgICAgaWYgKCgoYWN0aXZlQ29tcG9zZXIuaW5uZXJUZXh0IHx8IGFjdGl2ZUNvbXBvc2VyLnZhbHVlIHx8ICIiKS50cmltKCkubGVuZ3RoIDwgNSkpIHsKICAgICAgICBzZXRQcm9tcHRUZXh0KGFjdGl2ZUNvbXBvc2VyLCB0YXNrLnByb21wdCk7CiAgICAgICAgYXdhaXQgc2xlZXAoNjAwKTsKICAgICAgfQogICAgICBhd2FpdCB3YWl0VXBsb2FkUmVhZHkoMzAwMDApOwoKICAgICAgLy8gUmVmcmVzaCBzbmFwc2hvdCByaWdodCBiZWZvcmUgY2xpY2tpbmcgU2VuZCAoY2FwdHVyZXMgdXNlcidzIHVwbG9hZGVkIHByZXZpZXcgc3JjICYgZXhhY3QgdHVybiBjb3VudCEpCiAgICAgIGNvbnN0IHByZVNlbmRJbWdzID0gc25hcHNob3RFeGlzdGluZ0ltZ1NyY3MoKTsKICAgICAgZXhpc3RpbmdJbWdzLmZvckVhY2goKHMpID0+IHByZVNlbmRJbWdzLmFkZChzKSk7CiAgICAgIGxldCBwcmVTZW5kVHVybkNvdW50ID0gZ2V0QXNzaXN0YW50VHVybkVscygpLmxlbmd0aDsKICAgICAgY29uc3QgcHJlU2VuZFRvcENoYXRIcmVmID0gZ2V0VG9wU2lkZWJhckNoYXRIcmVmKCk7CgogICAgICBjb25zdCBzZW5kQnRuID0gZ2V0U2VuZEJ1dHRvbigpOwogICAgICBzZXRQaWxsKGDinKggJHtsYWJlbH0g4oCiIMSQYW5nIHbhur0g4bqjbmguLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICJDaGF0R1BUIFBsdXMgxJFhbmcgduG6vSDhuqNuaCAodGjGsOG7nW5nIG3huqV0IDMw4oCTNzVzKS4uLiIgfSB9KTsKICAgICAgaWYgKHNlbmRCdG4gJiYgIXNlbmRCdG4uZGlzYWJsZWQpIHsKICAgICAgICBzZW5kQnRuLmNsaWNrKCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgLy8gRmFsbGJhY2s6IHN1Ym1pdCB2aWEgRW50ZXIga2V5IGluc2lkZSBjb21wb3NlciEKICAgICAgICBhY3RpdmVDb21wb3Nlci5mb2N1cygpOwogICAgICAgIGFjdGl2ZUNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleWRvd24iLCB7IGtleTogIkVudGVyIiwgY29kZTogIkVudGVyIiwga2V5Q29kZTogMTMsIHdoaWNoOiAxMywgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSB9KSk7CiAgICAgIH0KCiAgICAgIC8vIFdhaXQgZm9yIGdlbmVyYXRlZCBpbWFnZSAodXAgdG8gMy41IG1pbnV0ZXMpLCBTVFJJQ1RMWSBzY29wZWQgdG8gbmV3IGFzc2lzdGFudCB0dXJuID49IHByZVNlbmRUdXJuQ291bnQhCiAgICAgIGF3YWl0IHNsZWVwKDMwMDApOwogICAgICBjb25zdCB0U3RhcnQgPSBEYXRlLm5vdygpOwogICAgICBjb25zdCBtYXhHZW5NcyA9IDIxMDAwMDsKICAgICAgbGV0IHNhd0dlbmVyYXRpbmcgPSBmYWxzZTsKICAgICAgbGV0IHN0b3BwZWRTaW5jZSA9IDA7CiAgICAgIGxldCBmb3VuZEltZyA9IG51bGw7CiAgICAgIGxldCBsYXN0Q2FuZGlkYXRlU3JjID0gIiI7CiAgICAgIGxldCBzdGFibGVTaW5jZSA9IDA7CiAgICAgIGxldCBsYXN0U3RhZ2VQdXNoID0gMDsKICAgICAgbGV0IHJlYm91bmRBdHRlbXB0cyA9IDA7CiAgICAgIGxldCBsYXN0UmVib3VuZEF0ID0gMDsKICAgICAgbGV0IGNncHRSZXNlbmRUcmllcyA9IDA7CiAgICAgIGxldCBsYXN0Q2dwdFJlc2VuZEF0ID0gMDsKCiAgICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdFN0YXJ0IDwgbWF4R2VuTXMpIHsKICAgICAgICBpZiAobG9jYWxQYXVzZWQpIHJldHVybjsKICAgICAgICBjb25zdCBibGsgPSBkZXRlY3RCbG9ja09yUmF0ZUxpbWl0KCk7CiAgICAgICAgaWYgKGJsaykgewogICAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IGJsaywgcGF1c2VfcXVldWU6IHRydWUgfSB9KTsKICAgICAgICAgIHNldFBpbGwoIuKPuCBDaGF0R1BUIGdp4bubaSBo4bqhbiB04bqhbSB0aOG7nWkiLCAi4pa2Iik7CiAgICAgICAgICByZXR1cm47CiAgICAgICAgfQoKICAgICAgICBjb25zdCBzdG9wcGluZyA9IGlzQWN0aXZlbHlHZW5lcmF0aW5nKCk7CiAgICAgICAgaWYgKHN0b3BwaW5nKSB7CiAgICAgICAgICBzYXdHZW5lcmF0aW5nID0gdHJ1ZTsKICAgICAgICAgIHN0b3BwZWRTaW5jZSA9IDA7CiAgICAgICAgfSBlbHNlIGlmIChzYXdHZW5lcmF0aW5nICYmICFzdG9wcGVkU2luY2UpIHsKICAgICAgICAgIHN0b3BwZWRTaW5jZSA9IERhdGUubm93KCk7CiAgICAgICAgfQoKICAgICAgICBjb25zdCBlbGFwc2VkID0gTWF0aC5yb3VuZCgoRGF0ZS5ub3coKSAtIHRTdGFydCkgLyAxMDAwKTsKICAgICAgICAvLyBVbml2ZXJzYWwgYXV0by1yZXNlbmQgKHdvcmtzIEJPVEggb24gLyBBTkQgaW5zaWRlIC9jLy4uLiEpOiBpZiBwcm9tcHQgdGV4dCBpcyBzdGlsbCBzaXR0aW5nIHVuLXNlbnQgaW4gY29tcG9zZXIsIGNsaWNrIFNlbmQg4oaRIGFnYWluIQogICAgICAgIGlmICghc3RvcHBpbmcgJiYgZWxhcHNlZCA+PSA1ICYmIGVsYXBzZWQgPD0gMzUgJiYgY2dwdFJlc2VuZFRyaWVzIDwgMyAmJiAoRGF0ZS5ub3coKSAtIGxhc3RDZ3B0UmVzZW5kQXQgPj0gNjAwMCkpIHsKICAgICAgICAgIGNvbnN0IGNvbXBTdGlsbCA9IGdldENvbXBvc2VyRWwoKTsKICAgICAgICAgIGNvbnN0IHR4dFN0aWxsID0gY29tcFN0aWxsID8gKGNvbXBTdGlsbC5pbm5lclRleHQgfHwgY29tcFN0aWxsLnZhbHVlIHx8ICIiKS50cmltKCkgOiAiIjsKICAgICAgICAgIGNvbnN0IHNiU3RpbGwgPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgICAgICBpZiAodHh0U3RpbGwubGVuZ3RoID49IDI1ICYmIHNiU3RpbGwgJiYgIXNiU3RpbGwuZGlzYWJsZWQpIHsKICAgICAgICAgICAgY2dwdFJlc2VuZFRyaWVzKys7CiAgICAgICAgICAgIGxhc3RDZ3B0UmVzZW5kQXQgPSBEYXRlLm5vdygpOwogICAgICAgICAgICBzZXRQaWxsKGDwn5OkICR7bGFiZWx9IOKAoiBU4buxIGLhuqVtIG7DunQgR+G7rWkg4oaRIGzhuqFpIChs4bqnbiAke2NncHRSZXNlbmRUcmllc30vMykuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgIGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6IGDEkGFuZyB04buxIGLhuqVtIG7DunQgR+G7rWkg4oaRIGzhuqFpIChs4bqnbiAke2NncHRSZXNlbmRUcmllc30vMykuLi5gIH0gfSk7CiAgICAgICAgICAgIHNiU3RpbGwuZm9jdXMgJiYgc2JTdGlsbC5mb2N1cygpOwogICAgICAgICAgICBzYlN0aWxsLmNsaWNrKCk7CiAgICAgICAgICAgIGF3YWl0IHNsZWVwKDE0MDApOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgICBpZiAoZWxhcHNlZCA+PSA1ICYmIChEYXRlLm5vdygpIC0gbGFzdFJlYm91bmRBdCA+PSA2MDAwKSkgewogICAgICAgICAgY29uc3QgY3VyVHVybnMgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCkubGVuZ3RoOwogICAgICAgICAgY29uc3Qgb25FbXB0eUhvbWUgPSAhd2luZG93LmxvY2F0aW9uLnBhdGhuYW1lLnN0YXJ0c1dpdGgoIi9jLyIpICYmIGN1clR1cm5zID09PSAwOwogICAgICAgICAgLy8gQ2FzZSBDOiBTdGlsbCBvbiBhbiBPTEQgL2MvLi4uIGNoYXQgd2l0aCBOTyBuZXcgdHVybiBhZnRlciA+PSAxMHMsIHdoaWxlIENoYXRHUFQgY3JlYXRlZCBhIGJyYW5kLW5ldyBjaGF0IGF0IHRvcCBvZiBzaWRlYmFyIChibHVlIGRvdCAvIHNwaW5uZXIpIQogICAgICAgICAgbGV0IHNwYXduZWRUb3BMaW5rID0gbnVsbDsKICAgICAgICAgIGlmICghb25FbXB0eUhvbWUgJiYgZWxhcHNlZCA+PSAxMCAmJiAhc3RvcHBpbmcgJiYgY3VyVHVybnMgPD0gcHJlU2VuZFR1cm5Db3VudCkgewogICAgICAgICAgICBjb25zdCB0b3BMaW5rcyA9IGdldEFsbFNpZGViYXJDaGF0TGlua3MoKTsKICAgICAgICAgICAgaWYgKHRvcExpbmtzLmxlbmd0aCkgewogICAgICAgICAgICAgIGNvbnN0IGNhbmQgPSB0b3BMaW5rc1swXTsKICAgICAgICAgICAgICBjb25zdCBjYW5kSHJlZiA9IGNhbmQuZ2V0QXR0cmlidXRlKCJocmVmIikgfHwgIiI7CiAgICAgICAgICAgICAgaWYgKGNhbmRIcmVmICYmIGNhbmRIcmVmICE9PSB3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUpIHsKICAgICAgICAgICAgICAgIHNwYXduZWRUb3BMaW5rID0gY2FuZDsKICAgICAgICAgICAgICB9CiAgICAgICAgICAgIH0KICAgICAgICAgIH0KCiAgICAgICAgICBpZiAob25FbXB0eUhvbWUpIHsKICAgICAgICAgICAgbGFzdFJlYm91bmRBdCA9IERhdGUubm93KCk7CiAgICAgICAgICAgIHJlYm91bmRBdHRlbXB0cysrOwogICAgICAgICAgICAvLyBDYXNlIEE6IFByb21wdCB0ZXh0IGlzIHN0aWxsIHN0dWNrIGluIGNvbXBvc2VyIChTZW5kIGNsaWNrIHdhcyBzd2FsbG93ZWQgYnkgUmVhY3QpIC0+IHJlLXN1Ym1pdCEKICAgICAgICAgICAgY29uc3QgY29tcE5vdyA9IGdldENvbXBvc2VyRWwoKTsKICAgICAgICAgICAgY29uc3QgY29tcFR4dCA9IGNvbXBOb3cgPyAoY29tcE5vdy5pbm5lclRleHQgfHwgY29tcE5vdy52YWx1ZSB8fCAiIikudHJpbSgpIDogIiI7CiAgICAgICAgICAgIGlmIChjb21wVHh0Lmxlbmd0aCA+IDE1ICYmIHJlYm91bmRBdHRlbXB0cyA8PSAzKSB7CiAgICAgICAgICAgICAgc2V0UGlsbChg8J+TpCAke2xhYmVsfSDigKIgR+G7rWkgbOG6oWkgdsOgbyBDaGF0R1BUIChs4bqnbiAke3JlYm91bmRBdHRlbXB0c30pLi4uYCwgIuKPuCIpOwogICAgICAgICAgICAgIGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6IGDEkGFuZyBi4bqlbSBH4butaSBs4bqhaSB2w6BvIENoYXRHUFQgKGzhuqduICR7cmVib3VuZEF0dGVtcHRzfSkuLi5gIH0gfSk7CiAgICAgICAgICAgICAgY29uc3Qgc2IyID0gZ2V0U2VuZEJ1dHRvbigpOwogICAgICAgICAgICAgIGlmIChzYjIgJiYgIXNiMi5kaXNhYmxlZCkgewogICAgICAgICAgICAgICAgc2IyLmNsaWNrKCk7CiAgICAgICAgICAgICAgfSBlbHNlIGlmIChjb21wTm93KSB7CiAgICAgICAgICAgICAgICBjb21wTm93LmZvY3VzKCk7CiAgICAgICAgICAgICAgICBjb21wTm93LmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleWRvd24iLCB7IGtleTogIkVudGVyIiwgY29kZTogIkVudGVyIiwga2V5Q29kZTogMTMsIHdoaWNoOiAxMywgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSB9KSk7CiAgICAgICAgICAgICAgfQogICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICAgIC8vIENhc2UgQjogUHJvbXB0IFdBUyBzZW50LCBDaGF0R1BUIGJvdW5jZWQgVUkgYmFjayB0byAvIHdoaWxlIGdlbmVyYXRpbmcgaW4gc2lkZWJhciAtPiBjbGljayB0b3AgY2hhdCEKICAgICAgICAgICAgICBzZXRQaWxsKGDwn5SEICR7bGFiZWx9IOKAoiBC4buLIHbEg25nIHJhIHRyYW5nIGNo4bunLCB04buxIHbDoG8gbOG6oWkgxJFv4bqhbiBjaGF0Li4uYCwgIuKPuCIpOwogICAgICAgICAgICAgIGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6IGDwn5SEIELhu4sgdsSDbmcgcmEgdHJhbmcgY2jhu6cg4oCUIMSRYW5nIHThu7EgdsOgbyBs4bqhaSDEkW/huqFuIGNoYXQgKCR7ZWxhcHNlZH1zKS4uLmAgfSB9KTsKICAgICAgICAgICAgICBjb25zdCByZWpvaW5lZCA9IGF3YWl0IHRyeVJlam9pbkJvdW5jZWRDaGF0KHByZVNlbmRUb3BDaGF0SHJlZik7CiAgICAgICAgICAgICAgaWYgKHJlam9pbmVkKSB7CiAgICAgICAgICAgICAgICBwcmVTZW5kVHVybkNvdW50ID0gMDsKICAgICAgICAgICAgICAgIHN0b3BwZWRTaW5jZSA9IDA7CiAgICAgICAgICAgICAgICBhd2FpdCBzbGVlcCg4MDApOwogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfQogICAgICAgICAgfSBlbHNlIGlmIChzcGF3bmVkVG9wTGluaykgewogICAgICAgICAgICBsYXN0UmVib3VuZEF0ID0gRGF0ZS5ub3coKTsKICAgICAgICAgICAgc2V0UGlsbChg8J+UhCAke2xhYmVsfSDigKIg4bqibmggxJHDoyB04bqhbyDhu58gY2hhdCBt4bubaSB0csOqbiBjw7luZywgdOG7sSBt4bufLi4uYCwgIuKPuCIpOwogICAgICAgICAgICBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiBg8J+UhCBQaMOhdCBoaeG7h24gxJFv4bqhbiBjaGF0IG3hu5tpIHRyw6puIGPDuW5nIChjaOG6pW0geGFuaCkg4oCUIHThu7EgYuG6pW0gdsOgbyBs4bqleSDhuqNuaCAoJHtlbGFwc2VkfXMpLi4uYCB9IH0pOwogICAgICAgICAgICB0cnkgeyBzcGF3bmVkVG9wTGluay5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKGUpIHt9CiAgICAgICAgICAgIHNwYXduZWRUb3BMaW5rLmNsaWNrKCk7CiAgICAgICAgICAgIGF3YWl0IHNsZWVwKDkwMCk7CiAgICAgICAgICAgIGlmICh3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUgIT09IChzcGF3bmVkVG9wTGluay5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIikpIHsKICAgICAgICAgICAgICBzcGF3bmVkVG9wTGluay5kaXNwYXRjaEV2ZW50KG5ldyBNb3VzZUV2ZW50KCJjbGljayIsIHsgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSwgdmlldzogd2luZG93IH0pKTsKICAgICAgICAgICAgICBhd2FpdCBzbGVlcCgxMDAwKTsKICAgICAgICAgICAgfQogICAgICAgICAgICBwcmVTZW5kVHVybkNvdW50ID0gMDsKICAgICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICAgIH0KICAgICAgICB9CiAgICAgICAgY29uc3QgbmV3ZXN0ID0gZmluZE5ld2VzdEdlbmVyYXRlZEltZyhwcmVTZW5kSW1ncywgcHJlU2VuZFR1cm5Db3VudCk7CgogICAgICAgIGlmIChuZXdlc3QpIHsKICAgICAgICAgIGNvbnN0IG53ID0gbmV3ZXN0Lm5hdHVyYWxXaWR0aCB8fCAwOwogICAgICAgICAgY29uc3QgbmggPSBuZXdlc3QubmF0dXJhbEhlaWdodCB8fCAwOwogICAgICAgICAgaWYgKG5ld2VzdC5zcmMgIT09IGxhc3RDYW5kaWRhdGVTcmMpIHsKICAgICAgICAgICAgbGFzdENhbmRpZGF0ZVNyYyA9IG5ld2VzdC5zcmM7CiAgICAgICAgICAgIHN0YWJsZVNpbmNlID0gRGF0ZS5ub3coKTsKICAgICAgICAgIH0KICAgICAgICAgIGNvbnN0IHN0YWJsZU1zID0gRGF0ZS5ub3coKSAtIHN0YWJsZVNpbmNlOwogICAgICAgICAgLy8gQWNjZXB0IGltbWVkaWF0ZWx5IDIuNXMgYWZ0ZXIgc3RvcC1idXR0b24gZGlzYXBwZWFycywgT1IgaWYgaGlnaC1yZXMgKD49IDUxMnB4KSBoYXMgYmVlbiBzdGFibGUgPj0gNi41cyEKICAgICAgICAgIGlmICgoIXN0b3BwaW5nICYmIHN0YWJsZU1zID49IDI1MDApIHx8IChudyA+PSA1MTIgJiYgbmggPj0gNTEyICYmIHN0YWJsZU1zID49IDY1MDApKSB7CiAgICAgICAgICAgIGZvdW5kSW1nID0gbmV3ZXN0OwogICAgICAgICAgICBicmVhazsKICAgICAgICAgIH0KICAgICAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJDDoyB0aOG6pXkg4bqjbmggKCR7bnd9eCR7bmh9KSwgxJHhu6NpIG7DqXQgaOG6s24uLi5gLCAi4o+4Iik7CiAgICAgICAgfSBlbHNlIHsKICAgICAgICAgIC8vIENoZWNrIGlmIENoYXRHUFQgaXMgU1RJTEwgZHJhd2luZyAocHJvZ3Jlc3MgdGV4dCBvciBibHVycmVkIHBsYWNlaG9sZGVyKSBzbyB3ZSBORVZFUiBraWxsIGEgc2xvdyBpbWFnZSBlYXJseSEKICAgICAgICAgIGNvbnN0IHR1cm5zTm93ID0gZ2V0QXNzaXN0YW50VHVybkVscygpOwogICAgICAgICAgY29uc3QgbGFzdFR1cm5FbCA9IHR1cm5zTm93Lmxlbmd0aCA+IHByZVNlbmRUdXJuQ291bnQgPyB0dXJuc05vd1t0dXJuc05vdy5sZW5ndGggLSAxXSA6IG51bGw7CiAgICAgICAgICBjb25zdCBsYXN0VHVyblR4dCA9IGxhc3RUdXJuRWwgPyAobGFzdFR1cm5FbC5pbm5lclRleHQgfHwgIiIpLnRyaW0oKSA6ICIiOwogICAgICAgICAgY29uc3QgbGFzdFR1cm5Mb3cgPSBsYXN0VHVyblR4dC50b0xvd2VyQ2FzZSgpOwogICAgICAgICAgY29uc3Qgc3RpbGxEcmF3aW5nSGludCA9CiAgICAgICAgICAgICFsYXN0VHVybkVsIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCJjcmVhdGluZyBpbWFnZSIpIHx8CiAgICAgICAgICAgIGxhc3RUdXJuTG93LmluY2x1ZGVzKCJnZXR0aW5nIHN0YXJ0ZWQiKSB8fAogICAgICAgICAgICBsYXN0VHVybkxvdy5pbmNsdWRlcygixJFhbmcgdOG6oW8gaMOsbmgg4bqjbmgiKSB8fAogICAgICAgICAgICBsYXN0VHVybkxvdy5pbmNsdWRlcygixJFhbmcgdOG6oW8g4bqjbmgiKSB8fAogICAgICAgICAgICBsYXN0VHVybkxvdy5pbmNsdWRlcygiYuG6r3QgxJHhuqd1IHThuqFvIikgfHwKICAgICAgICAgICAgQm9vbGVhbihsYXN0VHVybkVsLnF1ZXJ5U2VsZWN0b3IoJ1tyb2xlPSJwcm9ncmVzc2JhciJdLCAuYW5pbWF0ZS1wdWxzZSwgLmFuaW1hdGUtc3BpbiwgW3N0eWxlKj0iYmx1ciJdJykpOwoKICAgICAgICAgIC8vIFdhaXQgYXQgbGVhc3QgMjBzIGFmdGVyIHN0b3AtYnV0dG9uIGRpc2FwcGVhcnMgKGFuZCBlbGFwc2VkID4gNDVzKSBBTkQgb25seSBicmVhayBlYXJseSBpZiBOT1Qgc3RpbGwgZHJhd2luZyEKICAgICAgICAgIGlmIChzYXdHZW5lcmF0aW5nICYmICFzdG9wcGluZyAmJiAhc3RpbGxEcmF3aW5nSGludCAmJiBlbGFwc2VkID4gNDUgJiYgc3RvcHBlZFNpbmNlICYmIChEYXRlLm5vdygpIC0gc3RvcHBlZFNpbmNlID49IDIwMDAwKSkgewogICAgICAgICAgICBjb25zdCBsYXRlID0gZmluZE5ld2VzdEdlbmVyYXRlZEltZyhwcmVTZW5kSW1ncywgcHJlU2VuZFR1cm5Db3VudCk7CiAgICAgICAgICAgIGlmIChsYXRlKSB7CiAgICAgICAgICAgICAgZm91bmRJbWcgPSBsYXRlOwogICAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgICB9CiAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgfQogICAgICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiDEkGFuZyB24bq9ICgke2VsYXBzZWR9cykuLi5gLCAi4o+4Iik7CiAgICAgICAgfQoKICAgICAgICAvLyBQdXNoIHN0YWdlIGhlYXJ0YmVhdCBldmVyeSA4cyBzbyBHaGVwQ2xpcCBVSSBzaG93cyBsaXZlIHNlY29uZHMgJiBzdGF5cyDwn5+iIGNvbm5lY3RlZCEKICAgICAgICBpZiAoRGF0ZS5ub3coKSAtIGxhc3RTdGFnZVB1c2ggPj0gODAwMCkgewogICAgICAgICAgbGFzdFN0YWdlUHVzaCA9IERhdGUubm93KCk7CiAgICAgICAgICBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsCiAgICAgICAgICAgIGJvZHk6IHsKICAgICAgICAgICAgICB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsCiAgICAgICAgICAgICAgbWVzc2FnZTogbmV3ZXN0CiAgICAgICAgICAgICAgICA/IGDEkMOjIHRo4bqleSDhuqNuaCBr4bq/dCBxdeG6oyAoJHtuZXdlc3QubmF0dXJhbFdpZHRofXgke25ld2VzdC5uYXR1cmFsSGVpZ2h0fSksIMSR4bujaSBob8OgbiB04bqldCAoJHtlbGFwc2VkfXMpLi4uYAogICAgICAgICAgICAgICAgOiBgQ2hhdEdQVCBQbHVzIMSRYW5nIHbhur0g4bqjbmggKCR7ZWxhcHNlZH1zKS4uLmAsCiAgICAgICAgICAgIH0sCiAgICAgICAgICB9KTsKICAgICAgICB9CiAgICAgICAgYXdhaXQgc2xlZXAoMTIwMCk7CiAgICAgIH0KCiAgICAgIGlmICghZm91bmRJbWcpIHsKICAgICAgICBjb25zdCB0dXJuc0VuZCA9IGdldEFzc2lzdGFudFR1cm5FbHMoKTsKICAgICAgICBjb25zdCBsYXN0RWwgPSB0dXJuc0VuZC5sZW5ndGggPiBwcmVTZW5kVHVybkNvdW50ID8gdHVybnNFbmRbdHVybnNFbmQubGVuZ3RoIC0gMV0gOiBudWxsOwogICAgICAgIGNvbnN0IHNuaXBwZXQgPSBsYXN0RWwgPyAobGFzdEVsLmlubmVyVGV4dCB8fCAiIikucmVwbGFjZSgvXHMrL2csICIgIikudHJpbSgpLnNsaWNlKDAsIDE0MCkgOiAiIjsKICAgICAgICBjb25zdCBlcnJNc2cgPSBzbmlwcGV0CiAgICAgICAgICA/IGBDaGF0R1BUIGtow7RuZyB0cuG6oyDhuqNuaCAoJHtzbmlwcGV0fSlgCiAgICAgICAgICA6ICJLaMO0bmcgbmjhuq1uIMSRxrDhu6NjIOG6o25oIGvhur90IHF14bqjIHThu6sgQ2hhdEdQVCAoaOG6v3QgZ2nhu50gaG/hurdjIHThu6sgY2jhu5FpKS4iOwogICAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiBlcnJNc2csIHBhdXNlX3F1ZXVlOiBmYWxzZSwgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSwKICAgICAgICB9KTsKICAgICAgICBzZXRQaWxsKGDimqDvuI8gJHtsYWJlbH0g4oCiIELhu48gcXVhLCBzYW5nIHThuqVtIGvhur8uLi5gLCAi4o+4Iik7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgc2V0UGlsbChg8J+SviAke2xhYmVsfSDigKIgxJBhbmcgbMawdSDhuqNuaCBn4buRYy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAixJBhbmcgdOG6o2kgJiBsxrB1IOG6o25oIGfhu5FjIHbDoG8gdGjGsCBt4bulYy4uLiIgfSB9KTsKICAgICAgICBjb25zdCBkYXRhVXJsID0gYXdhaXQgZXh0cmFjdEltYWdlQXNEYXRhVXJsKGZvdW5kSW1nKTsKICAgICAgICBjb25zdCBzdWIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N1Ym1pdCIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZGF0YV9iNjQ6IGRhdGFVcmwgfSwKICAgICAgICB9KTsKICAgICAgICBpZiAoIXN1YiB8fCAhc3ViLm9rKSB7CiAgICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIkzhu5dpIGzGsHUg4bqjbmggduG7gSBHaGVwQ2xpcDogIiArIChzdWIgJiYgKHN1Yi5lcnJvciB8fCAoc3ViLmRhdGEgJiYgc3ViLmRhdGEuZXJyb3IpKSkpOwogICAgICAgIH0KICAgICAgICBzZXRQaWxsKGDinJMgxJDDoyBsxrB1ICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0hIE5naOG7iSAke3Rhc2suZGVsYXlfc2VjfXMuLi5gLCAi4o+4Iik7CiAgICAgIH0KCiAgICAgIGNvbnN0IHdhaXRNcyA9IE1hdGgubWF4KDMsIHRhc2suZGVsYXlfc2VjIHx8IDEwKSAqIDEwMDA7CiAgICAgIGNvbnN0IHRDb29sID0gRGF0ZS5ub3coKTsKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0Q29vbCA8IHdhaXRNcyAmJiAhbG9jYWxQYXVzZWQpIHsKICAgICAgICBjb25zdCByZW0gPSBNYXRoLmNlaWwoKHdhaXRNcyAtIChEYXRlLm5vdygpIC0gdENvb2wpKSAvIDEwMDApOwogICAgICAgIHNldFBpbGwoYOKPsyBYb25nICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0g4oCiIMSQ4bujaSAke3JlbX1zIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBzbGVlcCg1MDApOwogICAgICB9CiAgICB9IGNhdGNoIChlcnIpIHsKICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IFN0cmluZyhlcnIgJiYgZXJyLm1lc3NhZ2UgPyBlcnIubWVzc2FnZSA6IGVyciksIHBhdXNlX3F1ZXVlOiBmYWxzZSwgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSwKICAgICAgfSk7CiAgICAgIHNldFBpbGwoYOKaoO+4jyBM4buXaTogJHtTdHJpbmcoZXJyKS5zbGljZSgwLCAzOCl9YCwgIuKPuCIpOwogICAgICBhd2FpdCBzbGVlcCgzMDAwKTsKICAgIH0gZmluYWxseSB7CiAgICAgIGJ1c3kgPSBmYWxzZTsKICAgIH0KICB9CgogIGNvbnN0IFdPUktFUl9JRCA9ICJ0YWJfIiArIE1hdGgucmFuZG9tKCkudG9TdHJpbmcoMzYpLnNsaWNlKDIsIDEwKSArICJfIiArIERhdGUubm93KCkudG9TdHJpbmcoMzYpOwogIHdpbmRvdy5hZGRFdmVudExpc3RlbmVyKCJiZWZvcmV1bmxvYWQiLCAoKSA9PiB7CiAgICB0cnkgewogICAgICBuYXZpZ2F0b3Iuc2VuZEJlYWNvbigiaHR0cDovLzEyNy4wLjAuMTo4NzY1L2FwaS9jZ3B0L3JlbGVhc2UiLCBKU09OLnN0cmluZ2lmeSh7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0pKTsKICAgIH0gY2F0Y2ggKGUpIHt9CiAgfSk7CiAgLy8gSW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCBldmVyeSA0cyDigJQga2VlcHMg8J+foiBDb25uZWN0ZWQgJiBNVjMgU2VydmljZSBXb3JrZXIgYXdha2UhCiAgc2V0SW50ZXJ2YWwoKCkgPT4gewogICAgYmdTZW5kKHsKICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiY2hhdGdwdCIgfSwKICAgIH0pLnRoZW4oKGhiKSA9PiB7CiAgICAgIGlmIChoYiAmJiBoYi5vayAmJiBoYi5kYXRhKSB7CiAgICAgICAgY29ubmVjdGVkID0gdHJ1ZTsKICAgICAgICBsb2NhbFBhdXNlZCA9IEJvb2xlYW4oaGIuZGF0YS5wYXVzZWQpOwogICAgICB9IGVsc2UgewogICAgICAgIGNvbm5lY3RlZCA9IGZhbHNlOwogICAgICB9CiAgICB9KTsKICB9LCA0MDAwKTsKCiAgYXN5bmMgZnVuY3Rpb24gcG9sbExvb3AoKSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICAvLyBPbiBmcmVzaCBwYWdlIGxvYWQvcmVsb2FkLCBjbGVhbmx5IHJlY292ZXIgYW55IG9ycGhhbmVkIHJ1bm5pbmcgdGFzayBmcm9tIGJlZm9yZSByZWxvYWQKICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3JlY292ZXIiLCBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CgogICAgd2hpbGUgKHRydWUpIHsKICAgICAgdHJ5IHsKICAgICAgICBpZiAoIWJ1c3kpIHsKICAgICAgICAgIGNvbnN0IGhiID0gYXdhaXQgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiY2hhdGdwdCIgfSwKICAgICAgICAgIH0pOwogICAgICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICAgICAgY29ubmVjdGVkID0gdHJ1ZTsKICAgICAgICAgICAgY29uc3Qgc3QgPSBoYi5kYXRhOwogICAgICAgICAgICBsb2NhbFBhdXNlZCA9IEJvb2xlYW4oc3QucGF1c2VkKTsKICAgICAgICAgICAgaWYgKHN0LnJ1bm5pbmcgJiYgIXN0LnBhdXNlZCAmJiAoc3QuZW5naW5lIHx8ICJjaGF0Z3B0IikgPT09ICJjaGF0Z3B0IikgewogICAgICAgICAgICAgIGNvbnN0IG5leHQgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2NsYWltIiwKICAgICAgICAgICAgICAgIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4sIGVuZ2luZTogImNoYXRncHQiIH0sCiAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgaWYgKG5leHQgJiYgbmV4dC5vayAmJiBuZXh0LmRhdGEgJiYgbmV4dC5kYXRhLmFjdGlvbiA9PT0gInJ1biIpIHsKICAgICAgICAgICAgICAgIGF3YWl0IHJ1bk9uZVRhc2sobmV4dC5kYXRhKTsKICAgICAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgICAgIH0gZWxzZSBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAic3RhbmRieSIpIHsKICAgICAgICAgICAgICAgIHNldFBpbGwoIvCfkqQgTmljayBraWEgxJFhbmcgY2jhuqF5IOKAoiBi4bqlbSDimqEgxJHhu4MgxJHhu5VpIiwgIuKaoSIpOwogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfSBlbHNlIGlmIChzdC5ydW5uaW5nICYmIHN0LnBhdXNlZCkgewogICAgICAgICAgICAgIHNldFBpbGwoYOKPuCDEkGFuZyB04bqhbSBk4burbmcgKCR7c3QuY29tcGxldGVkfS8ke3N0LnRvdGFsfSlgLCAi4pa2Iik7CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QuZG9uZSAmJiBzdC50b3RhbCA+IDApIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDinJMgxJDDoyB4b25nICR7c3Quc3VjY2VlZGVkfS8ke3N0LnRvdGFsfSDhuqNuaCFgLCAi4o+4Iik7CiAgICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgICAgc2V0UGlsbCgi8J+MvyBHaGVwQ2xpcCB2MS44LjI6IMSQw6MgbuG7kWkg4oCiIFPhurVuIHPDoG5nIiwgIuKPuCIpOwogICAgICAgICAgICB9CiAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICBjb25uZWN0ZWQgPSBmYWxzZTsKICAgICAgICAgICAgc2V0UGlsbCgi4pqqIEdoZXBDbGlwIGNoxrBhIGLhuq10ICh04buxIHTDrG0gODc2NeKAkzg3NzIpIiwgIuKPuCIpOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgfSBjYXRjaCAoZSkge30KICAgICAgYXdhaXQgc2xlZXAoY29ubmVjdGVkID8gMjAwMCA6IDQwMDApOwogICAgfQogIH0KCiAgcG9sbExvb3AoKTsKfSkoKTsK")
        f_bytes = _b64.b64decode("Ly8gR2hlcENsaXAg4oCUIEdvb2dsZSBGbG93IChmbG93Lmdvb2dsZS5jb20pIEJhdGNoIEltYWdlIEF1dG9tYXRpb24gQ29udGVudCBTY3JpcHQgKHYxLjUuMCkKLy8gQXV0b21hdGVzOiBjbGljayAnKycgLT4gdXBsb2FkIDEgcHJvZHVjdCBpbWFnZSAtPiAnVGjDqm0gdsOgbyBjw6J1IGzhu4duaCcgLT4gcGFzdGUgcHJvbXB0IC0+IGNsaWNrICfihpInIC0+IHNhdmUgZ2VuZXJhdGVkIGltYWdlIQoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fR0hFUENMSVBfRkxPV19IRUxQRVJfTE9BREVEX18pIHJldHVybjsKICB3aW5kb3cuX19HSEVQQ0xJUF9GTE9XX0hFTFBFUl9MT0FERURfXyA9IHRydWU7CgogIGxldCBidXN5ID0gZmFsc2U7CiAgbGV0IGxvY2FsUGF1c2VkID0gZmFsc2U7CiAgbGV0IGNvbm5lY3RlZCA9IGZhbHNlOwogIGxldCBwaWxsRWwgPSBudWxsOwogIGxldCBwaWxsVGV4dEVsID0gbnVsbDsKICBsZXQgcGlsbEJ0bkVsID0gbnVsbDsKCiAgY29uc3Qgc2xlZXAgPSAobXMpID0+CiAgICBuZXcgUHJvbWlzZSgocmVzb2x2ZSkgPT4gewogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSwgKCkgPT4gewogICAgICAgICAgaWYgKGNocm9tZS5ydW50aW1lLmxhc3RFcnJvcikgc2V0VGltZW91dChyZXNvbHZlLCBtcyk7CiAgICAgICAgICBlbHNlIHJlc29sdmUoKTsKICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoX2UpIHsKICAgICAgICBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKTsKICAgICAgfQogICAgfSk7CgogIGZ1bmN0aW9uIGJnU2VuZChwYXlsb2FkKSB7CiAgICBpZiAocGF5bG9hZCAmJiBwYXlsb2FkLnR5cGUgPT09ICJHSEVQQ0xJUF9BUEkiICYmIHBheWxvYWQuYm9keSAmJiB0eXBlb2YgcGF5bG9hZC5ib2R5ID09PSAib2JqZWN0IiAmJiAhKCJlbmdpbmUiIGluIHBheWxvYWQuYm9keSkpIHsKICAgICAgcGF5bG9hZCA9IHsgLi4ucGF5bG9hZCwgYm9keTogeyAuLi5wYXlsb2FkLmJvZHksIGVuZ2luZTogImZsb3ciIH0gfTsKICAgIH0KICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSkgPT4gewogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yKSB7CiAgICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBjaHJvbWUucnVudGltZS5sYXN0RXJyb3IubWVzc2FnZSB9KTsKICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgIHJlc29sdmUocmVzcCB8fCB7IG9rOiBmYWxzZSwgZXJyb3I6ICJlbXB0eSByZXNwb25zZSIgfSk7CiAgICAgICAgICB9CiAgICAgICAgfSk7CiAgICAgIH0gY2F0Y2ggKGUpIHsKICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogU3RyaW5nKGUpIH0pOwogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWZsb3ctcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgdG9wOiAiMTRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI3cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTMsIDI1LCAzOCwgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDU2LCAxODksIDI0OCwgMC42NSkiLAogICAgICBjb2xvcjogIiNmMGY5ZmYiLAogICAgICBmb250RmFtaWx5OiAiLWFwcGxlLXN5c3RlbSwgQmxpbmtNYWNTeXN0ZW1Gb250LCBzYW5zLXNlcmlmIiwKICAgICAgZm9udFNpemU6ICIxMnB4IiwKICAgICAgZm9udFdlaWdodDogIjYwMCIsCiAgICAgIGJveFNoYWRvdzogIjAgMTBweCAzMHB4IHJnYmEoMCwwLDAsMC40NSkiLAogICAgICBiYWNrZHJvcEZpbHRlcjogImJsdXIoMTBweCkiLAogICAgfSk7CiAgICBwaWxsVGV4dEVsID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgic3BhbiIpOwogICAgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9ICLwn4yKIEdoZXBDbGlwIEZsb3cgdjEuOC41OiDEkGFuZyBr4bq/dCBu4buRaS4uLiI7CiAgICBwaWxsQnRuRWwgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJidXR0b24iKTsKICAgIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9ICLij7giOwogICAgcGlsbEJ0bkVsLnRpdGxlID0gIlThuqFtIGThu6tuZyAvIFRp4bq/cCB04bulYyAvIMSQ4buVaSBuaWNrIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDU2LCAxODksIDI0OCwgMC40NSkiLAogICAgICBiYWNrZ3JvdW5kOiAicmdiYSg1NiwgMTg5LCAyNDgsIDAuMTgpIiwKICAgICAgY29sb3I6ICIjN2RkM2ZjIiwKICAgICAgYm9yZGVyUmFkaXVzOiAiOTk5cHgiLAogICAgICBwYWRkaW5nOiAiMnB4IDhweCIsCiAgICAgIGN1cnNvcjogInBvaW50ZXIiLAogICAgICBmb250U2l6ZTogIjExcHgiLAogICAgICBmb250V2VpZ2h0OiAiNzAwIiwKICAgIH0pOwogICAgcGlsbEJ0bkVsLmFkZEV2ZW50TGlzdGVuZXIoImNsaWNrIiwgYXN5bmMgKCkgPT4gewogICAgICBpZiAocGlsbEJ0bkVsLnRleHRDb250ZW50ID09PSAi4pqhIikgewogICAgICAgIHNldFBpbGwoIuKaoSDEkGFuZyBjaHV54buDbiBzYW5nIG5pY2sgRmxvdyBuw6B5Li4uIiwgIuKPuCIpOwogICAgICAgIGxvY2FsUGF1c2VkID0gZmFsc2U7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvdGFrZW92ZXIiLCBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICAgIGxvY2FsUGF1c2VkID0gIWxvY2FsUGF1c2VkOwogICAgICBpZiAobG9jYWxQYXVzZWQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9wYXVzZSIsIGJvZHk6IHsgcmVhc29uOiAiVOG6oW0gZOG7q25nIHThu6sgdGFiIEdvb2dsZSBGbG93IiB9IH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBHaGVwQ2xpcCBGbG93OiDEkMOjIHThuqFtIGThu6tuZyIsICLilrYiKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9yZXN1bWUiLCBib2R5OiB7fSB9KTsKICAgICAgICBzZXRQaWxsKCLwn4yKIEdoZXBDbGlwIEZsb3c6IMSQw6MgdGnhur9wIHThu6VjLi4uIiwgIuKPuCIpOwogICAgICB9CiAgICB9KTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsVGV4dEVsKTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsQnRuRWwpOwogICAgZG9jdW1lbnQuYm9keS5hcHBlbmRDaGlsZChwaWxsRWwpOwogIH0KCiAgZnVuY3Rpb24gc2V0UGlsbCh0ZXh0LCBidG5UZXh0KSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBpZiAocGlsbFRleHRFbCkgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9IHRleHQ7CiAgICBpZiAoYnRuVGV4dCAmJiBwaWxsQnRuRWwpIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9IGJ0blRleHQ7CiAgfQoKICBmdW5jdGlvbiBiYXNlNjRUb0Jsb2IoYjY0LCBtaW1lKSB7CiAgICBjb25zdCBiaW4gPSBhdG9iKGI2NCk7CiAgICBjb25zdCBhcnIgPSBuZXcgVWludDhBcnJheShiaW4ubGVuZ3RoKTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgYmluLmxlbmd0aDsgaSsrKSBhcnJbaV0gPSBiaW4uY2hhckNvZGVBdChpKTsKICAgIHJldHVybiBuZXcgQmxvYihbYXJyXSwgeyB0eXBlOiBtaW1lIH0pOwogIH0KCiAgZnVuY3Rpb24gYmxvYlRvQmFzZTY0KGJsb2IpIHsKICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSwgcmVqZWN0KSA9PiB7CiAgICAgIGNvbnN0IHJlYWRlciA9IG5ldyBGaWxlUmVhZGVyKCk7CiAgICAgIHJlYWRlci5vbmxvYWRlbmQgPSAoKSA9PiByZXNvbHZlKFN0cmluZyhyZWFkZXIucmVzdWx0IHx8ICIiKSk7CiAgICAgIHJlYWRlci5vbmVycm9yID0gcmVqZWN0OwogICAgICByZWFkZXIucmVhZEFzRGF0YVVSTChibG9iKTsKICAgIH0pOwogIH0KCiAgZnVuY3Rpb24gcXVlcnlBbGxEZWVwKHNlbGVjdG9yLCByb290ID0gZG9jdW1lbnQpIHsKICAgIGNvbnN0IG91dCA9IFtdOwogICAgY29uc3Qgd2FsayA9IChub2RlKSA9PiB7CiAgICAgIGlmICghbm9kZSB8fCAhbm9kZS5xdWVyeVNlbGVjdG9yQWxsKSByZXR1cm47CiAgICAgIHRyeSB7CiAgICAgICAgbm9kZS5xdWVyeVNlbGVjdG9yQWxsKHNlbGVjdG9yKS5mb3JFYWNoKChlbCkgPT4gb3V0LnB1c2goZWwpKTsKICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICAgIHRyeSB7CiAgICAgICAgbm9kZS5xdWVyeVNlbGVjdG9yQWxsKCIqIikuZm9yRWFjaCgoZWwpID0+IHsKICAgICAgICAgIGlmIChlbC5zaGFkb3dSb290KSB3YWxrKGVsLnNoYWRvd1Jvb3QpOwogICAgICAgIH0pOwogICAgICB9IGNhdGNoIChfZSkge30KICAgIH07CiAgICB3YWxrKHJvb3QpOwogICAgcmV0dXJuIG91dDsKICB9CgogIGZ1bmN0aW9uIGlzVmlzaWJsZShlbCkgewogICAgaWYgKCFlbCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgcmV0dXJuIHIud2lkdGggPiAwICYmIHIuaGVpZ2h0ID4gMDsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHRydXN0ZWRDbGlja0VsKGVsKSB7CiAgICBpZiAoIWVsKSByZXR1cm4gZmFsc2U7CiAgICB0cnkgeyBlbC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAiY2VudGVyIiwgaW5saW5lOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKF9lKSB7fQogICAgYXdhaXQgc2xlZXAoMTIwKTsKICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgIGNvbnN0IGN4ID0gTWF0aC5yb3VuZChyLmxlZnQgKyByLndpZHRoIC8gMik7CiAgICBjb25zdCBjeSA9IE1hdGgucm91bmQoci50b3AgKyByLmhlaWdodCAvIDIpOwogICAgY29uc3QgcmVzID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1RSVVNURURfQ0xJQ0siLCB4OiBjeCwgeTogY3kgfSk7CiAgICBpZiAocmVzICYmIHJlcy5vaykgcmV0dXJuIHRydWU7CiAgICAvLyBGYWxsYmFjayBpZiBkZWJ1Z2dlciBhdHRhY2ggd2FzIGRlY2xpbmVkL2J1c3kKICAgIGNsaWNrRWwoZWwpOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBmdW5jdGlvbiBjbGlja0VsKGVsKSB7CiAgICBpZiAoIWVsKSByZXR1cm4gZmFsc2U7CiAgICB0cnkgeyBlbC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKF9lKSB7fQogICAgdHJ5IHsKICAgICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBjb25zdCBjeCA9IHIubGVmdCArIHIud2lkdGggLyAyOwogICAgICBjb25zdCBjeSA9IHIudG9wICsgci5oZWlnaHQgLyAyOwogICAgICBjb25zdCBvcHRzID0geyBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlLCBjb21wb3NlZDogdHJ1ZSwgdmlldzogd2luZG93LCBjbGllbnRYOiBjeCwgY2xpZW50WTogY3ksIGJ1dHRvbjogMCwgYnV0dG9uczogMSB9OwogICAgICBlbC5mb2N1cyAmJiBlbC5mb2N1cygpOwogICAgICBlbC5kaXNwYXRjaEV2ZW50KG5ldyBQb2ludGVyRXZlbnQoInBvaW50ZXJkb3duIiwgb3B0cykpOwogICAgICBlbC5kaXNwYXRjaEV2ZW50KG5ldyBNb3VzZUV2ZW50KCJtb3VzZWRvd24iLCBvcHRzKSk7CiAgICAgIGVsLmRpc3BhdGNoRXZlbnQobmV3IFBvaW50ZXJFdmVudCgicG9pbnRlcnVwIiwgeyAuLi5vcHRzLCBidXR0b25zOiAwIH0pKTsKICAgICAgZWwuZGlzcGF0Y2hFdmVudChuZXcgTW91c2VFdmVudCgibW91c2V1cCIsIHsgLi4ub3B0cywgYnV0dG9uczogMCB9KSk7CiAgICB9IGNhdGNoIChfZSkge30KICAgIGVsLmNsaWNrKCk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGZ1bmN0aW9uIGdldFByb21wdElucHV0KCkgewogICAgLy8gUHJlZmVyIHZpc2libGUgdGV4dGFyZWEgb3IgY29udGVudGVkaXRhYmxlIGluIHRoZSBsb3dlciBoYWxmIG9mIHRoZSB2aWV3cG9ydCAoRmxvdydzIGJvdHRvbSBwcm9tcHQgYmFyKQogICAgY29uc3QgY2FuZHMgPSBBcnJheS5mcm9tKAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCd0ZXh0YXJlYSwgZGl2W2NvbnRlbnRlZGl0YWJsZT0idHJ1ZSJdW3JvbGU9InRleHRib3giXSwgZGl2W2NvbnRlbnRlZGl0YWJsZT0idHJ1ZSJdJykKICAgICkuZmlsdGVyKChlbCkgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShlbCkpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgcGggPSAoKGVsLmdldEF0dHJpYnV0ZSgicGxhY2Vob2xkZXIiKSB8fCAiIikgKyAiICIgKyAoZWwuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpKS50b0xvd2VyQ2FzZSgpOwogICAgICBpZiAocGguaW5jbHVkZXMoInTDrG0ga2nhur9tIikgfHwgcGguaW5jbHVkZXMoInNlYXJjaCIpKSByZXR1cm4gZmFsc2U7CiAgICAgIHJldHVybiB0cnVlOwogICAgfSk7CiAgICBpZiAoIWNhbmRzLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyBQcmVmZXIgdGhlIG9uZSBsb3dlc3Qgb24gc2NyZWVuIChwcm9tcHQgY29tcG9zZXIgYmFyKQogICAgY2FuZHMuc29ydCgoYSwgYikgPT4gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS50b3AgLSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLnRvcCk7CiAgICByZXR1cm4gY2FuZHNbMF07CiAgfQoKICBmdW5jdGlvbiBnZXRDb21wb3NlckNvbnRhaW5lcihwcm9tcHRFbCkgewogICAgaWYgKCFwcm9tcHRFbCkgcmV0dXJuIGRvY3VtZW50LmJvZHk7CiAgICBsZXQgY3VyID0gcHJvbXB0RWwucGFyZW50RWxlbWVudDsKICAgIGxldCBiZXN0ID0gY3VyIHx8IGRvY3VtZW50LmJvZHk7CiAgICBmb3IgKGxldCBpID0gMDsgaSA8IDEwICYmIGN1ciAmJiBjdXIgIT09IGRvY3VtZW50LmJvZHk7IGkrKykgewogICAgICBjb25zdCByID0gY3VyLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBpZiAoci5oZWlnaHQgPiBNYXRoLm1pbig2MjAsIHdpbmRvdy5pbm5lckhlaWdodCAqIDAuODUpKSBicmVhazsKICAgICAgY29uc3QgYnRucyA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSIsIGN1cikuZmlsdGVyKGlzVmlzaWJsZSk7CiAgICAgIGlmIChidG5zLmxlbmd0aCA+PSAyKSBiZXN0ID0gY3VyOwogICAgICBjb25zdCBoYXNUb29sYmFyID0gYnRucy5zb21lKChiKSA9PiB7CiAgICAgICAgY29uc3QgdCA9IChiLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgICAgcmV0dXJuIHQuaW5jbHVkZXMoInRpw6p1IGNodeG6qW4iKSB8fCB0LmluY2x1ZGVzKCJzdGFuZGFyZCIpIHx8IHQuaW5jbHVkZXMoIm9tbmkiKSB8fCB0ID09PSAiKyIgfHwgdCA9PT0gImFkZCI7CiAgICAgIH0pOwogICAgICBpZiAoaGFzVG9vbGJhciAmJiBidG5zLmxlbmd0aCA+PSAzKSByZXR1cm4gY3VyOwogICAgICBjdXIgPSBjdXIucGFyZW50RWxlbWVudDsKICAgIH0KICAgIHJldHVybiBiZXN0OwogIH0KCiAgZnVuY3Rpb24gZmluZEFkZEJ1dHRvbihjb21wb3NlckJveCkgewogICAgY29uc3QgYnRucyA9IEFycmF5LmZyb20oY29tcG9zZXJCb3gucXVlcnlTZWxlY3RvckFsbCgiYnV0dG9uIikpLmZpbHRlcihpc1Zpc2libGUpOwogICAgY29uc3QgYm94UmVjdCA9IGNvbXBvc2VyQm94LmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgLy8gTG9vayBmb3IgJysnIGJ1dHRvbiBvbiB0aGUgbGVmdCBzaWRlIG9mIHRoZSBwcm9tcHQgYmFyCiAgICBmb3IgKGNvbnN0IGIgb2YgYnRucykgewogICAgICBjb25zdCB0eHQgPSAoYi5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCBhcmlhID0gKGIuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGlmICh0eHQgPT09ICIrIiB8fCB0eHQgPT09ICJhZGQiIHx8IGFyaWEuaW5jbHVkZXMoInRow6ptIikgfHwgYXJpYS5pbmNsdWRlcygiYWRkIikgfHwgYXJpYS5pbmNsdWRlcygiYXR0YWNoIikpIHsKICAgICAgICByZXR1cm4gYjsKICAgICAgfQogICAgfQogICAgLy8gRmFsbGJhY2s6IGxlZnQtbW9zdCBib3R0b20gYnV0dG9uIGluc2lkZSBjb21wb3NlckJveAogICAgY29uc3QgbG93ZXJCdG5zID0gYnRucy5maWx0ZXIoKGIpID0+IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkuYm90dG9tID49IGJveFJlY3QuYm90dG9tIC0gNzApOwogICAgaWYgKGxvd2VyQnRucy5sZW5ndGgpIHsKICAgICAgbG93ZXJCdG5zLnNvcnQoKGEsIGIpID0+IGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCAtIGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCk7CiAgICAgIHJldHVybiBsb3dlckJ0bnNbMF07CiAgICB9CiAgICByZXR1cm4gbnVsbDsKICB9CgogIGZ1bmN0aW9uIF9pc1doaXRlUm91bmRTZW5kQnRuKGIpIHsKICAgIHRyeSB7CiAgICAgIGNvbnN0IHIgPSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBpZiAoci53aWR0aCA8IDI0IHx8IHIud2lkdGggPiA3MiB8fCByLmhlaWdodCA8IDI0IHx8IHIuaGVpZ2h0ID4gNzIpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgYmcgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShiKS5iYWNrZ3JvdW5kQ29sb3IgfHwgIiI7CiAgICAgIGNvbnN0IG0gPSBiZy5tYXRjaCgvcmdiYT9cKChcZCspLFxzKihcZCspLFxzKihcZCspLyk7CiAgICAgIGlmIChtICYmIE51bWJlcihtWzFdKSA+PSAyMDAgJiYgTnVtYmVyKG1bMl0pID49IDIwMCAmJiBOdW1iZXIobVszXSkgPj0gMjAwKSByZXR1cm4gdHJ1ZTsKICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZmluZFNlbmRCdXR0b24oY29tcG9zZXJCb3gsIGlucHV0RWwpIHsKICAgIGNvbnN0IF9pc0V4Y2x1ZGVkU2VuZCA9ICh0eHQpID0+ICgKICAgICAgdHh0LmluY2x1ZGVzKCJ04bqhbyDhuqNuaCDEkeG7mW5nIikgfHwgdHh0LmluY2x1ZGVzKCJhbmltYXRlZCIpIHx8IHR4dC5pbmNsdWRlcygiYW5pbWF0ZSIpIHx8CiAgICAgIHR4dC5pbmNsdWRlcygidGnDqnUgY2h14bqpbiIpIHx8IHR4dC5pbmNsdWRlcygic3RhbmRhcmQiKSB8fCB0eHQuaW5jbHVkZXMoInRow6BuaCBwaOG6p24iKSB8fAogICAgICB0eHQuaW5jbHVkZXMoImRlZXAgdGhpbmtpbmciKSB8fCB0eHQuaW5jbHVkZXMoInRoaW5raW5nIikgfHwgdHh0LmluY2x1ZGVzKCJzZXR0aW5ncyIpIHx8CiAgICAgIHR4dC5pbmNsdWRlcygiY8OgaSDEkeG6t3QiKSB8fCB0eHQuaW5jbHVkZXMoIm9tbmkiKSB8fCB0eHQuaW5jbHVkZXMoIsSRw7NuZyIpIHx8CiAgICAgIHR4dC5pbmNsdWRlcygiY2xvc2UiKSB8fCB0eHQuaW5jbHVkZXMoInR14buzIGNo4buNbiIpIHx8IHR4dC5pbmNsdWRlcygidMO5eSBjaOG7jW4iKSB8fAogICAgICB0eHQuaW5jbHVkZXMoIm1vcmUgb3B0aW9uIikgfHwgdHh0LmluY2x1ZGVzKCJuZXcgY2hhdCIpIHx8IHR4dC5pbmNsdWRlcygiY3Xhu5ljIHRyw7IgY2h1eeG7h24iKQogICAgKTsKCiAgICAvLyBQcmlvcml0eSAwOiBFeGFjdCBhcmlhLWxhYmVsIE9SIE1hdGVyaWFsIGljb24gKCJhcnJvd19mb3J3YXJkIiAvICJzZW5kIikgaW4gbG93ZXIgaGFsZiBvZiBzY3JlZW4g4oCUIHdvcmtzIGluIFZpZXRuYW1lc2UgJiBFbmdsaXNoIQogICAgY29uc3QgZXhhY3RTZW5kID0gcXVlcnlBbGxEZWVwKCJidXR0b24sIFtyb2xlPVwiYnV0dG9uXCJdIikuZmluZCgoYikgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShiKSB8fCBiLmRpc2FibGVkIHx8IGIuZ2V0QXR0cmlidXRlKCJhcmlhLWRpc2FibGVkIikgPT09ICJ0cnVlIikgcmV0dXJuIGZhbHNlOwogICAgICBpZiAoYi5jbG9zZXN0KCIjZ2hlcGNsaXAtZmxvdy1waWxsIikpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGlmIChyLnRvcCA8IHdpbmRvdy5pbm5lckhlaWdodCAqIDAuMzUgfHwgci53aWR0aCA8IDE4IHx8IHIud2lkdGggPiA3NiB8fCByLmhlaWdodCA8IDE4IHx8IHIuaGVpZ2h0ID4gNzYpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgYXJpYSA9IChiLmdldEF0dHJpYnV0ZSgiYXJpYS1sYWJlbCIpIHx8ICIiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgY29uc3QgdHh0ID0gKGIuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgaWYgKF9pc0V4Y2x1ZGVkU2VuZChhcmlhICsgIiAiICsgdHh0KSkgcmV0dXJuIGZhbHNlOwogICAgICBpZiAoCiAgICAgICAgYXJpYSA9PT0gImLhuq90IMSR4bqndSB04bqhbyIgfHwgYXJpYS5pbmNsdWRlcygiYuG6r3QgxJHhuqd1IHThuqFvIikgfHwKICAgICAgICBhcmlhID09PSAic3RhcnQgY3JlYXRpbmciIHx8IGFyaWEuaW5jbHVkZXMoInN0YXJ0IGNyZWF0aW5nIikgfHwKICAgICAgICBhcmlhID09PSAiY3JlYXRlIiB8fCBhcmlhID09PSAiZ2VuZXJhdGUiIHx8IGFyaWEgPT09ICJzdWJtaXQiIHx8CiAgICAgICAgYXJpYSA9PT0gInNlbmQiIHx8IGFyaWEgPT09ICJzZW5kIHByb21wdCIgfHwgYXJpYSA9PT0gImfhu61pIgogICAgICApIHJldHVybiB0cnVlOwogICAgICBpZiAodHh0ID09PSAiYXJyb3dfZm9yd2FyZCIgfHwgdHh0ID09PSAic2VuZCIgfHwgdHh0ID09PSAiYXJyb3dfdXB3YXJkIiB8fCB0eHQgPT09ICLihpIiKSByZXR1cm4gdHJ1ZTsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfSk7CiAgICBpZiAoZXhhY3RTZW5kKSByZXR1cm4gZXhhY3RTZW5kOwoKICAgIC8vIFByaW9yaXR5IDE6IEJvdHRvbS1yaWdodCByb3VuZCBpY29uIGJ1dHRvbiBpbnNpZGUgY29tcG9zZXJCb3ggKG9yIHJpZ2h0IGJlbG93IGlucHV0RWwpCiAgICBjb25zdCBpbnAgPSBpbnB1dEVsIHx8IGdldFByb21wdElucHV0KCk7CiAgICBjb25zdCBpciA9IGlucCA/IGlucC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKSA6IGNvbXBvc2VyQm94LmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgY29uc3QgYnIgPSBjb21wb3NlckJveCA/IGNvbXBvc2VyQm94LmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpIDogaXI7CiAgICBjb25zdCBtaW5ZID0gTWF0aC5tYXgod2luZG93LmlubmVySGVpZ2h0ICogMC40LCBNYXRoLm1pbihpci5ib3R0b20gLSA1NSwgYnIuYm90dG9tIC0gNzUpKTsKICAgIGNvbnN0IG1heFkgPSBNYXRoLm1heChpci5ib3R0b20sIGJyLmJvdHRvbSkgKyAxMjA7CiAgICBjb25zdCBtaW5YID0gTWF0aC5taW4oaXIubGVmdCArIGlyLndpZHRoICogMC41NSwgYnIubGVmdCArIGJyLndpZHRoICogMC41NSk7CiAgICBjb25zdCBtYXhYID0gTWF0aC5tYXgoaXIucmlnaHQsIGJyLnJpZ2h0KSArIDcwOwoKICAgIGNvbnN0IGFsbCA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSwgW3RhYmluZGV4PVwiMFwiXSIpLmZpbHRlcigoYikgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShiKSB8fCBiLmRpc2FibGVkIHx8IGIuZ2V0QXR0cmlidXRlKCJhcmlhLWRpc2FibGVkIikgPT09ICJ0cnVlIikgcmV0dXJuIGZhbHNlOwogICAgICBpZiAoYi5jbG9zZXN0KCIjZ2hlcGNsaXAtZmxvdy1waWxsIikpIHJldHVybiBmYWxzZTsKICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGlmIChyLnRvcCA8IG1pblkgfHwgci50b3AgPiBtYXhZKSByZXR1cm4gZmFsc2U7CiAgICAgIGlmIChyLmxlZnQgPCBtaW5YIHx8IHIucmlnaHQgPiBtYXhYKSByZXR1cm4gZmFsc2U7CiAgICAgIGlmIChyLndpZHRoIDwgMTggfHwgci53aWR0aCA+IDc2IHx8IHIuaGVpZ2h0IDwgMTggfHwgci5oZWlnaHQgPiA3NikgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCB0eHQgPSAoKGIuaW5uZXJUZXh0IHx8ICIiKSArICIgIiArIChiLmdldEF0dHJpYnV0ZSgiYXJpYS1sYWJlbCIpIHx8ICIiKSkudG9Mb3dlckNhc2UoKTsKICAgICAgaWYgKF9pc0V4Y2x1ZGVkU2VuZCh0eHQpKSByZXR1cm4gZmFsc2U7CiAgICAgIHJldHVybiB0cnVlOwogICAgfSk7CiAgICBpZiAoIWFsbC5sZW5ndGgpIHJldHVybiBudWxsOwogICAgYWxsLnNvcnQoKGEsIGIpID0+IChiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLnJpZ2h0IC0gYS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5yaWdodCkgfHwgKGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkuYm90dG9tIC0gYS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5ib3R0b20pKTsKICAgIHJldHVybiBhbGxbMF07CiAgfQoKICBmdW5jdGlvbiBmaW5kQnV0dG9uQnlUZXh0KHBhdHRlcm5zKSB7CiAgICBjb25zdCBlbHMgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2J1dHRvbiwgW3JvbGU9ImJ1dHRvbiJdJykpLmZpbHRlcihpc1Zpc2libGUpOwogICAgZm9yIChjb25zdCBlbCBvZiBlbHMpIHsKICAgICAgY29uc3QgdCA9IChlbC5pbm5lclRleHQgfHwgZWwudGV4dENvbnRlbnQgfHwgIiIpLnJlcGxhY2UoL1xzKy9nLCAiICIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCBhID0gKGVsLmdldEF0dHJpYnV0ZSgiYXJpYS1sYWJlbCIpIHx8ICIiKS50b0xvd2VyQ2FzZSgpOwogICAgICBmb3IgKGNvbnN0IHBhdCBvZiBwYXR0ZXJucykgewogICAgICAgIGlmICh0LmluY2x1ZGVzKHBhdCkgfHwgYS5pbmNsdWRlcyhwYXQpKSByZXR1cm4gZWw7CiAgICAgIH0KICAgIH0KICAgIHJldHVybiBudWxsOwogIH0KCiAgZnVuY3Rpb24gZ2V0Q29tcG9zZXJUaHVtYkltZ3MoY29tcG9zZXJCb3gpIHsKICAgIHJldHVybiBxdWVyeUFsbERlZXAoImltZyIsIGNvbXBvc2VyQm94KS5maWx0ZXIoKGltKSA9PiB7CiAgICAgIGNvbnN0IHIgPSBpbS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgcmV0dXJuIHIud2lkdGggPj0gMjQgJiYgci53aWR0aCA8PSAxMjAgJiYgci5oZWlnaHQgPj0gMjQgJiYgci5oZWlnaHQgPD0gMTIwOwogICAgfSk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBvcGVuTmV3Rmxvd0NoYXQoKSB7CiAgICAvLyBBTFdBWVMgY2xpY2sgdGhlICIrIiBidXR0b24gcmlnaHQgbmV4dCB0byAiQ3Xhu5ljIHRyw7IgY2h1eeG7h24iIGluIHRoZSBsZWZ0IHNpZGViYXIgc28gRVZFUlkgaW1hZ2Ugc3RhcnRzIGluIGEgMTAwJSBmcmVzaCBjaGF0IQogICAgY29uc3QgY2hhdExibCA9IHF1ZXJ5QWxsRGVlcCgiZGl2LCBzcGFuLCBwLCBidXR0b24sIGEiKS5maW5kKChlbCkgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShlbCkgfHwgZWwuY2hpbGRyZW4ubGVuZ3RoID4gMykgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCByID0gZWwuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGlmIChyLmxlZnQgPiAyODAgfHwgci5oZWlnaHQgPiA1NSkgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCB0ID0gKGVsLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgIHJldHVybiB0ID09PSAiY3Xhu5ljIHRyw7IgY2h1eeG7h24iIHx8IHQgPT09ICJ0csOyIGNodXnhu4duIiB8fCB0ID09PSAiY2hhdHMiIHx8IHQgPT09ICJjb252ZXJzYXRpb25zIjsKICAgIH0pOwogICAgaWYgKCFjaGF0TGJsKSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBjciA9IGNoYXRMYmwuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCByb3dCdG5zID0gcXVlcnlBbGxEZWVwKCJidXR0b24sIFtyb2xlPVwiYnV0dG9uXCJdIikuZmlsdGVyKChiKSA9PiB7CiAgICAgIGlmICghaXNWaXNpYmxlKGIpKSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHIgPSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBpZiAoTWF0aC5hYnMoKHIudG9wICsgci5oZWlnaHQgLyAyKSAtIChjci50b3AgKyBjci5oZWlnaHQgLyAyKSkgPiAyNikgcmV0dXJuIGZhbHNlOwogICAgICBpZiAoci5sZWZ0IDwgY3IucmlnaHQgLSAxMiB8fCByLmxlZnQgPiBjci5yaWdodCArIDE0MCkgcmV0dXJuIGZhbHNlOwogICAgICByZXR1cm4gci53aWR0aCA8PSA0OCAmJiByLmhlaWdodCA8PSA0ODsKICAgIH0pOwogICAgaWYgKCFyb3dCdG5zLmxlbmd0aCkgcmV0dXJuIGZhbHNlOwogICAgLy8gVGhlICIrIiBidXR0b24gaXMgQUxXQVlTIHRoZSBsZWZ0LW1vc3QgaWNvbiBpbW1lZGlhdGVseSB0byB0aGUgcmlnaHQgb2YgIkN14buZYyB0csOyIGNodXnhu4duIiAoYmVmb3JlIHRoZSAiXiIgY2hldnJvbiEpCiAgICByb3dCdG5zLnNvcnQoKGEsIGIpID0+IGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCAtIGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkubGVmdCk7CiAgICBjbGlja0VsKHJvd0J0bnNbMF0pOwogICAgYXdhaXQgc2xlZXAoMTIwMCk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIGNsZWFyTGVmdG92ZXJBdHRhY2htZW50cyhjb21wb3NlckJveCkgewogICAgLy8gVHJ5IGNsaWNraW5nIHRoZSByZW1vdmUvWCBidXR0b24gZGlyZWN0bHkgb24gYW55IGxlZnRvdmVyIGF0dGFjaGVkIHRodW1ibmFpbAogICAgZm9yIChsZXQgcm91bmQgPSAwOyByb3VuZCA8IDU7IHJvdW5kKyspIHsKICAgICAgY29uc3QgYm94Tm93ID0gZ2V0Q29tcG9zZXJDb250YWluZXIoZ2V0UHJvbXB0SW5wdXQoKSB8fCBjb21wb3NlckJveCk7CiAgICAgIGNvbnN0IHRodW1icyA9IGdldENvbXBvc2VyVGh1bWJJbWdzKGJveE5vdyk7CiAgICAgIGlmICghdGh1bWJzLmxlbmd0aCkgYnJlYWs7CiAgICAgIGxldCByZW1vdmVkT25lID0gZmFsc2U7CiAgICAgIGZvciAoY29uc3QgaW0gb2YgdGh1bWJzKSB7CiAgICAgICAgdHJ5IHsgaW0uZGlzcGF0Y2hFdmVudChuZXcgTW91c2VFdmVudCgibW91c2VlbnRlciIsIHsgYnViYmxlczogdHJ1ZSB9KSk7IH0gY2F0Y2ggKF9lKSB7fQogICAgICAgIGF3YWl0IHNsZWVwKDE1MCk7CiAgICAgICAgY29uc3Qgd3JhcCA9IGltLnBhcmVudEVsZW1lbnQgJiYgaW0ucGFyZW50RWxlbWVudC5wYXJlbnRFbGVtZW50ID8gaW0ucGFyZW50RWxlbWVudC5wYXJlbnRFbGVtZW50IDogaW0ucGFyZW50RWxlbWVudDsKICAgICAgICBpZiAod3JhcCkgewogICAgICAgICAgY29uc3Qgcm1CdG4gPSBxdWVyeUFsbERlZXAoImJ1dHRvbiwgW3JvbGU9XCJidXR0b25cIl0iLCB3cmFwKS5maW5kKChiKSA9PiBpc1Zpc2libGUoYikpOwogICAgICAgICAgaWYgKHJtQnRuKSB7CiAgICAgICAgICAgIHJtQnRuLmNsaWNrKCk7CiAgICAgICAgICAgIHJlbW92ZWRPbmUgPSB0cnVlOwogICAgICAgICAgICBhd2FpdCBzbGVlcCgzNTApOwogICAgICAgICAgICBicmVhazsKICAgICAgICAgIH0KICAgICAgICB9CiAgICAgIH0KICAgICAgaWYgKCFyZW1vdmVkT25lKSBicmVhazsKICAgIH0KICB9CgogIGZ1bmN0aW9uIGdldEZsb3dQcm9ncmVzc1BlcmNlbnQoKSB7CiAgICAvLyBEZXRlY3QgRmxvdyBnZW5lcmF0aW5nIGNhcmQgb3ZlcmxheSBsaWtlICI0MCUiLCAiNzUlIiBpbiB0aGUgZ2FsbGVyeQogICAgY29uc3QgZWxzID0gcXVlcnlBbGxEZWVwKCJkaXYsIHNwYW4sIHAiKTsKICAgIGZvciAoY29uc3QgZWwgb2YgZWxzKSB7CiAgICAgIGlmIChlbC5jaGlsZHJlbi5sZW5ndGggPiAwIHx8ICFpc1Zpc2libGUoZWwpKSBjb250aW51ZTsKICAgICAgY29uc3QgdCA9IChlbC50ZXh0Q29udGVudCB8fCAiIikudHJpbSgpOwogICAgICBpZiAoL15cZHsxLDJ9JSQvLnRlc3QodCkpIHsKICAgICAgICBjb25zdCByID0gZWwuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgICAgaWYgKHIudG9wIDwgd2luZG93LmlubmVySGVpZ2h0ICogMC43NSkgcmV0dXJuIHQ7CiAgICAgIH0KICAgIH0KICAgIHJldHVybiAiIjsKICB9CgogIGZ1bmN0aW9uIHNldFByb21wdFRleHQoaW5wdXRFbCwgdGV4dCkgewogICAgaW5wdXRFbC5mb2N1cygpOwogICAgaWYgKGlucHV0RWwudGFnTmFtZSA9PT0gIlRFWFRBUkVBIiB8fCBpbnB1dEVsLnRhZ05hbWUgPT09ICJJTlBVVCIpIHsKICAgICAgY29uc3QgcHJvdG8gPSBpbnB1dEVsLnRhZ05hbWUgPT09ICJURVhUQVJFQSIgPyB3aW5kb3cuSFRNTFRleHRBcmVhRWxlbWVudC5wcm90b3R5cGUgOiB3aW5kb3cuSFRNTElucHV0RWxlbWVudC5wcm90b3R5cGU7CiAgICAgIGNvbnN0IHNldHRlciA9IE9iamVjdC5nZXRPd25Qcm9wZXJ0eURlc2NyaXB0b3IocHJvdG8sICJ2YWx1ZSIpLnNldDsKICAgICAgc2V0dGVyLmNhbGwoaW5wdXRFbCwgdGV4dCk7CiAgICAgIGlucHV0RWwuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImlucHV0IiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgaW5wdXRFbC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiY2hhbmdlIiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgcmV0dXJuOwogICAgfQogICAgdHJ5IHsKICAgICAgY29uc3Qgc2VsID0gd2luZG93LmdldFNlbGVjdGlvbigpOwogICAgICBjb25zdCByYW5nZSA9IGRvY3VtZW50LmNyZWF0ZVJhbmdlKCk7CiAgICAgIHJhbmdlLnNlbGVjdE5vZGVDb250ZW50cyhpbnB1dEVsKTsKICAgICAgc2VsLnJlbW92ZUFsbFJhbmdlcygpOwogICAgICBzZWwuYWRkUmFuZ2UocmFuZ2UpOwogICAgICBkb2N1bWVudC5leGVjQ29tbWFuZCgiZGVsZXRlIiwgZmFsc2UpOwogICAgICBjb25zdCBvayA9IGRvY3VtZW50LmV4ZWNDb21tYW5kKCJpbnNlcnRUZXh0IiwgZmFsc2UsIHRleHQpOwogICAgICBpZiAob2sgJiYgKGlucHV0RWwuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkubGVuZ3RoID49IE1hdGgubWluKDEwLCB0ZXh0Lmxlbmd0aCkpIHsKICAgICAgICBpbnB1dEVsLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICB9IGNhdGNoIChfZSkge30KICAgIGlucHV0RWwudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgaW5wdXRFbC5kaXNwYXRjaEV2ZW50KG5ldyBJbnB1dEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSwgaW5wdXRUeXBlOiAiaW5zZXJ0VGV4dCIsIGRhdGE6IHRleHQgfSkpOwogIH0KCiAgZnVuY3Rpb24gaXNHYWxsZXJ5R2VuZXJhdGVkSW1nKGltZywgY29tcG9zZXJCb3gpIHsKICAgIGlmICghaW1nIHx8ICFpbWcuc3JjKSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBzcmMgPSBpbWcuc3JjOwogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJkYXRhOmltYWdlL3N2ZyIpIHx8IHNyYy5pbmNsdWRlcygiZmF2aWNvbiIpIHx8IHNyYy5pbmNsdWRlcygiYXZhdGFyIikgfHwgc3JjLmluY2x1ZGVzKCJnb29nbGV1c2VyY29udGVudC5jb20vYS8iKSkgewogICAgICByZXR1cm4gZmFsc2U7CiAgICB9CiAgICBpZiAoaW1nLmNsb3Nlc3QoIm5hdiIpIHx8IGltZy5jbG9zZXN0KCJhc2lkZSIpIHx8IGltZy5jbG9zZXN0KCdbcm9sZT0iZGlhbG9nIl0nKSB8fCBpbWcuY2xvc2VzdCgiI2doZXBjbGlwLWZsb3ctcGlsbCIpKSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCByID0gaW1nLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgLy8gRXhjbHVkZSB0aW55IHNxdWFyZSB0aHVtYm5haWxzIGluc2lkZSB0aGUgcHJvbXB0IGJveCwgYnV0IEFMTE9XIG5hcnJvdyA5OjE2IHBvcnRyYWl0IGNhcmRzICh3aWR0aCA+PSA1NXB4LCBoZWlnaHQgPj0gODVweCkhCiAgICBpZiAoci53aWR0aCA8IDU1IHx8IHIuaGVpZ2h0IDwgODUpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IG53ID0gaW1nLm5hdHVyYWxXaWR0aCB8fCAwOwogICAgY29uc3QgbmggPSBpbWcubmF0dXJhbEhlaWdodCB8fCAwOwogICAgaWYgKG53IDwgMjAwIHx8IG5oIDwgMjAwKSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBjcyA9IHdpbmRvdy5nZXRDb21wdXRlZFN0eWxlKGltZyk7CiAgICBpZiAoY3MgJiYgY3MuZmlsdGVyICYmIGNzLmZpbHRlci5pbmNsdWRlcygiYmx1ciIpKSByZXR1cm4gZmFsc2U7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGZ1bmN0aW9uIHNuYXBzaG90R2FsbGVyeUltZ1NyY3MoY29tcG9zZXJCb3gpIHsKICAgIGNvbnN0IHNldCA9IG5ldyBTZXQoKTsKICAgIHF1ZXJ5QWxsRGVlcCgiaW1nIikuZm9yRWFjaCgoaW1nKSA9PiB7CiAgICAgIGlmIChpbWcuc3JjKSBzZXQuYWRkKGltZy5zcmMpOwogICAgfSk7CiAgICByZXR1cm4gc2V0OwogIH0KCiAgZnVuY3Rpb24gZmluZE5ld2VzdEZsb3dJbWcocHJlU2VuZFNyY3MsIGNvbXBvc2VyQm94KSB7CiAgICBjb25zdCBmcmVzaCA9IFtdOwogICAgZm9yIChjb25zdCBpbWcgb2YgcXVlcnlBbGxEZWVwKCJpbWciKSkgewogICAgICBpZiAoIWltZy5jb21wbGV0ZSkgY29udGludWU7CiAgICAgIGlmICghaXNHYWxsZXJ5R2VuZXJhdGVkSW1nKGltZywgY29tcG9zZXJCb3gpKSBjb250aW51ZTsKICAgICAgaWYgKHByZVNlbmRTcmNzLmhhcyhpbWcuc3JjKSkgY29udGludWU7CiAgICAgIGZyZXNoLnB1c2goaW1nKTsKICAgIH0KICAgIGlmICghZnJlc2gubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIEFsd2F5cyBwaWNrIHRoZSBUT1AtTEVGVC1NT1NUIGJyYW5kLW5ldyBjYXJkIGluICdIw7RtIG5heScgKHdoZXJlIEZsb3cgcGxhY2VzIHRoZSBmcmVzaGx5IGdlbmVyYXRlZCBpbWFnZSEpCiAgICBmcmVzaC5zb3J0KChhLCBiKSA9PiB7CiAgICAgIGNvbnN0IHJhID0gYS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgY29uc3QgcmIgPSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICBpZiAoTWF0aC5hYnMocmEudG9wIC0gcmIudG9wKSA+IDQwKSByZXR1cm4gcmEudG9wIC0gcmIudG9wOwogICAgICByZXR1cm4gcmEubGVmdCAtIHJiLmxlZnQ7CiAgICB9KTsKICAgIHJldHVybiBmcmVzaFswXTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIGV4dHJhY3RJbWFnZUFzRGF0YVVybChpbWcpIHsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICAvLyBVcGdyYWRlIEdvb2dsZSBGbG93IHByZXZpZXcgdGh1bWJuYWlsIFVSTHMgdG8gZnVsbCAxSysgcmVzb2x1dGlvbiEKICAgIC8vIEhhbmRsZXM6IC4uLj13Mjg2LWg1MTItcncsIC4uLj13Mjg2P2F1dGh1c2VyPTEsIC4uLj93PTI4NiZoPTUxMiwgLi4uJndpZHRoPTI4NgogICAgY29uc3QgaGlDYW5kcyA9IFtdOwogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJodHRwczovLyIpKSB7CiAgICAgIGlmICgvPShbd2hzXVxkK1teJj9dKikvLnRlc3Qoc3JjKSkgewogICAgICAgIGhpQ2FuZHMucHVzaChzcmMucmVwbGFjZSgvPShbd2hzXVxkK1teJj9dKikvLCAiPXMwIikpOwogICAgICB9CiAgICAgIGlmICgvKFs/Jl0pKHd8d2lkdGgpPVxkKy9pLnRlc3Qoc3JjKSkgewogICAgICAgIGhpQ2FuZHMucHVzaChzcmMucmVwbGFjZSgvKFs/Jl0pKHd8d2lkdGgpPVxkKy9naSwgIiQxJDI9MjA0OCIpLnJlcGxhY2UoLyhbPyZdKShofGhlaWdodCk9XGQrL2dpLCAiJDEkMj0yMDQ4IikpOwogICAgICAgIGhpQ2FuZHMucHVzaChzcmMucmVwbGFjZSgvKFs/Jl0pKHd8d2lkdGh8aHxoZWlnaHR8c3opPVxkKy9naSwgIiIpLnJlcGxhY2UoL1s/Jl0kLywgIiIpKTsKICAgICAgfQogICAgfQogICAgZm9yIChjb25zdCB1IG9mIGhpQ2FuZHMpIHsKICAgICAgaWYgKCF1IHx8IHUgPT09IHNyYykgY29udGludWU7CiAgICAgIHRyeSB7CiAgICAgICAgY29uc3QgckhpID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0ZFVENIX0VYVEVSTkFMX0lNRyIsIHVybDogdSB9KTsKICAgICAgICBpZiAockhpICYmIHJIaS5vayAmJiBySGkuYjY0ICYmIHJIaS5iNjQubGVuZ3RoID4gODAwMDApIHsKICAgICAgICAgIHJldHVybiBgZGF0YToke3JIaS5taW1lIHx8ICJpbWFnZS9wbmcifTtiYXNlNjQsJHtySGkuYjY0fWA7CiAgICAgICAgfQogICAgICB9IGNhdGNoIChfZSkge30KICAgIH0KICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiYmxvYjoiKSB8fCBzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vIikpIHsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCByID0gYXdhaXQgZmV0Y2goc3JjLCB7IGNyZWRlbnRpYWxzOiAiaW5jbHVkZSIgfSk7CiAgICAgICAgaWYgKHIub2spIHsKICAgICAgICAgIGNvbnN0IGJsb2IgPSBhd2FpdCByLmJsb2IoKTsKICAgICAgICAgIGlmIChibG9iLnNpemUgPiA0MDk2KSByZXR1cm4gYXdhaXQgYmxvYlRvQmFzZTY0KGJsb2IpOwogICAgICAgIH0KICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICB9CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vIikpIHsKICAgICAgY29uc3QgciA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9FWFRFUk5BTF9JTUciLCB1cmw6IHNyYyB9KTsKICAgICAgaWYgKHIgJiYgci5vayAmJiByLmI2NCAmJiByLmI2NC5sZW5ndGggPiA0MDAwKSB7CiAgICAgICAgcmV0dXJuIGBkYXRhOiR7ci5taW1lIHx8ICJpbWFnZS9wbmcifTtiYXNlNjQsJHtyLmI2NH1gOwogICAgICB9CiAgICB9CiAgICB0cnkgewogICAgICBjb25zdCBjID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgiY2FudmFzIik7CiAgICAgIGMud2lkdGggPSBpbWcubmF0dXJhbFdpZHRoIHx8IGltZy53aWR0aDsKICAgICAgYy5oZWlnaHQgPSBpbWcubmF0dXJhbEhlaWdodCB8fCBpbWcuaGVpZ2h0OwogICAgICBjb25zdCBjdHggPSBjLmdldENvbnRleHQoIjJkIik7CiAgICAgIGN0eC5kcmF3SW1hZ2UoaW1nLCAwLCAwKTsKICAgICAgY29uc3QgZHUgPSBjLnRvRGF0YVVSTCgiaW1hZ2UvcG5nIik7CiAgICAgIGlmIChkdSAmJiBkdS5sZW5ndGggPiA0MDAwKSByZXR1cm4gZHU7CiAgICB9IGNhdGNoIChfZSkge30KICAgIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIHRyw61jaCDEkcaw4bujYyBk4buvIGxp4buHdSDhuqNuaCB04burIEdvb2dsZSBGbG93LiIpOwogIH0KCiAgZnVuY3Rpb24gZGV0ZWN0Rmxvd0Jsb2NrKCkgewogICAgY29uc3QgdHh0ID0gKGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5pbm5lclRleHQpID8gZG9jdW1lbnQuYm9keS5pbm5lclRleHQuc2xpY2UoMCwgMzUwMCkudG9Mb3dlckNhc2UoKSA6ICIiOwogICAgaWYgKHR4dC5pbmNsdWRlcygixJHDoyBkw7luZyBo4bq/dCB0w61uIGThu6VuZyIpIHx8IHR4dC5pbmNsdWRlcygib3V0IG9mIGNyZWRpdHMiKSB8fCB0eHQuaW5jbHVkZXMoIm5vIGNyZWRpdHMgcmVtYWluaW5nIikpIHsKICAgICAgcmV0dXJuICJUw6BpIGtob+G6o24gR29vZ2xlIEZsb3cgxJHDoyBo4bq/dCB0w61uIGThu6VuZyBBSSDigJQgaMOjeSDEkeG7lWkgbmljayBGbG93IHLhu5NpIGLhuqVtIFRp4bq/cCB04bulYy4iOwogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBhc3luYyBmdW5jdGlvbiB1cGxvYWRBbmRBdHRhY2hGbG93SW1hZ2UoZmlsZSwgY29tcG9zZXJCb3gpIHsKICAgIC8vIFN0ZXAgMTogQ2xpY2sgJysnIGJ1dHRvbiB0byBvcGVuIG1lZGlhIHBpY2tlciBwb3B1cAogICAgY29uc3QgYWRkQnRuID0gZmluZEFkZEJ1dHRvbihjb21wb3NlckJveCk7CiAgICBpZiAoIWFkZEJ0bikgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgdMOsbSB0aOG6pXkgbsO6dCAnKycgdHJvbmcga2h1bmcgbmjhuq1wIEdvb2dsZSBGbG93LiIpOwogICAgY2xpY2tFbChhZGRCdG4pOwogICAgYXdhaXQgc2xlZXAoODAwKTsKCiAgICAvLyBTdGVwIDI6IEZpbmQgPGlucHV0IHR5cGU9ImZpbGUiPiAoR29vZ2xlIEZsb3cgbW91bnRzIGl0IGluc2lkZSB0aGUgcGlja2VyIHBvcHVwIG9yIGJvZHkpCiAgICBsZXQgZmlsZUlucHV0ID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdpbnB1dFt0eXBlPSJmaWxlIl0nKSkuZmluZCgoZWwpID0+ICFlbC5kaXNhYmxlZCkgfHwgbnVsbDsKICAgIGlmICghZmlsZUlucHV0KSB7CiAgICAgIC8vIFdhaXQgYnJpZWZseSBpbiBjYXNlIHBvcHVwIG1vdW50cyBpbnB1dCBsYXppbHkKICAgICAgZm9yIChsZXQgaSA9IDA7IGkgPCA2ICYmICFmaWxlSW5wdXQ7IGkrKykgewogICAgICAgIGF3YWl0IHNsZWVwKDMwMCk7CiAgICAgICAgZmlsZUlucHV0ID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdpbnB1dFt0eXBlPSJmaWxlIl0nKSkuZmluZCgoZWwpID0+ICFlbC5kaXNhYmxlZCkgfHwgbnVsbDsKICAgICAgfQogICAgfQoKICAgIGNvbnN0IHByZVBvcHVwSW1ncyA9IG5ldyBTZXQocXVlcnlBbGxEZWVwKCJpbWciKS5tYXAoKGltKSA9PiBpbS5zcmMpLmZpbHRlcihCb29sZWFuKSk7CiAgICBjb25zdCBwcmVCb3hJbWdTcmNzID0gbmV3IFNldChnZXRDb21wb3NlclRodW1iSW1ncyhnZXRDb21wb3NlckNvbnRhaW5lcihnZXRQcm9tcHRJbnB1dCgpIHx8IGNvbXBvc2VyQm94KSkubWFwKChpbSkgPT4gaW0uc3JjKS5maWx0ZXIoQm9vbGVhbikpOwogICAgaWYgKGZpbGVJbnB1dCkgewogICAgICBjb25zdCBkdCA9IG5ldyBEYXRhVHJhbnNmZXIoKTsKICAgICAgZHQuaXRlbXMuYWRkKGZpbGUpOwogICAgICBmaWxlSW5wdXQuZmlsZXMgPSBkdC5maWxlczsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGZpbGVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiY2hhbmdlIiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgIH0gZWxzZSB7CiAgICAgIGNvbnN0IHBFbCA9IGdldFByb21wdElucHV0KCk7CiAgICAgIGlmIChwRWwpIHsKICAgICAgICBwRWwuZm9jdXMoKTsKICAgICAgICBjb25zdCBkdCA9IG5ldyBEYXRhVHJhbnNmZXIoKTsKICAgICAgICBkdC5pdGVtcy5hZGQoZmlsZSk7CiAgICAgICAgcEVsLmRpc3BhdGNoRXZlbnQobmV3IENsaXBib2FyZEV2ZW50KCJwYXN0ZSIsIHsgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSwgY2xpcGJvYXJkRGF0YTogZHQgfSkpOwogICAgICB9IGVsc2UgewogICAgICAgIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIHTDrG0gdGjhuqV5IMO0IHThuqNpIOG6o25oIChpbnB1dCBmaWxlKSB0csOqbiBHb29nbGUgRmxvdy4iKTsKICAgICAgfQogICAgfQoKICAgIC8vIFN0ZXAgMzogR29vZ2xlIEZsb3cgQUxXQVlTIGF1dG8tYXR0YWNoZXMgZmlsZXMgdXBsb2FkZWQgdmlhIDxpbnB1dCB0eXBlPSJmaWxlIj4gZGlyZWN0bHkgaW50byB0aGUgcHJvbXB0IGJveCEKICAgIC8vIE5FVkVSIGNsaWNrICJUaMOqbSB2w6BvIGPDonUgbOG7h25oIiBvbiBhbnkgb3RoZXIgcG9wdXAgaXRlbSAodGhhdCBjYXVzZWQgMiBpbWFnZXMgdG8gYmUgYXR0YWNoZWQhKS4KICAgIC8vIEp1c3QgY2xvc2UgdGhlIHBvcHVwIGltbWVkaWF0ZWx5IHdpdGggRXNjYXBlIGFuZCB3YWl0IGZvciBPTkxZIG91ciBicmFuZC1uZXcgdXBsb2FkZWQgdGh1bWJuYWlsIHRvIGZpbmlzaCBsb2FkaW5nIQogICAgYXdhaXQgc2xlZXAoNjAwKTsKICAgIGlmIChmaW5kQnV0dG9uQnlUZXh0KFsidGjDqm0gdsOgbyBjw6J1IGzhu4duaCIsICJhZGQgdG8gcHJvbXB0Il0pKSB7CiAgICAgIGRvY3VtZW50LmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleWRvd24iLCB7IGtleTogIkVzY2FwZSIsIGNvZGU6ICJFc2NhcGUiLCBrZXlDb2RlOiAyNywgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGF3YWl0IHNsZWVwKDMwMCk7CiAgICB9CiAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICBsZXQgYXR0YWNoZWRPayA9IGZhbHNlOwogICAgd2hpbGUgKERhdGUubm93KCkgLSB0MCA8IDIyMDAwKSB7CiAgICAgIGF3YWl0IHNsZWVwKDcwMCk7CiAgICAgIGNvbnN0IGJveE5vdyA9IGdldENvbXBvc2VyQ29udGFpbmVyKGdldFByb21wdElucHV0KCkgfHwgY29tcG9zZXJCb3gpOwogICAgICBjb25zdCBuZXdUaHVtYnMgPSBnZXRDb21wb3NlclRodW1iSW1ncyhib3hOb3cpLmZpbHRlcigKICAgICAgICAoaW0pID0+IGltLnNyYyAmJiAhcHJlQm94SW1nU3Jjcy5oYXMoaW0uc3JjKSAmJiBpbS5jb21wbGV0ZSAmJiAoaW0ubmF0dXJhbFdpZHRoIHx8IDApID4gMjAKICAgICAgKTsKICAgICAgaWYgKG5ld1RodW1icy5sZW5ndGgpIHsKICAgICAgICBhdHRhY2hlZE9rID0gdHJ1ZTsKICAgICAgICBicmVhazsKICAgICAgfQogICAgfQoKICAgIGlmICghYXR0YWNoZWRPaykgewogICAgICB0aHJvdyBuZXcgRXJyb3IoIuG6om5oIG3hu5tpIHThuqNpIGzDqm4gY2jGsGEgZ+G6r24gxJHDum5nIHbDoG8gw7QgY8OidSBs4buHbmggR29vZ2xlIEZsb3cgKMSRw6MgY2jhurduIHThuqFvIG5o4bqnbSDhuqNuaCBjxakhKS4iKTsKICAgIH0KICAgIGF3YWl0IHNsZWVwKDkwMCk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBydW5PbmVUYXNrKHRhc2spIHsKICAgIGJ1c3kgPSB0cnVlOwogICAgY29uc3QgbGFiZWwgPSBgWyR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH1dICR7dGFzay5pbWFnZV9uYW1lLnNsaWNlKDAsIDIyKX1gOwoKICAgIHRyeSB7CiAgICAgIGNvbnN0IGJsb2NrZWQgPSBkZXRlY3RGbG93QmxvY2soKTsKICAgICAgaWYgKGJsb2NrZWQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogYmxvY2tlZCwgcGF1c2VfcXVldWU6IHRydWUsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CiAgICAgICAgc2V0UGlsbCgi4o+4IEdvb2dsZSBGbG93IGjhur90IHTDrW4gZOG7pW5nIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgLy8gQUxXQVlTIG9wZW4gYSBicmFuZC1uZXcgY29udmVyc2F0aW9uICgiKyBDdeG7mWMgdHLDsiBjaHV54buHbiIpIEJFRk9SRSBFVkVSWSBJTUFHRSBzbyBGbG93IG5ldmVyIHJlbWVtYmVycyB0aGUgcHJldmlvdXMgb3V0Zml0IQogICAgICBzZXRQaWxsKGDwn4y/ICR7bGFiZWx9IOKAoiBN4bufIGN14buZYyB0csOyIGNodXnhu4duIG3hu5tpLi4uYCwgIuKPuCIpOwogICAgICBhd2FpdCBvcGVuTmV3Rmxvd0NoYXQoKTsKCiAgICAgIGNvbnN0IHByb21wdElucHV0ID0gZ2V0UHJvbXB0SW5wdXQoKTsKICAgICAgaWYgKCFwcm9tcHRJbnB1dCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiAiQ2jGsGEgdGjhuqV5IMO0IG5o4bqtcCBHb29nbGUgRmxvdyAoaMOjeSBt4bufIHPhurVuIDEgZOG7sSDDoW4gdHLDqm4gZmxvdy5nb29nbGUuY29tKS4iLCBwYXVzZV9xdWV1ZTogdHJ1ZSwgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSwKICAgICAgICB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggSMOjeSBt4bufIGThu7Egw6FuIEdvb2dsZSBGbG93IiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgY29uc3QgY29tcG9zZXJCb3ggPSBnZXRDb21wb3NlckNvbnRhaW5lcihwcm9tcHRJbnB1dCk7CiAgICAgIGF3YWl0IGNsZWFyTGVmdG92ZXJBdHRhY2htZW50cyhjb21wb3NlckJveCk7CgogICAgICBzZXRQaWxsKGDwn5OkICR7bGFiZWx9IOKAoiBU4bqjaSDhuqNuaCBsw6puIEZsb3cuLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICLEkGFuZyB04bqjaSDhuqNuaCBz4bqjbiBwaOG6qW0gbMOqbiBHb29nbGUgRmxvdy4uLiIgfSB9KTsKCiAgICAgIGNvbnN0IGltZ1Jlc3AgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfSU5QVVRfSU1BR0UiLCBwYXRoOiB0YXNrLmltYWdlX3BhdGggfSk7CiAgICAgIGlmICghaW1nUmVzcCB8fCAhaW1nUmVzcC5vayB8fCAhaW1nUmVzcC5iNjQpIHsKICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyDEkeG7jWMgxJHGsOG7o2MgZmlsZSDhuqNuaCBn4buRYzogIiArIChpbWdSZXNwICYmIGltZ1Jlc3AuZXJyb3IpKTsKICAgICAgfQogICAgICBjb25zdCBibG9iID0gYmFzZTY0VG9CbG9iKGltZ1Jlc3AuYjY0LCBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciKTsKICAgICAgY29uc3QgZmlsZSA9IG5ldyBGaWxlKFtibG9iXSwgdGFzay5pbWFnZV9uYW1lLCB7IHR5cGU6IGltZ1Jlc3AubWltZSB8fCAiaW1hZ2UvanBlZyIgfSk7CgogICAgICBhd2FpdCB1cGxvYWRBbmRBdHRhY2hGbG93SW1hZ2UoZmlsZSwgY29tcG9zZXJCb3gpOwoKICAgICAgLy8gUmUtcXVlcnkgcHJvbXB0IGlucHV0IGFmdGVyIGF0dGFjaGluZyBpbWFnZQogICAgICBjb25zdCBhY3RpdmVJbnB1dCA9IGdldFByb21wdElucHV0KCkgfHwgcHJvbXB0SW5wdXQ7CiAgICAgIGNvbnN0IGFjdGl2ZUJveCA9IGdldENvbXBvc2VyQ29udGFpbmVyKGFjdGl2ZUlucHV0KTsKICAgICAgc2V0UHJvbXB0VGV4dChhY3RpdmVJbnB1dCwgdGFzay5wcm9tcHQpOwogICAgICAvLyBXYWl0IDMuOHMgc28gdGhlIHVwbG9hZGVkIHNvdXJjZSBpbWFnZSBmaW5pc2hlcyBhcHBlYXJpbmcgaW4gJ0jDtG0gbmF5JyBiZWZvcmUgc25hcHNob3R0aW5nIHByZVNlbmRTcmNzIQogICAgICBhd2FpdCBzbGVlcCgzODAwKTsKCiAgICAgIC8vIFNuYXBzaG90IEFMTCBleGlzdGluZyBpbWdzIFJJR0hUIEJFRk9SRSBTZW5kIChleGNsdWRlcyB0aGUgdXBsb2FkZWQgcHJvZHVjdCBpbWFnZSBpbiAnSMO0bSBuYXknISkKICAgICAgY29uc3QgcHJlU2VuZFNyY3MgPSBzbmFwc2hvdEdhbGxlcnlJbWdTcmNzKGFjdGl2ZUJveCk7CgogICAgICBzZXRQaWxsKGDinKggJHtsYWJlbH0g4oCiIEZsb3cgxJFhbmcgduG6vSDhuqNuaC4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIkdvb2dsZSBGbG93IMSRYW5nIHbhur0g4bqjbmguLi4iIH0gfSk7CgogICAgICBsZXQgc2VuZEJ0biA9IG51bGw7CiAgICAgIGZvciAobGV0IHcgPSAwOyB3IDwgMTAgJiYgIXNlbmRCdG47IHcrKykgewogICAgICAgIHNlbmRCdG4gPSBmaW5kU2VuZEJ1dHRvbihhY3RpdmVCb3gsIGFjdGl2ZUlucHV0KTsKICAgICAgICBpZiAoIXNlbmRCdG4pIGF3YWl0IHNsZWVwKDQwMCk7CiAgICAgIH0KICAgICAgbGV0IGxhc3RTZW5kRGlhZyA9ICJuby1idG4iOwogICAgICBpZiAoc2VuZEJ0biAmJiAhc2VuZEJ0bi5kaXNhYmxlZCkgewogICAgICAgIGNvbnN0IHIgPSBzZW5kQnRuLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgIGNvbnN0IGJUYWcgPSAoc2VuZEJ0bi5nZXRBdHRyaWJ1dGUoImFyaWEtbGFiZWwiKSB8fCBzZW5kQnRuLmlubmVyVGV4dCB8fCBzZW5kQnRuLnRhZ05hbWUgfHwgIiIpLnJlcGxhY2UoL1xzKy9nLCAiICIpLnRyaW0oKS5zbGljZSgwLCAyMik7CiAgICAgICAgbGFzdFNlbmREaWFnID0gYGJ0bj0ke3NlbmRCdG4udGFnTmFtZX06JHtiVGFnfUAke01hdGgucm91bmQoci5sZWZ0KX0sJHtNYXRoLnJvdW5kKHIudG9wKX1gOwogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6IGBHb29nbGUgRmxvdyDEkWFuZyB24bq9ICgke2xhc3RTZW5kRGlhZ30pLi4uYCB9IH0pOwogICAgICAgIGF3YWl0IHRydXN0ZWRDbGlja0VsKHNlbmRCdG4pOwogICAgICB9IGVsc2UgewogICAgICAgIGxhc3RTZW5kRGlhZyA9ICJlbnRlci1mYWxsYmFjayI7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIkdvb2dsZSBGbG93IMSRYW5nIGfhu61pIGLhurFuZyBwaMOtbSBFbnRlci4uLiIgfSB9KTsKICAgICAgICBhY3RpdmVJbnB1dC5mb2N1cygpOwogICAgICAgIGFjdGl2ZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleWRvd24iLCB7IGtleTogIkVudGVyIiwgY29kZTogIkVudGVyIiwga2V5Q29kZTogMTMsIHdoaWNoOiAxMywgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSB9KSk7CiAgICAgICAgYWN0aXZlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5dXAiLCB7IGtleTogIkVudGVyIiwgY29kZTogIkVudGVyIiwga2V5Q29kZTogMTMsIHdoaWNoOiAxMywgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSB9KSk7CiAgICAgIH0KCiAgICAgIGF3YWl0IHNsZWVwKDMwMDApOwogICAgICBjb25zdCB0U3RhcnQgPSBEYXRlLm5vdygpOwogICAgICBjb25zdCBtYXhHZW5NcyA9IDE4MDAwMDsKICAgICAgbGV0IGZvdW5kSW1nID0gbnVsbDsKICAgICAgbGV0IGxhc3RTcmMgPSAiIjsKICAgICAgbGV0IHN0YWJsZVNpbmNlID0gMDsKICAgICAgbGV0IGxhc3RTdGFnZVB1c2ggPSAwOwogICAgICBsZXQgcmVzZW5kVHJpZXMgPSAwOwogICAgICBsZXQgZmxvd1JldHJ5Q2xpY2tzID0gMDsKICAgICAgbGV0IGxhc3RGbG93UmV0cnlBdCA9IDA7CgogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHRTdGFydCA8IG1heEdlbk1zKSB7CiAgICAgICAgaWYgKGxvY2FsUGF1c2VkKSByZXR1cm47CiAgICAgICAgY29uc3QgZWxhcHNlZCA9IE1hdGgucm91bmQoKERhdGUubm93KCkgLSB0U3RhcnQpIC8gMTAwMCk7CgogICAgICAgIC8vIEF1dG8tY2xpY2sgR29vZ2xlIEZsb3cgdHJhbnNpZW50IGVycm9yIHdoaXRlIGJ1dHRvbiAiVGjhu60gbOG6oWkiIC8gIlRyeSBhZ2FpbiIgKCLEkMOjIHjhuqN5IHJhIGzhu5dpLiBIw6N5IHRo4butIGzhuqFpLiIpCiAgICAgICAgaWYgKGVsYXBzZWQgPj0gNCAmJiBmbG93UmV0cnlDbGlja3MgPCAyICYmIChEYXRlLm5vdygpIC0gbGFzdEZsb3dSZXRyeUF0ID49IDgwMDApKSB7CiAgICAgICAgICBjb25zdCByZXRyeUJ0biA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSIpLmZpbmQoKGIpID0+IHsKICAgICAgICAgICAgaWYgKCFpc1Zpc2libGUoYikgfHwgYi5kaXNhYmxlZCkgcmV0dXJuIGZhbHNlOwogICAgICAgICAgICBjb25zdCByID0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgICAgaWYgKHIudG9wIDwgMTAwIHx8IHIuaGVpZ2h0IDwgMjggfHwgci5oZWlnaHQgPiA2NCB8fCByLndpZHRoIDwgMTIwKSByZXR1cm4gZmFsc2U7CiAgICAgICAgICAgIGNvbnN0IHQgPSAoYi5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICAgICAgICByZXR1cm4gdCA9PT0gInRo4butIGzhuqFpIiB8fCB0ID09PSAidHJ5IGFnYWluIiB8fCB0ID09PSAicmV0cnkiOwogICAgICAgICAgfSk7CiAgICAgICAgICBpZiAocmV0cnlCdG4pIHsKICAgICAgICAgICAgZmxvd1JldHJ5Q2xpY2tzKys7CiAgICAgICAgICAgIGxhc3RGbG93UmV0cnlBdCA9IERhdGUubm93KCk7CiAgICAgICAgICAgIHNldFBpbGwoYOKGuyAke2xhYmVsfSDigKIgRmxvdyBiw6FvIGzhu5dpIHThuqFtLCB04buxIGLhuqVtIFRo4butIGzhuqFpICgke2Zsb3dSZXRyeUNsaWNrc30vMikuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgIGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6IGBGbG93IGLDoW8gbOG7l2kgdOG6oW0g4oCUIHThu7EgYuG6pW0gVGjhu60gbOG6oWkgKCR7Zmxvd1JldHJ5Q2xpY2tzfS8yKS4uLmAgfSB9KTsKICAgICAgICAgICAgYXdhaXQgdHJ1c3RlZENsaWNrRWwocmV0cnlCdG4pOwogICAgICAgICAgICBhd2FpdCBzbGVlcCgyNTAwKTsKICAgICAgICAgICAgY29udGludWU7CiAgICAgICAgICB9CiAgICAgICAgfQoKICAgICAgICAvLyBSZXRyeSBzZW5kIGlmIHByb21wdCB0ZXh0IGlzIHN0aWxsIHNpdHRpbmcgdW4tc2VudCBpbiB0aGUgYm94CiAgICAgICAgaWYgKGVsYXBzZWQgPj0gNSAmJiBlbGFwc2VkIDw9IDI0ICYmIHJlc2VuZFRyaWVzIDwgMykgewogICAgICAgICAgY29uc3QgaW5wTm93ID0gZ2V0UHJvbXB0SW5wdXQoKTsKICAgICAgICAgIGNvbnN0IGN1clR4dCA9IGlucE5vdyA/IChpbnBOb3cudmFsdWUgfHwgaW5wTm93LmlubmVyVGV4dCB8fCAiIikudHJpbSgpIDogIiI7CiAgICAgICAgICBpZiAoY3VyVHh0Lmxlbmd0aCA+IDIwKSB7CiAgICAgICAgICAgIHJlc2VuZFRyaWVzKys7CiAgICAgICAgICAgIGNvbnN0IHNiMiA9IGZpbmRTZW5kQnV0dG9uKGdldENvbXBvc2VyQ29udGFpbmVyKGlucE5vdyksIGlucE5vdyk7CiAgICAgICAgICAgIGlmIChzYjIgJiYgIXNiMi5kaXNhYmxlZCkgewogICAgICAgICAgICAgIGF3YWl0IHRydXN0ZWRDbGlja0VsKHNiMik7CiAgICAgICAgICAgICAgYXdhaXQgc2xlZXAoNDAwKTsKICAgICAgICAgICAgICBjbGlja0VsKHNiMik7CiAgICAgICAgICAgIH0KICAgICAgICAgICAgaW5wTm93LmZvY3VzKCk7CiAgICAgICAgICAgIGlucE5vdy5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFbnRlciIsIGNvZGU6ICJFbnRlciIsIGtleUNvZGU6IDEzLCB3aGljaDogMTMsIGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUgfSkpOwogICAgICAgICAgICBhd2FpdCBzbGVlcCgyMjAwKTsKICAgICAgICAgICAgY29udGludWU7CiAgICAgICAgICB9CiAgICAgICAgfQoKICAgICAgICBjb25zdCBwY3RTdHIgPSBnZXRGbG93UHJvZ3Jlc3NQZXJjZW50KCk7CiAgICAgICAgaWYgKHBjdFN0cikgewogICAgICAgICAgLy8gU3RpbGwgYWN0aXZlbHkgcmVuZGVyaW5nIChlLmcuICI0MCUiKSAtPiBORVZFUiBncmFiIGFuIHVwbG9hZGVkIHNvdXJjZSBjYXJkIGVhcmx5IQogICAgICAgICAgc3RhYmxlU2luY2UgPSAwOwogICAgICAgICAgbGFzdFNyYyA9ICIiOwogICAgICAgICAgc2V0UGlsbChg8J+MiiAke2xhYmVsfSDigKIgRmxvdyDEkWFuZyB24bq9ICR7cGN0U3RyfSAoJHtlbGFwc2VkfXMpLi4uYCwgIuKPuCIpOwogICAgICAgICAgYXdhaXQgc2xlZXAoMTIwMCk7CiAgICAgICAgICBjb250aW51ZTsKICAgICAgICB9CiAgICAgICAgLy8gT25seSBzdGFydCBhY2NlcHRpbmcgYSBuZXdseSBnZW5lcmF0ZWQgaW1hZ2UgYWZ0ZXIgPj0gMTRzIChwcmV2ZW50cyBncmFiYmluZyBhIGRlbGF5ZWQgdXBsb2FkZWQgc291cmNlIGltYWdlISkKICAgICAgICBjb25zdCBuZXdlc3QgPSBlbGFwc2VkID49IDE0ID8gZmluZE5ld2VzdEZsb3dJbWcocHJlU2VuZFNyY3MsIGFjdGl2ZUJveCkgOiBudWxsOwogICAgICAgIGlmIChuZXdlc3QpIHsKICAgICAgICAgIGlmIChuZXdlc3Quc3JjICE9PSBsYXN0U3JjKSB7CiAgICAgICAgICAgIGxhc3RTcmMgPSBuZXdlc3Quc3JjOwogICAgICAgICAgICBzdGFibGVTaW5jZSA9IERhdGUubm93KCk7CiAgICAgICAgICB9CiAgICAgICAgICBpZiAoRGF0ZS5ub3coKSAtIHN0YWJsZVNpbmNlID49IDI4MDApIHsKICAgICAgICAgICAgZm91bmRJbWcgPSBuZXdlc3Q7CiAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgfQogICAgICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiDEkMOjIHRo4bqleSDhuqNuaCAoJHtuZXdlc3QubmF0dXJhbFdpZHRofXgke25ld2VzdC5uYXR1cmFsSGVpZ2h0fSkuLi5gLCAi4o+4Iik7CiAgICAgICAgfSBlbHNlIHsKICAgICAgICAgIHNldFBpbGwoYPCfjIogJHtsYWJlbH0g4oCiIEZsb3cgxJFhbmcgduG6vSAoJHtlbGFwc2VkfXMpLi4uYCwgIuKPuCIpOwogICAgICAgIH0KCiAgICAgICAgaWYgKERhdGUubm93KCkgLSBsYXN0U3RhZ2VQdXNoID49IDYwMDApIHsKICAgICAgICAgIGxhc3RTdGFnZVB1c2ggPSBEYXRlLm5vdygpOwogICAgICAgICAgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLAogICAgICAgICAgICBib2R5OiB7CiAgICAgICAgICAgICAgdGFza19pZDogdGFzay50YXNrX2lkLAogICAgICAgICAgICAgIG1lc3NhZ2U6IG5ld2VzdAogICAgICAgICAgICAgICAgPyBgR29vZ2xlIEZsb3cgxJHDoyB24bq9IHhvbmcgKCR7bmV3ZXN0Lm5hdHVyYWxXaWR0aH14JHtuZXdlc3QubmF0dXJhbEhlaWdodH0pLCDEkWFuZyBsxrB1Li4uYAogICAgICAgICAgICAgICAgOiBgR29vZ2xlIEZsb3cgxJFhbmcgduG6vSAoJHtlbGFwc2VkfXMg4oCiICR7bGFzdFNlbmREaWFnfSkuLi5gLAogICAgICAgICAgICB9LAogICAgICAgICAgfSk7CiAgICAgICAgfQogICAgICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgICB9CgogICAgICBpZiAoIWZvdW5kSW1nKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6ICJLaMO0bmcgbmjhuq1uIMSRxrDhu6NjIOG6o25oIGvhur90IHF14bqjIHThu6sgR29vZ2xlIEZsb3cgKGjhur90IGdp4budIGhv4bq3YyBi4buLIHThu6sgY2jhu5FpKS4iLCBwYXVzZV9xdWV1ZTogZmFsc2UsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0sCiAgICAgICAgfSk7CiAgICAgICAgc2V0UGlsbChg4pqg77iPICR7bGFiZWx9IOKAoiBC4buPIHF1YSwgc2FuZyB04bqlbSBr4bq/Li4uYCwgIuKPuCIpOwogICAgICB9IGVsc2UgewogICAgICAgIHNldFBpbGwoYPCfkr4gJHtsYWJlbH0g4oCiIENodeG7mXQgcGjhuqNpIOKGkiBU4bqjaSB4deG7kW5nIOKGkiAxSy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAixJBhbmcgY2h14buZdCBwaOG6o2kg4oaSIFThuqNpIHh14buRbmcg4oaSIDFLIChLw61jaCB0aMaw4bubYyBn4buRYykuLi4iIH0gfSk7CiAgICAgICAgY29uc3Qgc2luY2VUcyA9IERhdGUubm93KCkgLyAxMDAwIC0gMTsKICAgICAgICBsZXQgc2F2ZWRWaWExSyA9IGZhbHNlOwogICAgICAgIGxldCBkbERpYWcgPSAiaW5pdCI7CiAgICAgICAgdHJ5IHsKICAgICAgICAgIHRyeSB7IGZvdW5kSW1nLnNjcm9sbEludG9WaWV3KHsgYmxvY2s6ICJjZW50ZXIiIH0pOyB9IGNhdGNoIChfZSkge30KICAgICAgICAgIGF3YWl0IHNsZWVwKDMwMCk7CiAgICAgICAgICBjb25zdCBpciA9IGZvdW5kSW1nLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgICAgY29uc3QgY3ggPSBNYXRoLnJvdW5kKGlyLmxlZnQgKyBpci53aWR0aCAvIDIpOwogICAgICAgICAgY29uc3QgY3kgPSBNYXRoLnJvdW5kKGlyLnRvcCArIGlyLmhlaWdodCAvIDIpOwoKICAgICAgICAgIC8vIFN0ZXAgMTogUmVhbCBSSUdIVC1DTElDSyBkaXJlY3RseSBvbiB0aGUgZ2VuZXJhdGVkIGltYWdlIC0+IG9wZW5zIEZsb3cgY29udGV4dCBtZW51IQogICAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1RSVVNURURfUklHSFRfQ0xJQ0siLCB4OiBjeCwgeTogY3kgfSk7CiAgICAgICAgICBhd2FpdCBzbGVlcCg3MDApOwoKICAgICAgICAgIC8vIFN0ZXAgMjogRmluZCAiVOG6o2kgeHXhu5FuZyIgLyAiRG93bmxvYWQiIGluIHRoZSBjb250ZXh0IG1lbnUKICAgICAgICAgIGNvbnN0IGRsTWVudSA9IHF1ZXJ5QWxsRGVlcCgnW3JvbGU9Im1lbnVpdGVtIl0sIFtyb2xlPSJtZW51aXRlbXJhZGlvIl0sIFtyb2xlPSJvcHRpb24iXSwgYnV0dG9uLCBbcm9sZT0iYnV0dG9uIl0sIGxpLCBhLCBkaXYsIHNwYW4nKS5maW5kKChlbCkgPT4gewogICAgICAgICAgICBpZiAoIWlzVmlzaWJsZShlbCkgfHwgZWwuY2hpbGRyZW4ubGVuZ3RoID4gNCkgcmV0dXJuIGZhbHNlOwogICAgICAgICAgICBjb25zdCByID0gZWwuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgICAgICAgIGlmIChyLmhlaWdodCA8IDE2IHx8IHIuaGVpZ2h0ID4gNjQgfHwgci53aWR0aCA8IDQwIHx8IHIud2lkdGggPiAzNDApIHJldHVybiBmYWxzZTsKICAgICAgICAgICAgY29uc3QgdCA9IChlbC5pbm5lclRleHQgfHwgIiIpLnJlcGxhY2UoL1xzKy9nLCAiICIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICAgICAgICByZXR1cm4gdCA9PT0gInThuqNpIHh14buRbmciIHx8IHQuc3RhcnRzV2l0aCgidOG6o2kgeHXhu5FuZyIpIHx8IHQgPT09ICJkb3dubG9hZCIgfHwgdC5zdGFydHNXaXRoKCJkb3dubG9hZCIpOwogICAgICAgICAgfSk7CgogICAgICAgICAgY29uc3QgZmluZDFLQnRuID0gKCkgPT4gcXVlcnlBbGxEZWVwKCdbcm9sZT0ibWVudWl0ZW0iXSwgW3JvbGU9Im1lbnVpdGVtcmFkaW8iXSwgW3JvbGU9Im9wdGlvbiJdLCBidXR0b24sIFtyb2xlPSJidXR0b24iXSwgbGksIGRpdiwgc3BhbicpLmZpbmQoKGVsKSA9PiB7CiAgICAgICAgICAgIGlmICghaXNWaXNpYmxlKGVsKSB8fCBlbC5jaGlsZHJlbi5sZW5ndGggPiA1KSByZXR1cm4gZmFsc2U7CiAgICAgICAgICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgICAgaWYgKHIuaGVpZ2h0IDwgMTggfHwgci5oZWlnaHQgPiA4NCB8fCByLndpZHRoIDwgNDAgfHwgci53aWR0aCA+IDM0MCkgcmV0dXJuIGZhbHNlOwogICAgICAgICAgICBjb25zdCB0ID0gKGVsLmlubmVyVGV4dCB8fCAiIikucmVwbGFjZSgvXHMrL2csICIgIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgICAgICAgIHJldHVybiB0LmluY2x1ZGVzKCJrw61jaCB0aMaw4bubYyBn4buRYyIpIHx8IHQgPT09ICIxayIgfHwgdC5zdGFydHNXaXRoKCIxayAiKSB8fCB0LnN0YXJ0c1dpdGgoIjFrXG4iKSB8fCB0LmluY2x1ZGVzKCIoMWspIikgfHwgdC5pbmNsdWRlcygib3JpZ2luYWwgc2l6ZSIpOwogICAgICAgICAgfSk7CgogICAgICAgICAgaWYgKGRsTWVudSkgewogICAgICAgICAgICBkbERpYWcgPSAiZm91bmQtZGwiOwogICAgICAgICAgICAvLyBUcmlnZ2VyIFJhZGl4L1JlYWN0IHN1Ym1lbnUgdmlhIHBvaW50ZXJlbnRlciArIG1vdXNlb3ZlciArIGNsaWNrCiAgICAgICAgICAgIGNvbnN0IGRyID0gZGxNZW51LmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgICAgICBjb25zdCBkY3ggPSBNYXRoLnJvdW5kKGRyLmxlZnQgKyBkci53aWR0aCAvIDIpOwogICAgICAgICAgICBjb25zdCBkY3kgPSBNYXRoLnJvdW5kKGRyLnRvcCArIGRyLmhlaWdodCAvIDIpOwogICAgICAgICAgICB0cnkgewogICAgICAgICAgICAgIGRsTWVudS5kaXNwYXRjaEV2ZW50KG5ldyBQb2ludGVyRXZlbnQoInBvaW50ZXJlbnRlciIsIHsgYnViYmxlczogdHJ1ZSwgY2xpZW50WDogZGN4LCBjbGllbnRZOiBkY3kgfSkpOwogICAgICAgICAgICAgIGRsTWVudS5kaXNwYXRjaEV2ZW50KG5ldyBQb2ludGVyRXZlbnQoInBvaW50ZXJtb3ZlIiwgeyBidWJibGVzOiB0cnVlLCBjbGllbnRYOiBkY3gsIGNsaWVudFk6IGRjeSB9KSk7CiAgICAgICAgICAgICAgZGxNZW51LmRpc3BhdGNoRXZlbnQobmV3IE1vdXNlRXZlbnQoIm1vdXNlb3ZlciIsIHsgYnViYmxlczogdHJ1ZSwgY2xpZW50WDogZGN4LCBjbGllbnRZOiBkY3kgfSkpOwogICAgICAgICAgICB9IGNhdGNoIChfZSkge30KICAgICAgICAgICAgYXdhaXQgc2xlZXAoNDUwKTsKICAgICAgICAgICAgbGV0IGJ0bjFLID0gZmluZDFLQnRuKCk7CiAgICAgICAgICAgIGlmICghYnRuMUspIHsKICAgICAgICAgICAgICBhd2FpdCB0cnVzdGVkQ2xpY2tFbChkbE1lbnUpOwogICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDYwMCk7CiAgICAgICAgICAgICAgYnRuMUsgPSBmaW5kMUtCdG4oKTsKICAgICAgICAgICAgfQogICAgICAgICAgICBpZiAoIWJ0bjFLKSB7CiAgICAgICAgICAgICAgLy8gU2luZ2xlLXNlc3Npb24gSE9WRVJfQU5EX0NMSUNLIGRpcmVjdGx5IGludG8gdGhlIDFLIHN1Ym1lbnUgcG9zaXRpb24gKHJpZ2h0IG9mIFThuqNpIHh14buRbmchKQogICAgICAgICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9IT1ZFUl9BTkRfQ0xJQ0siLCBoeDogZGN4LCBoeTogZGN5LCB4OiBNYXRoLnJvdW5kKGRyLnJpZ2h0ICsgNzUpLCB5OiBkY3kgKyAxMiB9KTsKICAgICAgICAgICAgICBkbERpYWcgPSAiaG92ZXItY29vcmQtMUsiOwogICAgICAgICAgICAgIGZvciAobGV0IHcgPSAwOyB3IDwgMTI7IHcrKykgewogICAgICAgICAgICAgICAgYXdhaXQgc2xlZXAoMTAwMCk7CiAgICAgICAgICAgICAgICBjb25zdCByRGwgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9jbGFpbV9kb3dubG9hZCIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBzaW5jZV90czogc2luY2VUcyB9IH0pOwogICAgICAgICAgICAgICAgaWYgKHJEbCAmJiByRGwub2sgJiYgckRsLmRhdGEgJiYgckRsLmRhdGEub2spIHsgc2F2ZWRWaWExSyA9IHRydWU7IGJyZWFrOyB9CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICAgIGRsRGlhZyA9ICJjbGlja2VkLTFLIjsKICAgICAgICAgICAgICBjb25zdCBiciA9IGJ0bjFLLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9IT1ZFUl9BTkRfQ0xJQ0siLCBoeDogZGN4LCBoeTogZGN5LCB4OiBNYXRoLnJvdW5kKGJyLmxlZnQgKyBici53aWR0aCAvIDIpLCB5OiBNYXRoLnJvdW5kKGJyLnRvcCArIGJyLmhlaWdodCAvIDIpIH0pOwogICAgICAgICAgICAgIGZvciAobGV0IHcgPSAwOyB3IDwgMTQ7IHcrKykgewogICAgICAgICAgICAgICAgYXdhaXQgc2xlZXAoMTAwMCk7CiAgICAgICAgICAgICAgICBjb25zdCByRGwgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9jbGFpbV9kb3dubG9hZCIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBzaW5jZV90czogc2luY2VUcyB9IH0pOwogICAgICAgICAgICAgICAgaWYgKHJEbCAmJiByRGwub2sgJiYgckRsLmRhdGEgJiYgckRsLmRhdGEub2spIHsgc2F2ZWRWaWExSyA9IHRydWU7IGJyZWFrOyB9CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9CiAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICBkbERpYWcgPSAibm8tZGwtYWZ0ZXItcmNsaWNrIjsKICAgICAgICAgIH0KICAgICAgICAgIGRvY3VtZW50LmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleWRvd24iLCB7IGtleTogIkVzY2FwZSIsIGNvZGU6ICJFc2NhcGUiLCBrZXlDb2RlOiAyNywgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgICAgIH0gY2F0Y2ggKF9lKSB7fQoKICAgICAgICBpZiAoIXNhdmVkVmlhMUspIHsKICAgICAgICAgIC8vIEdyYWNlZnVsIGZhbGxiYWNrOiB0cnkgZGlyZWN0IGhpLXJlcyBVUkwgdXBncmFkZSBmaXJzdCwgYW5kIHBhc3MgZGlhZyBpbmZvIHNvIHdlIGNhbiBpbnNwZWN0IGlmIHN0aWxsIHNtYWxsCiAgICAgICAgICBjb25zdCBkYXRhVXJsID0gYXdhaXQgZXh0cmFjdEltYWdlQXNEYXRhVXJsKGZvdW5kSW1nKTsKICAgICAgICAgIGNvbnN0IHN1YiA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N1Ym1pdCIsCiAgICAgICAgICAgIGJvZHk6IHsKICAgICAgICAgICAgICB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsCiAgICAgICAgICAgICAgZGF0YV9iNjQ6IGRhdGFVcmwsCiAgICAgICAgICAgICAgZGlhZzogYCR7ZGxEaWFnfSB8IHNyYz0ke1N0cmluZyhmb3VuZEltZy5zcmMgfHwgIiIpLnNsaWNlKDAsIDExMCl9YCwKICAgICAgICAgICAgfSwKICAgICAgICAgIH0pOwogICAgICAgICAgaWYgKCFzdWIgfHwgIXN1Yi5vaykgewogICAgICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIkzhu5dpIGzGsHUg4bqjbmggduG7gSBHaGVwQ2xpcDogIiArIChzdWIgJiYgKHN1Yi5lcnJvciB8fCAoc3ViLmRhdGEgJiYgc3ViLmRhdGEuZXJyb3IpKSkpOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgICBzZXRQaWxsKGDinJMgxJDDoyBsxrB1ICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0hIE5naOG7iSAke3Rhc2suZGVsYXlfc2VjfXMuLi5gLCAi4o+4Iik7CiAgICAgIH0KCiAgICAgIGNvbnN0IHdhaXRNcyA9IE1hdGgubWF4KDMsIHRhc2suZGVsYXlfc2VjIHx8IDgpICogMTAwMDsKICAgICAgY29uc3QgdENvb2wgPSBEYXRlLm5vdygpOwogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHRDb29sIDwgd2FpdE1zICYmICFsb2NhbFBhdXNlZCkgewogICAgICAgIGNvbnN0IHJlbSA9IE1hdGguY2VpbCgod2FpdE1zIC0gKERhdGUubm93KCkgLSB0Q29vbCkpIC8gMTAwMCk7CiAgICAgICAgc2V0UGlsbChg4o+zIFhvbmcgJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfSDigKIgxJDhu6NpICR7cmVtfXMgc2FuZyB04bqlbSBr4bq/Li4uYCwgIuKPuCIpOwogICAgICAgIGF3YWl0IHNsZWVwKDUwMCk7CiAgICAgIH0KICAgIH0gY2F0Y2ggKGVycikgewogICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogU3RyaW5nKGVyciAmJiBlcnIubWVzc2FnZSA/IGVyci5tZXNzYWdlIDogZXJyKSwgcGF1c2VfcXVldWU6IGZhbHNlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICB9KTsKICAgICAgc2V0UGlsbChg4pqg77iPIEzhu5dpIEZsb3c6ICR7U3RyaW5nKGVycikuc2xpY2UoMCwgMzYpfWAsICLij7giKTsKICAgICAgYXdhaXQgc2xlZXAoMjUwMCk7CiAgICB9IGZpbmFsbHkgewogICAgICBidXN5ID0gZmFsc2U7CiAgICB9CiAgfQoKICBjb25zdCBXT1JLRVJfSUQgPSAiZmxvd18iICsgTWF0aC5yYW5kb20oKS50b1N0cmluZygzNikuc2xpY2UoMiwgMTApICsgIl8iICsgRGF0ZS5ub3coKS50b1N0cmluZygzNik7CiAgd2luZG93LmFkZEV2ZW50TGlzdGVuZXIoImJlZm9yZXVubG9hZCIsICgpID0+IHsKICAgIHRyeSB7CiAgICAgIG5hdmlnYXRvci5zZW5kQmVhY29uKCJodHRwOi8vMTI3LjAuMC4xOjg3NjUvYXBpL2NncHQvcmVsZWFzZSIsIEpTT04uc3RyaW5naWZ5KHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSkpOwogICAgfSBjYXRjaCAoX2UpIHt9CiAgfSk7CgogIHNldEludGVydmFsKCgpID0+IHsKICAgIGJnU2VuZCh7CiAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICBwYXRoOiAiL2FwaS9jZ3B0L2hlYXJ0YmVhdCIsCiAgICAgIGJvZHk6IHsgdXJsOiB3aW5kb3cubG9jYXRpb24uaHJlZiwgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4sIGVuZ2luZTogImZsb3ciIH0sCiAgICB9KS50aGVuKChoYikgPT4gewogICAgICBpZiAoaGIgJiYgaGIub2sgJiYgaGIuZGF0YSkgewogICAgICAgIGNvbm5lY3RlZCA9IHRydWU7CiAgICAgICAgbG9jYWxQYXVzZWQgPSBCb29sZWFuKGhiLmRhdGEucGF1c2VkKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBjb25uZWN0ZWQgPSBmYWxzZTsKICAgICAgfQogICAgfSk7CiAgfSwgNDAwMCk7CgogIGFzeW5jIGZ1bmN0aW9uIHBvbGxMb29wKCkgewogICAgZW5zdXJlUGlsbCgpOwogICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcmVjb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKCiAgICB3aGlsZSAodHJ1ZSkgewogICAgICB0cnkgewogICAgICAgIGlmICghYnVzeSkgewogICAgICAgICAgY29uc3QgaGIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICAgICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJmbG93IiB9LAogICAgICAgICAgfSk7CiAgICAgICAgICBpZiAoaGIgJiYgaGIub2sgJiYgaGIuZGF0YSkgewogICAgICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgICAgICBjb25zdCBzdCA9IGhiLmRhdGE7CiAgICAgICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihzdC5wYXVzZWQpOwogICAgICAgICAgICBpZiAoc3QucnVubmluZyAmJiAhc3QucGF1c2VkICYmIHN0LmVuZ2luZSA9PT0gImZsb3ciKSB7CiAgICAgICAgICAgICAgY29uc3QgbmV4dCA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvY2xhaW0iLAogICAgICAgICAgICAgICAgYm9keTogeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiZmxvdyIgfSwKICAgICAgICAgICAgICB9KTsKICAgICAgICAgICAgICBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAicnVuIikgewogICAgICAgICAgICAgICAgYXdhaXQgcnVuT25lVGFzayhuZXh0LmRhdGEpOwogICAgICAgICAgICAgICAgY29udGludWU7CiAgICAgICAgICAgICAgfSBlbHNlIGlmIChuZXh0ICYmIG5leHQub2sgJiYgbmV4dC5kYXRhICYmIG5leHQuZGF0YS5hY3Rpb24gPT09ICJzdGFuZGJ5IikgewogICAgICAgICAgICAgICAgc2V0UGlsbCgi8J+SpCBUYWIgRmxvdyBraWEgxJFhbmcgY2jhuqF5IOKAoiBi4bqlbSDimqEgxJHhu4MgxJHhu5VpIiwgIuKaoSIpOwogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfSBlbHNlIGlmIChzdC5ydW5uaW5nICYmIHN0LnBhdXNlZCAmJiBzdC5lbmdpbmUgPT09ICJmbG93IikgewogICAgICAgICAgICAgIHNldFBpbGwoYOKPuCBGbG93IHThuqFtIGThu6tuZyAoJHtzdC5jb21wbGV0ZWR9LyR7c3QudG90YWx9KWAsICLilrYiKTsKICAgICAgICAgICAgfSBlbHNlIGlmIChzdC5kb25lICYmIHN0LnRvdGFsID4gMCAmJiBzdC5lbmdpbmUgPT09ICJmbG93IikgewogICAgICAgICAgICAgIHNldFBpbGwoYOKckyBGbG93IMSRw6MgeG9uZyAke3N0LnN1Y2NlZWRlZH0vJHtzdC50b3RhbH0g4bqjbmghYCwgIuKPuCIpOwogICAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICAgIHNldFBpbGwoIvCfjIogR2hlcENsaXAgRmxvdyB2MS44LjM6IMSQw6MgbuG7kWkg4oCiIFPhurVuIHPDoG5nIiwgIuKPuCIpOwogICAgICAgICAgICB9CiAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICBjb25uZWN0ZWQgPSBmYWxzZTsKICAgICAgICAgICAgc2V0UGlsbCgi4pqqIEdoZXBDbGlwIGNoxrBhIGLhuq10ICh04buxIHTDrG0gODc2NeKAkzg3NzIpIiwgIuKPuCIpOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICAgIGF3YWl0IHNsZWVwKGNvbm5lY3RlZCA/IDIwMDAgOiA0MDAwKTsKICAgIH0KICB9CgogIHBvbGxMb29wKCk7Cn0pKCk7Cg==")
        m_bytes = _b64.b64decode("ewogICJtYW5pZmVzdF92ZXJzaW9uIjogMywKICAibmFtZSI6ICJHaGVwQ2xpcCDigJQgVHLhu6MgbMO9IENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgJiBUZWxlZ3JhbSBHcm9rIiwKICAidmVyc2lvbiI6ICIxLjguNSIsCiAgImRlc2NyaXB0aW9uIjogIlThu7EgxJHhu5luZyBn4butaSB04burbmcg4bqjbmggKyAxIHByb21wdCB04burIGFwcCBHaGVwQ2xpcCB2w6BvIENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgKGZsb3cuZ29vZ2xlLmNvbSkgdsOgIFRlbGVncmFtIEdyb2sgcuG7k2kgbMawdSB0aOG6s25nIHbhu4EgbcOheS4iLAogICJwZXJtaXNzaW9ucyI6IFsKICAgICJkZWJ1Z2dlciIKICBdLAogICJob3N0X3Blcm1pc3Npb25zIjogWwogICAgImh0dHA6Ly8xMjcuMC4wLjEvKiIsCiAgICAiaHR0cDovL2xvY2FsaG9zdC8qIiwKICAgICJodHRwczovL2NoYXRncHQuY29tLyoiLAogICAgImh0dHBzOi8vKi5vYWl1c2VyY29udGVudC5jb20vKiIsCiAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIsCiAgICAiaHR0cHM6Ly8qLmdvb2dsZXVzZXJjb250ZW50LmNvbS8qIiwKICAgICJodHRwczovL3N0b3JhZ2UuZ29vZ2xlYXBpcy5jb20vKiIsCiAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgXSwKICAiYmFja2dyb3VuZCI6IHsKICAgICJzZXJ2aWNlX3dvcmtlciI6ICJiYWNrZ3JvdW5kLmpzIgogIH0sCiAgImNvbnRlbnRfc2NyaXB0cyI6IFsKICAgIHsKICAgICAgIm1hdGNoZXMiOiBbCiAgICAgICAgImh0dHBzOi8vY2hhdGdwdC5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJjb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9LAogICAgewogICAgICAibWF0Y2hlcyI6IFsKICAgICAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJmbG93X2NvbnRlbnQuanMiCiAgICAgIF0sCiAgICAgICJydW5fYXQiOiAiZG9jdW1lbnRfaWRsZSIKICAgIH0sCiAgICB7CiAgICAgICJtYXRjaGVzIjogWwogICAgICAgICJodHRwczovL3dlYi50ZWxlZ3JhbS5vcmcvKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJ0ZWxlZ3JhbV9jb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9CiAgXQp9Cg==")
        for d in candidates:
            if d.is_dir():
                for fn, raw in (("background.js", b_bytes), ("content.js", c_bytes), ("flow_content.js", f_bytes), ("manifest.json", m_bytes)):
                    fp = d / fn
                    try:
                        if not fp.is_file() or fp.read_bytes() != raw:
                            fp.write_bytes(raw)
                    except Exception:
                        pass
    except Exception:
        pass


_sync_bundled_extension_v183()
