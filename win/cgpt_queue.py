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
        f_bytes = _b64.b64decode("Ly8gR2hlcENsaXAg4oCUIEdvb2dsZSBGbG93IChmbG93Lmdvb2dsZS5jb20pIEJhdGNoIEltYWdlIEF1dG9tYXRpb24gQ29udGVudCBTY3JpcHQgKHYxLjUuMCkKLy8gQXV0b21hdGVzOiBjbGljayAnKycgLT4gdXBsb2FkIDEgcHJvZHVjdCBpbWFnZSAtPiAnVGjDqm0gdsOgbyBjw6J1IGzhu4duaCcgLT4gcGFzdGUgcHJvbXB0IC0+IGNsaWNrICfihpInIC0+IHNhdmUgZ2VuZXJhdGVkIGltYWdlIQoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fR0hFUENMSVBfRkxPV19IRUxQRVJfTE9BREVEX18pIHJldHVybjsKICB3aW5kb3cuX19HSEVQQ0xJUF9GTE9XX0hFTFBFUl9MT0FERURfXyA9IHRydWU7CgogIGxldCBidXN5ID0gZmFsc2U7CiAgbGV0IGxvY2FsUGF1c2VkID0gZmFsc2U7CiAgbGV0IGNvbm5lY3RlZCA9IGZhbHNlOwogIGxldCBwaWxsRWwgPSBudWxsOwogIGxldCBwaWxsVGV4dEVsID0gbnVsbDsKICBsZXQgcGlsbEJ0bkVsID0gbnVsbDsKCiAgY29uc3Qgc2xlZXAgPSAobXMpID0+CiAgICBuZXcgUHJvbWlzZSgocmVzb2x2ZSkgPT4gewogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSwgKCkgPT4gewogICAgICAgICAgaWYgKGNocm9tZS5ydW50aW1lLmxhc3RFcnJvcikgc2V0VGltZW91dChyZXNvbHZlLCBtcyk7CiAgICAgICAgICBlbHNlIHJlc29sdmUoKTsKICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoX2UpIHsKICAgICAgICBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKTsKICAgICAgfQogICAgfSk7CgogIGZ1bmN0aW9uIGJnU2VuZChwYXlsb2FkKSB7CiAgICBpZiAocGF5bG9hZCAmJiBwYXlsb2FkLnR5cGUgPT09ICJHSEVQQ0xJUF9BUEkiICYmIHBheWxvYWQuYm9keSAmJiB0eXBlb2YgcGF5bG9hZC5ib2R5ID09PSAib2JqZWN0IiAmJiAhKCJlbmdpbmUiIGluIHBheWxvYWQuYm9keSkpIHsKICAgICAgcGF5bG9hZCA9IHsgLi4ucGF5bG9hZCwgYm9keTogeyAuLi5wYXlsb2FkLmJvZHksIGVuZ2luZTogImZsb3ciIH0gfTsKICAgIH0KICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSkgPT4gewogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoY2hyb21lLnJ1bnRpbWUubGFzdEVycm9yKSB7CiAgICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBjaHJvbWUucnVudGltZS5sYXN0RXJyb3IubWVzc2FnZSB9KTsKICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgIHJlc29sdmUocmVzcCB8fCB7IG9rOiBmYWxzZSwgZXJyb3I6ICJlbXB0eSByZXNwb25zZSIgfSk7CiAgICAgICAgICB9CiAgICAgICAgfSk7CiAgICAgIH0gY2F0Y2ggKGUpIHsKICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogU3RyaW5nKGUpIH0pOwogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWZsb3ctcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgdG9wOiAiMTRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI3cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTMsIDI1LCAzOCwgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDU2LCAxODksIDI0OCwgMC42NSkiLAogICAgICBjb2xvcjogIiNmMGY5ZmYiLAogICAgICBmb250RmFtaWx5OiAiLWFwcGxlLXN5c3RlbSwgQmxpbmtNYWNTeXN0ZW1Gb250LCBzYW5zLXNlcmlmIiwKICAgICAgZm9udFNpemU6ICIxMnB4IiwKICAgICAgZm9udFdlaWdodDogIjYwMCIsCiAgICAgIGJveFNoYWRvdzogIjAgMTBweCAzMHB4IHJnYmEoMCwwLDAsMC40NSkiLAogICAgICBiYWNrZHJvcEZpbHRlcjogImJsdXIoMTBweCkiLAogICAgfSk7CiAgICBwaWxsVGV4dEVsID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgic3BhbiIpOwogICAgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9ICLwn4yKIEdoZXBDbGlwIEZsb3cgdjEuOC40OiDEkGFuZyBr4bq/dCBu4buRaS4uLiI7CiAgICBwaWxsQnRuRWwgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJidXR0b24iKTsKICAgIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9ICLij7giOwogICAgcGlsbEJ0bkVsLnRpdGxlID0gIlThuqFtIGThu6tuZyAvIFRp4bq/cCB04bulYyAvIMSQ4buVaSBuaWNrIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDU2LCAxODksIDI0OCwgMC40NSkiLAogICAgICBiYWNrZ3JvdW5kOiAicmdiYSg1NiwgMTg5LCAyNDgsIDAuMTgpIiwKICAgICAgY29sb3I6ICIjN2RkM2ZjIiwKICAgICAgYm9yZGVyUmFkaXVzOiAiOTk5cHgiLAogICAgICBwYWRkaW5nOiAiMnB4IDhweCIsCiAgICAgIGN1cnNvcjogInBvaW50ZXIiLAogICAgICBmb250U2l6ZTogIjExcHgiLAogICAgICBmb250V2VpZ2h0OiAiNzAwIiwKICAgIH0pOwogICAgcGlsbEJ0bkVsLmFkZEV2ZW50TGlzdGVuZXIoImNsaWNrIiwgYXN5bmMgKCkgPT4gewogICAgICBpZiAocGlsbEJ0bkVsLnRleHRDb250ZW50ID09PSAi4pqhIikgewogICAgICAgIHNldFBpbGwoIuKaoSDEkGFuZyBjaHV54buDbiBzYW5nIG5pY2sgRmxvdyBuw6B5Li4uIiwgIuKPuCIpOwogICAgICAgIGxvY2FsUGF1c2VkID0gZmFsc2U7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvdGFrZW92ZXIiLCBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICAgIGxvY2FsUGF1c2VkID0gIWxvY2FsUGF1c2VkOwogICAgICBpZiAobG9jYWxQYXVzZWQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9wYXVzZSIsIGJvZHk6IHsgcmVhc29uOiAiVOG6oW0gZOG7q25nIHThu6sgdGFiIEdvb2dsZSBGbG93IiB9IH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBHaGVwQ2xpcCBGbG93OiDEkMOjIHThuqFtIGThu6tuZyIsICLilrYiKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9yZXN1bWUiLCBib2R5OiB7fSB9KTsKICAgICAgICBzZXRQaWxsKCLwn4yKIEdoZXBDbGlwIEZsb3c6IMSQw6MgdGnhur9wIHThu6VjLi4uIiwgIuKPuCIpOwogICAgICB9CiAgICB9KTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsVGV4dEVsKTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsQnRuRWwpOwogICAgZG9jdW1lbnQuYm9keS5hcHBlbmRDaGlsZChwaWxsRWwpOwogIH0KCiAgZnVuY3Rpb24gc2V0UGlsbCh0ZXh0LCBidG5UZXh0KSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBpZiAocGlsbFRleHRFbCkgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9IHRleHQ7CiAgICBpZiAoYnRuVGV4dCAmJiBwaWxsQnRuRWwpIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9IGJ0blRleHQ7CiAgfQoKICBmdW5jdGlvbiBiYXNlNjRUb0Jsb2IoYjY0LCBtaW1lKSB7CiAgICBjb25zdCBiaW4gPSBhdG9iKGI2NCk7CiAgICBjb25zdCBhcnIgPSBuZXcgVWludDhBcnJheShiaW4ubGVuZ3RoKTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgYmluLmxlbmd0aDsgaSsrKSBhcnJbaV0gPSBiaW4uY2hhckNvZGVBdChpKTsKICAgIHJldHVybiBuZXcgQmxvYihbYXJyXSwgeyB0eXBlOiBtaW1lIH0pOwogIH0KCiAgZnVuY3Rpb24gYmxvYlRvQmFzZTY0KGJsb2IpIHsKICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSwgcmVqZWN0KSA9PiB7CiAgICAgIGNvbnN0IHJlYWRlciA9IG5ldyBGaWxlUmVhZGVyKCk7CiAgICAgIHJlYWRlci5vbmxvYWRlbmQgPSAoKSA9PiByZXNvbHZlKFN0cmluZyhyZWFkZXIucmVzdWx0IHx8ICIiKSk7CiAgICAgIHJlYWRlci5vbmVycm9yID0gcmVqZWN0OwogICAgICByZWFkZXIucmVhZEFzRGF0YVVSTChibG9iKTsKICAgIH0pOwogIH0KCiAgZnVuY3Rpb24gcXVlcnlBbGxEZWVwKHNlbGVjdG9yLCByb290ID0gZG9jdW1lbnQpIHsKICAgIGNvbnN0IG91dCA9IFtdOwogICAgY29uc3Qgd2FsayA9IChub2RlKSA9PiB7CiAgICAgIGlmICghbm9kZSB8fCAhbm9kZS5xdWVyeVNlbGVjdG9yQWxsKSByZXR1cm47CiAgICAgIHRyeSB7CiAgICAgICAgbm9kZS5xdWVyeVNlbGVjdG9yQWxsKHNlbGVjdG9yKS5mb3JFYWNoKChlbCkgPT4gb3V0LnB1c2goZWwpKTsKICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICAgIHRyeSB7CiAgICAgICAgbm9kZS5xdWVyeVNlbGVjdG9yQWxsKCIqIikuZm9yRWFjaCgoZWwpID0+IHsKICAgICAgICAgIGlmIChlbC5zaGFkb3dSb290KSB3YWxrKGVsLnNoYWRvd1Jvb3QpOwogICAgICAgIH0pOwogICAgICB9IGNhdGNoIChfZSkge30KICAgIH07CiAgICB3YWxrKHJvb3QpOwogICAgcmV0dXJuIG91dDsKICB9CgogIGZ1bmN0aW9uIGlzVmlzaWJsZShlbCkgewogICAgaWYgKCFlbCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgcmV0dXJuIHIud2lkdGggPiAwICYmIHIuaGVpZ2h0ID4gMDsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHRydXN0ZWRDbGlja0VsKGVsKSB7CiAgICBpZiAoIWVsKSByZXR1cm4gZmFsc2U7CiAgICB0cnkgeyBlbC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKF9lKSB7fQogICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgY29uc3QgY3ggPSBNYXRoLnJvdW5kKHIubGVmdCArIHIud2lkdGggLyAyKTsKICAgIGNvbnN0IGN5ID0gTWF0aC5yb3VuZChyLnRvcCArIHIuaGVpZ2h0IC8gMik7CiAgICBjb25zdCByZXMgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfVFJVU1RFRF9DTElDSyIsIHg6IGN4LCB5OiBjeSB9KTsKICAgIGlmIChyZXMgJiYgcmVzLm9rKSByZXR1cm4gdHJ1ZTsKICAgIC8vIEZhbGxiYWNrIGlmIGRlYnVnZ2VyIGF0dGFjaCB3YXMgZGVjbGluZWQvYnVzeQogICAgY2xpY2tFbChlbCk7CiAgICByZXR1cm4gdHJ1ZTsKICB9CgogIGZ1bmN0aW9uIGNsaWNrRWwoZWwpIHsKICAgIGlmICghZWwpIHJldHVybiBmYWxzZTsKICAgIHRyeSB7IGVsLnNjcm9sbEludG9WaWV3KHsgYmxvY2s6ICJuZWFyZXN0IiB9KTsgfSBjYXRjaCAoX2UpIHt9CiAgICB0cnkgewogICAgICBjb25zdCByID0gZWwuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGNvbnN0IGN4ID0gci5sZWZ0ICsgci53aWR0aCAvIDI7CiAgICAgIGNvbnN0IGN5ID0gci50b3AgKyByLmhlaWdodCAvIDI7CiAgICAgIGNvbnN0IG9wdHMgPSB7IGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUsIGNvbXBvc2VkOiB0cnVlLCB2aWV3OiB3aW5kb3csIGNsaWVudFg6IGN4LCBjbGllbnRZOiBjeSwgYnV0dG9uOiAwLCBidXR0b25zOiAxIH07CiAgICAgIGVsLmZvY3VzICYmIGVsLmZvY3VzKCk7CiAgICAgIGVsLmRpc3BhdGNoRXZlbnQobmV3IFBvaW50ZXJFdmVudCgicG9pbnRlcmRvd24iLCBvcHRzKSk7CiAgICAgIGVsLmRpc3BhdGNoRXZlbnQobmV3IE1vdXNlRXZlbnQoIm1vdXNlZG93biIsIG9wdHMpKTsKICAgICAgZWwuZGlzcGF0Y2hFdmVudChuZXcgUG9pbnRlckV2ZW50KCJwb2ludGVydXAiLCB7IC4uLm9wdHMsIGJ1dHRvbnM6IDAgfSkpOwogICAgICBlbC5kaXNwYXRjaEV2ZW50KG5ldyBNb3VzZUV2ZW50KCJtb3VzZXVwIiwgeyAuLi5vcHRzLCBidXR0b25zOiAwIH0pKTsKICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgZWwuY2xpY2soKTsKICAgIHJldHVybiB0cnVlOwogIH0KCiAgZnVuY3Rpb24gZ2V0UHJvbXB0SW5wdXQoKSB7CiAgICAvLyBQcmVmZXIgdmlzaWJsZSB0ZXh0YXJlYSBvciBjb250ZW50ZWRpdGFibGUgaW4gdGhlIGxvd2VyIGhhbGYgb2YgdGhlIHZpZXdwb3J0IChGbG93J3MgYm90dG9tIHByb21wdCBiYXIpCiAgICBjb25zdCBjYW5kcyA9IEFycmF5LmZyb20oCiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ3RleHRhcmVhLCBkaXZbY29udGVudGVkaXRhYmxlPSJ0cnVlIl1bcm9sZT0idGV4dGJveCJdLCBkaXZbY29udGVudGVkaXRhYmxlPSJ0cnVlIl0nKQogICAgKS5maWx0ZXIoKGVsKSA9PiB7CiAgICAgIGlmICghaXNWaXNpYmxlKGVsKSkgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCBwaCA9ICgoZWwuZ2V0QXR0cmlidXRlKCJwbGFjZWhvbGRlciIpIHx8ICIiKSArICIgIiArIChlbC5nZXRBdHRyaWJ1dGUoImFyaWEtbGFiZWwiKSB8fCAiIikpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGlmIChwaC5pbmNsdWRlcygidMOsbSBraeG6v20iKSB8fCBwaC5pbmNsdWRlcygic2VhcmNoIikpIHJldHVybiBmYWxzZTsKICAgICAgcmV0dXJuIHRydWU7CiAgICB9KTsKICAgIGlmICghY2FuZHMubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIFByZWZlciB0aGUgb25lIGxvd2VzdCBvbiBzY3JlZW4gKHByb21wdCBjb21wb3NlciBiYXIpCiAgICBjYW5kcy5zb3J0KChhLCBiKSA9PiBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLnRvcCAtIGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkudG9wKTsKICAgIHJldHVybiBjYW5kc1swXTsKICB9CgogIGZ1bmN0aW9uIGdldENvbXBvc2VyQ29udGFpbmVyKHByb21wdEVsKSB7CiAgICBpZiAoIXByb21wdEVsKSByZXR1cm4gZG9jdW1lbnQuYm9keTsKICAgIGxldCBjdXIgPSBwcm9tcHRFbC5wYXJlbnRFbGVtZW50OwogICAgbGV0IGJlc3QgPSBjdXIgfHwgZG9jdW1lbnQuYm9keTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgMTAgJiYgY3VyICYmIGN1ciAhPT0gZG9jdW1lbnQuYm9keTsgaSsrKSB7CiAgICAgIGNvbnN0IHIgPSBjdXIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGlmIChyLmhlaWdodCA+IE1hdGgubWluKDYyMCwgd2luZG93LmlubmVySGVpZ2h0ICogMC44NSkpIGJyZWFrOwogICAgICBjb25zdCBidG5zID0gcXVlcnlBbGxEZWVwKCJidXR0b24sIFtyb2xlPVwiYnV0dG9uXCJdIiwgY3VyKS5maWx0ZXIoaXNWaXNpYmxlKTsKICAgICAgaWYgKGJ0bnMubGVuZ3RoID49IDIpIGJlc3QgPSBjdXI7CiAgICAgIGNvbnN0IGhhc1Rvb2xiYXIgPSBidG5zLnNvbWUoKGIpID0+IHsKICAgICAgICBjb25zdCB0ID0gKGIuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgICByZXR1cm4gdC5pbmNsdWRlcygidGnDqnUgY2h14bqpbiIpIHx8IHQuaW5jbHVkZXMoInN0YW5kYXJkIikgfHwgdC5pbmNsdWRlcygib21uaSIpIHx8IHQgPT09ICIrIiB8fCB0ID09PSAiYWRkIjsKICAgICAgfSk7CiAgICAgIGlmIChoYXNUb29sYmFyICYmIGJ0bnMubGVuZ3RoID49IDMpIHJldHVybiBjdXI7CiAgICAgIGN1ciA9IGN1ci5wYXJlbnRFbGVtZW50OwogICAgfQogICAgcmV0dXJuIGJlc3Q7CiAgfQoKICBmdW5jdGlvbiBmaW5kQWRkQnV0dG9uKGNvbXBvc2VyQm94KSB7CiAgICBjb25zdCBidG5zID0gQXJyYXkuZnJvbShjb21wb3NlckJveC5xdWVyeVNlbGVjdG9yQWxsKCJidXR0b24iKSkuZmlsdGVyKGlzVmlzaWJsZSk7CiAgICBjb25zdCBib3hSZWN0ID0gY29tcG9zZXJCb3guZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAvLyBMb29rIGZvciAnKycgYnV0dG9uIG9uIHRoZSBsZWZ0IHNpZGUgb2YgdGhlIHByb21wdCBiYXIKICAgIGZvciAoY29uc3QgYiBvZiBidG5zKSB7CiAgICAgIGNvbnN0IHR4dCA9IChiLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGNvbnN0IGFyaWEgPSAoYi5nZXRBdHRyaWJ1dGUoImFyaWEtbGFiZWwiKSB8fCAiIikudG9Mb3dlckNhc2UoKTsKICAgICAgaWYgKHR4dCA9PT0gIisiIHx8IHR4dCA9PT0gImFkZCIgfHwgYXJpYS5pbmNsdWRlcygidGjDqm0iKSB8fCBhcmlhLmluY2x1ZGVzKCJhZGQiKSB8fCBhcmlhLmluY2x1ZGVzKCJhdHRhY2giKSkgewogICAgICAgIHJldHVybiBiOwogICAgICB9CiAgICB9CiAgICAvLyBGYWxsYmFjazogbGVmdC1tb3N0IGJvdHRvbSBidXR0b24gaW5zaWRlIGNvbXBvc2VyQm94CiAgICBjb25zdCBsb3dlckJ0bnMgPSBidG5zLmZpbHRlcigoYikgPT4gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5ib3R0b20gPj0gYm94UmVjdC5ib3R0b20gLSA3MCk7CiAgICBpZiAobG93ZXJCdG5zLmxlbmd0aCkgewogICAgICBsb3dlckJ0bnMuc29ydCgoYSwgYikgPT4gYS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5sZWZ0IC0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5sZWZ0KTsKICAgICAgcmV0dXJuIGxvd2VyQnRuc1swXTsKICAgIH0KICAgIHJldHVybiBudWxsOwogIH0KCiAgZnVuY3Rpb24gX2lzV2hpdGVSb3VuZFNlbmRCdG4oYikgewogICAgdHJ5IHsKICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGlmIChyLndpZHRoIDwgMjQgfHwgci53aWR0aCA+IDcyIHx8IHIuaGVpZ2h0IDwgMjQgfHwgci5oZWlnaHQgPiA3MikgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCBiZyA9IHdpbmRvdy5nZXRDb21wdXRlZFN0eWxlKGIpLmJhY2tncm91bmRDb2xvciB8fCAiIjsKICAgICAgY29uc3QgbSA9IGJnLm1hdGNoKC9yZ2JhP1woKFxkKyksXHMqKFxkKyksXHMqKFxkKykvKTsKICAgICAgaWYgKG0gJiYgTnVtYmVyKG1bMV0pID49IDIwMCAmJiBOdW1iZXIobVsyXSkgPj0gMjAwICYmIE51bWJlcihtWzNdKSA+PSAyMDApIHJldHVybiB0cnVlOwogICAgfSBjYXRjaCAoX2UpIHt9CiAgICByZXR1cm4gZmFsc2U7CiAgfQoKICBmdW5jdGlvbiBmaW5kU2VuZEJ1dHRvbihjb21wb3NlckJveCwgaW5wdXRFbCkgewogICAgY29uc3QgX2lzRXhjbHVkZWRTZW5kID0gKHR4dCkgPT4gKAogICAgICB0eHQuaW5jbHVkZXMoInThuqFvIOG6o25oIMSR4buZbmciKSB8fCB0eHQuaW5jbHVkZXMoImFuaW1hdGVkIikgfHwgdHh0LmluY2x1ZGVzKCJhbmltYXRlIikgfHwKICAgICAgdHh0LmluY2x1ZGVzKCJ0acOqdSBjaHXhuqluIikgfHwgdHh0LmluY2x1ZGVzKCJzdGFuZGFyZCIpIHx8IHR4dC5pbmNsdWRlcygidGjDoG5oIHBo4bqnbiIpIHx8CiAgICAgIHR4dC5pbmNsdWRlcygiZGVlcCB0aGlua2luZyIpIHx8IHR4dC5pbmNsdWRlcygidGhpbmtpbmciKSB8fCB0eHQuaW5jbHVkZXMoInNldHRpbmdzIikgfHwKICAgICAgdHh0LmluY2x1ZGVzKCJjw6BpIMSR4bq3dCIpIHx8IHR4dC5pbmNsdWRlcygib21uaSIpIHx8IHR4dC5pbmNsdWRlcygixJHDs25nIikgfHwKICAgICAgdHh0LmluY2x1ZGVzKCJjbG9zZSIpIHx8IHR4dC5pbmNsdWRlcygidHXhu7MgY2jhu41uIikgfHwgdHh0LmluY2x1ZGVzKCJ0w7l5IGNo4buNbiIpIHx8CiAgICAgIHR4dC5pbmNsdWRlcygibW9yZSBvcHRpb24iKSB8fCB0eHQuaW5jbHVkZXMoIm5ldyBjaGF0IikgfHwgdHh0LmluY2x1ZGVzKCJjdeG7mWMgdHLDsiBjaHV54buHbiIpCiAgICApOwoKICAgIC8vIFByaW9yaXR5IDA6IEV4YWN0IGFyaWEtbGFiZWwgT1IgTWF0ZXJpYWwgaWNvbiAoImFycm93X2ZvcndhcmQiIC8gInNlbmQiKSBpbiBsb3dlciBoYWxmIG9mIHNjcmVlbiDigJQgd29ya3MgaW4gVmlldG5hbWVzZSAmIEVuZ2xpc2ghCiAgICBjb25zdCBleGFjdFNlbmQgPSBxdWVyeUFsbERlZXAoImJ1dHRvbiwgW3JvbGU9XCJidXR0b25cIl0iKS5maW5kKChiKSA9PiB7CiAgICAgIGlmICghaXNWaXNpYmxlKGIpIHx8IGIuZGlzYWJsZWQgfHwgYi5nZXRBdHRyaWJ1dGUoImFyaWEtZGlzYWJsZWQiKSA9PT0gInRydWUiKSByZXR1cm4gZmFsc2U7CiAgICAgIGlmIChiLmNsb3Nlc3QoIiNnaGVwY2xpcC1mbG93LXBpbGwiKSkgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCByID0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKHIudG9wIDwgd2luZG93LmlubmVySGVpZ2h0ICogMC4zNSB8fCByLndpZHRoIDwgMTggfHwgci53aWR0aCA+IDc2IHx8IHIuaGVpZ2h0IDwgMTggfHwgci5oZWlnaHQgPiA3NikgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCBhcmlhID0gKGIuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBjb25zdCB0eHQgPSAoYi5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICBpZiAoX2lzRXhjbHVkZWRTZW5kKGFyaWEgKyAiICIgKyB0eHQpKSByZXR1cm4gZmFsc2U7CiAgICAgIGlmICgKICAgICAgICBhcmlhID09PSAiYuG6r3QgxJHhuqd1IHThuqFvIiB8fCBhcmlhLmluY2x1ZGVzKCJi4bqvdCDEkeG6p3UgdOG6oW8iKSB8fAogICAgICAgIGFyaWEgPT09ICJzdGFydCBjcmVhdGluZyIgfHwgYXJpYS5pbmNsdWRlcygic3RhcnQgY3JlYXRpbmciKSB8fAogICAgICAgIGFyaWEgPT09ICJjcmVhdGUiIHx8IGFyaWEgPT09ICJnZW5lcmF0ZSIgfHwgYXJpYSA9PT0gInN1Ym1pdCIgfHwKICAgICAgICBhcmlhID09PSAic2VuZCIgfHwgYXJpYSA9PT0gInNlbmQgcHJvbXB0IiB8fCBhcmlhID09PSAiZ+G7rWkiCiAgICAgICkgcmV0dXJuIHRydWU7CiAgICAgIGlmICh0eHQgPT09ICJhcnJvd19mb3J3YXJkIiB8fCB0eHQgPT09ICJzZW5kIiB8fCB0eHQgPT09ICJhcnJvd191cHdhcmQiIHx8IHR4dCA9PT0gIuKGkiIpIHJldHVybiB0cnVlOwogICAgICByZXR1cm4gZmFsc2U7CiAgICB9KTsKICAgIGlmIChleGFjdFNlbmQpIHJldHVybiBleGFjdFNlbmQ7CgogICAgLy8gUHJpb3JpdHkgMTogQm90dG9tLXJpZ2h0IHJvdW5kIGljb24gYnV0dG9uIGluc2lkZSBjb21wb3NlckJveCAob3IgcmlnaHQgYmVsb3cgaW5wdXRFbCkKICAgIGNvbnN0IGlucCA9IGlucHV0RWwgfHwgZ2V0UHJvbXB0SW5wdXQoKTsKICAgIGNvbnN0IGlyID0gaW5wID8gaW5wLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpIDogY29tcG9zZXJCb3guZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCBiciA9IGNvbXBvc2VyQm94ID8gY29tcG9zZXJCb3guZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkgOiBpcjsKICAgIGNvbnN0IG1pblkgPSBNYXRoLm1heCh3aW5kb3cuaW5uZXJIZWlnaHQgKiAwLjQsIE1hdGgubWluKGlyLmJvdHRvbSAtIDU1LCBici5ib3R0b20gLSA3NSkpOwogICAgY29uc3QgbWF4WSA9IE1hdGgubWF4KGlyLmJvdHRvbSwgYnIuYm90dG9tKSArIDEyMDsKICAgIGNvbnN0IG1pblggPSBNYXRoLm1pbihpci5sZWZ0ICsgaXIud2lkdGggKiAwLjU1LCBici5sZWZ0ICsgYnIud2lkdGggKiAwLjU1KTsKICAgIGNvbnN0IG1heFggPSBNYXRoLm1heChpci5yaWdodCwgYnIucmlnaHQpICsgNzA7CgogICAgY29uc3QgYWxsID0gcXVlcnlBbGxEZWVwKCJidXR0b24sIFtyb2xlPVwiYnV0dG9uXCJdLCBbdGFiaW5kZXg9XCIwXCJdIikuZmlsdGVyKChiKSA9PiB7CiAgICAgIGlmICghaXNWaXNpYmxlKGIpIHx8IGIuZGlzYWJsZWQgfHwgYi5nZXRBdHRyaWJ1dGUoImFyaWEtZGlzYWJsZWQiKSA9PT0gInRydWUiKSByZXR1cm4gZmFsc2U7CiAgICAgIGlmIChiLmNsb3Nlc3QoIiNnaGVwY2xpcC1mbG93LXBpbGwiKSkgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCByID0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKHIudG9wIDwgbWluWSB8fCByLnRvcCA+IG1heFkpIHJldHVybiBmYWxzZTsKICAgICAgaWYgKHIubGVmdCA8IG1pblggfHwgci5yaWdodCA+IG1heFgpIHJldHVybiBmYWxzZTsKICAgICAgaWYgKHIud2lkdGggPCAxOCB8fCByLndpZHRoID4gNzYgfHwgci5oZWlnaHQgPCAxOCB8fCByLmhlaWdodCA+IDc2KSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHR4dCA9ICgoYi5pbm5lclRleHQgfHwgIiIpICsgIiAiICsgKGIuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpKS50b0xvd2VyQ2FzZSgpOwogICAgICBpZiAoX2lzRXhjbHVkZWRTZW5kKHR4dCkpIHJldHVybiBmYWxzZTsKICAgICAgcmV0dXJuIHRydWU7CiAgICB9KTsKICAgIGlmICghYWxsLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICBhbGwuc29ydCgoYSwgYikgPT4gKGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCkucmlnaHQgLSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLnJpZ2h0KSB8fCAoYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKS5ib3R0b20gLSBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmJvdHRvbSkpOwogICAgcmV0dXJuIGFsbFswXTsKICB9CgogIGZ1bmN0aW9uIGZpbmRCdXR0b25CeVRleHQocGF0dGVybnMpIHsKICAgIGNvbnN0IGVscyA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnYnV0dG9uLCBbcm9sZT0iYnV0dG9uIl0nKSkuZmlsdGVyKGlzVmlzaWJsZSk7CiAgICBmb3IgKGNvbnN0IGVsIG9mIGVscykgewogICAgICBjb25zdCB0ID0gKGVsLmlubmVyVGV4dCB8fCBlbC50ZXh0Q29udGVudCB8fCAiIikucmVwbGFjZSgvXHMrL2csICIgIikudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGNvbnN0IGEgPSAoZWwuZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgIiIpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGZvciAoY29uc3QgcGF0IG9mIHBhdHRlcm5zKSB7CiAgICAgICAgaWYgKHQuaW5jbHVkZXMocGF0KSB8fCBhLmluY2x1ZGVzKHBhdCkpIHJldHVybiBlbDsKICAgICAgfQogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBnZXRDb21wb3NlclRodW1iSW1ncyhjb21wb3NlckJveCkgewogICAgcmV0dXJuIHF1ZXJ5QWxsRGVlcCgiaW1nIiwgY29tcG9zZXJCb3gpLmZpbHRlcigoaW0pID0+IHsKICAgICAgY29uc3QgciA9IGltLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICByZXR1cm4gci53aWR0aCA+PSAyNCAmJiByLndpZHRoIDw9IDEyMCAmJiByLmhlaWdodCA+PSAyNCAmJiByLmhlaWdodCA8PSAxMjA7CiAgICB9KTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIG9wZW5OZXdGbG93Q2hhdCgpIHsKICAgIC8vIEFMV0FZUyBjbGljayB0aGUgIisiIGJ1dHRvbiByaWdodCBuZXh0IHRvICJDdeG7mWMgdHLDsiBjaHV54buHbiIgaW4gdGhlIGxlZnQgc2lkZWJhciBzbyBFVkVSWSBpbWFnZSBzdGFydHMgaW4gYSAxMDAlIGZyZXNoIGNoYXQhCiAgICBjb25zdCBjaGF0TGJsID0gcXVlcnlBbGxEZWVwKCJkaXYsIHNwYW4sIHAsIGJ1dHRvbiwgYSIpLmZpbmQoKGVsKSA9PiB7CiAgICAgIGlmICghaXNWaXNpYmxlKGVsKSB8fCBlbC5jaGlsZHJlbi5sZW5ndGggPiAzKSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHIgPSBlbC5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKHIubGVmdCA+IDI4MCB8fCByLmhlaWdodCA+IDU1KSByZXR1cm4gZmFsc2U7CiAgICAgIGNvbnN0IHQgPSAoZWwuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgcmV0dXJuIHQgPT09ICJjdeG7mWMgdHLDsiBjaHV54buHbiIgfHwgdCA9PT0gImNoYXRzIiB8fCB0ID09PSAiY29udmVyc2F0aW9ucyI7CiAgICB9KTsKICAgIGlmICghY2hhdExibCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgY3IgPSBjaGF0TGJsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgY29uc3Qgcm93QnRucyA9IHF1ZXJ5QWxsRGVlcCgiYnV0dG9uLCBbcm9sZT1cImJ1dHRvblwiXSIpLmZpbHRlcigoYikgPT4gewogICAgICBpZiAoIWlzVmlzaWJsZShiKSkgcmV0dXJuIGZhbHNlOwogICAgICBjb25zdCByID0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKE1hdGguYWJzKChyLnRvcCArIHIuaGVpZ2h0IC8gMikgLSAoY3IudG9wICsgY3IuaGVpZ2h0IC8gMikpID4gMjYpIHJldHVybiBmYWxzZTsKICAgICAgaWYgKHIubGVmdCA8IGNyLnJpZ2h0IC0gMTIgfHwgci5sZWZ0ID4gY3IucmlnaHQgKyAxNDApIHJldHVybiBmYWxzZTsKICAgICAgcmV0dXJuIHIud2lkdGggPD0gNDggJiYgci5oZWlnaHQgPD0gNDg7CiAgICB9KTsKICAgIGlmICghcm93QnRucy5sZW5ndGgpIHJldHVybiBmYWxzZTsKICAgIC8vIFRoZSAiKyIgYnV0dG9uIGlzIEFMV0FZUyB0aGUgbGVmdC1tb3N0IGljb24gaW1tZWRpYXRlbHkgdG8gdGhlIHJpZ2h0IG9mICJDdeG7mWMgdHLDsiBjaHV54buHbiIgKGJlZm9yZSB0aGUgIl4iIGNoZXZyb24hKQogICAgcm93QnRucy5zb3J0KChhLCBiKSA9PiBhLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmxlZnQgLSBiLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpLmxlZnQpOwogICAgY2xpY2tFbChyb3dCdG5zWzBdKTsKICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBjbGVhckxlZnRvdmVyQXR0YWNobWVudHMoY29tcG9zZXJCb3gpIHsKICAgIC8vIFRyeSBjbGlja2luZyB0aGUgcmVtb3ZlL1ggYnV0dG9uIGRpcmVjdGx5IG9uIGFueSBsZWZ0b3ZlciBhdHRhY2hlZCB0aHVtYm5haWwKICAgIGZvciAobGV0IHJvdW5kID0gMDsgcm91bmQgPCA1OyByb3VuZCsrKSB7CiAgICAgIGNvbnN0IGJveE5vdyA9IGdldENvbXBvc2VyQ29udGFpbmVyKGdldFByb21wdElucHV0KCkgfHwgY29tcG9zZXJCb3gpOwogICAgICBjb25zdCB0aHVtYnMgPSBnZXRDb21wb3NlclRodW1iSW1ncyhib3hOb3cpOwogICAgICBpZiAoIXRodW1icy5sZW5ndGgpIGJyZWFrOwogICAgICBsZXQgcmVtb3ZlZE9uZSA9IGZhbHNlOwogICAgICBmb3IgKGNvbnN0IGltIG9mIHRodW1icykgewogICAgICAgIHRyeSB7IGltLmRpc3BhdGNoRXZlbnQobmV3IE1vdXNlRXZlbnQoIm1vdXNlZW50ZXIiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOyB9IGNhdGNoIChfZSkge30KICAgICAgICBhd2FpdCBzbGVlcCgxNTApOwogICAgICAgIGNvbnN0IHdyYXAgPSBpbS5wYXJlbnRFbGVtZW50ICYmIGltLnBhcmVudEVsZW1lbnQucGFyZW50RWxlbWVudCA/IGltLnBhcmVudEVsZW1lbnQucGFyZW50RWxlbWVudCA6IGltLnBhcmVudEVsZW1lbnQ7CiAgICAgICAgaWYgKHdyYXApIHsKICAgICAgICAgIGNvbnN0IHJtQnRuID0gcXVlcnlBbGxEZWVwKCJidXR0b24sIFtyb2xlPVwiYnV0dG9uXCJdIiwgd3JhcCkuZmluZCgoYikgPT4gaXNWaXNpYmxlKGIpKTsKICAgICAgICAgIGlmIChybUJ0bikgewogICAgICAgICAgICBybUJ0bi5jbGljaygpOwogICAgICAgICAgICByZW1vdmVkT25lID0gdHJ1ZTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoMzUwKTsKICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICB9CiAgICAgICAgfQogICAgICB9CiAgICAgIGlmICghcmVtb3ZlZE9uZSkgYnJlYWs7CiAgICB9CiAgfQoKICBmdW5jdGlvbiBnZXRGbG93UHJvZ3Jlc3NQZXJjZW50KCkgewogICAgLy8gRGV0ZWN0IEZsb3cgZ2VuZXJhdGluZyBjYXJkIG92ZXJsYXkgbGlrZSAiNDAlIiwgIjc1JSIgaW4gdGhlIGdhbGxlcnkKICAgIGNvbnN0IGVscyA9IHF1ZXJ5QWxsRGVlcCgiZGl2LCBzcGFuLCBwIik7CiAgICBmb3IgKGNvbnN0IGVsIG9mIGVscykgewogICAgICBpZiAoZWwuY2hpbGRyZW4ubGVuZ3RoID4gMCB8fCAhaXNWaXNpYmxlKGVsKSkgY29udGludWU7CiAgICAgIGNvbnN0IHQgPSAoZWwudGV4dENvbnRlbnQgfHwgIiIpLnRyaW0oKTsKICAgICAgaWYgKC9eXGR7MSwyfSUkLy50ZXN0KHQpKSB7CiAgICAgICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgIGlmIChyLnRvcCA8IHdpbmRvdy5pbm5lckhlaWdodCAqIDAuNzUpIHJldHVybiB0OwogICAgICB9CiAgICB9CiAgICByZXR1cm4gIiI7CiAgfQoKICBmdW5jdGlvbiBzZXRQcm9tcHRUZXh0KGlucHV0RWwsIHRleHQpIHsKICAgIGlucHV0RWwuZm9jdXMoKTsKICAgIGlmIChpbnB1dEVsLnRhZ05hbWUgPT09ICJURVhUQVJFQSIgfHwgaW5wdXRFbC50YWdOYW1lID09PSAiSU5QVVQiKSB7CiAgICAgIGNvbnN0IHByb3RvID0gaW5wdXRFbC50YWdOYW1lID09PSAiVEVYVEFSRUEiID8gd2luZG93LkhUTUxUZXh0QXJlYUVsZW1lbnQucHJvdG90eXBlIDogd2luZG93LkhUTUxJbnB1dEVsZW1lbnQucHJvdG90eXBlOwogICAgICBjb25zdCBzZXR0ZXIgPSBPYmplY3QuZ2V0T3duUHJvcGVydHlEZXNjcmlwdG9yKHByb3RvLCAidmFsdWUiKS5zZXQ7CiAgICAgIHNldHRlci5jYWxsKGlucHV0RWwsIHRleHQpOwogICAgICBpbnB1dEVsLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIGlucHV0RWwuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImNoYW5nZSIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIHJldHVybjsKICAgIH0KICAgIHRyeSB7CiAgICAgIGNvbnN0IHNlbCA9IHdpbmRvdy5nZXRTZWxlY3Rpb24oKTsKICAgICAgY29uc3QgcmFuZ2UgPSBkb2N1bWVudC5jcmVhdGVSYW5nZSgpOwogICAgICByYW5nZS5zZWxlY3ROb2RlQ29udGVudHMoaW5wdXRFbCk7CiAgICAgIHNlbC5yZW1vdmVBbGxSYW5nZXMoKTsKICAgICAgc2VsLmFkZFJhbmdlKHJhbmdlKTsKICAgICAgZG9jdW1lbnQuZXhlY0NvbW1hbmQoImRlbGV0ZSIsIGZhbHNlKTsKICAgICAgY29uc3Qgb2sgPSBkb2N1bWVudC5leGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIsIGZhbHNlLCB0ZXh0KTsKICAgICAgaWYgKG9rICYmIChpbnB1dEVsLmlubmVyVGV4dCB8fCAiIikudHJpbSgpLmxlbmd0aCA+PSBNYXRoLm1pbigxMCwgdGV4dC5sZW5ndGgpKSB7CiAgICAgICAgaW5wdXRFbC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICAgIHJldHVybjsKICAgICAgfQogICAgfSBjYXRjaCAoX2UpIHt9CiAgICBpbnB1dEVsLnRleHRDb250ZW50ID0gdGV4dDsKICAgIGlucHV0RWwuZGlzcGF0Y2hFdmVudChuZXcgSW5wdXRFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUsIGlucHV0VHlwZTogImluc2VydFRleHQiLCBkYXRhOiB0ZXh0IH0pKTsKICB9CgogIGZ1bmN0aW9uIGlzR2FsbGVyeUdlbmVyYXRlZEltZyhpbWcsIGNvbXBvc2VyQm94KSB7CiAgICBpZiAoIWltZyB8fCAhaW1nLnNyYykgcmV0dXJuIGZhbHNlOwogICAgY29uc3Qgc3JjID0gaW1nLnNyYzsKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiZGF0YTppbWFnZS9zdmciKSB8fCBzcmMuaW5jbHVkZXMoImZhdmljb24iKSB8fCBzcmMuaW5jbHVkZXMoImF2YXRhciIpIHx8IHNyYy5pbmNsdWRlcygiZ29vZ2xldXNlcmNvbnRlbnQuY29tL2EvIikpIHsKICAgICAgcmV0dXJuIGZhbHNlOwogICAgfQogICAgaWYgKGltZy5jbG9zZXN0KCJuYXYiKSB8fCBpbWcuY2xvc2VzdCgiYXNpZGUiKSB8fCBpbWcuY2xvc2VzdCgnW3JvbGU9ImRpYWxvZyJdJykgfHwgaW1nLmNsb3Nlc3QoIiNnaGVwY2xpcC1mbG93LXBpbGwiKSkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgciA9IGltZy5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgIC8vIEV4Y2x1ZGUgdGlueSBzcXVhcmUgdGh1bWJuYWlscyBpbnNpZGUgdGhlIHByb21wdCBib3gsIGJ1dCBBTExPVyBuYXJyb3cgOToxNiBwb3J0cmFpdCBjYXJkcyAod2lkdGggPj0gNTVweCwgaGVpZ2h0ID49IDg1cHgpIQogICAgaWYgKHIud2lkdGggPCA1NSB8fCByLmhlaWdodCA8IDg1KSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIGlmIChudyA8IDIwMCB8fCBuaCA8IDIwMCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwogICAgcmV0dXJuIHRydWU7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEdhbGxlcnlJbWdTcmNzKGNvbXBvc2VyQm94KSB7CiAgICBjb25zdCBzZXQgPSBuZXcgU2V0KCk7CiAgICBxdWVyeUFsbERlZXAoImltZyIpLmZvckVhY2goKGltZykgPT4gewogICAgICBpZiAoaW1nLnNyYykgc2V0LmFkZChpbWcuc3JjKTsKICAgIH0pOwogICAgcmV0dXJuIHNldDsKICB9CgogIGZ1bmN0aW9uIGZpbmROZXdlc3RGbG93SW1nKHByZVNlbmRTcmNzLCBjb21wb3NlckJveCkgewogICAgY29uc3QgZnJlc2ggPSBbXTsKICAgIGZvciAoY29uc3QgaW1nIG9mIHF1ZXJ5QWxsRGVlcCgiaW1nIikpIHsKICAgICAgaWYgKCFpbWcuY29tcGxldGUpIGNvbnRpbnVlOwogICAgICBpZiAoIWlzR2FsbGVyeUdlbmVyYXRlZEltZyhpbWcsIGNvbXBvc2VyQm94KSkgY29udGludWU7CiAgICAgIGlmIChwcmVTZW5kU3Jjcy5oYXMoaW1nLnNyYykpIGNvbnRpbnVlOwogICAgICBmcmVzaC5wdXNoKGltZyk7CiAgICB9CiAgICBpZiAoIWZyZXNoLmxlbmd0aCkgcmV0dXJuIG51bGw7CiAgICAvLyBBbHdheXMgcGljayB0aGUgVE9QLUxFRlQtTU9TVCBicmFuZC1uZXcgY2FyZCBpbiAnSMO0bSBuYXknICh3aGVyZSBGbG93IHBsYWNlcyB0aGUgZnJlc2hseSBnZW5lcmF0ZWQgaW1hZ2UhKQogICAgZnJlc2guc29ydCgoYSwgYikgPT4gewogICAgICBjb25zdCByYSA9IGEuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgIGNvbnN0IHJiID0gYi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgaWYgKE1hdGguYWJzKHJhLnRvcCAtIHJiLnRvcCkgPiA0MCkgcmV0dXJuIHJhLnRvcCAtIHJiLnRvcDsKICAgICAgcmV0dXJuIHJhLmxlZnQgLSByYi5sZWZ0OwogICAgfSk7CiAgICByZXR1cm4gZnJlc2hbMF07CiAgfQoKICBhc3luYyBmdW5jdGlvbiBleHRyYWN0SW1hZ2VBc0RhdGFVcmwoaW1nKSB7CiAgICBjb25zdCBzcmMgPSBpbWcuc3JjOwogICAgLy8gVXBncmFkZSBHb29nbGUgRmxvdyBwcmV2aWV3IHRodW1ibmFpbCBVUkxzIHRvIGZ1bGwgMUsrIHJlc29sdXRpb24hCiAgICAvLyBIYW5kbGVzOiAuLi49dzI4Ni1oNTEyLXJ3LCAuLi49dzI4Nj9hdXRodXNlcj0xLCAuLi4/dz0yODYmaD01MTIsIC4uLiZ3aWR0aD0yODYKICAgIGNvbnN0IGhpQ2FuZHMgPSBbXTsKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly8iKSkgewogICAgICBpZiAoLz0oW3doc11cZCtbXiY/XSopLy50ZXN0KHNyYykpIHsKICAgICAgICBoaUNhbmRzLnB1c2goc3JjLnJlcGxhY2UoLz0oW3doc11cZCtbXiY/XSopLywgIj1zMCIpKTsKICAgICAgfQogICAgICBpZiAoLyhbPyZdKSh3fHdpZHRoKT1cZCsvaS50ZXN0KHNyYykpIHsKICAgICAgICBoaUNhbmRzLnB1c2goc3JjLnJlcGxhY2UoLyhbPyZdKSh3fHdpZHRoKT1cZCsvZ2ksICIkMSQyPTIwNDgiKS5yZXBsYWNlKC8oWz8mXSkoaHxoZWlnaHQpPVxkKy9naSwgIiQxJDI9MjA0OCIpKTsKICAgICAgICBoaUNhbmRzLnB1c2goc3JjLnJlcGxhY2UoLyhbPyZdKSh3fHdpZHRofGh8aGVpZ2h0fHN6KT1cZCsvZ2ksICIiKS5yZXBsYWNlKC9bPyZdJC8sICIiKSk7CiAgICAgIH0KICAgIH0KICAgIGZvciAoY29uc3QgdSBvZiBoaUNhbmRzKSB7CiAgICAgIGlmICghdSB8fCB1ID09PSBzcmMpIGNvbnRpbnVlOwogICAgICB0cnkgewogICAgICAgIGNvbnN0IHJIaSA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9FWFRFUk5BTF9JTUciLCB1cmw6IHUgfSk7CiAgICAgICAgaWYgKHJIaSAmJiBySGkub2sgJiYgckhpLmI2NCAmJiBySGkuYjY0Lmxlbmd0aCA+IDgwMDAwKSB7CiAgICAgICAgICByZXR1cm4gYGRhdGE6JHtySGkubWltZSB8fCAiaW1hZ2UvcG5nIn07YmFzZTY0LCR7ckhpLmI2NH1gOwogICAgICAgIH0KICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICB9CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImJsb2I6IikgfHwgc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vZmxvdy5nb29nbGUuY29tLyIpKSB7CiAgICAgIHRyeSB7CiAgICAgICAgY29uc3QgciA9IGF3YWl0IGZldGNoKHNyYywgeyBjcmVkZW50aWFsczogImluY2x1ZGUiIH0pOwogICAgICAgIGlmIChyLm9rKSB7CiAgICAgICAgICBjb25zdCBibG9iID0gYXdhaXQgci5ibG9iKCk7CiAgICAgICAgICBpZiAoYmxvYi5zaXplID4gNDA5NikgcmV0dXJuIGF3YWl0IGJsb2JUb0Jhc2U2NChibG9iKTsKICAgICAgICB9CiAgICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgfQogICAgaWYgKHNyYy5zdGFydHNXaXRoKCJodHRwczovLyIpKSB7CiAgICAgIGNvbnN0IHIgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfRVhURVJOQUxfSU1HIiwgdXJsOiBzcmMgfSk7CiAgICAgIGlmIChyICYmIHIub2sgJiYgci5iNjQgJiYgci5iNjQubGVuZ3RoID4gNDAwMCkgewogICAgICAgIHJldHVybiBgZGF0YToke3IubWltZSB8fCAiaW1hZ2UvcG5nIn07YmFzZTY0LCR7ci5iNjR9YDsKICAgICAgfQogICAgfQogICAgdHJ5IHsKICAgICAgY29uc3QgYyA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImNhbnZhcyIpOwogICAgICBjLndpZHRoID0gaW1nLm5hdHVyYWxXaWR0aCB8fCBpbWcud2lkdGg7CiAgICAgIGMuaGVpZ2h0ID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgaW1nLmhlaWdodDsKICAgICAgY29uc3QgY3R4ID0gYy5nZXRDb250ZXh0KCIyZCIpOwogICAgICBjdHguZHJhd0ltYWdlKGltZywgMCwgMCk7CiAgICAgIGNvbnN0IGR1ID0gYy50b0RhdGFVUkwoImltYWdlL3BuZyIpOwogICAgICBpZiAoZHUgJiYgZHUubGVuZ3RoID4gNDAwMCkgcmV0dXJuIGR1OwogICAgfSBjYXRjaCAoX2UpIHt9CiAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0csOtY2ggxJHGsOG7o2MgZOG7ryBsaeG7h3Ug4bqjbmggdOG7qyBHb29nbGUgRmxvdy4iKTsKICB9CgogIGZ1bmN0aW9uIGRldGVjdEZsb3dCbG9jaygpIHsKICAgIGNvbnN0IHR4dCA9IChkb2N1bWVudC5ib2R5ICYmIGRvY3VtZW50LmJvZHkuaW5uZXJUZXh0KSA/IGRvY3VtZW50LmJvZHkuaW5uZXJUZXh0LnNsaWNlKDAsIDM1MDApLnRvTG93ZXJDYXNlKCkgOiAiIjsKICAgIGlmICh0eHQuaW5jbHVkZXMoIsSRw6MgZMO5bmcgaOG6v3QgdMOtbiBk4bulbmciKSB8fCB0eHQuaW5jbHVkZXMoIm91dCBvZiBjcmVkaXRzIikgfHwgdHh0LmluY2x1ZGVzKCJubyBjcmVkaXRzIHJlbWFpbmluZyIpKSB7CiAgICAgIHJldHVybiAiVMOgaSBraG/huqNuIEdvb2dsZSBGbG93IMSRw6MgaOG6v3QgdMOtbiBk4bulbmcgQUkg4oCUIGjDo3kgxJHhu5VpIG5pY2sgRmxvdyBy4buTaSBi4bqlbSBUaeG6v3AgdOG7pWMuIjsKICAgIH0KICAgIHJldHVybiBudWxsOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gdXBsb2FkQW5kQXR0YWNoRmxvd0ltYWdlKGZpbGUsIGNvbXBvc2VyQm94KSB7CiAgICAvLyBTdGVwIDE6IENsaWNrICcrJyBidXR0b24gdG8gb3BlbiBtZWRpYSBwaWNrZXIgcG9wdXAKICAgIGNvbnN0IGFkZEJ0biA9IGZpbmRBZGRCdXR0b24oY29tcG9zZXJCb3gpOwogICAgaWYgKCFhZGRCdG4pIHRocm93IG5ldyBFcnJvcigiS2jDtG5nIHTDrG0gdGjhuqV5IG7DunQgJysnIHRyb25nIGtodW5nIG5o4bqtcCBHb29nbGUgRmxvdy4iKTsKICAgIGNsaWNrRWwoYWRkQnRuKTsKICAgIGF3YWl0IHNsZWVwKDgwMCk7CgogICAgLy8gU3RlcCAyOiBGaW5kIDxpbnB1dCB0eXBlPSJmaWxlIj4gKEdvb2dsZSBGbG93IG1vdW50cyBpdCBpbnNpZGUgdGhlIHBpY2tlciBwb3B1cCBvciBib2R5KQogICAgbGV0IGZpbGVJbnB1dCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnaW5wdXRbdHlwZT0iZmlsZSJdJykpLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQpIHx8IG51bGw7CiAgICBpZiAoIWZpbGVJbnB1dCkgewogICAgICAvLyBXYWl0IGJyaWVmbHkgaW4gY2FzZSBwb3B1cCBtb3VudHMgaW5wdXQgbGF6aWx5CiAgICAgIGZvciAobGV0IGkgPSAwOyBpIDwgNiAmJiAhZmlsZUlucHV0OyBpKyspIHsKICAgICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgICAgIGZpbGVJbnB1dCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnaW5wdXRbdHlwZT0iZmlsZSJdJykpLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQpIHx8IG51bGw7CiAgICAgIH0KICAgIH0KCiAgICBjb25zdCBwcmVQb3B1cEltZ3MgPSBuZXcgU2V0KHF1ZXJ5QWxsRGVlcCgiaW1nIikubWFwKChpbSkgPT4gaW0uc3JjKS5maWx0ZXIoQm9vbGVhbikpOwogICAgY29uc3QgcHJlQm94SW1nU3JjcyA9IG5ldyBTZXQoZ2V0Q29tcG9zZXJUaHVtYkltZ3MoZ2V0Q29tcG9zZXJDb250YWluZXIoZ2V0UHJvbXB0SW5wdXQoKSB8fCBjb21wb3NlckJveCkpLm1hcCgoaW0pID0+IGltLnNyYykuZmlsdGVyKEJvb2xlYW4pKTsKICAgIGlmIChmaWxlSW5wdXQpIHsKICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgIGR0Lml0ZW1zLmFkZChmaWxlKTsKICAgICAgZmlsZUlucHV0LmZpbGVzID0gZHQuZmlsZXM7CiAgICAgIGZpbGVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBFdmVudCgiaW5wdXQiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBmaWxlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImNoYW5nZSIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICB9IGVsc2UgewogICAgICBjb25zdCBwRWwgPSBnZXRQcm9tcHRJbnB1dCgpOwogICAgICBpZiAocEVsKSB7CiAgICAgICAgcEVsLmZvY3VzKCk7CiAgICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgICAgZHQuaXRlbXMuYWRkKGZpbGUpOwogICAgICAgIHBFbC5kaXNwYXRjaEV2ZW50KG5ldyBDbGlwYm9hcmRFdmVudCgicGFzdGUiLCB7IGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUsIGNsaXBib2FyZERhdGE6IGR0IH0pKTsKICAgICAgfSBlbHNlIHsKICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0w6xtIHRo4bqleSDDtCB04bqjaSDhuqNuaCAoaW5wdXQgZmlsZSkgdHLDqm4gR29vZ2xlIEZsb3cuIik7CiAgICAgIH0KICAgIH0KCiAgICAvLyBTdGVwIDM6IEdvb2dsZSBGbG93IEFMV0FZUyBhdXRvLWF0dGFjaGVzIGZpbGVzIHVwbG9hZGVkIHZpYSA8aW5wdXQgdHlwZT0iZmlsZSI+IGRpcmVjdGx5IGludG8gdGhlIHByb21wdCBib3ghCiAgICAvLyBORVZFUiBjbGljayAiVGjDqm0gdsOgbyBjw6J1IGzhu4duaCIgb24gYW55IG90aGVyIHBvcHVwIGl0ZW0gKHRoYXQgY2F1c2VkIDIgaW1hZ2VzIHRvIGJlIGF0dGFjaGVkISkuCiAgICAvLyBKdXN0IGNsb3NlIHRoZSBwb3B1cCBpbW1lZGlhdGVseSB3aXRoIEVzY2FwZSBhbmQgd2FpdCBmb3IgT05MWSBvdXIgYnJhbmQtbmV3IHVwbG9hZGVkIHRodW1ibmFpbCB0byBmaW5pc2ggbG9hZGluZyEKICAgIGF3YWl0IHNsZWVwKDYwMCk7CiAgICBpZiAoZmluZEJ1dHRvbkJ5VGV4dChbInRow6ptIHbDoG8gY8OidSBs4buHbmgiLCAiYWRkIHRvIHByb21wdCJdKSkgewogICAgICBkb2N1bWVudC5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFc2NhcGUiLCBjb2RlOiAiRXNjYXBlIiwga2V5Q29kZTogMjcsIGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgfQogICAgY29uc3QgdDAgPSBEYXRlLm5vdygpOwogICAgbGV0IGF0dGFjaGVkT2sgPSBmYWxzZTsKICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdDAgPCAyMjAwMCkgewogICAgICBhd2FpdCBzbGVlcCg3MDApOwogICAgICBjb25zdCBib3hOb3cgPSBnZXRDb21wb3NlckNvbnRhaW5lcihnZXRQcm9tcHRJbnB1dCgpIHx8IGNvbXBvc2VyQm94KTsKICAgICAgY29uc3QgbmV3VGh1bWJzID0gZ2V0Q29tcG9zZXJUaHVtYkltZ3MoYm94Tm93KS5maWx0ZXIoCiAgICAgICAgKGltKSA9PiBpbS5zcmMgJiYgIXByZUJveEltZ1NyY3MuaGFzKGltLnNyYykgJiYgaW0uY29tcGxldGUgJiYgKGltLm5hdHVyYWxXaWR0aCB8fCAwKSA+IDIwCiAgICAgICk7CiAgICAgIGlmIChuZXdUaHVtYnMubGVuZ3RoKSB7CiAgICAgICAgYXR0YWNoZWRPayA9IHRydWU7CiAgICAgICAgYnJlYWs7CiAgICAgIH0KICAgIH0KCiAgICBpZiAoIWF0dGFjaGVkT2spIHsKICAgICAgdGhyb3cgbmV3IEVycm9yKCLhuqJuaCBt4bubaSB04bqjaSBsw6puIGNoxrBhIGfhuq9uIMSRw7puZyB2w6BvIMO0IGPDonUgbOG7h25oIEdvb2dsZSBGbG93ICjEkcOjIGNo4bq3biB04bqhbyBuaOG6p20g4bqjbmggY8WpISkuIik7CiAgICB9CiAgICBhd2FpdCBzbGVlcCg5MDApOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gcnVuT25lVGFzayh0YXNrKSB7CiAgICBidXN5ID0gdHJ1ZTsKICAgIGNvbnN0IGxhYmVsID0gYFske3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9XSAke3Rhc2suaW1hZ2VfbmFtZS5zbGljZSgwLCAyMil9YDsKCiAgICB0cnkgewogICAgICBjb25zdCBibG9ja2VkID0gZGV0ZWN0Rmxvd0Jsb2NrKCk7CiAgICAgIGlmIChibG9ja2VkKSB7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IGJsb2NrZWQsIHBhdXNlX3F1ZXVlOiB0cnVlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9IH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBHb29nbGUgRmxvdyBo4bq/dCB0w61uIGThu6VuZyIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIC8vIEFMV0FZUyBvcGVuIGEgYnJhbmQtbmV3IGNvbnZlcnNhdGlvbiAoIisgQ3Xhu5ljIHRyw7IgY2h1eeG7h24iKSBCRUZPUkUgRVZFUlkgSU1BR0Ugc28gRmxvdyBuZXZlciByZW1lbWJlcnMgdGhlIHByZXZpb3VzIG91dGZpdCEKICAgICAgc2V0UGlsbChg8J+MvyAke2xhYmVsfSDigKIgTeG7nyBjdeG7mWMgdHLDsiBjaHV54buHbiBt4bubaS4uLmAsICLij7giKTsKICAgICAgYXdhaXQgb3Blbk5ld0Zsb3dDaGF0KCk7CgogICAgICBjb25zdCBwcm9tcHRJbnB1dCA9IGdldFByb21wdElucHV0KCk7CiAgICAgIGlmICghcHJvbXB0SW5wdXQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogIkNoxrBhIHRo4bqleSDDtCBuaOG6rXAgR29vZ2xlIEZsb3cgKGjDo3kgbeG7nyBz4bq1biAxIGThu7Egw6FuIHRyw6puIGZsb3cuZ29vZ2xlLmNvbSkuIiwgcGF1c2VfcXVldWU6IHRydWUsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0sCiAgICAgICAgfSk7CiAgICAgICAgc2V0UGlsbCgi4o+4IEjDo3kgbeG7nyBk4buxIMOhbiBHb29nbGUgRmxvdyIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIGNvbnN0IGNvbXBvc2VyQm94ID0gZ2V0Q29tcG9zZXJDb250YWluZXIocHJvbXB0SW5wdXQpOwogICAgICBhd2FpdCBjbGVhckxlZnRvdmVyQXR0YWNobWVudHMoY29tcG9zZXJCb3gpOwoKICAgICAgc2V0UGlsbChg8J+TpCAke2xhYmVsfSDigKIgVOG6o2kg4bqjbmggbMOqbiBGbG93Li4uYCwgIuKPuCIpOwogICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAixJBhbmcgdOG6o2kg4bqjbmggc+G6o24gcGjhuqltIGzDqm4gR29vZ2xlIEZsb3cuLi4iIH0gfSk7CgogICAgICBjb25zdCBpbWdSZXNwID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0ZFVENIX0lOUFVUX0lNQUdFIiwgcGF0aDogdGFzay5pbWFnZV9wYXRoIH0pOwogICAgICBpZiAoIWltZ1Jlc3AgfHwgIWltZ1Jlc3Aub2sgfHwgIWltZ1Jlc3AuYjY0KSB7CiAgICAgICAgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgxJHhu41jIMSRxrDhu6NjIGZpbGUg4bqjbmggZ+G7kWM6ICIgKyAoaW1nUmVzcCAmJiBpbWdSZXNwLmVycm9yKSk7CiAgICAgIH0KICAgICAgY29uc3QgYmxvYiA9IGJhc2U2NFRvQmxvYihpbWdSZXNwLmI2NCwgaW1nUmVzcC5taW1lIHx8ICJpbWFnZS9qcGVnIik7CiAgICAgIGNvbnN0IGZpbGUgPSBuZXcgRmlsZShbYmxvYl0sIHRhc2suaW1hZ2VfbmFtZSwgeyB0eXBlOiBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciIH0pOwoKICAgICAgYXdhaXQgdXBsb2FkQW5kQXR0YWNoRmxvd0ltYWdlKGZpbGUsIGNvbXBvc2VyQm94KTsKCiAgICAgIC8vIFJlLXF1ZXJ5IHByb21wdCBpbnB1dCBhZnRlciBhdHRhY2hpbmcgaW1hZ2UKICAgICAgY29uc3QgYWN0aXZlSW5wdXQgPSBnZXRQcm9tcHRJbnB1dCgpIHx8IHByb21wdElucHV0OwogICAgICBjb25zdCBhY3RpdmVCb3ggPSBnZXRDb21wb3NlckNvbnRhaW5lcihhY3RpdmVJbnB1dCk7CiAgICAgIHNldFByb21wdFRleHQoYWN0aXZlSW5wdXQsIHRhc2sucHJvbXB0KTsKICAgICAgLy8gV2FpdCAzLjhzIHNvIHRoZSB1cGxvYWRlZCBzb3VyY2UgaW1hZ2UgZmluaXNoZXMgYXBwZWFyaW5nIGluICdIw7RtIG5heScgYmVmb3JlIHNuYXBzaG90dGluZyBwcmVTZW5kU3JjcyEKICAgICAgYXdhaXQgc2xlZXAoMzgwMCk7CgogICAgICAvLyBTbmFwc2hvdCBBTEwgZXhpc3RpbmcgaW1ncyBSSUdIVCBCRUZPUkUgU2VuZCAoZXhjbHVkZXMgdGhlIHVwbG9hZGVkIHByb2R1Y3QgaW1hZ2UgaW4gJ0jDtG0gbmF5JyEpCiAgICAgIGNvbnN0IHByZVNlbmRTcmNzID0gc25hcHNob3RHYWxsZXJ5SW1nU3JjcyhhY3RpdmVCb3gpOwoKICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiBGbG93IMSRYW5nIHbhur0g4bqjbmguLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICJHb29nbGUgRmxvdyDEkWFuZyB24bq9IOG6o25oLi4uIiB9IH0pOwoKICAgICAgbGV0IHNlbmRCdG4gPSBudWxsOwogICAgICBmb3IgKGxldCB3ID0gMDsgdyA8IDEwICYmICFzZW5kQnRuOyB3KyspIHsKICAgICAgICBzZW5kQnRuID0gZmluZFNlbmRCdXR0b24oYWN0aXZlQm94LCBhY3RpdmVJbnB1dCk7CiAgICAgICAgaWYgKCFzZW5kQnRuKSBhd2FpdCBzbGVlcCg0MDApOwogICAgICB9CiAgICAgIGxldCBsYXN0U2VuZERpYWcgPSAibm8tYnRuIjsKICAgICAgaWYgKHNlbmRCdG4gJiYgIXNlbmRCdG4uZGlzYWJsZWQpIHsKICAgICAgICBjb25zdCByID0gc2VuZEJ0bi5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICBjb25zdCBiVGFnID0gKHNlbmRCdG4uZ2V0QXR0cmlidXRlKCJhcmlhLWxhYmVsIikgfHwgc2VuZEJ0bi5pbm5lclRleHQgfHwgc2VuZEJ0bi50YWdOYW1lIHx8ICIiKS5yZXBsYWNlKC9ccysvZywgIiAiKS50cmltKCkuc2xpY2UoMCwgMjIpOwogICAgICAgIGxhc3RTZW5kRGlhZyA9IGBidG49JHtzZW5kQnRuLnRhZ05hbWV9OiR7YlRhZ31AJHtNYXRoLnJvdW5kKHIubGVmdCl9LCR7TWF0aC5yb3VuZChyLnRvcCl9YDsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiBgR29vZ2xlIEZsb3cgxJFhbmcgduG6vSAoJHtsYXN0U2VuZERpYWd9KS4uLmAgfSB9KTsKICAgICAgICBhd2FpdCB0cnVzdGVkQ2xpY2tFbChzZW5kQnRuKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBsYXN0U2VuZERpYWcgPSAiZW50ZXItZmFsbGJhY2siOwogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICJHb29nbGUgRmxvdyDEkWFuZyBn4butaSBi4bqxbmcgcGjDrW0gRW50ZXIuLi4iIH0gfSk7CiAgICAgICAgYWN0aXZlSW5wdXQuZm9jdXMoKTsKICAgICAgICBhY3RpdmVJbnB1dC5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFbnRlciIsIGNvZGU6ICJFbnRlciIsIGtleUNvZGU6IDEzLCB3aGljaDogMTMsIGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUgfSkpOwogICAgICAgIGFjdGl2ZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleXVwIiwgeyBrZXk6ICJFbnRlciIsIGNvZGU6ICJFbnRlciIsIGtleUNvZGU6IDEzLCB3aGljaDogMTMsIGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUgfSkpOwogICAgICB9CgogICAgICBhd2FpdCBzbGVlcCgzMDAwKTsKICAgICAgY29uc3QgdFN0YXJ0ID0gRGF0ZS5ub3coKTsKICAgICAgY29uc3QgbWF4R2VuTXMgPSAxODAwMDA7CiAgICAgIGxldCBmb3VuZEltZyA9IG51bGw7CiAgICAgIGxldCBsYXN0U3JjID0gIiI7CiAgICAgIGxldCBzdGFibGVTaW5jZSA9IDA7CiAgICAgIGxldCBsYXN0U3RhZ2VQdXNoID0gMDsKICAgICAgbGV0IHJlc2VuZFRyaWVzID0gMDsKICAgICAgbGV0IGZsb3dSZXRyeUNsaWNrcyA9IDA7CiAgICAgIGxldCBsYXN0Rmxvd1JldHJ5QXQgPSAwOwoKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0U3RhcnQgPCBtYXhHZW5NcykgewogICAgICAgIGlmIChsb2NhbFBhdXNlZCkgcmV0dXJuOwogICAgICAgIGNvbnN0IGVsYXBzZWQgPSBNYXRoLnJvdW5kKChEYXRlLm5vdygpIC0gdFN0YXJ0KSAvIDEwMDApOwoKICAgICAgICAvLyBBdXRvLWNsaWNrIEdvb2dsZSBGbG93IHRyYW5zaWVudCBlcnJvciB3aGl0ZSBidXR0b24gIlRo4butIGzhuqFpIiAvICJUcnkgYWdhaW4iICgixJDDoyB44bqjeSByYSBs4buXaS4gSMOjeSB0aOG7rSBs4bqhaS4iKQogICAgICAgIGlmIChlbGFwc2VkID49IDQgJiYgZmxvd1JldHJ5Q2xpY2tzIDwgMiAmJiAoRGF0ZS5ub3coKSAtIGxhc3RGbG93UmV0cnlBdCA+PSA4MDAwKSkgewogICAgICAgICAgY29uc3QgcmV0cnlCdG4gPSBxdWVyeUFsbERlZXAoImJ1dHRvbiwgW3JvbGU9XCJidXR0b25cIl0iKS5maW5kKChiKSA9PiB7CiAgICAgICAgICAgIGlmICghaXNWaXNpYmxlKGIpIHx8IGIuZGlzYWJsZWQpIHJldHVybiBmYWxzZTsKICAgICAgICAgICAgY29uc3QgciA9IGIuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgICAgICAgIGlmIChyLnRvcCA8IDEwMCB8fCByLmhlaWdodCA8IDI4IHx8IHIuaGVpZ2h0ID4gNjQgfHwgci53aWR0aCA8IDEyMCkgcmV0dXJuIGZhbHNlOwogICAgICAgICAgICBjb25zdCB0ID0gKGIuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgICAgICAgcmV0dXJuIHQgPT09ICJ0aOG7rSBs4bqhaSIgfHwgdCA9PT0gInRyeSBhZ2FpbiIgfHwgdCA9PT0gInJldHJ5IjsKICAgICAgICAgIH0pOwogICAgICAgICAgaWYgKHJldHJ5QnRuKSB7CiAgICAgICAgICAgIGZsb3dSZXRyeUNsaWNrcysrOwogICAgICAgICAgICBsYXN0Rmxvd1JldHJ5QXQgPSBEYXRlLm5vdygpOwogICAgICAgICAgICBzZXRQaWxsKGDihrsgJHtsYWJlbH0g4oCiIEZsb3cgYsOhbyBs4buXaSB04bqhbSwgdOG7sSBi4bqlbSBUaOG7rSBs4bqhaSAoJHtmbG93UmV0cnlDbGlja3N9LzIpLi4uYCwgIuKPuCIpOwogICAgICAgICAgICBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiBgRmxvdyBiw6FvIGzhu5dpIHThuqFtIOKAlCB04buxIGLhuqVtIFRo4butIGzhuqFpICgke2Zsb3dSZXRyeUNsaWNrc30vMikuLi5gIH0gfSk7CiAgICAgICAgICAgIGF3YWl0IHRydXN0ZWRDbGlja0VsKHJldHJ5QnRuKTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoMjUwMCk7CiAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgfQogICAgICAgIH0KCiAgICAgICAgLy8gUmV0cnkgc2VuZCBpZiBwcm9tcHQgdGV4dCBpcyBzdGlsbCBzaXR0aW5nIHVuLXNlbnQgaW4gdGhlIGJveAogICAgICAgIGlmIChlbGFwc2VkID49IDUgJiYgZWxhcHNlZCA8PSAxOCAmJiByZXNlbmRUcmllcyA8IDIpIHsKICAgICAgICAgIGNvbnN0IGlucE5vdyA9IGdldFByb21wdElucHV0KCk7CiAgICAgICAgICBjb25zdCBjdXJUeHQgPSBpbnBOb3cgPyAoaW5wTm93LnZhbHVlIHx8IGlucE5vdy5pbm5lclRleHQgfHwgIiIpLnRyaW0oKSA6ICIiOwogICAgICAgICAgaWYgKGN1clR4dC5sZW5ndGggPiAyMCkgewogICAgICAgICAgICByZXNlbmRUcmllcysrOwogICAgICAgICAgICBjb25zdCBzYjIgPSBmaW5kU2VuZEJ1dHRvbihnZXRDb21wb3NlckNvbnRhaW5lcihpbnBOb3cpLCBpbnBOb3cpOwogICAgICAgICAgICBpZiAoc2IyICYmICFzYjIuZGlzYWJsZWQpIGF3YWl0IHRydXN0ZWRDbGlja0VsKHNiMik7CiAgICAgICAgICAgIGlucE5vdy5mb2N1cygpOwogICAgICAgICAgICBpbnBOb3cuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgICAgICAgYXdhaXQgc2xlZXAoMjAwMCk7CiAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgfQogICAgICAgIH0KCiAgICAgICAgY29uc3QgcGN0U3RyID0gZ2V0Rmxvd1Byb2dyZXNzUGVyY2VudCgpOwogICAgICAgIGlmIChwY3RTdHIpIHsKICAgICAgICAgIC8vIFN0aWxsIGFjdGl2ZWx5IHJlbmRlcmluZyAoZS5nLiAiNDAlIikgLT4gTkVWRVIgZ3JhYiBhbiB1cGxvYWRlZCBzb3VyY2UgY2FyZCBlYXJseSEKICAgICAgICAgIHN0YWJsZVNpbmNlID0gMDsKICAgICAgICAgIGxhc3RTcmMgPSAiIjsKICAgICAgICAgIHNldFBpbGwoYPCfjIogJHtsYWJlbH0g4oCiIEZsb3cgxJFhbmcgduG6vSAke3BjdFN0cn0gKCR7ZWxhcHNlZH1zKS4uLmAsICLij7giKTsKICAgICAgICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgICAgICAgY29udGludWU7CiAgICAgICAgfQogICAgICAgIC8vIE9ubHkgc3RhcnQgYWNjZXB0aW5nIGEgbmV3bHkgZ2VuZXJhdGVkIGltYWdlIGFmdGVyID49IDE0cyAocHJldmVudHMgZ3JhYmJpbmcgYSBkZWxheWVkIHVwbG9hZGVkIHNvdXJjZSBpbWFnZSEpCiAgICAgICAgY29uc3QgbmV3ZXN0ID0gZWxhcHNlZCA+PSAxNCA/IGZpbmROZXdlc3RGbG93SW1nKHByZVNlbmRTcmNzLCBhY3RpdmVCb3gpIDogbnVsbDsKICAgICAgICBpZiAobmV3ZXN0KSB7CiAgICAgICAgICBpZiAobmV3ZXN0LnNyYyAhPT0gbGFzdFNyYykgewogICAgICAgICAgICBsYXN0U3JjID0gbmV3ZXN0LnNyYzsKICAgICAgICAgICAgc3RhYmxlU2luY2UgPSBEYXRlLm5vdygpOwogICAgICAgICAgfQogICAgICAgICAgaWYgKERhdGUubm93KCkgLSBzdGFibGVTaW5jZSA+PSAyODAwKSB7CiAgICAgICAgICAgIGZvdW5kSW1nID0gbmV3ZXN0OwogICAgICAgICAgICBicmVhazsKICAgICAgICAgIH0KICAgICAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJDDoyB0aOG6pXkg4bqjbmggKCR7bmV3ZXN0Lm5hdHVyYWxXaWR0aH14JHtuZXdlc3QubmF0dXJhbEhlaWdodH0pLi4uYCwgIuKPuCIpOwogICAgICAgIH0gZWxzZSB7CiAgICAgICAgICBzZXRQaWxsKGDwn4yKICR7bGFiZWx9IOKAoiBGbG93IMSRYW5nIHbhur0gKCR7ZWxhcHNlZH1zKS4uLmAsICLij7giKTsKICAgICAgICB9CgogICAgICAgIGlmIChEYXRlLm5vdygpIC0gbGFzdFN0YWdlUHVzaCA+PSA2MDAwKSB7CiAgICAgICAgICBsYXN0U3RhZ2VQdXNoID0gRGF0ZS5ub3coKTsKICAgICAgICAgIGJnU2VuZCh7CiAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwKICAgICAgICAgICAgYm9keTogewogICAgICAgICAgICAgIHRhc2tfaWQ6IHRhc2sudGFza19pZCwKICAgICAgICAgICAgICBtZXNzYWdlOiBuZXdlc3QKICAgICAgICAgICAgICAgID8gYEdvb2dsZSBGbG93IMSRw6MgduG6vSB4b25nICgke25ld2VzdC5uYXR1cmFsV2lkdGh9eCR7bmV3ZXN0Lm5hdHVyYWxIZWlnaHR9KSwgxJFhbmcgbMawdS4uLmAKICAgICAgICAgICAgICAgIDogYEdvb2dsZSBGbG93IMSRYW5nIHbhur0gKCR7ZWxhcHNlZH1zIOKAoiAke2xhc3RTZW5kRGlhZ30pLi4uYCwKICAgICAgICAgICAgfSwKICAgICAgICAgIH0pOwogICAgICAgIH0KICAgICAgICBhd2FpdCBzbGVlcCgxMjAwKTsKICAgICAgfQoKICAgICAgaWYgKCFmb3VuZEltZykgewogICAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiAiS2jDtG5nIG5o4bqtbiDEkcaw4bujYyDhuqNuaCBr4bq/dCBxdeG6oyB04burIEdvb2dsZSBGbG93ICho4bq/dCBnaeG7nSBob+G6t2MgYuG7iyB04burIGNo4buRaSkuIiwgcGF1c2VfcXVldWU6IGZhbHNlLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoYOKaoO+4jyAke2xhYmVsfSDigKIgQuG7jyBxdWEsIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgfSBlbHNlIHsKICAgICAgICBzZXRQaWxsKGDwn5K+ICR7bGFiZWx9IOKAoiBDaHXhu5l0IHBo4bqjaSDihpIgVOG6o2kgeHXhu5FuZyDihpIgMUsuLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIGNodeG7mXQgcGjhuqNpIOKGkiBU4bqjaSB4deG7kW5nIOKGkiAxSyAoS8OtY2ggdGjGsOG7m2MgZ+G7kWMpLi4uIiB9IH0pOwogICAgICAgIGNvbnN0IHNpbmNlVHMgPSBEYXRlLm5vdygpIC8gMTAwMCAtIDE7CiAgICAgICAgbGV0IHNhdmVkVmlhMUsgPSBmYWxzZTsKICAgICAgICBsZXQgZGxEaWFnID0gImluaXQiOwogICAgICAgIHRyeSB7CiAgICAgICAgICB0cnkgeyBmb3VuZEltZy5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAiY2VudGVyIiB9KTsgfSBjYXRjaCAoX2UpIHt9CiAgICAgICAgICBhd2FpdCBzbGVlcCgzMDApOwogICAgICAgICAgY29uc3QgaXIgPSBmb3VuZEltZy5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgIGNvbnN0IGN4ID0gTWF0aC5yb3VuZChpci5sZWZ0ICsgaXIud2lkdGggLyAyKTsKICAgICAgICAgIGNvbnN0IGN5ID0gTWF0aC5yb3VuZChpci50b3AgKyBpci5oZWlnaHQgLyAyKTsKCiAgICAgICAgICAvLyBTdGVwIDE6IFJlYWwgUklHSFQtQ0xJQ0sgZGlyZWN0bHkgb24gdGhlIGdlbmVyYXRlZCBpbWFnZSAtPiBvcGVucyBGbG93IGNvbnRleHQgbWVudSEKICAgICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9UUlVTVEVEX1JJR0hUX0NMSUNLIiwgeDogY3gsIHk6IGN5IH0pOwogICAgICAgICAgYXdhaXQgc2xlZXAoNzAwKTsKCiAgICAgICAgICAvLyBTdGVwIDI6IEZpbmQgIlThuqNpIHh14buRbmciIC8gIkRvd25sb2FkIiBpbiB0aGUgY29udGV4dCBtZW51CiAgICAgICAgICBjb25zdCBkbE1lbnUgPSBxdWVyeUFsbERlZXAoJ1tyb2xlPSJtZW51aXRlbSJdLCBbcm9sZT0ibWVudWl0ZW1yYWRpbyJdLCBbcm9sZT0ib3B0aW9uIl0sIGJ1dHRvbiwgW3JvbGU9ImJ1dHRvbiJdLCBsaSwgYSwgZGl2LCBzcGFuJykuZmluZCgoZWwpID0+IHsKICAgICAgICAgICAgaWYgKCFpc1Zpc2libGUoZWwpIHx8IGVsLmNoaWxkcmVuLmxlbmd0aCA+IDQpIHJldHVybiBmYWxzZTsKICAgICAgICAgICAgY29uc3QgciA9IGVsLmdldEJvdW5kaW5nQ2xpZW50UmVjdCgpOwogICAgICAgICAgICBpZiAoci5oZWlnaHQgPCAxNiB8fCByLmhlaWdodCA+IDY0IHx8IHIud2lkdGggPCA0MCB8fCByLndpZHRoID4gMzQwKSByZXR1cm4gZmFsc2U7CiAgICAgICAgICAgIGNvbnN0IHQgPSAoZWwuaW5uZXJUZXh0IHx8ICIiKS5yZXBsYWNlKC9ccysvZywgIiAiKS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgICAgICAgcmV0dXJuIHQgPT09ICJ04bqjaSB4deG7kW5nIiB8fCB0LnN0YXJ0c1dpdGgoInThuqNpIHh14buRbmciKSB8fCB0ID09PSAiZG93bmxvYWQiIHx8IHQuc3RhcnRzV2l0aCgiZG93bmxvYWQiKTsKICAgICAgICAgIH0pOwoKICAgICAgICAgIGNvbnN0IGZpbmQxS0J0biA9ICgpID0+IHF1ZXJ5QWxsRGVlcCgnW3JvbGU9Im1lbnVpdGVtIl0sIFtyb2xlPSJtZW51aXRlbXJhZGlvIl0sIFtyb2xlPSJvcHRpb24iXSwgYnV0dG9uLCBbcm9sZT0iYnV0dG9uIl0sIGxpLCBkaXYsIHNwYW4nKS5maW5kKChlbCkgPT4gewogICAgICAgICAgICBpZiAoIWlzVmlzaWJsZShlbCkgfHwgZWwuY2hpbGRyZW4ubGVuZ3RoID4gNSkgcmV0dXJuIGZhbHNlOwogICAgICAgICAgICBjb25zdCByID0gZWwuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICAgICAgICAgIGlmIChyLmhlaWdodCA8IDE4IHx8IHIuaGVpZ2h0ID4gODQgfHwgci53aWR0aCA8IDQwIHx8IHIud2lkdGggPiAzNDApIHJldHVybiBmYWxzZTsKICAgICAgICAgICAgY29uc3QgdCA9IChlbC5pbm5lclRleHQgfHwgIiIpLnJlcGxhY2UoL1xzKy9nLCAiICIpLnRyaW0oKS50b0xvd2VyQ2FzZSgpOwogICAgICAgICAgICByZXR1cm4gdC5pbmNsdWRlcygia8OtY2ggdGjGsOG7m2MgZ+G7kWMiKSB8fCB0ID09PSAiMWsiIHx8IHQuc3RhcnRzV2l0aCgiMWsgIikgfHwgdC5zdGFydHNXaXRoKCIxa1xuIikgfHwgdC5pbmNsdWRlcygiKDFrKSIpIHx8IHQuaW5jbHVkZXMoIm9yaWdpbmFsIHNpemUiKTsKICAgICAgICAgIH0pOwoKICAgICAgICAgIGlmIChkbE1lbnUpIHsKICAgICAgICAgICAgZGxEaWFnID0gImZvdW5kLWRsIjsKICAgICAgICAgICAgLy8gVHJpZ2dlciBSYWRpeC9SZWFjdCBzdWJtZW51IHZpYSBwb2ludGVyZW50ZXIgKyBtb3VzZW92ZXIgKyBjbGljawogICAgICAgICAgICBjb25zdCBkciA9IGRsTWVudS5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgICAgY29uc3QgZGN4ID0gTWF0aC5yb3VuZChkci5sZWZ0ICsgZHIud2lkdGggLyAyKTsKICAgICAgICAgICAgY29uc3QgZGN5ID0gTWF0aC5yb3VuZChkci50b3AgKyBkci5oZWlnaHQgLyAyKTsKICAgICAgICAgICAgdHJ5IHsKICAgICAgICAgICAgICBkbE1lbnUuZGlzcGF0Y2hFdmVudChuZXcgUG9pbnRlckV2ZW50KCJwb2ludGVyZW50ZXIiLCB7IGJ1YmJsZXM6IHRydWUsIGNsaWVudFg6IGRjeCwgY2xpZW50WTogZGN5IH0pKTsKICAgICAgICAgICAgICBkbE1lbnUuZGlzcGF0Y2hFdmVudChuZXcgUG9pbnRlckV2ZW50KCJwb2ludGVybW92ZSIsIHsgYnViYmxlczogdHJ1ZSwgY2xpZW50WDogZGN4LCBjbGllbnRZOiBkY3kgfSkpOwogICAgICAgICAgICAgIGRsTWVudS5kaXNwYXRjaEV2ZW50KG5ldyBNb3VzZUV2ZW50KCJtb3VzZW92ZXIiLCB7IGJ1YmJsZXM6IHRydWUsIGNsaWVudFg6IGRjeCwgY2xpZW50WTogZGN5IH0pKTsKICAgICAgICAgICAgfSBjYXRjaCAoX2UpIHt9CiAgICAgICAgICAgIGF3YWl0IHNsZWVwKDQ1MCk7CiAgICAgICAgICAgIGxldCBidG4xSyA9IGZpbmQxS0J0bigpOwogICAgICAgICAgICBpZiAoIWJ0bjFLKSB7CiAgICAgICAgICAgICAgYXdhaXQgdHJ1c3RlZENsaWNrRWwoZGxNZW51KTsKICAgICAgICAgICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgICAgICAgICAgIGJ0bjFLID0gZmluZDFLQnRuKCk7CiAgICAgICAgICAgIH0KICAgICAgICAgICAgaWYgKCFidG4xSykgewogICAgICAgICAgICAgIC8vIFNpbmdsZS1zZXNzaW9uIEhPVkVSX0FORF9DTElDSyBkaXJlY3RseSBpbnRvIHRoZSAxSyBzdWJtZW51IHBvc2l0aW9uIChyaWdodCBvZiBU4bqjaSB4deG7kW5nISkKICAgICAgICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfSE9WRVJfQU5EX0NMSUNLIiwgaHg6IGRjeCwgaHk6IGRjeSwgeDogTWF0aC5yb3VuZChkci5yaWdodCArIDc1KSwgeTogZGN5ICsgMTIgfSk7CiAgICAgICAgICAgICAgZGxEaWFnID0gImhvdmVyLWNvb3JkLTFLIjsKICAgICAgICAgICAgICBmb3IgKGxldCB3ID0gMDsgdyA8IDEyOyB3KyspIHsKICAgICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICAgICAgICAgICAgY29uc3QgckRsID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvY2xhaW1fZG93bmxvYWQiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgc2luY2VfdHM6IHNpbmNlVHMgfSB9KTsKICAgICAgICAgICAgICAgIGlmIChyRGwgJiYgckRsLm9rICYmIHJEbC5kYXRhICYmIHJEbC5kYXRhLm9rKSB7IHNhdmVkVmlhMUsgPSB0cnVlOyBicmVhazsgfQogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgICBkbERpYWcgPSAiY2xpY2tlZC0xSyI7CiAgICAgICAgICAgICAgY29uc3QgYnIgPSBidG4xSy5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICAgICAgICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfSE9WRVJfQU5EX0NMSUNLIiwgaHg6IGRjeCwgaHk6IGRjeSwgeDogTWF0aC5yb3VuZChici5sZWZ0ICsgYnIud2lkdGggLyAyKSwgeTogTWF0aC5yb3VuZChici50b3AgKyBici5oZWlnaHQgLyAyKSB9KTsKICAgICAgICAgICAgICBmb3IgKGxldCB3ID0gMDsgdyA8IDE0OyB3KyspIHsKICAgICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDEwMDApOwogICAgICAgICAgICAgICAgY29uc3QgckRsID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvY2xhaW1fZG93bmxvYWQiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgc2luY2VfdHM6IHNpbmNlVHMgfSB9KTsKICAgICAgICAgICAgICAgIGlmIChyRGwgJiYgckRsLm9rICYmIHJEbC5kYXRhICYmIHJEbC5kYXRhLm9rKSB7IHNhdmVkVmlhMUsgPSB0cnVlOyBicmVhazsgfQogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfQogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgZGxEaWFnID0gIm5vLWRsLWFmdGVyLXJjbGljayI7CiAgICAgICAgICB9CiAgICAgICAgICBkb2N1bWVudC5kaXNwYXRjaEV2ZW50KG5ldyBLZXlib2FyZEV2ZW50KCJrZXlkb3duIiwgeyBrZXk6ICJFc2NhcGUiLCBjb2RlOiAiRXNjYXBlIiwga2V5Q29kZTogMjcsIGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICAgICAgYXdhaXQgc2xlZXAoMzAwKTsKICAgICAgICB9IGNhdGNoIChfZSkge30KCiAgICAgICAgaWYgKCFzYXZlZFZpYTFLKSB7CiAgICAgICAgICAvLyBHcmFjZWZ1bCBmYWxsYmFjazogdHJ5IGRpcmVjdCBoaS1yZXMgVVJMIHVwZ3JhZGUgZmlyc3QsIGFuZCBwYXNzIGRpYWcgaW5mbyBzbyB3ZSBjYW4gaW5zcGVjdCBpZiBzdGlsbCBzbWFsbAogICAgICAgICAgY29uc3QgZGF0YVVybCA9IGF3YWl0IGV4dHJhY3RJbWFnZUFzRGF0YVVybChmb3VuZEltZyk7CiAgICAgICAgICBjb25zdCBzdWIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9zdWJtaXQiLAogICAgICAgICAgICBib2R5OiB7CiAgICAgICAgICAgICAgdGFza19pZDogdGFzay50YXNrX2lkLAogICAgICAgICAgICAgIGRhdGFfYjY0OiBkYXRhVXJsLAogICAgICAgICAgICAgIGRpYWc6IGAke2RsRGlhZ30gfCBzcmM9JHtTdHJpbmcoZm91bmRJbWcuc3JjIHx8ICIiKS5zbGljZSgwLCAxMTApfWAsCiAgICAgICAgICAgIH0sCiAgICAgICAgICB9KTsKICAgICAgICAgIGlmICghc3ViIHx8ICFzdWIub2spIHsKICAgICAgICAgICAgdGhyb3cgbmV3IEVycm9yKCJM4buXaSBsxrB1IOG6o25oIHbhu4EgR2hlcENsaXA6ICIgKyAoc3ViICYmIChzdWIuZXJyb3IgfHwgKHN1Yi5kYXRhICYmIHN1Yi5kYXRhLmVycm9yKSkpKTsKICAgICAgICAgIH0KICAgICAgICB9CiAgICAgICAgc2V0UGlsbChg4pyTIMSQw6MgbMawdSAke3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9ISBOZ2jhu4kgJHt0YXNrLmRlbGF5X3NlY31zLi4uYCwgIuKPuCIpOwogICAgICB9CgogICAgICBjb25zdCB3YWl0TXMgPSBNYXRoLm1heCgzLCB0YXNrLmRlbGF5X3NlYyB8fCA4KSAqIDEwMDA7CiAgICAgIGNvbnN0IHRDb29sID0gRGF0ZS5ub3coKTsKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0Q29vbCA8IHdhaXRNcyAmJiAhbG9jYWxQYXVzZWQpIHsKICAgICAgICBjb25zdCByZW0gPSBNYXRoLmNlaWwoKHdhaXRNcyAtIChEYXRlLm5vdygpIC0gdENvb2wpKSAvIDEwMDApOwogICAgICAgIHNldFBpbGwoYOKPsyBYb25nICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0g4oCiIMSQ4bujaSAke3JlbX1zIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBzbGVlcCg1MDApOwogICAgICB9CiAgICB9IGNhdGNoIChlcnIpIHsKICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IFN0cmluZyhlcnIgJiYgZXJyLm1lc3NhZ2UgPyBlcnIubWVzc2FnZSA6IGVyciksIHBhdXNlX3F1ZXVlOiBmYWxzZSwgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSwKICAgICAgfSk7CiAgICAgIHNldFBpbGwoYOKaoO+4jyBM4buXaSBGbG93OiAke1N0cmluZyhlcnIpLnNsaWNlKDAsIDM2KX1gLCAi4o+4Iik7CiAgICAgIGF3YWl0IHNsZWVwKDI1MDApOwogICAgfSBmaW5hbGx5IHsKICAgICAgYnVzeSA9IGZhbHNlOwogICAgfQogIH0KCiAgY29uc3QgV09SS0VSX0lEID0gImZsb3dfIiArIE1hdGgucmFuZG9tKCkudG9TdHJpbmcoMzYpLnNsaWNlKDIsIDEwKSArICJfIiArIERhdGUubm93KCkudG9TdHJpbmcoMzYpOwogIHdpbmRvdy5hZGRFdmVudExpc3RlbmVyKCJiZWZvcmV1bmxvYWQiLCAoKSA9PiB7CiAgICB0cnkgewogICAgICBuYXZpZ2F0b3Iuc2VuZEJlYWNvbigiaHR0cDovLzEyNy4wLjAuMTo4NzY1L2FwaS9jZ3B0L3JlbGVhc2UiLCBKU09OLnN0cmluZ2lmeSh7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0pKTsKICAgIH0gY2F0Y2ggKF9lKSB7fQogIH0pOwoKICBzZXRJbnRlcnZhbCgoKSA9PiB7CiAgICBiZ1NlbmQoewogICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuLCBlbmdpbmU6ICJmbG93IiB9LAogICAgfSkudGhlbigoaGIpID0+IHsKICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihoYi5kYXRhLnBhdXNlZCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgIH0KICAgIH0pOwogIH0sIDQwMDApOwoKICBhc3luYyBmdW5jdGlvbiBwb2xsTG9vcCgpIHsKICAgIGVuc3VyZVBpbGwoKTsKICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3JlY292ZXIiLCBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CgogICAgd2hpbGUgKHRydWUpIHsKICAgICAgdHJ5IHsKICAgICAgICBpZiAoIWJ1c3kpIHsKICAgICAgICAgIGNvbnN0IGhiID0gYXdhaXQgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiwgZW5naW5lOiAiZmxvdyIgfSwKICAgICAgICAgIH0pOwogICAgICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICAgICAgY29ubmVjdGVkID0gdHJ1ZTsKICAgICAgICAgICAgY29uc3Qgc3QgPSBoYi5kYXRhOwogICAgICAgICAgICBsb2NhbFBhdXNlZCA9IEJvb2xlYW4oc3QucGF1c2VkKTsKICAgICAgICAgICAgaWYgKHN0LnJ1bm5pbmcgJiYgIXN0LnBhdXNlZCAmJiBzdC5lbmdpbmUgPT09ICJmbG93IikgewogICAgICAgICAgICAgIGNvbnN0IG5leHQgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2NsYWltIiwKICAgICAgICAgICAgICAgIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4sIGVuZ2luZTogImZsb3ciIH0sCiAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgaWYgKG5leHQgJiYgbmV4dC5vayAmJiBuZXh0LmRhdGEgJiYgbmV4dC5kYXRhLmFjdGlvbiA9PT0gInJ1biIpIHsKICAgICAgICAgICAgICAgIGF3YWl0IHJ1bk9uZVRhc2sobmV4dC5kYXRhKTsKICAgICAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgICAgIH0gZWxzZSBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAic3RhbmRieSIpIHsKICAgICAgICAgICAgICAgIHNldFBpbGwoIvCfkqQgVGFiIEZsb3cga2lhIMSRYW5nIGNo4bqheSDigKIgYuG6pW0g4pqhIMSR4buDIMSR4buVaSIsICLimqEiKTsKICAgICAgICAgICAgICB9CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QucnVubmluZyAmJiBzdC5wYXVzZWQgJiYgc3QuZW5naW5lID09PSAiZmxvdyIpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDij7ggRmxvdyB04bqhbSBk4burbmcgKCR7c3QuY29tcGxldGVkfS8ke3N0LnRvdGFsfSlgLCAi4pa2Iik7CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QuZG9uZSAmJiBzdC50b3RhbCA+IDAgJiYgc3QuZW5naW5lID09PSAiZmxvdyIpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDinJMgRmxvdyDEkcOjIHhvbmcgJHtzdC5zdWNjZWVkZWR9LyR7c3QudG90YWx9IOG6o25oIWAsICLij7giKTsKICAgICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgICBzZXRQaWxsKCLwn4yKIEdoZXBDbGlwIEZsb3cgdjEuOC4zOiDEkMOjIG7hu5FpIOKAoiBT4bq1biBzw6BuZyIsICLij7giKTsKICAgICAgICAgICAgfQogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgICAgICAgIHNldFBpbGwoIuKaqiBHaGVwQ2xpcCBjaMawYSBi4bqtdCAodOG7sSB0w6xtIDg3NjXigJM4NzcyKSIsICLij7giKTsKICAgICAgICAgIH0KICAgICAgICB9CiAgICAgIH0gY2F0Y2ggKF9lKSB7fQogICAgICBhd2FpdCBzbGVlcChjb25uZWN0ZWQgPyAyMDAwIDogNDAwMCk7CiAgICB9CiAgfQoKICBwb2xsTG9vcCgpOwp9KSgpOwo=")
        m_bytes = _b64.b64decode("ewogICJtYW5pZmVzdF92ZXJzaW9uIjogMywKICAibmFtZSI6ICJHaGVwQ2xpcCDigJQgVHLhu6MgbMO9IENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgJiBUZWxlZ3JhbSBHcm9rIiwKICAidmVyc2lvbiI6ICIxLjguNCIsCiAgImRlc2NyaXB0aW9uIjogIlThu7EgxJHhu5luZyBn4butaSB04burbmcg4bqjbmggKyAxIHByb21wdCB04burIGFwcCBHaGVwQ2xpcCB2w6BvIENoYXRHUFQgUGx1cywgR29vZ2xlIEZsb3cgKGZsb3cuZ29vZ2xlLmNvbSkgdsOgIFRlbGVncmFtIEdyb2sgcuG7k2kgbMawdSB0aOG6s25nIHbhu4EgbcOheS4iLAogICJwZXJtaXNzaW9ucyI6IFsKICAgICJkZWJ1Z2dlciIKICBdLAogICJob3N0X3Blcm1pc3Npb25zIjogWwogICAgImh0dHA6Ly8xMjcuMC4wLjEvKiIsCiAgICAiaHR0cDovL2xvY2FsaG9zdC8qIiwKICAgICJodHRwczovL2NoYXRncHQuY29tLyoiLAogICAgImh0dHBzOi8vKi5vYWl1c2VyY29udGVudC5jb20vKiIsCiAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIsCiAgICAiaHR0cHM6Ly8qLmdvb2dsZXVzZXJjb250ZW50LmNvbS8qIiwKICAgICJodHRwczovL3N0b3JhZ2UuZ29vZ2xlYXBpcy5jb20vKiIsCiAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgXSwKICAiYmFja2dyb3VuZCI6IHsKICAgICJzZXJ2aWNlX3dvcmtlciI6ICJiYWNrZ3JvdW5kLmpzIgogIH0sCiAgImNvbnRlbnRfc2NyaXB0cyI6IFsKICAgIHsKICAgICAgIm1hdGNoZXMiOiBbCiAgICAgICAgImh0dHBzOi8vY2hhdGdwdC5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJjb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9LAogICAgewogICAgICAibWF0Y2hlcyI6IFsKICAgICAgICAiaHR0cHM6Ly9mbG93Lmdvb2dsZS5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJmbG93X2NvbnRlbnQuanMiCiAgICAgIF0sCiAgICAgICJydW5fYXQiOiAiZG9jdW1lbnRfaWRsZSIKICAgIH0sCiAgICB7CiAgICAgICJtYXRjaGVzIjogWwogICAgICAgICJodHRwczovL3dlYi50ZWxlZ3JhbS5vcmcvKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJ0ZWxlZ3JhbV9jb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9CiAgXQp9Cg==")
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
