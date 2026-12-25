#!/usr/bin/env python3
"""
ChatGPT Plus Batch Image Queue Manager for GhepClip (Mac & Windows).
Works together with the local Chrome Extension (GhepClip-ChatGPT-Extension)
running inside the user's own logged-in chatgpt.com tab — $0 API cost.
"""

from __future__ import annotations

import base64
import hashlib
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
    def __init__(self, notify_fn: Optional[Callable[[str, str], None]] = None) -> None:
        self._lock = threading.Lock()
        self._notify_fn = notify_fn
        self._last_ext_ping: float = 0.0
        self._ext_url: str = ""
        self._reset_state()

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

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self._logs.append(f"[{ts}] {msg}")
        if len(self._logs) > 250:
            self._logs = self._logs[-250:]

    def heartbeat(self, tab_url: str = "", worker_id: str = "", visible: bool = True) -> Dict[str, Any]:
        with self._lock:
            now = time.time()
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

    def start(
        self,
        images: List[Dict[str, str]],
        prompt: str,
        output_dir: str,
        delay_sec: int = 10,
        new_chat_every: int = 8,
        skip_existing: bool = True,
        auto_retry_end: bool = True,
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
                        cand_stem = f"anh_{short_seq:02d}"
                        cand_path = out_dir / f"{cand_stem}.png"
                        cand_key = str(cand_path).lower()
                        short_seq += 1
                        if skip_existing or (cand_key not in used_paths and not (cand_path.is_file() and cand_path.stat().st_size > 1024)):
                            base = cand_stem
                            break
                else:
                    base = raw_base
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
                        if cand_key not in used_paths and not (cand_path.is_file() and cand_path.stat().st_size > 1024):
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
                self._log(
                    f"Bắt đầu hàng đợi ChatGPT Plus: {len(self._items)} ảnh "
                    f"(giãn cách {self._delay_sec}s, chat mới sau mỗi {self._new_chat_every or 'không đổi'} ảnh)."
                )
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

    def claim_next(self, worker_id: str = "", visible: bool = True) -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            self._last_ext_ping = now
            if not self._running or self._paused or self._cancelled:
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
            need_new_chat = forced_new or bool(
                self._new_chat_every > 0 and done_or_err_cnt > 0 and (done_or_err_cnt % self._new_chat_every == 0)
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

    def submit_result(self, task_id: str, data_b64: str, mime: str = "image/png") -> Dict[str, Any]:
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
            self._log(f"✓ Đã lưu {out_path.name} ({size_kb} KB • {elapsed}s)")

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
            return self._snapshot_locked()

    def skip_current(self) -> Dict[str, Any]:
        with self._lock:
            for it in self._items:
                if it["status"] == "running":
                    it["status"] = "skipped"
                    it["message"] = "Đã bỏ qua"
                    self._log(f"⏭ Bỏ qua: {it['image_name']}")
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
            return self._snapshot_locked()

    def update_item_prompt(self, task_id: str, prompt: str) -> Dict[str, Any]:
        clean = (prompt or "").strip()
        with self._lock:
            for it in self._items:
                if it["task_id"] == task_id:
                    it["prompt"] = clean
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
            return self._snapshot_locked()

    def clear_session(self) -> Dict[str, Any]:
        """Clear completed queue history from UI without touching any files on disk."""
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo ảnh — hãy bấm Dừng trước khi dọn danh sách.")
            self._reset_state()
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
            "extension_connected": self.is_extension_connected(),
            "extension_url": self._ext_url,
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

def _sync_bundled_extension_v142() -> None:
    try:
        candidates = [
            Path(__file__).resolve().parent / "GhepClip-ChatGPT-Extension",
            Path.home() / "Desktop" / "GhepClip-ChatGPT-Extension",
            Path.home() / "Downloads" / "GhepClip-ChatGPT-Extension",
        ]
        import base64 as _b64
        c_bytes = _b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQ29udGVudCBTY3JpcHQgKHYxLjEpCi8vIFJ1bnMgT05MWSBpbnNpZGUgdGhlIHVzZXIncyBvd24gbG9nZ2VkLWluIGh0dHBzOi8vY2hhdGdwdC5jb20gdGFiLgovLyBCdWxsZXRwcm9vZiBnZW5lcmF0ZWQtaW1hZ2UgZGV0ZWN0aW9uICsgaW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCArIGZldGNoIHRpbWVvdXRzLgoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fZ2hlcGNsaXBDZ3B0SW5pdCkgcmV0dXJuOwogIHdpbmRvdy5fX2doZXBjbGlwQ2dwdEluaXQgPSB0cnVlOwoKICBsZXQgYnVzeSA9IGZhbHNlOwogIGxldCBjb25uZWN0ZWQgPSBmYWxzZTsKICBsZXQgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICBsZXQgcGlsbEVsID0gbnVsbDsKICBsZXQgcGlsbFRleHRFbCA9IG51bGw7CiAgbGV0IHBpbGxCdG5FbCA9IG51bGw7CgogIGZ1bmN0aW9uIHNsZWVwKG1zKSB7CiAgICAvLyBVc2UgYmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciB0aW1lciB3aGVuIHRhYi93aW5kb3cgaXMgaGlkZGVuIHNvIENocm9tZSBORVZFUiB0aHJvdHRsZXMgc2V0VGltZW91dCB0byA2MHMhCiAgICBpZiAoZG9jdW1lbnQuaGlkZGVuICYmIG1zID49IDEwMCAmJiBtcyA8PSAyNTAwMCkgewogICAgICByZXR1cm4gYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSkudGhlbigoKSA9PiB1bmRlZmluZWQpOwogICAgfQogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKSk7CiAgfQoKICBmdW5jdGlvbiBiZ1NlbmQocGF5bG9hZCkgewogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiB7CiAgICAgIGxldCBzZXR0bGVkID0gZmFsc2U7CiAgICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogIkV4dGVuc2lvbiBtZXNzYWdlIHRpbWVvdXQiIH0pOwogICAgICAgIH0KICAgICAgfSwgMjgwMDApOwogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoc2V0dGxlZCkgcmV0dXJuOwogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IGNocm9tZS5ydW50aW1lLmxhc3RFcnJvci5tZXNzYWdlIH0pOwogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgcmVzb2x2ZShyZXNwIHx8IHsgb2s6IGZhbHNlLCBlcnJvcjogIkVtcHR5IHJlc3BvbnNlIiB9KTsKICAgICAgICAgIH0KICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoZSkgewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZSkgfSk7CiAgICAgICAgfQogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWNncHQtcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgYm90dG9tOiAiODRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI4cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTgsIDI0LCAxNywgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDE5NSwgMjM1LCAxNTEsIDAuNTUpIiwKICAgICAgY29sb3I6ICIjZjFmNWVlIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MvyBHaGVwQ2xpcCB2MS40LjI6IMSQYW5nIGvhur90IG7hu5FpLi4uIjsKICAgIHBpbGxCdG5FbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImJ1dHRvbiIpOwogICAgcGlsbEJ0bkVsLnRleHRDb250ZW50ID0gIuKPuCI7CiAgICBwaWxsQnRuRWwudGl0bGUgPSAiVOG6oW0gZOG7q25nIC8gVGnhur9wIHThu6VjIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDE5NSwyMzUsMTUxLDAuMzUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTk1LDIzNSwxNTEsMC4xNCkiLAogICAgICBjb2xvcjogIiNjM2ViOTciLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIHBhZGRpbmc6ICIycHggOHB4IiwKICAgICAgY3Vyc29yOiAicG9pbnRlciIsCiAgICAgIGZvbnRTaXplOiAiMTFweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI3MDAiLAogICAgfSk7CiAgICBwaWxsQnRuRWwuYWRkRXZlbnRMaXN0ZW5lcigiY2xpY2siLCBhc3luYyAoKSA9PiB7CiAgICAgIGlmIChwaWxsQnRuRWwudGV4dENvbnRlbnQgPT09ICLimqEiKSB7CiAgICAgICAgc2V0UGlsbCgi4pqhIMSQYW5nIGNodXnhu4NuIHNhbmcgbmljayBDaGF0R1BUIG7DoHkuLi4iLCAi4o+4Iik7CiAgICAgICAgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC90YWtlb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgbG9jYWxQYXVzZWQgPSAhbG9jYWxQYXVzZWQ7CiAgICAgIGlmIChsb2NhbFBhdXNlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3BhdXNlIiwgYm9keTogeyByZWFzb246ICJU4bqhbSBk4burbmcgdOG7qyB0YWIgQ2hhdEdQVCIgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggR2hlcENsaXA6IMSQw6MgdOG6oW0gZOG7q25nIiwgIuKWtiIpOwogICAgICB9IGVsc2UgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3Jlc3VtZSIsIGJvZHk6IHt9IH0pOwogICAgICAgIHNldFBpbGwoIvCfjL8gR2hlcENsaXA6IMSQw6MgdGnhur9wIHThu6VjLi4uIiwgIuKPuCIpOwogICAgICB9CiAgICB9KTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsVGV4dEVsKTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsQnRuRWwpOwogICAgZG9jdW1lbnQuYm9keS5hcHBlbmRDaGlsZChwaWxsRWwpOwogIH0KCiAgZnVuY3Rpb24gc2V0UGlsbCh0ZXh0LCBidG5UZXh0KSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBpZiAocGlsbFRleHRFbCkgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9IHRleHQ7CiAgICBpZiAoYnRuVGV4dCAmJiBwaWxsQnRuRWwpIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9IGJ0blRleHQ7CiAgfQoKICBmdW5jdGlvbiBiYXNlNjRUb0Jsb2IoYjY0LCBtaW1lKSB7CiAgICBjb25zdCBiaW4gPSBhdG9iKGI2NCk7CiAgICBjb25zdCBhcnIgPSBuZXcgVWludDhBcnJheShiaW4ubGVuZ3RoKTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgYmluLmxlbmd0aDsgaSsrKSBhcnJbaV0gPSBiaW4uY2hhckNvZGVBdChpKTsKICAgIHJldHVybiBuZXcgQmxvYihbYXJyXSwgeyB0eXBlOiBtaW1lIH0pOwogIH0KCiAgZnVuY3Rpb24gYmxvYlRvQmFzZTY0KGJsb2IpIHsKICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSwgcmVqZWN0KSA9PiB7CiAgICAgIGNvbnN0IHJlYWRlciA9IG5ldyBGaWxlUmVhZGVyKCk7CiAgICAgIHJlYWRlci5vbmxvYWRlbmQgPSAoKSA9PiByZXNvbHZlKFN0cmluZyhyZWFkZXIucmVzdWx0IHx8ICIiKSk7CiAgICAgIHJlYWRlci5vbmVycm9yID0gcmVqZWN0OwogICAgICByZWFkZXIucmVhZEFzRGF0YVVSTChibG9iKTsKICAgIH0pOwogIH0KCiAgZnVuY3Rpb24gZ2V0Q29tcG9zZXJFbCgpIHsKICAgIHJldHVybiAoCiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoIiNwcm9tcHQtdGV4dGFyZWEiKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdkaXZbY29udGVudGVkaXRhYmxlPSJ0cnVlIl1bcm9sZT0idGV4dGJveCJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigidGV4dGFyZWEiKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGdldEZpbGVJbnB1dEVsKCkgewogICAgY29uc3QgYWxsID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdpbnB1dFt0eXBlPSJmaWxlIl0nKSk7CiAgICByZXR1cm4gYWxsLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQgJiYgKCFlbC5hY2NlcHQgfHwgZWwuYWNjZXB0LmluY2x1ZGVzKCJpbWFnZSIpIHx8IGVsLmFjY2VwdC5pbmNsdWRlcygiKiIpKSkgfHwgYWxsWzBdIHx8IG51bGw7CiAgfQoKICBmdW5jdGlvbiBnZXRTZW5kQnV0dG9uKCkgewogICAgY29uc3QgY29tcCA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZvcm0gPSAoY29tcCAmJiBjb21wLmNsb3Nlc3QoImZvcm0iKSkgfHwgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpIHx8IGRvY3VtZW50OwogICAgcmV0dXJuICgKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9InNlbmQtYnV0dG9uIl0nKSB8fAogICAgICBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblt0eXBlPSJzdWJtaXQiXTpub3QoW2FyaWEtbGFiZWwqPSJ2b2ljZSJdKTpub3QoW2FyaWEtbGFiZWwqPSJ0aG/huqFpIl0pJykgfHwKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9IlNlbmQiXScpIHx8CiAgICAgIGZvcm0ucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJH4butaSJdJykKICAgICk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBjbGVhckNvbXBvc2VyQXR0YWNobWVudHMoKSB7CiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoIWZvcm0pIHJldHVybjsKICAgIC8vIENsaWNrIGFueSBsZWZ0b3ZlciAicmVtb3ZlIGF0dGFjaG1lbnQiIGJ1dHRvbnMgc28gZmFpbGVkIGltYWdlcyBORVZFUiBwaWxlIHVwIQogICAgZm9yIChsZXQgcm91bmQgPSAwOyByb3VuZCA8IDEwOyByb3VuZCsrKSB7CiAgICAgIGNvbnN0IHJtQnRuID0gZm9ybS5xdWVyeVNlbGVjdG9yKAogICAgICAgICdidXR0b25bYXJpYS1sYWJlbCo9IlJlbW92ZSJdLCBidXR0b25bYXJpYS1sYWJlbCo9IljDs2EiXSwgYnV0dG9uW2FyaWEtbGFiZWwqPSJYb8OhIl0sIGJ1dHRvblthcmlhLWxhYmVsKj0iRGVsZXRlIl0nCiAgICAgICk7CiAgICAgIGlmICghcm1CdG4pIGJyZWFrOwogICAgICBybUJ0bi5jbGljaygpOwogICAgICBhd2FpdCBzbGVlcCgyMjApOwogICAgfQogIH0KCiAgZnVuY3Rpb24gaXNBY3RpdmVseUdlbmVyYXRpbmcoKSB7CiAgICAvLyBPTkxZIGNoZWNrIHN0b3AtYnV0dG9uIGluc2lkZSBjb21wb3NlciBmb3JtIChhdm9pZHMgZmFsc2UgcG9zaXRpdmVzIGZyb20gYXVkaW8vc2lkZWJhciBpY29ucyEpCiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoZm9ybSAmJiBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ic3RvcC1idXR0b24iXScpKSB7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpIHsKICAgIGNvbnN0IGJvZHlUZXh0ID0gKGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5pbm5lclRleHQpID8gZG9jdW1lbnQuYm9keS5pbm5lclRleHQuc2xpY2UoLTIyMDApLnRvTG93ZXJDYXNlKCkgOiAiIjsKICAgIGlmIChkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdpZnJhbWVbc3JjKj0iY2hhbGxlbmdlcy5jbG91ZGZsYXJlLmNvbSJdJykgfHwgYm9keVRleHQuaW5jbHVkZXMoInZlcmlmeSB5b3UgYXJlIGh1bWFuIikpIHsKICAgICAgcmV0dXJuICJDaGF0R1BUIHnDqnUgY+G6p3UgeMOhYyBtaW5oIHRyw6puIHRyw6xuaCBkdXnhu4d0IOKAlCBow6N5IHjhu60gbMO9IHLhu5NpIGLhuqVtIFRp4bq/cCB04bulYy4iOwogICAgfQogICAgaWYgKAogICAgICBib2R5VGV4dC5pbmNsdWRlcygieW91J3ZlIHJlYWNoZWQgeW91ciBpbWFnZSBjcmVhdGlvbiBsaW1pdCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJpbWFnZSBnZW5lcmF0aW9uIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImNyZWF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnZW5lcmF0aW5nIGltYWdlcyB0b28gcXVpY2tseSIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyZWFjaGVkIHRoZSBjdXJyZW50IHVzYWdlIGNhcCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ0b28gbWFueSByZXF1ZXN0cyIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyYXRlIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCDEkeG6v24gZ2nhu5tpIGjhuqFuIHThuqFvIGjDrG5oIOG6o25oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoImdp4bubaSBo4bqhbiB04bqhbyBow6xuaCDhuqNuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmgiKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidOG6oW8gaMOsbmgg4bqjbmggcXXDoSBuaGFuaCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ04bqhbyDhuqNuaCBxdcOhIG5oYW5oIikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoInF1w6Egbmhp4buBdSB5w6p1IGPhuqd1IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCBnaeG7m2kgaOG6oW4iKSB8fAogICAgICBib2R5VGV4dC5pbmNsdWRlcygidnVpIGzDsm5nIHRo4butIGzhuqFpIHNhdSIpCiAgICApIHsKICAgICAgcmV0dXJuICJOaWNrIENoYXRHUFQgbsOgeSDEkcOjIGNo4bqhbSBnaeG7m2kgaOG6oW4gdOG6oW8g4bqjbmggdOG6oW0gdGjhu51pIOKAlCBow6N5IGLhuqVtIOKaoSB0csOqbiBDaHJvbWUgbmljayAyIMSR4buDIMSR4buVaSBuaWNrIChob+G6t2MgxJHhu6NpIHbDoGkgcGjDunQgcuG7k2kgYuG6pW0gVGnhur9wIHThu6VjKS4iOwogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpIHsKICAgIGNvbnN0IHNldCA9IG5ldyBTZXQoKTsKICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpLmZvckVhY2goKGltZykgPT4gewogICAgICBpZiAoaW1nLnNyYykgc2V0LmFkZChpbWcuc3JjKTsKICAgIH0pOwogICAgcmV0dXJuIHNldDsKICB9CgogIGZ1bmN0aW9uIGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpIHsKICAgIGNvbnN0IHJlY3QgPSBpbWcuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIHJldHVybiB7IG53LCBuaCwgcnc6IHJlY3Qud2lkdGggfHwgMCwgcmg6IHJlY3QuaGVpZ2h0IHx8IDAgfTsKICB9CgogIGZ1bmN0aW9uIGlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykgewogICAgaWYgKCFpbWcgfHwgIWltZy5zcmMpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImRhdGE6aW1hZ2Uvc3ZnIikgfHwgc3JjLmluY2x1ZGVzKCJmYXZpY29uIikgfHwgc3JjLmluY2x1ZGVzKCJhdmF0YXIiKSkgcmV0dXJuIGZhbHNlOwogICAgLy8gRXhjbHVkZSBjb21wb3NlciBhdHRhY2htZW50IHByZXZpZXdzLCBzaWRlYmFyLCBhbmQgdXNlcidzIG93biB1cGxvYWRlZCBwcm9tcHQgaW1hZ2UhCiAgICBpZiAoaW1nLmNsb3Nlc3QoImZvcm0iKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCJuYXYiKSB8fCBpbWcuY2xvc2VzdCgiYXNpZGUiKSkgcmV0dXJuIGZhbHNlOwoKICAgIGNvbnN0IHsgbncsIG5oLCBydywgcmggfSA9IGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpOwogICAgLy8gTXVzdCBiZSBhIHJlYWwgZ2VuZXJhdGVkIGltYWdlICg+PSAyNTZweCBuYXR1cmFsIEFORCA+PSAxNjBweCByZW5kZXJlZCDigJQgc2tpcHMgNzJweCB1c2VyIHVwbG9hZCB0aHVtYm5haWxzISkKICAgIGlmIChudyA8IDI1NiB8fCBuaCA8IDI1NikgcmV0dXJuIGZhbHNlOwogICAgaWYgKHJ3IDwgMTYwIHx8IHJoIDwgMTYwKSByZXR1cm4gZmFsc2U7CgogICAgLy8gRXhjbHVkZSBDaGF0R1BUJ3MgdGVtcG9yYXJ5IGJsdXJyZWQgcHJvZ3Jlc3Mgb3ZlcmxheQogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwoKICAgIHJldHVybiB0cnVlOwogIH0KCiAgZnVuY3Rpb24gZ2V0QXNzaXN0YW50VHVybkVscygpIHsKICAgIGNvbnN0IHR1cm5zID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJhc3Npc3RhbnQiXScpKTsKICAgIGlmICh0dXJucy5sZW5ndGgpIHJldHVybiB0dXJuczsKICAgIHJldHVybiBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2FydGljbGVbZGF0YS10ZXN0aWRePSJjb252ZXJzYXRpb24tdHVybi0iXScpKS5maWx0ZXIoCiAgICAgIChhKSA9PiAhYS5xdWVyeVNlbGVjdG9yKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcoZXhpc3RpbmdTcmNzLCBtaW5Bc3Npc3RhbnRUdXJuSWR4ID0gMCkgewogICAgbGV0IGFsbCA9IFtdOwogICAgaWYgKG1pbkFzc2lzdGFudFR1cm5JZHggPiAwKSB7CiAgICAgIC8vIFNUUklDVCBUVVJOIFNDT1BJTkc6IE9OTFkgaW5zcGVjdCBpbWFnZXMgaW5zaWRlIGJyYW5kLW5ldyBhc3Npc3RhbnQgcmVwbGllcyBjcmVhdGVkIEFGVEVSIHRoaXMgcHJvbXB0IQogICAgICAvLyBFbGltaW5hdGVzIDEwMCUgb2Ygc2hpZnRlZC9kdXBsaWNhdGUgb3V0Zml0cyBmcm9tIG9sZGVyIHR1cm5zIG9yIGRlbGF5ZWQgcHJldmlvdXMgcmVuZGVycy4KICAgICAgY29uc3QgdHVybnMgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgIGlmICh0dXJucy5sZW5ndGggPD0gbWluQXNzaXN0YW50VHVybklkeCkgcmV0dXJuIG51bGw7CiAgICAgIGZvciAobGV0IGkgPSBtaW5Bc3Npc3RhbnRUdXJuSWR4OyBpIDwgdHVybnMubGVuZ3RoOyBpKyspIHsKICAgICAgICB0dXJuc1tpXS5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKS5mb3JFYWNoKChpbWcpID0+IGFsbC5wdXNoKGltZykpOwogICAgICB9CiAgICB9IGVsc2UgewogICAgICBhbGwgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpKTsKICAgIH0KICAgIGNvbnN0IGZyZXNoID0gW107CiAgICBmb3IgKGNvbnN0IGltZyBvZiBhbGwpIHsKICAgICAgaWYgKCFpbWcuY29tcGxldGUpIGNvbnRpbnVlOwogICAgICBpZiAoIWlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykpIGNvbnRpbnVlOwogICAgICBpZiAoZXhpc3RpbmdTcmNzLmhhcyhpbWcuc3JjKSkgY29udGludWU7CiAgICAgIGZyZXNoLnB1c2goaW1nKTsKICAgIH0KICAgIGlmICghZnJlc2gubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIEFsd2F5cyBwaWNrIHRoZSBuZXdlc3QgKGJvdHRvbS1tb3N0KSBoaWdoLXJlcyBnZW5lcmF0ZWQgaW1hZ2UgaW4gdGhlIGNoYXQhCiAgICBjb25zdCBoaWdoUmVzID0gZnJlc2guZmlsdGVyKChpbWcpID0+IChpbWcubmF0dXJhbFdpZHRoIHx8IDApID49IDQwMCAmJiAoaW1nLm5hdHVyYWxIZWlnaHQgfHwgMCkgPj0gNDAwKTsKICAgIGNvbnN0IHBvb2wgPSBoaWdoUmVzLmxlbmd0aCA/IGhpZ2hSZXMgOiBmcmVzaDsKICAgIHJldHVybiBwb29sW3Bvb2wubGVuZ3RoIC0gMV07CiAgfQoKICBhc3luYyBmdW5jdGlvbiBmZXRjaExvY2FsVGltZW91dCh1cmwsIG9wdHMsIHRpbWVvdXRNcyA9IDE1MDAwKSB7CiAgICBjb25zdCBjdHJsID0gbmV3IEFib3J0Q29udHJvbGxlcigpOwogICAgY29uc3QgdGlkID0gc2V0VGltZW91dCgoKSA9PiBjdHJsLmFib3J0KCksIHRpbWVvdXRNcyk7CiAgICB0cnkgewogICAgICByZXR1cm4gYXdhaXQgZmV0Y2godXJsLCB7IC4uLm9wdHMsIHNpZ25hbDogY3RybC5zaWduYWwgfSk7CiAgICB9IGZpbmFsbHkgewogICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgIH0KICB9CgogIGFzeW5jIGZ1bmN0aW9uIGV4dHJhY3RJbWFnZUFzRGF0YVVybChpbWcpIHsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICAvLyBNZXRob2QgMTogU2FtZS1vcmlnaW4gZmV0Y2ggd2l0aCBjcmVkZW50aWFscyAoZmFzdCAmIGZ1bGwtcmVzb2x1dGlvbiBmb3IgY2hhdGdwdC5jb20vYmFja2VuZC1hcGkvZXN0dWFyeSkKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly9jaGF0Z3B0LmNvbS8iKSB8fCBzcmMuc3RhcnRzV2l0aCgiYmxvYjoiKSkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IHIgPSBhd2FpdCBmZXRjaExvY2FsVGltZW91dChzcmMsIHsgY3JlZGVudGlhbHM6ICJpbmNsdWRlIiB9LCAxODAwMCk7CiAgICAgICAgaWYgKHIub2spIHsKICAgICAgICAgIGNvbnN0IGJsb2IgPSBhd2FpdCByLmJsb2IoKTsKICAgICAgICAgIGlmIChibG9iLnNpemUgPiA0MDk2KSByZXR1cm4gYXdhaXQgYmxvYlRvQmFzZTY0KGJsb2IpOwogICAgICAgIH0KICAgICAgfSBjYXRjaCAoZSkge30KICAgIH0KICAgIC8vIE1ldGhvZCAyOiBCYWNrZ3JvdW5kIFNlcnZpY2UgV29ya2VyIGZldGNoIChoYW5kbGVzICoub2FpdXNlcmNvbnRlbnQuY29tIGNsZWFubHkpCiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vIikpIHsKICAgICAgY29uc3QgciA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9FWFRFUk5BTF9JTUciLCB1cmw6IHNyYyB9KTsKICAgICAgaWYgKHIgJiYgci5vayAmJiByLmI2NCAmJiByLmI2NC5sZW5ndGggPiA0MDAwKSB7CiAgICAgICAgcmV0dXJuIGBkYXRhOiR7ci5taW1lIHx8ICJpbWFnZS9wbmcifTtiYXNlNjQsJHtyLmI2NH1gOwogICAgICB9CiAgICB9CiAgICAvLyBNZXRob2QgMzogQ2FudmFzIHNuYXBzaG90IG9mIHRoZSBhbHJlYWR5LXJlbmRlcmVkIGZ1bGwtcmVzb2x1dGlvbiBET00gaW1hZ2UKICAgIHRyeSB7CiAgICAgIGNvbnN0IGMgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJjYW52YXMiKTsKICAgICAgYy53aWR0aCA9IGltZy5uYXR1cmFsV2lkdGggfHwgaW1nLndpZHRoOwogICAgICBjLmhlaWdodCA9IGltZy5uYXR1cmFsSGVpZ2h0IHx8IGltZy5oZWlnaHQ7CiAgICAgIGNvbnN0IGN0eCA9IGMuZ2V0Q29udGV4dCgiMmQiKTsKICAgICAgY3R4LmRyYXdJbWFnZShpbWcsIDAsIDApOwogICAgICBjb25zdCBkdSA9IGMudG9EYXRhVVJMKCJpbWFnZS9wbmciKTsKICAgICAgaWYgKGR1ICYmIGR1Lmxlbmd0aCA+IDQwMDApIHJldHVybiBkdTsKICAgIH0gY2F0Y2ggKGUpIHt9CiAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0csOtY2ggxJHGsOG7o2MgZOG7ryBsaeG7h3Ug4bqjbmggdOG7qyBDaGF0R1BUIChDT1JTL3ThuqNpIGNo4bqtbSkuIik7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBhdHRhY2hGaWxlVG9Db21wb3NlcihmaWxlKSB7CiAgICBjb25zdCBjb21wb3NlciA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZpbGVJbnB1dCA9IGdldEZpbGVJbnB1dEVsKCk7CiAgICBpZiAoZmlsZUlucHV0KSB7CiAgICAgIGNvbnN0IGR0ID0gbmV3IERhdGFUcmFuc2ZlcigpOwogICAgICBkdC5pdGVtcy5hZGQoZmlsZSk7CiAgICAgIGZpbGVJbnB1dC5maWxlcyA9IGR0LmZpbGVzOwogICAgICBmaWxlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImlucHV0IiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJjaGFuZ2UiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBhd2FpdCBzbGVlcCg5MDApOwogICAgICBjb25zdCBmb3JtID0gY29tcG9zZXIgPyBjb21wb3Nlci5jbG9zZXN0KCJmb3JtIikgOiBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGlmIChmb3JtICYmIChmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2ltZ1tzcmNePSJibG9iOiJdJykgfHwgZm9ybS5xdWVyeVNlbGVjdG9yKCdpbWdbc3JjXj0iaHR0cHM6Ly8iXScpIHx8IGZvcm0ucXVlcnlTZWxlY3RvcignW2FyaWEtbGFiZWwqPSJSZW1vdmUiXScpKSkgewogICAgICAgIHJldHVybiB0cnVlOwogICAgICB9CiAgICB9CiAgICBpZiAoY29tcG9zZXIpIHsKICAgICAgY29tcG9zZXIuZm9jdXMoKTsKICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgIGR0Lml0ZW1zLmFkZChmaWxlKTsKICAgICAgY29uc3QgcGFzdGVFdiA9IG5ldyBDbGlwYm9hcmRFdmVudCgicGFzdGUiLCB7CiAgICAgICAgYnViYmxlczogdHJ1ZSwKICAgICAgICBjYW5jZWxhYmxlOiB0cnVlLAogICAgICAgIGNsaXBib2FyZERhdGE6IGR0LAogICAgICB9KTsKICAgICAgY29tcG9zZXIuZGlzcGF0Y2hFdmVudChwYXN0ZUV2KTsKICAgICAgYXdhaXQgc2xlZXAoMTAwMCk7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gd2FpdFVwbG9hZFJlYWR5KG1heFdhaXRNcyA9IDI1MDAwKSB7CiAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHQwIDwgbWF4V2FpdE1zKSB7CiAgICAgIGNvbnN0IHNlbmRCdG4gPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgIGNvbnN0IGZvcm0gPSBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGNvbnN0IHVwbG9hZGluZyA9IGZvcm0gJiYgZm9ybS5xdWVyeVNlbGVjdG9yKCdbcm9sZT0icHJvZ3Jlc3NiYXIiXSwgLmFuaW1hdGUtc3BpbicpOwogICAgICBpZiAoIXVwbG9hZGluZyAmJiBzZW5kQnRuICYmICFzZW5kQnRuLmRpc2FibGVkKSByZXR1cm4gdHJ1ZTsKICAgICAgYXdhaXQgc2xlZXAoNTAwKTsKICAgIH0KICAgIHJldHVybiBmYWxzZTsKICB9CgogIGZ1bmN0aW9uIHNldFByb21wdFRleHQoY29tcG9zZXIsIHRleHQpIHsKICAgIGNvbXBvc2VyLmZvY3VzKCk7CiAgICBpZiAoY29tcG9zZXIudGFnTmFtZSA9PT0gIlRFWFRBUkVBIikgewogICAgICBjb25zdCBzZXR0ZXIgPSBPYmplY3QuZ2V0T3duUHJvcGVydHlEZXNjcmlwdG9yKHdpbmRvdy5IVE1MVGV4dEFyZWFFbGVtZW50LnByb3RvdHlwZSwgInZhbHVlIikuc2V0OwogICAgICBzZXR0ZXIuY2FsbChjb21wb3NlciwgdGV4dCk7CiAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIHJldHVybjsKICAgIH0KICAgIC8vIFByb3NlTWlycm9yIGNvbnRlbnRlZGl0YWJsZSBkaXY6IGV4ZWNDb21tYW5kKCJpbnNlcnRUZXh0IikgdXBkYXRlcyBSZWFjdC9Qcm9zZU1pcnJvciBpbnRlcm5hbCBzdGF0ZSBjbGVhbmx5IQogICAgdHJ5IHsKICAgICAgY29uc3Qgc2VsID0gd2luZG93LmdldFNlbGVjdGlvbigpOwogICAgICBjb25zdCByYW5nZSA9IGRvY3VtZW50LmNyZWF0ZVJhbmdlKCk7CiAgICAgIHJhbmdlLnNlbGVjdE5vZGVDb250ZW50cyhjb21wb3Nlcik7CiAgICAgIHNlbC5yZW1vdmVBbGxSYW5nZXMoKTsKICAgICAgc2VsLmFkZFJhbmdlKHJhbmdlKTsKICAgICAgZG9jdW1lbnQuZXhlY0NvbW1hbmQoImRlbGV0ZSIsIGZhbHNlKTsKICAgICAgY29uc3Qgb2sgPSBkb2N1bWVudC5leGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIsIGZhbHNlLCB0ZXh0KTsKICAgICAgaWYgKG9rICYmIChjb21wb3Nlci5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS5sZW5ndGggPj0gTWF0aC5taW4oMTAsIHRleHQubGVuZ3RoKSkgewogICAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICB9IGNhdGNoIChlKSB7fQogICAgLy8gRmFsbGJhY2sKICAgIGNvbXBvc2VyLmlubmVySFRNTCA9ICIiOwogICAgY29uc3QgcCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInAiKTsKICAgIHAudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgY29tcG9zZXIuYXBwZW5kQ2hpbGQocCk7CiAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBJbnB1dEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSwgaW5wdXRUeXBlOiAiaW5zZXJ0VGV4dCIsIGRhdGE6IHRleHQgfSkpOwogIH0KCiAgZnVuY3Rpb24gZ2V0QWxsU2lkZWJhckNoYXRMaW5rcygpIHsKICAgIGNvbnN0IGFsbCA9IEFycmF5LmZyb20oZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnYVtocmVmKj0iL2MvIl0nKSk7CiAgICBjb25zdCB2aXNpYmxlID0gYWxsLmZpbHRlcigoYSkgPT4gYS5vZmZzZXRQYXJlbnQgIT09IG51bGwpOwogICAgcmV0dXJuIHZpc2libGUubGVuZ3RoID8gdmlzaWJsZSA6IGFsbDsKICB9CgogIGZ1bmN0aW9uIGdldFRvcFNpZGViYXJDaGF0TGluayhwcmV2VG9wSHJlZiA9ICIiKSB7CiAgICBjb25zdCBsaW5rcyA9IGdldEFsbFNpZGViYXJDaGF0TGlua3MoKTsKICAgIGlmICghbGlua3MubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIDEuIFByZWZlciBhIHNpZGViYXIgaXRlbSB0aGF0IGlzIGFjdGl2ZWx5IHNwaW5uaW5nL2dlbmVyYXRpbmcgcmlnaHQgbm93IQogICAgY29uc3Qgc3Bpbm5pbmcgPSBsaW5rcy5maW5kKChhKSA9PgogICAgICBhLnF1ZXJ5U2VsZWN0b3IoJy5hbmltYXRlLXNwaW4sIFtjbGFzcyo9InNwaW4iXSwgY2lyY2xlLCBbZGF0YS10ZXN0aWQqPSJsb2FkaW5nIl0sIFthcmlhLWJ1c3k9InRydWUiXScpCiAgICApOwogICAgaWYgKHNwaW5uaW5nKSByZXR1cm4gc3Bpbm5pbmc7CiAgICAvLyAyLiBQcmVmZXIgYSBicmFuZC1uZXcgdG9wIGNoYXQgd2hvc2UgaHJlZiBkaWZmZXJzIGZyb20gYmVmb3JlIFNlbmQhCiAgICBpZiAocHJldlRvcEhyZWYpIHsKICAgICAgY29uc3QgbmV3ZXIgPSBsaW5rcy5maW5kKChhKSA9PiAoYS5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIikgIT09IHByZXZUb3BIcmVmKTsKICAgICAgaWYgKG5ld2VyKSByZXR1cm4gbmV3ZXI7CiAgICB9CiAgICByZXR1cm4gbGlua3NbMF07CiAgfQoKICBmdW5jdGlvbiBnZXRUb3BTaWRlYmFyQ2hhdEhyZWYoKSB7CiAgICBjb25zdCBsaW5rcyA9IGdldEFsbFNpZGViYXJDaGF0TGlua3MoKTsKICAgIHJldHVybiBsaW5rcy5sZW5ndGggPyAobGlua3NbMF0uZ2V0QXR0cmlidXRlKCJocmVmIikgfHwgIiIpIDogIiI7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBlbnN1cmVTaWRlYmFyT3BlbklmTmVlZGVkKCkgewogICAgY29uc3QgdmlzID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdhW2hyZWYqPSIvYy8iXScpKS5maWx0ZXIoKGEpID0+IGEub2Zmc2V0UGFyZW50ICE9PSBudWxsKTsKICAgIGlmICh2aXMubGVuZ3RoKSByZXR1cm4gdHJ1ZTsKICAgIGNvbnN0IG9wZW5TYiA9CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ib3Blbi1zaWRlYmFyLWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2RhdGEtdGVzdGlkKj0ic2lkZWJhciIgaV0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9Im9wZW4gc2lkZWJhciIgaV0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9InNpZGViYXIiIGldJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJ0aGFuaCBiw6puIiBpXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblthcmlhLWxhYmVsKj0ibmF2aWdhdGlvbiIgaV0nKTsKICAgIGlmIChvcGVuU2IgJiYgb3BlblNiLm9mZnNldFBhcmVudCAhPT0gbnVsbCkgewogICAgICBvcGVuU2IuY2xpY2soKTsKICAgICAgYXdhaXQgc2xlZXAoOTAwKTsKICAgICAgcmV0dXJuIHRydWU7CiAgICB9CiAgICByZXR1cm4gZmFsc2U7CiAgfQoKICBhc3luYyBmdW5jdGlvbiB0cnlSZWpvaW5Cb3VuY2VkQ2hhdChwcmV2VG9wSHJlZikgewogICAgLy8gT25seSBhY3QgaWYgd2UgZ290IGJvdW5jZWQgYmFjayB0byB0aGUgZW1wdHkgaG9tZSBzY3JlZW4gKGNoYXRncHQuY29tLykgd2l0aCAwIGFzc2lzdGFudCB0dXJucyEKICAgIGlmICh3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikgfHwgZ2V0QXNzaXN0YW50VHVybkVscygpLmxlbmd0aCA+IDApIHJldHVybiBmYWxzZTsKICAgIGF3YWl0IGVuc3VyZVNpZGViYXJPcGVuSWZOZWVkZWQoKTsKICAgIGNvbnN0IHRhcmdldCA9IGdldFRvcFNpZGViYXJDaGF0TGluayhwcmV2VG9wSHJlZik7CiAgICBpZiAoIXRhcmdldCkgcmV0dXJuIGZhbHNlOwogICAgY29uc3QgaHJlZiA9IHRhcmdldC5nZXRBdHRyaWJ1dGUoImhyZWYiKSB8fCAiIjsKICAgIGNvbnN0IGlzU3Bpbm5pbmcgPSBCb29sZWFuKAogICAgICB0YXJnZXQucXVlcnlTZWxlY3RvcignLmFuaW1hdGUtc3BpbiwgW2NsYXNzKj0ic3BpbiJdLCBjaXJjbGUsIFtkYXRhLXRlc3RpZCo9ImxvYWRpbmciXSwgW2FyaWEtYnVzeT0idHJ1ZSJdJykKICAgICk7CiAgICBpZiAoIWlzU3Bpbm5pbmcgJiYgcHJldlRvcEhyZWYgJiYgaHJlZiA9PT0gcHJldlRvcEhyZWYpIHJldHVybiBmYWxzZTsKICAgIHRyeSB7IHRhcmdldC5zY3JvbGxJbnRvVmlldyh7IGJsb2NrOiAibmVhcmVzdCIgfSk7IH0gY2F0Y2ggKGUpIHt9CiAgICB0YXJnZXQuY2xpY2soKTsKICAgIGF3YWl0IHNsZWVwKDkwMCk7CiAgICBpZiAoIXdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZS5zdGFydHNXaXRoKCIvYy8iKSkgewogICAgICB0YXJnZXQuZGlzcGF0Y2hFdmVudChuZXcgTW91c2VFdmVudCgiY2xpY2siLCB7IGJ1YmJsZXM6IHRydWUsIGNhbmNlbGFibGU6IHRydWUsIHZpZXc6IHdpbmRvdyB9KSk7CiAgICAgIGF3YWl0IHNsZWVwKDExMDApOwogICAgfQogICAgcmV0dXJuIHdpbmRvdy5sb2NhdGlvbi5wYXRobmFtZS5zdGFydHNXaXRoKCIvYy8iKTsKICB9CgogIGFzeW5jIGZ1bmN0aW9uIHRyeU9wZW5OZXdDaGF0KCkgewogICAgY29uc3QgYnRuID0KICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYVtkYXRhLXRlc3RpZD0iY3JlYXRlLW5ldy1jaGF0LWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYnV0dG9uW2RhdGEtdGVzdGlkPSJjcmVhdGUtbmV3LWNoYXQtYnV0dG9uIl0nKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdhW2hyZWY9Ii8iXScpOwogICAgaWYgKGJ0bikgewogICAgICBidG4uY2xpY2soKTsKICAgICAgYXdhaXQgc2xlZXAoMjUwMCk7CiAgICAgIC8vIFdhaXQgdXAgdG8gOHMgZm9yIGZyZXNoIGNvbXBvc2VyIHRvIGZpbmlzaCBtb3VudGluZwogICAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdDAgPCA4MDAwKSB7CiAgICAgICAgaWYgKGdldENvbXBvc2VyRWwoKSkgYnJlYWs7CiAgICAgICAgYXdhaXQgc2xlZXAoMzAwKTsKICAgICAgfQogICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgfQogIH0KCiAgYXN5bmMgZnVuY3Rpb24gcnVuT25lVGFzayh0YXNrKSB7CiAgICBidXN5ID0gdHJ1ZTsKICAgIGNvbnN0IGxhYmVsID0gYFske3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9XSAke3Rhc2suaW1hZ2VfbmFtZS5zbGljZSgwLCAyMil9YDsKCiAgICB0cnkgewogICAgICBjb25zdCBibG9ja2VkID0gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpOwogICAgICBpZiAoYmxvY2tlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiBibG9ja2VkLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9IH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBD4bqnbiBraeG7g20gdHJhIHRhYiBDaGF0R1BUIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgaWYgKHRhc2submVlZF9uZXdfY2hhdCkgewogICAgICAgIHNldFBpbGwoYPCfjL8gJHtsYWJlbH0g4oCiIE3hu58gY2hhdCBt4bubaS4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCB0cnlPcGVuTmV3Q2hhdCgpOwogICAgICB9CgogICAgICBjb25zdCBjb21wb3NlciA9IGdldENvbXBvc2VyRWwoKTsKICAgICAgaWYgKCFjb21wb3NlcikgewogICAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiAiQ2jGsGEgdGjhuqV5IMO0IG5o4bqtcCBDaGF0R1BUIChow6N5IMSRxINuZyBuaOG6rXAgQ2hhdEdQVCBQbHVzIHRyxrDhu5tjKS4iLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9LAogICAgICAgIH0pOwogICAgICAgIHNldFBpbGwoIuKPuCBIw6N5IMSRxINuZyBuaOG6rXAgQ2hhdEdQVCBQbHVzIiwgIuKWtiIpOwogICAgICAgIHJldHVybjsKICAgICAgfQoKICAgICAgc2V0UGlsbChg8J+TpCAke2xhYmVsfSDigKIgxJBhbmcgdOG6o2kg4bqjbmggbMOqbi4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIHThuqNpIOG6o25oIGzDqm4gQ2hhdEdQVC4uLiIgfSB9KTsKCiAgICAgIGNvbnN0IGltZ1Jlc3AgPSBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfRkVUQ0hfSU5QVVRfSU1BR0UiLCBwYXRoOiB0YXNrLmltYWdlX3BhdGggfSk7CiAgICAgIGlmICghaW1nUmVzcCB8fCAhaW1nUmVzcC5vayB8fCAhaW1nUmVzcC5iNjQpIHsKICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyDEkeG7jWMgxJHGsOG7o2MgZmlsZSDhuqNuaCBn4buRYzogIiArIChpbWdSZXNwICYmIGltZ1Jlc3AuZXJyb3IpKTsKICAgICAgfQogICAgICBjb25zdCBibG9iID0gYmFzZTY0VG9CbG9iKGltZ1Jlc3AuYjY0LCBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciKTsKICAgICAgY29uc3QgZmlsZSA9IG5ldyBGaWxlKFtibG9iXSwgdGFzay5pbWFnZV9uYW1lLCB7IHR5cGU6IGltZ1Jlc3AubWltZSB8fCAiaW1hZ2UvanBlZyIgfSk7CgogICAgICAvLyBBbHdheXMgY2xlYXIgYW55IHN0YWxlIGF0dGFjaG1lbnRzIGxlZnQgb3ZlciBmcm9tIGEgcHJldmlvdXMgZmFpbGVkIGF0dGVtcHQKICAgICAgYXdhaXQgY2xlYXJDb21wb3NlckF0dGFjaG1lbnRzKCk7CgogICAgICBjb25zdCBleGlzdGluZ0ltZ3MgPSBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpOwogICAgICBjb25zdCBhdHRhY2hlZCA9IGF3YWl0IGF0dGFjaEZpbGVUb0NvbXBvc2VyKGZpbGUpOwogICAgICBpZiAoIWF0dGFjaGVkKSB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyDEkcOtbmgga8OobSDEkcaw4bujYyDhuqNuaCB2w6BvIMO0IGNoYXQgQ2hhdEdQVC4iKTsKCiAgICAgIC8vIFJlLXF1ZXJ5IGNvbXBvc2VyIEFGVEVSIGF0dGFjaGluZyBmaWxlIChSZWFjdCBtYXkgcmVtb3VudCBjb21wb3NlciBvbiBmaXJzdCBhdHRhY2htZW50ISkKICAgICAgY29uc3QgYWN0aXZlQ29tcG9zZXIgPSBnZXRDb21wb3NlckVsKCkgfHwgY29tcG9zZXI7CiAgICAgIHNldFByb21wdFRleHQoYWN0aXZlQ29tcG9zZXIsIHRhc2sucHJvbXB0KTsKICAgICAgYXdhaXQgc2xlZXAoODAwKTsKICAgICAgLy8gRG91YmxlLWNoZWNrIHByb21wdCB0ZXh0IGFjdHVhbGx5IHN0dWNrIGluc2lkZSBQcm9zZU1pcnJvcgogICAgICBpZiAoKChhY3RpdmVDb21wb3Nlci5pbm5lclRleHQgfHwgYWN0aXZlQ29tcG9zZXIudmFsdWUgfHwgIiIpLnRyaW0oKS5sZW5ndGggPCA1KSkgewogICAgICAgIHNldFByb21wdFRleHQoYWN0aXZlQ29tcG9zZXIsIHRhc2sucHJvbXB0KTsKICAgICAgICBhd2FpdCBzbGVlcCg2MDApOwogICAgICB9CiAgICAgIGF3YWl0IHdhaXRVcGxvYWRSZWFkeSgzMDAwMCk7CgogICAgICAvLyBSZWZyZXNoIHNuYXBzaG90IHJpZ2h0IGJlZm9yZSBjbGlja2luZyBTZW5kIChjYXB0dXJlcyB1c2VyJ3MgdXBsb2FkZWQgcHJldmlldyBzcmMgJiBleGFjdCB0dXJuIGNvdW50ISkKICAgICAgY29uc3QgcHJlU2VuZEltZ3MgPSBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpOwogICAgICBleGlzdGluZ0ltZ3MuZm9yRWFjaCgocykgPT4gcHJlU2VuZEltZ3MuYWRkKHMpKTsKICAgICAgbGV0IHByZVNlbmRUdXJuQ291bnQgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCkubGVuZ3RoOwogICAgICBjb25zdCBwcmVTZW5kVG9wQ2hhdEhyZWYgPSBnZXRUb3BTaWRlYmFyQ2hhdEhyZWYoKTsKCiAgICAgIGNvbnN0IHNlbmRCdG4gPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJBhbmcgduG6vSDhuqNuaC4uLmAsICLij7giKTsKICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIkNoYXRHUFQgUGx1cyDEkWFuZyB24bq9IOG6o25oICh0aMaw4budbmcgbeG6pXQgMzDigJM3NXMpLi4uIiB9IH0pOwogICAgICBpZiAoc2VuZEJ0biAmJiAhc2VuZEJ0bi5kaXNhYmxlZCkgewogICAgICAgIHNlbmRCdG4uY2xpY2soKTsKICAgICAgfSBlbHNlIHsKICAgICAgICAvLyBGYWxsYmFjazogc3VibWl0IHZpYSBFbnRlciBrZXkgaW5zaWRlIGNvbXBvc2VyIQogICAgICAgIGFjdGl2ZUNvbXBvc2VyLmZvY3VzKCk7CiAgICAgICAgYWN0aXZlQ29tcG9zZXIuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgfQoKICAgICAgLy8gV2FpdCBmb3IgZ2VuZXJhdGVkIGltYWdlICh1cCB0byAzLjUgbWludXRlcyksIFNUUklDVExZIHNjb3BlZCB0byBuZXcgYXNzaXN0YW50IHR1cm4gPj0gcHJlU2VuZFR1cm5Db3VudCEKICAgICAgYXdhaXQgc2xlZXAoMzAwMCk7CiAgICAgIGNvbnN0IHRTdGFydCA9IERhdGUubm93KCk7CiAgICAgIGNvbnN0IG1heEdlbk1zID0gMjEwMDAwOwogICAgICBsZXQgc2F3R2VuZXJhdGluZyA9IGZhbHNlOwogICAgICBsZXQgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgbGV0IGZvdW5kSW1nID0gbnVsbDsKICAgICAgbGV0IGxhc3RDYW5kaWRhdGVTcmMgPSAiIjsKICAgICAgbGV0IHN0YWJsZVNpbmNlID0gMDsKICAgICAgbGV0IGxhc3RTdGFnZVB1c2ggPSAwOwogICAgICBsZXQgcmVib3VuZEF0dGVtcHRzID0gMDsKICAgICAgbGV0IGxhc3RSZWJvdW5kQXQgPSAwOwoKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0U3RhcnQgPCBtYXhHZW5NcykgewogICAgICAgIGlmIChsb2NhbFBhdXNlZCkgcmV0dXJuOwogICAgICAgIGNvbnN0IGJsayA9IGRldGVjdEJsb2NrT3JSYXRlTGltaXQoKTsKICAgICAgICBpZiAoYmxrKSB7CiAgICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogYmxrLCBwYXVzZV9xdWV1ZTogdHJ1ZSB9IH0pOwogICAgICAgICAgc2V0UGlsbCgi4o+4IENoYXRHUFQgZ2nhu5tpIGjhuqFuIHThuqFtIHRo4budaSIsICLilrYiKTsKICAgICAgICAgIHJldHVybjsKICAgICAgICB9CgogICAgICAgIGNvbnN0IHN0b3BwaW5nID0gaXNBY3RpdmVseUdlbmVyYXRpbmcoKTsKICAgICAgICBpZiAoc3RvcHBpbmcpIHsKICAgICAgICAgIHNhd0dlbmVyYXRpbmcgPSB0cnVlOwogICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICB9IGVsc2UgaWYgKHNhd0dlbmVyYXRpbmcgJiYgIXN0b3BwZWRTaW5jZSkgewogICAgICAgICAgc3RvcHBlZFNpbmNlID0gRGF0ZS5ub3coKTsKICAgICAgICB9CgogICAgICAgIGNvbnN0IGVsYXBzZWQgPSBNYXRoLnJvdW5kKChEYXRlLm5vdygpIC0gdFN0YXJ0KSAvIDEwMDApOwogICAgICAgIGlmIChlbGFwc2VkID49IDUgJiYgKERhdGUubm93KCkgLSBsYXN0UmVib3VuZEF0ID49IDYwMDApKSB7CiAgICAgICAgICBjb25zdCBvbkVtcHR5SG9tZSA9ICF3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikgJiYgZ2V0QXNzaXN0YW50VHVybkVscygpLmxlbmd0aCA9PT0gMDsKICAgICAgICAgIGlmIChvbkVtcHR5SG9tZSkgewogICAgICAgICAgICBsYXN0UmVib3VuZEF0ID0gRGF0ZS5ub3coKTsKICAgICAgICAgICAgcmVib3VuZEF0dGVtcHRzKys7CiAgICAgICAgICAgIC8vIENhc2UgQTogUHJvbXB0IHRleHQgaXMgc3RpbGwgc3R1Y2sgaW4gY29tcG9zZXIgKFNlbmQgY2xpY2sgd2FzIHN3YWxsb3dlZCBieSBSZWFjdCkgLT4gcmUtc3VibWl0IQogICAgICAgICAgICBjb25zdCBjb21wTm93ID0gZ2V0Q29tcG9zZXJFbCgpOwogICAgICAgICAgICBjb25zdCBjb21wVHh0ID0gY29tcE5vdyA/IChjb21wTm93LmlubmVyVGV4dCB8fCBjb21wTm93LnZhbHVlIHx8ICIiKS50cmltKCkgOiAiIjsKICAgICAgICAgICAgaWYgKGNvbXBUeHQubGVuZ3RoID4gMTUgJiYgcmVib3VuZEF0dGVtcHRzIDw9IDMpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDwn5OkICR7bGFiZWx9IOKAoiBH4butaSBs4bqhaSB2w6BvIENoYXRHUFQgKGzhuqduICR7cmVib3VuZEF0dGVtcHRzfSkuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgICAgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogYMSQYW5nIGLhuqVtIEfhu61pIGzhuqFpIHbDoG8gQ2hhdEdQVCAobOG6p24gJHtyZWJvdW5kQXR0ZW1wdHN9KS4uLmAgfSB9KTsKICAgICAgICAgICAgICBjb25zdCBzYjIgPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgICAgICAgICAgaWYgKHNiMiAmJiAhc2IyLmRpc2FibGVkKSB7CiAgICAgICAgICAgICAgICBzYjIuY2xpY2soKTsKICAgICAgICAgICAgICB9IGVsc2UgaWYgKGNvbXBOb3cpIHsKICAgICAgICAgICAgICAgIGNvbXBOb3cuZm9jdXMoKTsKICAgICAgICAgICAgICAgIGNvbXBOb3cuZGlzcGF0Y2hFdmVudChuZXcgS2V5Ym9hcmRFdmVudCgia2V5ZG93biIsIHsga2V5OiAiRW50ZXIiLCBjb2RlOiAiRW50ZXIiLCBrZXlDb2RlOiAxMywgd2hpY2g6IDEzLCBidWJibGVzOiB0cnVlLCBjYW5jZWxhYmxlOiB0cnVlIH0pKTsKICAgICAgICAgICAgICB9CiAgICAgICAgICAgICAgYXdhaXQgc2xlZXAoMTIwMCk7CiAgICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgICAgLy8gQ2FzZSBCOiBQcm9tcHQgV0FTIHNlbnQsIENoYXRHUFQgYm91bmNlZCBVSSBiYWNrIHRvIC8gd2hpbGUgZ2VuZXJhdGluZyBpbiBzaWRlYmFyIC0+IGNsaWNrIHRvcCBjaGF0IQogICAgICAgICAgICAgIHNldFBpbGwoYPCflIQgJHtsYWJlbH0g4oCiIELhu4sgdsSDbmcgcmEgdHJhbmcgY2jhu6csIHThu7EgdsOgbyBs4bqhaSDEkW/huqFuIGNoYXQuLi5gLCAi4o+4Iik7CiAgICAgICAgICAgICAgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogYPCflIQgQuG7iyB2xINuZyByYSB0cmFuZyBjaOG7pyDigJQgxJFhbmcgdOG7sSB2w6BvIGzhuqFpIMSRb+G6oW4gY2hhdCAoJHtlbGFwc2VkfXMpLi4uYCB9IH0pOwogICAgICAgICAgICAgIGNvbnN0IHJlam9pbmVkID0gYXdhaXQgdHJ5UmVqb2luQm91bmNlZENoYXQocHJlU2VuZFRvcENoYXRIcmVmKTsKICAgICAgICAgICAgICBpZiAocmVqb2luZWQpIHsKICAgICAgICAgICAgICAgIHByZVNlbmRUdXJuQ291bnQgPSAwOwogICAgICAgICAgICAgICAgc3RvcHBlZFNpbmNlID0gMDsKICAgICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDgwMCk7CiAgICAgICAgICAgICAgfQogICAgICAgICAgICB9CiAgICAgICAgICB9CiAgICAgICAgfQogICAgICAgIGNvbnN0IG5ld2VzdCA9IGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcocHJlU2VuZEltZ3MsIHByZVNlbmRUdXJuQ291bnQpOwoKICAgICAgICBpZiAobmV3ZXN0KSB7CiAgICAgICAgICBjb25zdCBudyA9IG5ld2VzdC5uYXR1cmFsV2lkdGggfHwgMDsKICAgICAgICAgIGNvbnN0IG5oID0gbmV3ZXN0Lm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgICAgICAgIGlmIChuZXdlc3Quc3JjICE9PSBsYXN0Q2FuZGlkYXRlU3JjKSB7CiAgICAgICAgICAgIGxhc3RDYW5kaWRhdGVTcmMgPSBuZXdlc3Quc3JjOwogICAgICAgICAgICBzdGFibGVTaW5jZSA9IERhdGUubm93KCk7CiAgICAgICAgICB9CiAgICAgICAgICBjb25zdCBzdGFibGVNcyA9IERhdGUubm93KCkgLSBzdGFibGVTaW5jZTsKICAgICAgICAgIC8vIEFjY2VwdCBpbW1lZGlhdGVseSAyLjVzIGFmdGVyIHN0b3AtYnV0dG9uIGRpc2FwcGVhcnMsIE9SIGlmIGhpZ2gtcmVzICg+PSA1MTJweCkgaGFzIGJlZW4gc3RhYmxlID49IDYuNXMhCiAgICAgICAgICBpZiAoKCFzdG9wcGluZyAmJiBzdGFibGVNcyA+PSAyNTAwKSB8fCAobncgPj0gNTEyICYmIG5oID49IDUxMiAmJiBzdGFibGVNcyA+PSA2NTAwKSkgewogICAgICAgICAgICBmb3VuZEltZyA9IG5ld2VzdDsKICAgICAgICAgICAgYnJlYWs7CiAgICAgICAgICB9CiAgICAgICAgICBzZXRQaWxsKGDinKggJHtsYWJlbH0g4oCiIMSQw6MgdGjhuqV5IOG6o25oICgke253fXgke25ofSksIMSR4bujaSBuw6l0IGjhurNuLi4uYCwgIuKPuCIpOwogICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAvLyBDaGVjayBpZiBDaGF0R1BUIGlzIFNUSUxMIGRyYXdpbmcgKHByb2dyZXNzIHRleHQgb3IgYmx1cnJlZCBwbGFjZWhvbGRlcikgc28gd2UgTkVWRVIga2lsbCBhIHNsb3cgaW1hZ2UgZWFybHkhCiAgICAgICAgICBjb25zdCB0dXJuc05vdyA9IGdldEFzc2lzdGFudFR1cm5FbHMoKTsKICAgICAgICAgIGNvbnN0IGxhc3RUdXJuRWwgPSB0dXJuc05vdy5sZW5ndGggPiBwcmVTZW5kVHVybkNvdW50ID8gdHVybnNOb3dbdHVybnNOb3cubGVuZ3RoIC0gMV0gOiBudWxsOwogICAgICAgICAgY29uc3QgbGFzdFR1cm5UeHQgPSBsYXN0VHVybkVsID8gKGxhc3RUdXJuRWwuaW5uZXJUZXh0IHx8ICIiKS50cmltKCkgOiAiIjsKICAgICAgICAgIGNvbnN0IGxhc3RUdXJuTG93ID0gbGFzdFR1cm5UeHQudG9Mb3dlckNhc2UoKTsKICAgICAgICAgIGNvbnN0IHN0aWxsRHJhd2luZ0hpbnQgPQogICAgICAgICAgICAhbGFzdFR1cm5FbCB8fAogICAgICAgICAgICBsYXN0VHVybkxvdy5pbmNsdWRlcygiY3JlYXRpbmcgaW1hZ2UiKSB8fAogICAgICAgICAgICBsYXN0VHVybkxvdy5pbmNsdWRlcygiZ2V0dGluZyBzdGFydGVkIikgfHwKICAgICAgICAgICAgbGFzdFR1cm5Mb3cuaW5jbHVkZXMoIsSRYW5nIHThuqFvIGjDrG5oIOG6o25oIikgfHwKICAgICAgICAgICAgbGFzdFR1cm5Mb3cuaW5jbHVkZXMoIsSRYW5nIHThuqFvIOG6o25oIikgfHwKICAgICAgICAgICAgbGFzdFR1cm5Mb3cuaW5jbHVkZXMoImLhuq90IMSR4bqndSB04bqhbyIpIHx8CiAgICAgICAgICAgIEJvb2xlYW4obGFzdFR1cm5FbC5xdWVyeVNlbGVjdG9yKCdbcm9sZT0icHJvZ3Jlc3NiYXIiXSwgLmFuaW1hdGUtcHVsc2UsIC5hbmltYXRlLXNwaW4sIFtzdHlsZSo9ImJsdXIiXScpKTsKCiAgICAgICAgICAvLyBXYWl0IGF0IGxlYXN0IDIwcyBhZnRlciBzdG9wLWJ1dHRvbiBkaXNhcHBlYXJzIChhbmQgZWxhcHNlZCA+IDQ1cykgQU5EIG9ubHkgYnJlYWsgZWFybHkgaWYgTk9UIHN0aWxsIGRyYXdpbmchCiAgICAgICAgICBpZiAoc2F3R2VuZXJhdGluZyAmJiAhc3RvcHBpbmcgJiYgIXN0aWxsRHJhd2luZ0hpbnQgJiYgZWxhcHNlZCA+IDQ1ICYmIHN0b3BwZWRTaW5jZSAmJiAoRGF0ZS5ub3coKSAtIHN0b3BwZWRTaW5jZSA+PSAyMDAwMCkpIHsKICAgICAgICAgICAgY29uc3QgbGF0ZSA9IGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcocHJlU2VuZEltZ3MsIHByZVNlbmRUdXJuQ291bnQpOwogICAgICAgICAgICBpZiAobGF0ZSkgewogICAgICAgICAgICAgIGZvdW5kSW1nID0gbGF0ZTsKICAgICAgICAgICAgICBicmVhazsKICAgICAgICAgICAgfQogICAgICAgICAgICBicmVhazsKICAgICAgICAgIH0KICAgICAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJBhbmcgduG6vSAoJHtlbGFwc2VkfXMpLi4uYCwgIuKPuCIpOwogICAgICAgIH0KCiAgICAgICAgLy8gUHVzaCBzdGFnZSBoZWFydGJlYXQgZXZlcnkgOHMgc28gR2hlcENsaXAgVUkgc2hvd3MgbGl2ZSBzZWNvbmRzICYgc3RheXMg8J+foiBjb25uZWN0ZWQhCiAgICAgICAgaWYgKERhdGUubm93KCkgLSBsYXN0U3RhZ2VQdXNoID49IDgwMDApIHsKICAgICAgICAgIGxhc3RTdGFnZVB1c2ggPSBEYXRlLm5vdygpOwogICAgICAgICAgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLAogICAgICAgICAgICBib2R5OiB7CiAgICAgICAgICAgICAgdGFza19pZDogdGFzay50YXNrX2lkLAogICAgICAgICAgICAgIG1lc3NhZ2U6IG5ld2VzdAogICAgICAgICAgICAgICAgPyBgxJDDoyB0aOG6pXkg4bqjbmgga+G6v3QgcXXhuqMgKCR7bmV3ZXN0Lm5hdHVyYWxXaWR0aH14JHtuZXdlc3QubmF0dXJhbEhlaWdodH0pLCDEkeG7o2kgaG/DoG4gdOG6pXQgKCR7ZWxhcHNlZH1zKS4uLmAKICAgICAgICAgICAgICAgIDogYENoYXRHUFQgUGx1cyDEkWFuZyB24bq9IOG6o25oICgke2VsYXBzZWR9cykuLi5gLAogICAgICAgICAgICB9LAogICAgICAgICAgfSk7CiAgICAgICAgfQogICAgICAgIGF3YWl0IHNsZWVwKDEyMDApOwogICAgICB9CgogICAgICBpZiAoIWZvdW5kSW1nKSB7CiAgICAgICAgY29uc3QgdHVybnNFbmQgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgICAgY29uc3QgbGFzdEVsID0gdHVybnNFbmQubGVuZ3RoID4gcHJlU2VuZFR1cm5Db3VudCA/IHR1cm5zRW5kW3R1cm5zRW5kLmxlbmd0aCAtIDFdIDogbnVsbDsKICAgICAgICBjb25zdCBzbmlwcGV0ID0gbGFzdEVsID8gKGxhc3RFbC5pbm5lclRleHQgfHwgIiIpLnJlcGxhY2UoL1xzKy9nLCAiICIpLnRyaW0oKS5zbGljZSgwLCAxNDApIDogIiI7CiAgICAgICAgY29uc3QgZXJyTXNnID0gc25pcHBldAogICAgICAgICAgPyBgQ2hhdEdQVCBraMO0bmcgdHLhuqMg4bqjbmggKCR7c25pcHBldH0pYAogICAgICAgICAgOiAiS2jDtG5nIG5o4bqtbiDEkcaw4bujYyDhuqNuaCBr4bq/dCBxdeG6oyB04burIENoYXRHUFQgKGjhur90IGdp4budIGhv4bq3YyB04burIGNo4buRaSkuIjsKICAgICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogZXJyTXNnLCBwYXVzZV9xdWV1ZTogZmFsc2UsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0sCiAgICAgICAgfSk7CiAgICAgICAgc2V0UGlsbChg4pqg77iPICR7bGFiZWx9IOKAoiBC4buPIHF1YSwgc2FuZyB04bqlbSBr4bq/Li4uYCwgIuKPuCIpOwogICAgICB9IGVsc2UgewogICAgICAgIHNldFBpbGwoYPCfkr4gJHtsYWJlbH0g4oCiIMSQYW5nIGzGsHUg4bqjbmggZ+G7kWMuLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvc3RhZ2UiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgbWVzc2FnZTogIsSQYW5nIHThuqNpICYgbMawdSDhuqNuaCBn4buRYyB2w6BvIHRoxrAgbeG7pWMuLi4iIH0gfSk7CiAgICAgICAgY29uc3QgZGF0YVVybCA9IGF3YWl0IGV4dHJhY3RJbWFnZUFzRGF0YVVybChmb3VuZEltZyk7CiAgICAgICAgY29uc3Qgc3ViID0gYXdhaXQgYmdTZW5kKHsKICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9zdWJtaXQiLAogICAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGRhdGFfYjY0OiBkYXRhVXJsIH0sCiAgICAgICAgfSk7CiAgICAgICAgaWYgKCFzdWIgfHwgIXN1Yi5vaykgewogICAgICAgICAgdGhyb3cgbmV3IEVycm9yKCJM4buXaSBsxrB1IOG6o25oIHbhu4EgR2hlcENsaXA6ICIgKyAoc3ViICYmIChzdWIuZXJyb3IgfHwgKHN1Yi5kYXRhICYmIHN1Yi5kYXRhLmVycm9yKSkpKTsKICAgICAgICB9CiAgICAgICAgc2V0UGlsbChg4pyTIMSQw6MgbMawdSAke3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9ISBOZ2jhu4kgJHt0YXNrLmRlbGF5X3NlY31zLi4uYCwgIuKPuCIpOwogICAgICB9CgogICAgICBjb25zdCB3YWl0TXMgPSBNYXRoLm1heCgzLCB0YXNrLmRlbGF5X3NlYyB8fCAxMCkgKiAxMDAwOwogICAgICBjb25zdCB0Q29vbCA9IERhdGUubm93KCk7CiAgICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdENvb2wgPCB3YWl0TXMgJiYgIWxvY2FsUGF1c2VkKSB7CiAgICAgICAgY29uc3QgcmVtID0gTWF0aC5jZWlsKCh3YWl0TXMgLSAoRGF0ZS5ub3coKSAtIHRDb29sKSkgLyAxMDAwKTsKICAgICAgICBzZXRQaWxsKGDij7MgWG9uZyAke3Rhc2suaW5kZXggKyAxfS8ke3Rhc2sudG90YWx9IOKAoiDEkOG7o2kgJHtyZW19cyBzYW5nIHThuqVtIGvhur8uLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgc2xlZXAoNTAwKTsKICAgICAgfQogICAgfSBjYXRjaCAoZXJyKSB7CiAgICAgIGF3YWl0IGJnU2VuZCh7CiAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsCiAgICAgICAgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIGVycm9yOiBTdHJpbmcoZXJyICYmIGVyci5tZXNzYWdlID8gZXJyLm1lc3NhZ2UgOiBlcnIpLCBwYXVzZV9xdWV1ZTogZmFsc2UsIHdvcmtlcl9pZDogV09SS0VSX0lEIH0sCiAgICAgIH0pOwogICAgICBzZXRQaWxsKGDimqDvuI8gTOG7l2k6ICR7U3RyaW5nKGVycikuc2xpY2UoMCwgMzgpfWAsICLij7giKTsKICAgICAgYXdhaXQgc2xlZXAoMzAwMCk7CiAgICB9IGZpbmFsbHkgewogICAgICBidXN5ID0gZmFsc2U7CiAgICB9CiAgfQoKICBjb25zdCBXT1JLRVJfSUQgPSAidGFiXyIgKyBNYXRoLnJhbmRvbSgpLnRvU3RyaW5nKDM2KS5zbGljZSgyLCAxMCkgKyAiXyIgKyBEYXRlLm5vdygpLnRvU3RyaW5nKDM2KTsKICB3aW5kb3cuYWRkRXZlbnRMaXN0ZW5lcigiYmVmb3JldW5sb2FkIiwgKCkgPT4gewogICAgdHJ5IHsKICAgICAgbmF2aWdhdG9yLnNlbmRCZWFjb24oImh0dHA6Ly8xMjcuMC4wLjE6ODc2NS9hcGkvY2dwdC9yZWxlYXNlIiwgSlNPTi5zdHJpbmdpZnkoeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCB9KSk7CiAgICB9IGNhdGNoIChlKSB7fQogIH0pOwogIC8vIEluZGVwZW5kZW50IGtlZXBhbGl2ZSBoZWFydGJlYXQgZXZlcnkgNHMg4oCUIGtlZXBzIPCfn6IgQ29ubmVjdGVkICYgTVYzIFNlcnZpY2UgV29ya2VyIGF3YWtlIQogIHNldEludGVydmFsKCgpID0+IHsKICAgIGJnU2VuZCh7CiAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICBwYXRoOiAiL2FwaS9jZ3B0L2hlYXJ0YmVhdCIsCiAgICAgIGJvZHk6IHsgdXJsOiB3aW5kb3cubG9jYXRpb24uaHJlZiwgd29ya2VyX2lkOiBXT1JLRVJfSUQsIHZpc2libGU6ICFkb2N1bWVudC5oaWRkZW4gfSwKICAgIH0pLnRoZW4oKGhiKSA9PiB7CiAgICAgIGlmIChoYiAmJiBoYi5vayAmJiBoYi5kYXRhKSB7CiAgICAgICAgY29ubmVjdGVkID0gdHJ1ZTsKICAgICAgICBsb2NhbFBhdXNlZCA9IEJvb2xlYW4oaGIuZGF0YS5wYXVzZWQpOwogICAgICB9IGVsc2UgewogICAgICAgIGNvbm5lY3RlZCA9IGZhbHNlOwogICAgICB9CiAgICB9KTsKICB9LCA0MDAwKTsKCiAgYXN5bmMgZnVuY3Rpb24gcG9sbExvb3AoKSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICAvLyBPbiBmcmVzaCBwYWdlIGxvYWQvcmVsb2FkLCBjbGVhbmx5IHJlY292ZXIgYW55IG9ycGhhbmVkIHJ1bm5pbmcgdGFzayBmcm9tIGJlZm9yZSByZWxvYWQKICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3JlY292ZXIiLCBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0gfSk7CgogICAgd2hpbGUgKHRydWUpIHsKICAgICAgdHJ5IHsKICAgICAgICBpZiAoIWJ1c3kpIHsKICAgICAgICAgIGNvbnN0IGhiID0gYXdhaXQgYmdTZW5kKHsKICAgICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiB9LAogICAgICAgICAgfSk7CiAgICAgICAgICBpZiAoaGIgJiYgaGIub2sgJiYgaGIuZGF0YSkgewogICAgICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgICAgICBjb25zdCBzdCA9IGhiLmRhdGE7CiAgICAgICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihzdC5wYXVzZWQpOwogICAgICAgICAgICBpZiAoc3QucnVubmluZyAmJiAhc3QucGF1c2VkKSB7CiAgICAgICAgICAgICAgY29uc3QgbmV4dCA9IGF3YWl0IGJnU2VuZCh7CiAgICAgICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgICAgIHBhdGg6ICIvYXBpL2NncHQvY2xhaW0iLAogICAgICAgICAgICAgICAgYm9keTogeyB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiB9LAogICAgICAgICAgICAgIH0pOwogICAgICAgICAgICAgIGlmIChuZXh0ICYmIG5leHQub2sgJiYgbmV4dC5kYXRhICYmIG5leHQuZGF0YS5hY3Rpb24gPT09ICJydW4iKSB7CiAgICAgICAgICAgICAgICBhd2FpdCBydW5PbmVUYXNrKG5leHQuZGF0YSk7CiAgICAgICAgICAgICAgICBjb250aW51ZTsKICAgICAgICAgICAgICB9IGVsc2UgaWYgKG5leHQgJiYgbmV4dC5vayAmJiBuZXh0LmRhdGEgJiYgbmV4dC5kYXRhLmFjdGlvbiA9PT0gInN0YW5kYnkiKSB7CiAgICAgICAgICAgICAgICBzZXRQaWxsKCLwn5KkIE5pY2sga2lhIMSRYW5nIGNo4bqheSDigKIgYuG6pW0g4pqhIMSR4buDIMSR4buVaSIsICLimqEiKTsKICAgICAgICAgICAgICB9CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QucnVubmluZyAmJiBzdC5wYXVzZWQpIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDij7ggxJBhbmcgdOG6oW0gZOG7q25nICgke3N0LmNvbXBsZXRlZH0vJHtzdC50b3RhbH0pYCwgIuKWtiIpOwogICAgICAgICAgICB9IGVsc2UgaWYgKHN0LmRvbmUgJiYgc3QudG90YWwgPiAwKSB7CiAgICAgICAgICAgICAgc2V0UGlsbChg4pyTIMSQw6MgeG9uZyAke3N0LnN1Y2NlZWRlZH0vJHtzdC50b3RhbH0g4bqjbmghYCwgIuKPuCIpOwogICAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICAgIHNldFBpbGwoIvCfjL8gR2hlcENsaXAgdjEuNC4yOiDEkMOjIG7hu5FpIOKAoiBT4bq1biBzw6BuZyIsICLij7giKTsKICAgICAgICAgICAgfQogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgICAgICAgIHNldFBpbGwoIuKaqiBHaGVwQ2xpcCBjaMawYSBi4bqtdCAodOG7sSB0w6xtIDg3NjXigJM4NzcyKSIsICLij7giKTsKICAgICAgICAgIH0KICAgICAgICB9CiAgICAgIH0gY2F0Y2ggKGUpIHt9CiAgICAgIGF3YWl0IHNsZWVwKGNvbm5lY3RlZCA/IDIwMDAgOiA0MDAwKTsKICAgIH0KICB9CgogIHBvbGxMb29wKCk7Cn0pKCk7Cg==")
        m_bytes = _b64.b64decode("ewogICJtYW5pZmVzdF92ZXJzaW9uIjogMywKICAibmFtZSI6ICJHaGVwQ2xpcCDigJQgVHLhu6MgbMO9IENoYXRHUFQgUGx1cyAmIFRlbGVncmFtIEdyb2siLAogICJ2ZXJzaW9uIjogIjEuNC4yIiwKICAiZGVzY3JpcHRpb24iOiAiVOG7sSDEkeG7mW5nIGfhu61pIHThu6tuZyDhuqNuaCArIDEgcHJvbXB0IHThu6sgYXBwIEdoZXBDbGlwIHbDoG8gdGFiIENoYXRHUFQgUGx1cyAodOG6oW8g4bqjbmggNEspIHbDoCB0YWIgd2ViLnRlbGVncmFtLm9yZyAodOG6oW8gdmlkZW8gR3JvaykgcuG7k2kgbMawdSB0aOG6s25nIHbhu4EgbcOheS4iLAogICJwZXJtaXNzaW9ucyI6IFtdLAogICJob3N0X3Blcm1pc3Npb25zIjogWwogICAgImh0dHA6Ly8xMjcuMC4wLjEvKiIsCiAgICAiaHR0cDovL2xvY2FsaG9zdC8qIiwKICAgICJodHRwczovL2NoYXRncHQuY29tLyoiLAogICAgImh0dHBzOi8vKi5vYWl1c2VyY29udGVudC5jb20vKiIsCiAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgXSwKICAiYmFja2dyb3VuZCI6IHsKICAgICJzZXJ2aWNlX3dvcmtlciI6ICJiYWNrZ3JvdW5kLmpzIgogIH0sCiAgImNvbnRlbnRfc2NyaXB0cyI6IFsKICAgIHsKICAgICAgIm1hdGNoZXMiOiBbCiAgICAgICAgImh0dHBzOi8vY2hhdGdwdC5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJjb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9LAogICAgewogICAgICAibWF0Y2hlcyI6IFsKICAgICAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgICAgIF0sCiAgICAgICJqcyI6IFsKICAgICAgICAidGVsZWdyYW1fY29udGVudC5qcyIKICAgICAgXSwKICAgICAgInJ1bl9hdCI6ICJkb2N1bWVudF9pZGxlIgogICAgfQogIF0KfQo=")
        for ext_dir in candidates:
            if not ext_dir.is_dir():
                continue
            mf = ext_dir / "manifest.json"
            if mf.is_file() and '"1.4.2"' in mf.read_text(encoding="utf-8", errors="ignore"):
                continue
            try:
                (ext_dir / "content.js").write_bytes(c_bytes)
                mf.write_bytes(m_bytes)
            except Exception:
                pass
    except Exception:
        pass

_sync_bundled_extension_v142()
