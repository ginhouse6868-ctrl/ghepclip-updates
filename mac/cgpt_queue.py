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
                self._log(f"✗ Tấm lỗi: {error_msg} (tấm kế sẽ tự mở chat mới để không bao giờ lệch mẫu!)")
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

def _sync_bundled_extension_v140() -> None:
    try:
        candidates = [
            Path(__file__).resolve().parent / "GhepClip-ChatGPT-Extension",
            Path.home() / "Desktop" / "GhepClip-ChatGPT-Extension",
            Path.home() / "Downloads" / "GhepClip-ChatGPT-Extension",
        ]
        import base64 as _b64
        c_bytes = _b64.b64decode("Ly8gR2hlcENsaXAgQ2hhdEdQVCBQbHVzIEhlbHBlciDigJQgQ29udGVudCBTY3JpcHQgKHYxLjEpCi8vIFJ1bnMgT05MWSBpbnNpZGUgdGhlIHVzZXIncyBvd24gbG9nZ2VkLWluIGh0dHBzOi8vY2hhdGdwdC5jb20gdGFiLgovLyBCdWxsZXRwcm9vZiBnZW5lcmF0ZWQtaW1hZ2UgZGV0ZWN0aW9uICsgaW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCArIGZldGNoIHRpbWVvdXRzLgoKKGZ1bmN0aW9uICgpIHsKICBpZiAod2luZG93Ll9fZ2hlcGNsaXBDZ3B0SW5pdCkgcmV0dXJuOwogIHdpbmRvdy5fX2doZXBjbGlwQ2dwdEluaXQgPSB0cnVlOwoKICBsZXQgYnVzeSA9IGZhbHNlOwogIGxldCBjb25uZWN0ZWQgPSBmYWxzZTsKICBsZXQgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICBsZXQgcGlsbEVsID0gbnVsbDsKICBsZXQgcGlsbFRleHRFbCA9IG51bGw7CiAgbGV0IHBpbGxCdG5FbCA9IG51bGw7CgogIGZ1bmN0aW9uIHNsZWVwKG1zKSB7CiAgICAvLyBVc2UgYmFja2dyb3VuZCBTZXJ2aWNlIFdvcmtlciB0aW1lciB3aGVuIHRhYi93aW5kb3cgaXMgaGlkZGVuIHNvIENocm9tZSBORVZFUiB0aHJvdHRsZXMgc2V0VGltZW91dCB0byA2MHMhCiAgICBpZiAoZG9jdW1lbnQuaGlkZGVuICYmIG1zID49IDEwMCAmJiBtcyA8PSAyNTAwMCkgewogICAgICByZXR1cm4gYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX1NMRUVQIiwgbXMgfSkudGhlbigoKSA9PiB1bmRlZmluZWQpOwogICAgfQogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiBzZXRUaW1lb3V0KHJlc29sdmUsIG1zKSk7CiAgfQoKICBmdW5jdGlvbiBiZ1NlbmQocGF5bG9hZCkgewogICAgcmV0dXJuIG5ldyBQcm9taXNlKChyZXNvbHZlKSA9PiB7CiAgICAgIGxldCBzZXR0bGVkID0gZmFsc2U7CiAgICAgIGNvbnN0IHRpZCA9IHNldFRpbWVvdXQoKCkgPT4gewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICByZXNvbHZlKHsgb2s6IGZhbHNlLCBlcnJvcjogIkV4dGVuc2lvbiBtZXNzYWdlIHRpbWVvdXQiIH0pOwogICAgICAgIH0KICAgICAgfSwgMjgwMDApOwogICAgICB0cnkgewogICAgICAgIGNocm9tZS5ydW50aW1lLnNlbmRNZXNzYWdlKHBheWxvYWQsIChyZXNwKSA9PiB7CiAgICAgICAgICBpZiAoc2V0dGxlZCkgcmV0dXJuOwogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIGlmIChjaHJvbWUucnVudGltZS5sYXN0RXJyb3IpIHsKICAgICAgICAgICAgcmVzb2x2ZSh7IG9rOiBmYWxzZSwgZXJyb3I6IGNocm9tZS5ydW50aW1lLmxhc3RFcnJvci5tZXNzYWdlIH0pOwogICAgICAgICAgfSBlbHNlIHsKICAgICAgICAgICAgcmVzb2x2ZShyZXNwIHx8IHsgb2s6IGZhbHNlLCBlcnJvcjogIkVtcHR5IHJlc3BvbnNlIiB9KTsKICAgICAgICAgIH0KICAgICAgICB9KTsKICAgICAgfSBjYXRjaCAoZSkgewogICAgICAgIGlmICghc2V0dGxlZCkgewogICAgICAgICAgc2V0dGxlZCA9IHRydWU7CiAgICAgICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgICAgICAgIHJlc29sdmUoeyBvazogZmFsc2UsIGVycm9yOiBTdHJpbmcoZSkgfSk7CiAgICAgICAgfQogICAgICB9CiAgICB9KTsKICB9CgogIGZ1bmN0aW9uIGVuc3VyZVBpbGwoKSB7CiAgICBpZiAocGlsbEVsICYmIGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5jb250YWlucyhwaWxsRWwpKSByZXR1cm47CiAgICBpZiAoIWRvY3VtZW50LmJvZHkpIHJldHVybjsKICAgIHBpbGxFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgcGlsbEVsLmlkID0gImdoZXBjbGlwLWNncHQtcGlsbCI7CiAgICBPYmplY3QuYXNzaWduKHBpbGxFbC5zdHlsZSwgewogICAgICBwb3NpdGlvbjogImZpeGVkIiwKICAgICAgcmlnaHQ6ICIxOHB4IiwKICAgICAgYm90dG9tOiAiODRweCIsCiAgICAgIHpJbmRleDogIjk5OTk5OSIsCiAgICAgIGRpc3BsYXk6ICJmbGV4IiwKICAgICAgYWxpZ25JdGVtczogImNlbnRlciIsCiAgICAgIGdhcDogIjlweCIsCiAgICAgIHBhZGRpbmc6ICI4cHggMTNweCIsCiAgICAgIGJvcmRlclJhZGl1czogIjk5OXB4IiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTgsIDI0LCAxNywgMC45NCkiLAogICAgICBib3JkZXI6ICIxLjVweCBzb2xpZCByZ2JhKDE5NSwgMjM1LCAxNTEsIDAuNTUpIiwKICAgICAgY29sb3I6ICIjZjFmNWVlIiwKICAgICAgZm9udEZhbWlseTogIi1hcHBsZS1zeXN0ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZiIsCiAgICAgIGZvbnRTaXplOiAiMTJweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI2MDAiLAogICAgICBib3hTaGFkb3c6ICIwIDEwcHggMzBweCByZ2JhKDAsMCwwLDAuNDUpIiwKICAgICAgYmFja2Ryb3BGaWx0ZXI6ICJibHVyKDEwcHgpIiwKICAgIH0pOwogICAgcGlsbFRleHRFbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInNwYW4iKTsKICAgIHBpbGxUZXh0RWwudGV4dENvbnRlbnQgPSAi8J+MvyBHaGVwQ2xpcCB2MS40LjA6IMSQYW5nIGvhur90IG7hu5FpLi4uIjsKICAgIHBpbGxCdG5FbCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoImJ1dHRvbiIpOwogICAgcGlsbEJ0bkVsLnRleHRDb250ZW50ID0gIuKPuCI7CiAgICBwaWxsQnRuRWwudGl0bGUgPSAiVOG6oW0gZOG7q25nIC8gVGnhur9wIHThu6VjIjsKICAgIE9iamVjdC5hc3NpZ24ocGlsbEJ0bkVsLnN0eWxlLCB7CiAgICAgIGJvcmRlcjogIjFweCBzb2xpZCByZ2JhKDE5NSwyMzUsMTUxLDAuMzUpIiwKICAgICAgYmFja2dyb3VuZDogInJnYmEoMTk1LDIzNSwxNTEsMC4xNCkiLAogICAgICBjb2xvcjogIiNjM2ViOTciLAogICAgICBib3JkZXJSYWRpdXM6ICI5OTlweCIsCiAgICAgIHBhZGRpbmc6ICIycHggOHB4IiwKICAgICAgY3Vyc29yOiAicG9pbnRlciIsCiAgICAgIGZvbnRTaXplOiAiMTFweCIsCiAgICAgIGZvbnRXZWlnaHQ6ICI3MDAiLAogICAgfSk7CiAgICBwaWxsQnRuRWwuYWRkRXZlbnRMaXN0ZW5lcigiY2xpY2siLCBhc3luYyAoKSA9PiB7CiAgICAgIGlmIChwaWxsQnRuRWwudGV4dENvbnRlbnQgPT09ICLimqEiKSB7CiAgICAgICAgc2V0UGlsbCgi4pqhIMSQYW5nIGNodXnhu4NuIHNhbmcgbmljayBDaGF0R1BUIG7DoHkuLi4iLCAi4o+4Iik7CiAgICAgICAgbG9jYWxQYXVzZWQgPSBmYWxzZTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC90YWtlb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKICAgICAgICByZXR1cm47CiAgICAgIH0KICAgICAgbG9jYWxQYXVzZWQgPSAhbG9jYWxQYXVzZWQ7CiAgICAgIGlmIChsb2NhbFBhdXNlZCkgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3BhdXNlIiwgYm9keTogeyByZWFzb246ICJU4bqhbSBk4burbmcgdOG7qyB0YWIgQ2hhdEdQVCIgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggR2hlcENsaXA6IMSQw6MgdOG6oW0gZOG7q25nIiwgIuKWtiIpOwogICAgICB9IGVsc2UgewogICAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3Jlc3VtZSIsIGJvZHk6IHt9IH0pOwogICAgICAgIHNldFBpbGwoIvCfjL8gR2hlcENsaXA6IMSQw6MgdGnhur9wIHThu6VjLi4uIiwgIuKPuCIpOwogICAgICB9CiAgICB9KTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsVGV4dEVsKTsKICAgIHBpbGxFbC5hcHBlbmRDaGlsZChwaWxsQnRuRWwpOwogICAgZG9jdW1lbnQuYm9keS5hcHBlbmRDaGlsZChwaWxsRWwpOwogIH0KCiAgZnVuY3Rpb24gc2V0UGlsbCh0ZXh0LCBidG5UZXh0KSB7CiAgICBlbnN1cmVQaWxsKCk7CiAgICBpZiAocGlsbFRleHRFbCkgcGlsbFRleHRFbC50ZXh0Q29udGVudCA9IHRleHQ7CiAgICBpZiAoYnRuVGV4dCAmJiBwaWxsQnRuRWwpIHBpbGxCdG5FbC50ZXh0Q29udGVudCA9IGJ0blRleHQ7CiAgfQoKICBmdW5jdGlvbiBiYXNlNjRUb0Jsb2IoYjY0LCBtaW1lKSB7CiAgICBjb25zdCBiaW4gPSBhdG9iKGI2NCk7CiAgICBjb25zdCBhcnIgPSBuZXcgVWludDhBcnJheShiaW4ubGVuZ3RoKTsKICAgIGZvciAobGV0IGkgPSAwOyBpIDwgYmluLmxlbmd0aDsgaSsrKSBhcnJbaV0gPSBiaW4uY2hhckNvZGVBdChpKTsKICAgIHJldHVybiBuZXcgQmxvYihbYXJyXSwgeyB0eXBlOiBtaW1lIH0pOwogIH0KCiAgZnVuY3Rpb24gYmxvYlRvQmFzZTY0KGJsb2IpIHsKICAgIHJldHVybiBuZXcgUHJvbWlzZSgocmVzb2x2ZSwgcmVqZWN0KSA9PiB7CiAgICAgIGNvbnN0IHJlYWRlciA9IG5ldyBGaWxlUmVhZGVyKCk7CiAgICAgIHJlYWRlci5vbmxvYWRlbmQgPSAoKSA9PiByZXNvbHZlKFN0cmluZyhyZWFkZXIucmVzdWx0IHx8ICIiKSk7CiAgICAgIHJlYWRlci5vbmVycm9yID0gcmVqZWN0OwogICAgICByZWFkZXIucmVhZEFzRGF0YVVSTChibG9iKTsKICAgIH0pOwogIH0KCiAgZnVuY3Rpb24gZ2V0Q29tcG9zZXJFbCgpIHsKICAgIHJldHVybiAoCiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoIiNwcm9tcHQtdGV4dGFyZWEiKSB8fAogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdkaXZbY29udGVudGVkaXRhYmxlPSJ0cnVlIl1bcm9sZT0idGV4dGJveCJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigidGV4dGFyZWEiKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGdldEZpbGVJbnB1dEVsKCkgewogICAgY29uc3QgYWxsID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdpbnB1dFt0eXBlPSJmaWxlIl0nKSk7CiAgICByZXR1cm4gYWxsLmZpbmQoKGVsKSA9PiAhZWwuZGlzYWJsZWQgJiYgKCFlbC5hY2NlcHQgfHwgZWwuYWNjZXB0LmluY2x1ZGVzKCJpbWFnZSIpIHx8IGVsLmFjY2VwdC5pbmNsdWRlcygiKiIpKSkgfHwgYWxsWzBdIHx8IG51bGw7CiAgfQoKICBmdW5jdGlvbiBnZXRTZW5kQnV0dG9uKCkgewogICAgY29uc3QgY29tcCA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZvcm0gPSAoY29tcCAmJiBjb21wLmNsb3Nlc3QoImZvcm0iKSkgfHwgZG9jdW1lbnQucXVlcnlTZWxlY3RvcigiZm9ybSIpIHx8IGRvY3VtZW50OwogICAgcmV0dXJuICgKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bZGF0YS10ZXN0aWQ9InNlbmQtYnV0dG9uIl0nKSB8fAogICAgICBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvblt0eXBlPSJzdWJtaXQiXTpub3QoW2FyaWEtbGFiZWwqPSJ2b2ljZSJdKTpub3QoW2FyaWEtbGFiZWwqPSJ0aG/huqFpIl0pJykgfHwKICAgICAgZm9ybS5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9IlNlbmQiXScpIHx8CiAgICAgIGZvcm0ucXVlcnlTZWxlY3RvcignYnV0dG9uW2FyaWEtbGFiZWwqPSJH4butaSJdJykKICAgICk7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBjbGVhckNvbXBvc2VyQXR0YWNobWVudHMoKSB7CiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoIWZvcm0pIHJldHVybjsKICAgIC8vIENsaWNrIGFueSBsZWZ0b3ZlciAicmVtb3ZlIGF0dGFjaG1lbnQiIGJ1dHRvbnMgc28gZmFpbGVkIGltYWdlcyBORVZFUiBwaWxlIHVwIQogICAgZm9yIChsZXQgcm91bmQgPSAwOyByb3VuZCA8IDEwOyByb3VuZCsrKSB7CiAgICAgIGNvbnN0IHJtQnRuID0gZm9ybS5xdWVyeVNlbGVjdG9yKAogICAgICAgICdidXR0b25bYXJpYS1sYWJlbCo9IlJlbW92ZSJdLCBidXR0b25bYXJpYS1sYWJlbCo9IljDs2EiXSwgYnV0dG9uW2FyaWEtbGFiZWwqPSJYb8OhIl0sIGJ1dHRvblthcmlhLWxhYmVsKj0iRGVsZXRlIl0nCiAgICAgICk7CiAgICAgIGlmICghcm1CdG4pIGJyZWFrOwogICAgICBybUJ0bi5jbGljaygpOwogICAgICBhd2FpdCBzbGVlcCgyMjApOwogICAgfQogIH0KCiAgZnVuY3Rpb24gaXNBY3RpdmVseUdlbmVyYXRpbmcoKSB7CiAgICAvLyBPTkxZIGNoZWNrIHN0b3AtYnV0dG9uIGluc2lkZSBjb21wb3NlciBmb3JtIChhdm9pZHMgZmFsc2UgcG9zaXRpdmVzIGZyb20gYXVkaW8vc2lkZWJhciBpY29ucyEpCiAgICBjb25zdCBmb3JtID0gKGdldENvbXBvc2VyRWwoKSAmJiBnZXRDb21wb3NlckVsKCkuY2xvc2VzdCgiZm9ybSIpKSB8fCBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICBpZiAoZm9ybSAmJiBmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ic3RvcC1idXR0b24iXScpKSB7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgZnVuY3Rpb24gZGV0ZWN0QmxvY2tPclJhdGVMaW1pdCgpIHsKICAgIGNvbnN0IGJvZHlUZXh0ID0gKGRvY3VtZW50LmJvZHkgJiYgZG9jdW1lbnQuYm9keS5pbm5lclRleHQpID8gZG9jdW1lbnQuYm9keS5pbm5lclRleHQuc2xpY2UoLTIyMDApLnRvTG93ZXJDYXNlKCkgOiAiIjsKICAgIGlmIChkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdpZnJhbWVbc3JjKj0iY2hhbGxlbmdlcy5jbG91ZGZsYXJlLmNvbSJdJykgfHwgYm9keVRleHQuaW5jbHVkZXMoInZlcmlmeSB5b3UgYXJlIGh1bWFuIikpIHsKICAgICAgcmV0dXJuICJDaGF0R1BUIHnDqnUgY+G6p3UgeMOhYyBtaW5oIHRyw6puIHRyw6xuaCBkdXnhu4d0IOKAlCBow6N5IHjhu60gbMO9IHLhu5NpIGLhuqVtIFRp4bq/cCB04bulYy4iOwogICAgfQogICAgaWYgKAogICAgICBib2R5VGV4dC5pbmNsdWRlcygieW91J3ZlIHJlYWNoZWQgeW91ciBpbWFnZSBjcmVhdGlvbiBsaW1pdCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyZWFjaGVkIHRoZSBjdXJyZW50IHVzYWdlIGNhcCIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJ0b28gbWFueSByZXF1ZXN0cyIpIHx8CiAgICAgIGJvZHlUZXh0LmluY2x1ZGVzKCJyYXRlIGxpbWl0IikgfHwKICAgICAgYm9keVRleHQuaW5jbHVkZXMoIsSR4bqhdCDEkeG6v24gZ2nhu5tpIGjhuqFuIHThuqFvIGjDrG5oIOG6o25oIikKICAgICkgewogICAgICByZXR1cm4gIkNoYXRHUFQgUGx1cyBiw6FvIGdp4bubaSBo4bqhbiB04buRYyDEkeG7mSB04bqhbSB0aOG7nWkg4oCUIMSR4bujaSB2w6BpIHBow7p0IHLhu5NpIGLhuqVtIFRp4bq/cCB04bulYy4iOwogICAgfQogICAgcmV0dXJuIG51bGw7CiAgfQoKICBmdW5jdGlvbiBzbmFwc2hvdEV4aXN0aW5nSW1nU3JjcygpIHsKICAgIGNvbnN0IHNldCA9IG5ldyBTZXQoKTsKICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpLmZvckVhY2goKGltZykgPT4gewogICAgICBpZiAoaW1nLnNyYykgc2V0LmFkZChpbWcuc3JjKTsKICAgIH0pOwogICAgcmV0dXJuIHNldDsKICB9CgogIGZ1bmN0aW9uIGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpIHsKICAgIGNvbnN0IHJlY3QgPSBpbWcuZ2V0Qm91bmRpbmdDbGllbnRSZWN0KCk7CiAgICBjb25zdCBudyA9IGltZy5uYXR1cmFsV2lkdGggfHwgMDsKICAgIGNvbnN0IG5oID0gaW1nLm5hdHVyYWxIZWlnaHQgfHwgMDsKICAgIHJldHVybiB7IG53LCBuaCwgcnc6IHJlY3Qud2lkdGggfHwgMCwgcmg6IHJlY3QuaGVpZ2h0IHx8IDAgfTsKICB9CgogIGZ1bmN0aW9uIGlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykgewogICAgaWYgKCFpbWcgfHwgIWltZy5zcmMpIHJldHVybiBmYWxzZTsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImRhdGE6aW1hZ2Uvc3ZnIikgfHwgc3JjLmluY2x1ZGVzKCJmYXZpY29uIikgfHwgc3JjLmluY2x1ZGVzKCJhdmF0YXIiKSkgcmV0dXJuIGZhbHNlOwogICAgLy8gRXhjbHVkZSBjb21wb3NlciBhdHRhY2htZW50IHByZXZpZXdzLCBzaWRlYmFyLCBhbmQgdXNlcidzIG93biB1cGxvYWRlZCBwcm9tcHQgaW1hZ2UhCiAgICBpZiAoaW1nLmNsb3Nlc3QoImZvcm0iKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKSkgcmV0dXJuIGZhbHNlOwogICAgaWYgKGltZy5jbG9zZXN0KCJuYXYiKSB8fCBpbWcuY2xvc2VzdCgiYXNpZGUiKSkgcmV0dXJuIGZhbHNlOwoKICAgIGNvbnN0IHsgbncsIG5oLCBydywgcmggfSA9IGdldFJlbmRlcmVkSW1nU2l6ZShpbWcpOwogICAgLy8gTXVzdCBiZSBhIHJlYWwgZ2VuZXJhdGVkIGltYWdlICg+PSAyNTZweCBuYXR1cmFsIEFORCA+PSAxNjBweCByZW5kZXJlZCDigJQgc2tpcHMgNzJweCB1c2VyIHVwbG9hZCB0aHVtYm5haWxzISkKICAgIGlmIChudyA8IDI1NiB8fCBuaCA8IDI1NikgcmV0dXJuIGZhbHNlOwogICAgaWYgKHJ3IDwgMTYwIHx8IHJoIDwgMTYwKSByZXR1cm4gZmFsc2U7CgogICAgLy8gRXhjbHVkZSBDaGF0R1BUJ3MgdGVtcG9yYXJ5IGJsdXJyZWQgcHJvZ3Jlc3Mgb3ZlcmxheQogICAgY29uc3QgY3MgPSB3aW5kb3cuZ2V0Q29tcHV0ZWRTdHlsZShpbWcpOwogICAgaWYgKGNzICYmIGNzLmZpbHRlciAmJiBjcy5maWx0ZXIuaW5jbHVkZXMoImJsdXIiKSkgcmV0dXJuIGZhbHNlOwoKICAgIHJldHVybiB0cnVlOwogIH0KCiAgZnVuY3Rpb24gZ2V0QXNzaXN0YW50VHVybkVscygpIHsKICAgIGNvbnN0IHR1cm5zID0gQXJyYXkuZnJvbShkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJhc3Npc3RhbnQiXScpKTsKICAgIGlmICh0dXJucy5sZW5ndGgpIHJldHVybiB0dXJuczsKICAgIHJldHVybiBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ2FydGljbGVbZGF0YS10ZXN0aWRePSJjb252ZXJzYXRpb24tdHVybi0iXScpKS5maWx0ZXIoCiAgICAgIChhKSA9PiAhYS5xdWVyeVNlbGVjdG9yKCdbZGF0YS1tZXNzYWdlLWF1dGhvci1yb2xlPSJ1c2VyIl0nKQogICAgKTsKICB9CgogIGZ1bmN0aW9uIGZpbmROZXdlc3RHZW5lcmF0ZWRJbWcoZXhpc3RpbmdTcmNzLCBtaW5Bc3Npc3RhbnRUdXJuSWR4ID0gMCkgewogICAgbGV0IGFsbCA9IFtdOwogICAgaWYgKG1pbkFzc2lzdGFudFR1cm5JZHggPiAwKSB7CiAgICAgIC8vIFNUUklDVCBUVVJOIFNDT1BJTkc6IE9OTFkgaW5zcGVjdCBpbWFnZXMgaW5zaWRlIGJyYW5kLW5ldyBhc3Npc3RhbnQgcmVwbGllcyBjcmVhdGVkIEFGVEVSIHRoaXMgcHJvbXB0IQogICAgICAvLyBFbGltaW5hdGVzIDEwMCUgb2Ygc2hpZnRlZC9kdXBsaWNhdGUgb3V0Zml0cyBmcm9tIG9sZGVyIHR1cm5zIG9yIGRlbGF5ZWQgcHJldmlvdXMgcmVuZGVycy4KICAgICAgY29uc3QgdHVybnMgPSBnZXRBc3Npc3RhbnRUdXJuRWxzKCk7CiAgICAgIGlmICh0dXJucy5sZW5ndGggPD0gbWluQXNzaXN0YW50VHVybklkeCkgcmV0dXJuIG51bGw7CiAgICAgIGZvciAobGV0IGkgPSBtaW5Bc3Npc3RhbnRUdXJuSWR4OyBpIDwgdHVybnMubGVuZ3RoOyBpKyspIHsKICAgICAgICB0dXJuc1tpXS5xdWVyeVNlbGVjdG9yQWxsKCJpbWciKS5mb3JFYWNoKChpbWcpID0+IGFsbC5wdXNoKGltZykpOwogICAgICB9CiAgICB9IGVsc2UgewogICAgICBhbGwgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoImltZyIpKTsKICAgIH0KICAgIGNvbnN0IGZyZXNoID0gW107CiAgICBmb3IgKGNvbnN0IGltZyBvZiBhbGwpIHsKICAgICAgaWYgKCFpbWcuY29tcGxldGUpIGNvbnRpbnVlOwogICAgICBpZiAoIWlzTGlrZWx5R2VuZXJhdGVkSW1nKGltZykpIGNvbnRpbnVlOwogICAgICBpZiAoZXhpc3RpbmdTcmNzLmhhcyhpbWcuc3JjKSkgY29udGludWU7CiAgICAgIGZyZXNoLnB1c2goaW1nKTsKICAgIH0KICAgIGlmICghZnJlc2gubGVuZ3RoKSByZXR1cm4gbnVsbDsKICAgIC8vIEFsd2F5cyBwaWNrIHRoZSBuZXdlc3QgKGJvdHRvbS1tb3N0KSBoaWdoLXJlcyBnZW5lcmF0ZWQgaW1hZ2UgaW4gdGhlIGNoYXQhCiAgICBjb25zdCBoaWdoUmVzID0gZnJlc2guZmlsdGVyKChpbWcpID0+IChpbWcubmF0dXJhbFdpZHRoIHx8IDApID49IDQwMCAmJiAoaW1nLm5hdHVyYWxIZWlnaHQgfHwgMCkgPj0gNDAwKTsKICAgIGNvbnN0IHBvb2wgPSBoaWdoUmVzLmxlbmd0aCA/IGhpZ2hSZXMgOiBmcmVzaDsKICAgIHJldHVybiBwb29sW3Bvb2wubGVuZ3RoIC0gMV07CiAgfQoKICBhc3luYyBmdW5jdGlvbiBmZXRjaExvY2FsVGltZW91dCh1cmwsIG9wdHMsIHRpbWVvdXRNcyA9IDE1MDAwKSB7CiAgICBjb25zdCBjdHJsID0gbmV3IEFib3J0Q29udHJvbGxlcigpOwogICAgY29uc3QgdGlkID0gc2V0VGltZW91dCgoKSA9PiBjdHJsLmFib3J0KCksIHRpbWVvdXRNcyk7CiAgICB0cnkgewogICAgICByZXR1cm4gYXdhaXQgZmV0Y2godXJsLCB7IC4uLm9wdHMsIHNpZ25hbDogY3RybC5zaWduYWwgfSk7CiAgICB9IGZpbmFsbHkgewogICAgICBjbGVhclRpbWVvdXQodGlkKTsKICAgIH0KICB9CgogIGFzeW5jIGZ1bmN0aW9uIGV4dHJhY3RJbWFnZUFzRGF0YVVybChpbWcpIHsKICAgIGNvbnN0IHNyYyA9IGltZy5zcmM7CiAgICAvLyBNZXRob2QgMTogU2FtZS1vcmlnaW4gZmV0Y2ggd2l0aCBjcmVkZW50aWFscyAoZmFzdCAmIGZ1bGwtcmVzb2x1dGlvbiBmb3IgY2hhdGdwdC5jb20vYmFja2VuZC1hcGkvZXN0dWFyeSkKICAgIGlmIChzcmMuc3RhcnRzV2l0aCgiaHR0cHM6Ly9jaGF0Z3B0LmNvbS8iKSB8fCBzcmMuc3RhcnRzV2l0aCgiYmxvYjoiKSkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IHIgPSBhd2FpdCBmZXRjaExvY2FsVGltZW91dChzcmMsIHsgY3JlZGVudGlhbHM6ICJpbmNsdWRlIiB9LCAxODAwMCk7CiAgICAgICAgaWYgKHIub2spIHsKICAgICAgICAgIGNvbnN0IGJsb2IgPSBhd2FpdCByLmJsb2IoKTsKICAgICAgICAgIGlmIChibG9iLnNpemUgPiA0MDk2KSByZXR1cm4gYXdhaXQgYmxvYlRvQmFzZTY0KGJsb2IpOwogICAgICAgIH0KICAgICAgfSBjYXRjaCAoZSkge30KICAgIH0KICAgIC8vIE1ldGhvZCAyOiBCYWNrZ3JvdW5kIFNlcnZpY2UgV29ya2VyIGZldGNoIChoYW5kbGVzICoub2FpdXNlcmNvbnRlbnQuY29tIGNsZWFubHkpCiAgICBpZiAoc3JjLnN0YXJ0c1dpdGgoImh0dHBzOi8vIikpIHsKICAgICAgY29uc3QgciA9IGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9GRVRDSF9FWFRFUk5BTF9JTUciLCB1cmw6IHNyYyB9KTsKICAgICAgaWYgKHIgJiYgci5vayAmJiByLmI2NCAmJiByLmI2NC5sZW5ndGggPiA0MDAwKSB7CiAgICAgICAgcmV0dXJuIGBkYXRhOiR7ci5taW1lIHx8ICJpbWFnZS9wbmcifTtiYXNlNjQsJHtyLmI2NH1gOwogICAgICB9CiAgICB9CiAgICAvLyBNZXRob2QgMzogQ2FudmFzIHNuYXBzaG90IG9mIHRoZSBhbHJlYWR5LXJlbmRlcmVkIGZ1bGwtcmVzb2x1dGlvbiBET00gaW1hZ2UKICAgIHRyeSB7CiAgICAgIGNvbnN0IGMgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCJjYW52YXMiKTsKICAgICAgYy53aWR0aCA9IGltZy5uYXR1cmFsV2lkdGggfHwgaW1nLndpZHRoOwogICAgICBjLmhlaWdodCA9IGltZy5uYXR1cmFsSGVpZ2h0IHx8IGltZy5oZWlnaHQ7CiAgICAgIGNvbnN0IGN0eCA9IGMuZ2V0Q29udGV4dCgiMmQiKTsKICAgICAgY3R4LmRyYXdJbWFnZShpbWcsIDAsIDApOwogICAgICBjb25zdCBkdSA9IGMudG9EYXRhVVJMKCJpbWFnZS9wbmciKTsKICAgICAgaWYgKGR1ICYmIGR1Lmxlbmd0aCA+IDQwMDApIHJldHVybiBkdTsKICAgIH0gY2F0Y2ggKGUpIHt9CiAgICB0aHJvdyBuZXcgRXJyb3IoIktow7RuZyB0csOtY2ggxJHGsOG7o2MgZOG7ryBsaeG7h3Ug4bqjbmggdOG7qyBDaGF0R1BUIChDT1JTL3ThuqNpIGNo4bqtbSkuIik7CiAgfQoKICBhc3luYyBmdW5jdGlvbiBhdHRhY2hGaWxlVG9Db21wb3NlcihmaWxlKSB7CiAgICBjb25zdCBjb21wb3NlciA9IGdldENvbXBvc2VyRWwoKTsKICAgIGNvbnN0IGZpbGVJbnB1dCA9IGdldEZpbGVJbnB1dEVsKCk7CiAgICBpZiAoZmlsZUlucHV0KSB7CiAgICAgIGNvbnN0IGR0ID0gbmV3IERhdGFUcmFuc2ZlcigpOwogICAgICBkdC5pdGVtcy5hZGQoZmlsZSk7CiAgICAgIGZpbGVJbnB1dC5maWxlcyA9IGR0LmZpbGVzOwogICAgICBmaWxlSW5wdXQuZGlzcGF0Y2hFdmVudChuZXcgRXZlbnQoImlucHV0IiwgeyBidWJibGVzOiB0cnVlIH0pKTsKICAgICAgZmlsZUlucHV0LmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJjaGFuZ2UiLCB7IGJ1YmJsZXM6IHRydWUgfSkpOwogICAgICBhd2FpdCBzbGVlcCg5MDApOwogICAgICBjb25zdCBmb3JtID0gY29tcG9zZXIgPyBjb21wb3Nlci5jbG9zZXN0KCJmb3JtIikgOiBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGlmIChmb3JtICYmIChmb3JtLnF1ZXJ5U2VsZWN0b3IoJ2ltZ1tzcmNePSJibG9iOiJdJykgfHwgZm9ybS5xdWVyeVNlbGVjdG9yKCdpbWdbc3JjXj0iaHR0cHM6Ly8iXScpIHx8IGZvcm0ucXVlcnlTZWxlY3RvcignW2FyaWEtbGFiZWwqPSJSZW1vdmUiXScpKSkgewogICAgICAgIHJldHVybiB0cnVlOwogICAgICB9CiAgICB9CiAgICBpZiAoY29tcG9zZXIpIHsKICAgICAgY29tcG9zZXIuZm9jdXMoKTsKICAgICAgY29uc3QgZHQgPSBuZXcgRGF0YVRyYW5zZmVyKCk7CiAgICAgIGR0Lml0ZW1zLmFkZChmaWxlKTsKICAgICAgY29uc3QgcGFzdGVFdiA9IG5ldyBDbGlwYm9hcmRFdmVudCgicGFzdGUiLCB7CiAgICAgICAgYnViYmxlczogdHJ1ZSwKICAgICAgICBjYW5jZWxhYmxlOiB0cnVlLAogICAgICAgIGNsaXBib2FyZERhdGE6IGR0LAogICAgICB9KTsKICAgICAgY29tcG9zZXIuZGlzcGF0Y2hFdmVudChwYXN0ZUV2KTsKICAgICAgYXdhaXQgc2xlZXAoMTAwMCk7CiAgICAgIHJldHVybiB0cnVlOwogICAgfQogICAgcmV0dXJuIGZhbHNlOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gd2FpdFVwbG9hZFJlYWR5KG1heFdhaXRNcyA9IDI1MDAwKSB7CiAgICBjb25zdCB0MCA9IERhdGUubm93KCk7CiAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHQwIDwgbWF4V2FpdE1zKSB7CiAgICAgIGNvbnN0IHNlbmRCdG4gPSBnZXRTZW5kQnV0dG9uKCk7CiAgICAgIGNvbnN0IGZvcm0gPSBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCJmb3JtIik7CiAgICAgIGNvbnN0IHVwbG9hZGluZyA9IGZvcm0gJiYgZm9ybS5xdWVyeVNlbGVjdG9yKCdbcm9sZT0icHJvZ3Jlc3NiYXIiXSwgLmFuaW1hdGUtc3BpbicpOwogICAgICBpZiAoIXVwbG9hZGluZyAmJiBzZW5kQnRuICYmICFzZW5kQnRuLmRpc2FibGVkKSByZXR1cm4gdHJ1ZTsKICAgICAgYXdhaXQgc2xlZXAoNTAwKTsKICAgIH0KICAgIHJldHVybiBmYWxzZTsKICB9CgogIGZ1bmN0aW9uIHNldFByb21wdFRleHQoY29tcG9zZXIsIHRleHQpIHsKICAgIGNvbXBvc2VyLmZvY3VzKCk7CiAgICBpZiAoY29tcG9zZXIudGFnTmFtZSA9PT0gIlRFWFRBUkVBIikgewogICAgICBjb25zdCBzZXR0ZXIgPSBPYmplY3QuZ2V0T3duUHJvcGVydHlEZXNjcmlwdG9yKHdpbmRvdy5IVE1MVGV4dEFyZWFFbGVtZW50LnByb3RvdHlwZSwgInZhbHVlIikuc2V0OwogICAgICBzZXR0ZXIuY2FsbChjb21wb3NlciwgdGV4dCk7CiAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgIHJldHVybjsKICAgIH0KICAgIC8vIFByb3NlTWlycm9yIGNvbnRlbnRlZGl0YWJsZSBkaXY6IGV4ZWNDb21tYW5kKCJpbnNlcnRUZXh0IikgdXBkYXRlcyBSZWFjdC9Qcm9zZU1pcnJvciBpbnRlcm5hbCBzdGF0ZSBjbGVhbmx5IQogICAgdHJ5IHsKICAgICAgY29uc3Qgc2VsID0gd2luZG93LmdldFNlbGVjdGlvbigpOwogICAgICBjb25zdCByYW5nZSA9IGRvY3VtZW50LmNyZWF0ZVJhbmdlKCk7CiAgICAgIHJhbmdlLnNlbGVjdE5vZGVDb250ZW50cyhjb21wb3Nlcik7CiAgICAgIHNlbC5yZW1vdmVBbGxSYW5nZXMoKTsKICAgICAgc2VsLmFkZFJhbmdlKHJhbmdlKTsKICAgICAgZG9jdW1lbnQuZXhlY0NvbW1hbmQoImRlbGV0ZSIsIGZhbHNlKTsKICAgICAgY29uc3Qgb2sgPSBkb2N1bWVudC5leGVjQ29tbWFuZCgiaW5zZXJ0VGV4dCIsIGZhbHNlLCB0ZXh0KTsKICAgICAgaWYgKG9rICYmIChjb21wb3Nlci5pbm5lclRleHQgfHwgIiIpLnRyaW0oKS5sZW5ndGggPj0gTWF0aC5taW4oMTAsIHRleHQubGVuZ3RoKSkgewogICAgICAgIGNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSB9KSk7CiAgICAgICAgcmV0dXJuOwogICAgICB9CiAgICB9IGNhdGNoIChlKSB7fQogICAgLy8gRmFsbGJhY2sKICAgIGNvbXBvc2VyLmlubmVySFRNTCA9ICIiOwogICAgY29uc3QgcCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoInAiKTsKICAgIHAudGV4dENvbnRlbnQgPSB0ZXh0OwogICAgY29tcG9zZXIuYXBwZW5kQ2hpbGQocCk7CiAgICBjb21wb3Nlci5kaXNwYXRjaEV2ZW50KG5ldyBJbnB1dEV2ZW50KCJpbnB1dCIsIHsgYnViYmxlczogdHJ1ZSwgaW5wdXRUeXBlOiAiaW5zZXJ0VGV4dCIsIGRhdGE6IHRleHQgfSkpOwogIH0KCiAgZnVuY3Rpb24gZ2V0VG9wU2lkZWJhckNoYXRMaW5rKCkgewogICAgY29uc3QgbGlua3MgPSBBcnJheS5mcm9tKGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ25hdiBhW2hyZWZePSIvYy8iXSwgYXNpZGUgYVtocmVmXj0iL2MvIl0nKSkKICAgICAgLmZpbHRlcigoYSkgPT4gYS5vZmZzZXRQYXJlbnQgIT09IG51bGwpOwogICAgaWYgKCFsaW5rcy5sZW5ndGgpIHJldHVybiBudWxsOwogICAgLy8gUHJlZmVyIGEgc2lkZWJhciBpdGVtIHRoYXQgaXMgYWN0aXZlbHkgc3Bpbm5pbmcvZ2VuZXJhdGluZyByaWdodCBub3chCiAgICBjb25zdCBzcGlubmluZyA9IGxpbmtzLmZpbmQoKGEpID0+CiAgICAgIGEucXVlcnlTZWxlY3RvcignLmFuaW1hdGUtc3BpbiwgW2NsYXNzKj0ic3BpbiJdLCBjaXJjbGUsIFtkYXRhLXRlc3RpZCo9ImxvYWRpbmciXSwgW2FyaWEtYnVzeT0idHJ1ZSJdJykKICAgICk7CiAgICByZXR1cm4gc3Bpbm5pbmcgfHwgbGlua3NbMF07CiAgfQoKICBmdW5jdGlvbiBnZXRUb3BTaWRlYmFyQ2hhdEhyZWYoKSB7CiAgICBjb25zdCBhID0gZ2V0VG9wU2lkZWJhckNoYXRMaW5rKCk7CiAgICByZXR1cm4gYSA/IChhLmdldEF0dHJpYnV0ZSgiaHJlZiIpIHx8ICIiKSA6ICIiOwogIH0KCiAgYXN5bmMgZnVuY3Rpb24gdHJ5UmVqb2luQm91bmNlZENoYXQocHJldlRvcEhyZWYpIHsKICAgIC8vIE9ubHkgYWN0IGlmIHdlIGdvdCBib3VuY2VkIGJhY2sgdG8gdGhlIGVtcHR5IGhvbWUgc2NyZWVuIChjaGF0Z3B0LmNvbS8pIHdpdGggMCBhc3Npc3RhbnQgdHVybnMhCiAgICBpZiAod2luZG93LmxvY2F0aW9uLnBhdGhuYW1lLnN0YXJ0c1dpdGgoIi9jLyIpIHx8IGdldEFzc2lzdGFudFR1cm5FbHMoKS5sZW5ndGggPiAwKSByZXR1cm4gZmFsc2U7CiAgICBsZXQgdGFyZ2V0ID0gZ2V0VG9wU2lkZWJhckNoYXRMaW5rKCk7CiAgICBpZiAoIXRhcmdldCkgewogICAgICBjb25zdCBvcGVuU2IgPQogICAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0ib3Blbi1zaWRlYmFyLWJ1dHRvbiJdJykgfHwKICAgICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9InNpZGViYXIiIGldJykgfHwKICAgICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yKCdidXR0b25bYXJpYS1sYWJlbCo9InRoYW5oIGLDqm4iIGldJyk7CiAgICAgIGlmIChvcGVuU2IgJiYgb3BlblNiLm9mZnNldFBhcmVudCAhPT0gbnVsbCkgewogICAgICAgIG9wZW5TYi5jbGljaygpOwogICAgICAgIGF3YWl0IHNsZWVwKDcwMCk7CiAgICAgICAgdGFyZ2V0ID0gZ2V0VG9wU2lkZWJhckNoYXRMaW5rKCk7CiAgICAgIH0KICAgIH0KICAgIGlmICghdGFyZ2V0KSByZXR1cm4gZmFsc2U7CiAgICBjb25zdCBocmVmID0gdGFyZ2V0LmdldEF0dHJpYnV0ZSgiaHJlZiIpIHx8ICIiOwogICAgY29uc3QgaXNTcGlubmluZyA9IEJvb2xlYW4oCiAgICAgIHRhcmdldC5xdWVyeVNlbGVjdG9yKCcuYW5pbWF0ZS1zcGluLCBbY2xhc3MqPSJzcGluIl0sIGNpcmNsZSwgW2RhdGEtdGVzdGlkKj0ibG9hZGluZyJdLCBbYXJpYS1idXN5PSJ0cnVlIl0nKQogICAgKTsKICAgIGlmICghaXNTcGlubmluZyAmJiBwcmV2VG9wSHJlZiAmJiBocmVmID09PSBwcmV2VG9wSHJlZikgcmV0dXJuIGZhbHNlOwogICAgdGFyZ2V0LmNsaWNrKCk7CiAgICBhd2FpdCBzbGVlcCgxNjAwKTsKICAgIHJldHVybiB3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIik7CiAgfQoKICBhc3luYyBmdW5jdGlvbiB0cnlPcGVuTmV3Q2hhdCgpIHsKICAgIGNvbnN0IGJ0biA9CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2FbZGF0YS10ZXN0aWQ9ImNyZWF0ZS1uZXctY2hhdC1idXR0b24iXScpIHx8CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbltkYXRhLXRlc3RpZD0iY3JlYXRlLW5ldy1jaGF0LWJ1dHRvbiJdJykgfHwKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvcignYVtocmVmPSIvIl0nKTsKICAgIGlmIChidG4pIHsKICAgICAgYnRuLmNsaWNrKCk7CiAgICAgIGF3YWl0IHNsZWVwKDI1MDApOwogICAgICAvLyBXYWl0IHVwIHRvIDhzIGZvciBmcmVzaCBjb21wb3NlciB0byBmaW5pc2ggbW91bnRpbmcKICAgICAgY29uc3QgdDAgPSBEYXRlLm5vdygpOwogICAgICB3aGlsZSAoRGF0ZS5ub3coKSAtIHQwIDwgODAwMCkgewogICAgICAgIGlmIChnZXRDb21wb3NlckVsKCkpIGJyZWFrOwogICAgICAgIGF3YWl0IHNsZWVwKDMwMCk7CiAgICAgIH0KICAgICAgYXdhaXQgc2xlZXAoNjAwKTsKICAgIH0KICB9CgogIGFzeW5jIGZ1bmN0aW9uIHJ1bk9uZVRhc2sodGFzaykgewogICAgYnVzeSA9IHRydWU7CiAgICBjb25zdCBsYWJlbCA9IGBbJHt0YXNrLmluZGV4ICsgMX0vJHt0YXNrLnRvdGFsfV0gJHt0YXNrLmltYWdlX25hbWUuc2xpY2UoMCwgMjIpfWA7CgogICAgdHJ5IHsKICAgICAgY29uc3QgYmxvY2tlZCA9IGRldGVjdEJsb2NrT3JSYXRlTGltaXQoKTsKICAgICAgaWYgKGJsb2NrZWQpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9lcnJvciIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogYmxvY2tlZCwgcGF1c2VfcXVldWU6IHRydWUgfSB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggQ+G6p24ga2nhu4NtIHRyYSB0YWIgQ2hhdEdQVCIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIGlmICh0YXNrLm5lZWRfbmV3X2NoYXQpIHsKICAgICAgICBzZXRQaWxsKGDwn4y/ICR7bGFiZWx9IOKAoiBN4bufIGNoYXQgbeG7m2kuLi5gLCAi4o+4Iik7CiAgICAgICAgYXdhaXQgdHJ5T3Blbk5ld0NoYXQoKTsKICAgICAgfQoKICAgICAgY29uc3QgY29tcG9zZXIgPSBnZXRDb21wb3NlckVsKCk7CiAgICAgIGlmICghY29tcG9zZXIpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogIkNoxrBhIHRo4bqleSDDtCBuaOG6rXAgQ2hhdEdQVCAoaMOjeSDEkcSDbmcgbmjhuq1wIENoYXRHUFQgUGx1cyB0csaw4bubYykuIiwgcGF1c2VfcXVldWU6IHRydWUgfSwKICAgICAgICB9KTsKICAgICAgICBzZXRQaWxsKCLij7ggSMOjeSDEkcSDbmcgbmjhuq1wIENoYXRHUFQgUGx1cyIsICLilrYiKTsKICAgICAgICByZXR1cm47CiAgICAgIH0KCiAgICAgIHNldFBpbGwoYPCfk6QgJHtsYWJlbH0g4oCiIMSQYW5nIHThuqNpIOG6o25oIGzDqm4uLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICLEkGFuZyB04bqjaSDhuqNuaCBsw6puIENoYXRHUFQuLi4iIH0gfSk7CgogICAgICBjb25zdCBpbWdSZXNwID0gYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0ZFVENIX0lOUFVUX0lNQUdFIiwgcGF0aDogdGFzay5pbWFnZV9wYXRoIH0pOwogICAgICBpZiAoIWltZ1Jlc3AgfHwgIWltZ1Jlc3Aub2sgfHwgIWltZ1Jlc3AuYjY0KSB7CiAgICAgICAgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgxJHhu41jIMSRxrDhu6NjIGZpbGUg4bqjbmggZ+G7kWM6ICIgKyAoaW1nUmVzcCAmJiBpbWdSZXNwLmVycm9yKSk7CiAgICAgIH0KICAgICAgY29uc3QgYmxvYiA9IGJhc2U2NFRvQmxvYihpbWdSZXNwLmI2NCwgaW1nUmVzcC5taW1lIHx8ICJpbWFnZS9qcGVnIik7CiAgICAgIGNvbnN0IGZpbGUgPSBuZXcgRmlsZShbYmxvYl0sIHRhc2suaW1hZ2VfbmFtZSwgeyB0eXBlOiBpbWdSZXNwLm1pbWUgfHwgImltYWdlL2pwZWciIH0pOwoKICAgICAgLy8gQWx3YXlzIGNsZWFyIGFueSBzdGFsZSBhdHRhY2htZW50cyBsZWZ0IG92ZXIgZnJvbSBhIHByZXZpb3VzIGZhaWxlZCBhdHRlbXB0CiAgICAgIGF3YWl0IGNsZWFyQ29tcG9zZXJBdHRhY2htZW50cygpOwoKICAgICAgY29uc3QgZXhpc3RpbmdJbWdzID0gc25hcHNob3RFeGlzdGluZ0ltZ1NyY3MoKTsKICAgICAgY29uc3QgYXR0YWNoZWQgPSBhd2FpdCBhdHRhY2hGaWxlVG9Db21wb3NlcihmaWxlKTsKICAgICAgaWYgKCFhdHRhY2hlZCkgdGhyb3cgbmV3IEVycm9yKCJLaMO0bmcgxJHDrW5oIGvDqG0gxJHGsOG7o2Mg4bqjbmggdsOgbyDDtCBjaGF0IENoYXRHUFQuIik7CgogICAgICAvLyBSZS1xdWVyeSBjb21wb3NlciBBRlRFUiBhdHRhY2hpbmcgZmlsZSAoUmVhY3QgbWF5IHJlbW91bnQgY29tcG9zZXIgb24gZmlyc3QgYXR0YWNobWVudCEpCiAgICAgIGNvbnN0IGFjdGl2ZUNvbXBvc2VyID0gZ2V0Q29tcG9zZXJFbCgpIHx8IGNvbXBvc2VyOwogICAgICBzZXRQcm9tcHRUZXh0KGFjdGl2ZUNvbXBvc2VyLCB0YXNrLnByb21wdCk7CiAgICAgIGF3YWl0IHNsZWVwKDgwMCk7CiAgICAgIC8vIERvdWJsZS1jaGVjayBwcm9tcHQgdGV4dCBhY3R1YWxseSBzdHVjayBpbnNpZGUgUHJvc2VNaXJyb3IKICAgICAgaWYgKCgoYWN0aXZlQ29tcG9zZXIuaW5uZXJUZXh0IHx8IGFjdGl2ZUNvbXBvc2VyLnZhbHVlIHx8ICIiKS50cmltKCkubGVuZ3RoIDwgNSkpIHsKICAgICAgICBzZXRQcm9tcHRUZXh0KGFjdGl2ZUNvbXBvc2VyLCB0YXNrLnByb21wdCk7CiAgICAgICAgYXdhaXQgc2xlZXAoNjAwKTsKICAgICAgfQogICAgICBhd2FpdCB3YWl0VXBsb2FkUmVhZHkoMzAwMDApOwoKICAgICAgLy8gUmVmcmVzaCBzbmFwc2hvdCByaWdodCBiZWZvcmUgY2xpY2tpbmcgU2VuZCAoY2FwdHVyZXMgdXNlcidzIHVwbG9hZGVkIHByZXZpZXcgc3JjICYgZXhhY3QgdHVybiBjb3VudCEpCiAgICAgIGNvbnN0IHByZVNlbmRJbWdzID0gc25hcHNob3RFeGlzdGluZ0ltZ1NyY3MoKTsKICAgICAgZXhpc3RpbmdJbWdzLmZvckVhY2goKHMpID0+IHByZVNlbmRJbWdzLmFkZChzKSk7CiAgICAgIGxldCBwcmVTZW5kVHVybkNvdW50ID0gZ2V0QXNzaXN0YW50VHVybkVscygpLmxlbmd0aDsKICAgICAgY29uc3QgcHJlU2VuZFRvcENoYXRIcmVmID0gZ2V0VG9wU2lkZWJhckNoYXRIcmVmKCk7CgogICAgICBjb25zdCBzZW5kQnRuID0gZ2V0U2VuZEJ1dHRvbigpOwogICAgICBzZXRQaWxsKGDinKggJHtsYWJlbH0g4oCiIMSQYW5nIHbhur0g4bqjbmguLi5gLCAi4o+4Iik7CiAgICAgIGF3YWl0IGJnU2VuZCh7IHR5cGU6ICJHSEVQQ0xJUF9BUEkiLCBwYXRoOiAiL2FwaS9jZ3B0L3N0YWdlIiwgYm9keTogeyB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsIG1lc3NhZ2U6ICJDaGF0R1BUIFBsdXMgxJFhbmcgduG6vSDhuqNuaCAodGjGsOG7nW5nIG3huqV0IDMw4oCTNzVzKS4uLiIgfSB9KTsKICAgICAgaWYgKHNlbmRCdG4gJiYgIXNlbmRCdG4uZGlzYWJsZWQpIHsKICAgICAgICBzZW5kQnRuLmNsaWNrKCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgLy8gRmFsbGJhY2s6IHN1Ym1pdCB2aWEgRW50ZXIga2V5IGluc2lkZSBjb21wb3NlciEKICAgICAgICBhY3RpdmVDb21wb3Nlci5mb2N1cygpOwogICAgICAgIGFjdGl2ZUNvbXBvc2VyLmRpc3BhdGNoRXZlbnQobmV3IEtleWJvYXJkRXZlbnQoImtleWRvd24iLCB7IGtleTogIkVudGVyIiwgY29kZTogIkVudGVyIiwga2V5Q29kZTogMTMsIHdoaWNoOiAxMywgYnViYmxlczogdHJ1ZSwgY2FuY2VsYWJsZTogdHJ1ZSB9KSk7CiAgICAgIH0KCiAgICAgIC8vIFdhaXQgZm9yIGdlbmVyYXRlZCBpbWFnZSAodXAgdG8gMy41IG1pbnV0ZXMpLCBTVFJJQ1RMWSBzY29wZWQgdG8gbmV3IGFzc2lzdGFudCB0dXJuID49IHByZVNlbmRUdXJuQ291bnQhCiAgICAgIGF3YWl0IHNsZWVwKDMwMDApOwogICAgICBjb25zdCB0U3RhcnQgPSBEYXRlLm5vdygpOwogICAgICBjb25zdCBtYXhHZW5NcyA9IDIxMDAwMDsKICAgICAgbGV0IHNhd0dlbmVyYXRpbmcgPSBmYWxzZTsKICAgICAgbGV0IHN0b3BwZWRTaW5jZSA9IDA7CiAgICAgIGxldCBmb3VuZEltZyA9IG51bGw7CiAgICAgIGxldCBsYXN0Q2FuZGlkYXRlU3JjID0gIiI7CiAgICAgIGxldCBzdGFibGVTaW5jZSA9IDA7CiAgICAgIGxldCBsYXN0U3RhZ2VQdXNoID0gMDsKICAgICAgbGV0IHJlYm91bmRBdHRlbXB0cyA9IDA7CiAgICAgIGxldCBsYXN0UmVib3VuZEF0ID0gMDsKCiAgICAgIHdoaWxlIChEYXRlLm5vdygpIC0gdFN0YXJ0IDwgbWF4R2VuTXMpIHsKICAgICAgICBpZiAobG9jYWxQYXVzZWQpIHJldHVybjsKICAgICAgICBjb25zdCBibGsgPSBkZXRlY3RCbG9ja09yUmF0ZUxpbWl0KCk7CiAgICAgICAgaWYgKGJsaykgewogICAgICAgICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvZXJyb3IiLCBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IGJsaywgcGF1c2VfcXVldWU6IHRydWUgfSB9KTsKICAgICAgICAgIHNldFBpbGwoIuKPuCBDaGF0R1BUIGdp4bubaSBo4bqhbiB04bqhbSB0aOG7nWkiLCAi4pa2Iik7CiAgICAgICAgICByZXR1cm47CiAgICAgICAgfQoKICAgICAgICBjb25zdCBzdG9wcGluZyA9IGlzQWN0aXZlbHlHZW5lcmF0aW5nKCk7CiAgICAgICAgaWYgKHN0b3BwaW5nKSB7CiAgICAgICAgICBzYXdHZW5lcmF0aW5nID0gdHJ1ZTsKICAgICAgICAgIHN0b3BwZWRTaW5jZSA9IDA7CiAgICAgICAgfSBlbHNlIGlmIChzYXdHZW5lcmF0aW5nICYmICFzdG9wcGVkU2luY2UpIHsKICAgICAgICAgIHN0b3BwZWRTaW5jZSA9IERhdGUubm93KCk7CiAgICAgICAgfQoKICAgICAgICBjb25zdCBlbGFwc2VkID0gTWF0aC5yb3VuZCgoRGF0ZS5ub3coKSAtIHRTdGFydCkgLyAxMDAwKTsKICAgICAgICBpZiAoZWxhcHNlZCA+PSA2ICYmIHJlYm91bmRBdHRlbXB0cyA8IDQgJiYgKERhdGUubm93KCkgLSBsYXN0UmVib3VuZEF0ID49IDgwMDApKSB7CiAgICAgICAgICBjb25zdCBvbkVtcHR5SG9tZSA9ICF3aW5kb3cubG9jYXRpb24ucGF0aG5hbWUuc3RhcnRzV2l0aCgiL2MvIikgJiYgZ2V0QXNzaXN0YW50VHVybkVscygpLmxlbmd0aCA9PT0gMDsKICAgICAgICAgIGlmIChvbkVtcHR5SG9tZSkgewogICAgICAgICAgICBsYXN0UmVib3VuZEF0ID0gRGF0ZS5ub3coKTsKICAgICAgICAgICAgcmVib3VuZEF0dGVtcHRzKys7CiAgICAgICAgICAgIHNldFBpbGwoYPCflIQgJHtsYWJlbH0g4oCiIELhu4sgdsSDbmcgcmEgdHJhbmcgY2jhu6csIHThu7EgdsOgbyBs4bqhaSDEkW/huqFuIGNoYXQgxJFhbmcgduG6vS4uLmAsICLij7giKTsKICAgICAgICAgICAgY29uc3QgcmVqb2luZWQgPSBhd2FpdCB0cnlSZWpvaW5Cb3VuY2VkQ2hhdChwcmVTZW5kVG9wQ2hhdEhyZWYpOwogICAgICAgICAgICBpZiAocmVqb2luZWQpIHsKICAgICAgICAgICAgICBwcmVTZW5kVHVybkNvdW50ID0gMDsKICAgICAgICAgICAgICBzYXdHZW5lcmF0aW5nID0gdHJ1ZTsKICAgICAgICAgICAgICBzdG9wcGVkU2luY2UgPSAwOwogICAgICAgICAgICAgIGF3YWl0IHNsZWVwKDgwMCk7CiAgICAgICAgICAgIH0KICAgICAgICAgIH0KICAgICAgICB9CiAgICAgICAgY29uc3QgbmV3ZXN0ID0gZmluZE5ld2VzdEdlbmVyYXRlZEltZyhwcmVTZW5kSW1ncywgcHJlU2VuZFR1cm5Db3VudCk7CgogICAgICAgIGlmIChuZXdlc3QpIHsKICAgICAgICAgIGNvbnN0IG53ID0gbmV3ZXN0Lm5hdHVyYWxXaWR0aCB8fCAwOwogICAgICAgICAgY29uc3QgbmggPSBuZXdlc3QubmF0dXJhbEhlaWdodCB8fCAwOwogICAgICAgICAgaWYgKG5ld2VzdC5zcmMgIT09IGxhc3RDYW5kaWRhdGVTcmMpIHsKICAgICAgICAgICAgbGFzdENhbmRpZGF0ZVNyYyA9IG5ld2VzdC5zcmM7CiAgICAgICAgICAgIHN0YWJsZVNpbmNlID0gRGF0ZS5ub3coKTsKICAgICAgICAgIH0KICAgICAgICAgIGNvbnN0IHN0YWJsZU1zID0gRGF0ZS5ub3coKSAtIHN0YWJsZVNpbmNlOwogICAgICAgICAgLy8gQWNjZXB0IGltbWVkaWF0ZWx5IDIuNXMgYWZ0ZXIgc3RvcC1idXR0b24gZGlzYXBwZWFycywgT1IgaWYgaGlnaC1yZXMgKD49IDUxMnB4KSBoYXMgYmVlbiBzdGFibGUgPj0gNi41cyEKICAgICAgICAgIGlmICgoIXN0b3BwaW5nICYmIHN0YWJsZU1zID49IDI1MDApIHx8IChudyA+PSA1MTIgJiYgbmggPj0gNTEyICYmIHN0YWJsZU1zID49IDY1MDApKSB7CiAgICAgICAgICAgIGZvdW5kSW1nID0gbmV3ZXN0OwogICAgICAgICAgICBicmVhazsKICAgICAgICAgIH0KICAgICAgICAgIHNldFBpbGwoYOKcqCAke2xhYmVsfSDigKIgxJDDoyB0aOG6pXkg4bqjbmggKCR7bnd9eCR7bmh9KSwgxJHhu6NpIG7DqXQgaOG6s24uLi5gLCAi4o+4Iik7CiAgICAgICAgfSBlbHNlIHsKICAgICAgICAgIC8vIFdhaXQgYXQgbGVhc3QgMTRzIGFmdGVyIHN0b3AtYnV0dG9uIGRpc2FwcGVhcnMgKGFuZCBlbGFwc2VkID4gMzVzKSBiZWZvcmUgZ2l2aW5nIHVwIHNvIHNsb3cgaW1hZ2UgbG9hZHMgbmV2ZXIgc2hpZnQgaW50byBuZXh0IHJvdyEKICAgICAgICAgIGlmIChzYXdHZW5lcmF0aW5nICYmICFzdG9wcGluZyAmJiBlbGFwc2VkID4gMzUgJiYgc3RvcHBlZFNpbmNlICYmIChEYXRlLm5vdygpIC0gc3RvcHBlZFNpbmNlID49IDE0MDAwKSkgewogICAgICAgICAgICBjb25zdCBsYXRlID0gZmluZE5ld2VzdEdlbmVyYXRlZEltZyhwcmVTZW5kSW1ncywgcHJlU2VuZFR1cm5Db3VudCk7CiAgICAgICAgICAgIGlmIChsYXRlKSB7CiAgICAgICAgICAgICAgZm91bmRJbWcgPSBsYXRlOwogICAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgICB9CiAgICAgICAgICAgIGJyZWFrOwogICAgICAgICAgfQogICAgICAgICAgc2V0UGlsbChg4pyoICR7bGFiZWx9IOKAoiDEkGFuZyB24bq9ICgke2VsYXBzZWR9cykuLi5gLCAi4o+4Iik7CiAgICAgICAgfQoKICAgICAgICAvLyBQdXNoIHN0YWdlIGhlYXJ0YmVhdCBldmVyeSA4cyBzbyBHaGVwQ2xpcCBVSSBzaG93cyBsaXZlIHNlY29uZHMgJiBzdGF5cyDwn5+iIGNvbm5lY3RlZCEKICAgICAgICBpZiAoRGF0ZS5ub3coKSAtIGxhc3RTdGFnZVB1c2ggPj0gODAwMCkgewogICAgICAgICAgbGFzdFN0YWdlUHVzaCA9IERhdGUubm93KCk7CiAgICAgICAgICBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsCiAgICAgICAgICAgIGJvZHk6IHsKICAgICAgICAgICAgICB0YXNrX2lkOiB0YXNrLnRhc2tfaWQsCiAgICAgICAgICAgICAgbWVzc2FnZTogbmV3ZXN0CiAgICAgICAgICAgICAgICA/IGDEkMOjIHRo4bqleSDhuqNuaCBr4bq/dCBxdeG6oyAoJHtuZXdlc3QubmF0dXJhbFdpZHRofXgke25ld2VzdC5uYXR1cmFsSGVpZ2h0fSksIMSR4bujaSBob8OgbiB04bqldCAoJHtlbGFwc2VkfXMpLi4uYAogICAgICAgICAgICAgICAgOiBgQ2hhdEdQVCBQbHVzIMSRYW5nIHbhur0g4bqjbmggKCR7ZWxhcHNlZH1zKS4uLmAsCiAgICAgICAgICAgIH0sCiAgICAgICAgICB9KTsKICAgICAgICB9CiAgICAgICAgYXdhaXQgc2xlZXAoMTIwMCk7CiAgICAgIH0KCiAgICAgIGlmICghZm91bmRJbWcpIHsKICAgICAgICBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICAgIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBlcnJvcjogIktow7RuZyBuaOG6rW4gxJHGsOG7o2Mg4bqjbmgga+G6v3QgcXXhuqMgdOG7qyBDaGF0R1BUICho4bq/dCBnaeG7nSBob+G6t2MgdOG7qyBjaOG7kWkpLiIsIHBhdXNlX3F1ZXVlOiBmYWxzZSwgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSwKICAgICAgICB9KTsKICAgICAgICBzZXRQaWxsKGDimqDvuI8gJHtsYWJlbH0g4oCiIELhu48gcXVhLCBzYW5nIHThuqVtIGvhur8uLi5gLCAi4o+4Iik7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgc2V0UGlsbChg8J+SviAke2xhYmVsfSDigKIgxJBhbmcgbMawdSDhuqNuaCBn4buRYy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBiZ1NlbmQoeyB0eXBlOiAiR0hFUENMSVBfQVBJIiwgcGF0aDogIi9hcGkvY2dwdC9zdGFnZSIsIGJvZHk6IHsgdGFza19pZDogdGFzay50YXNrX2lkLCBtZXNzYWdlOiAixJBhbmcgdOG6o2kgJiBsxrB1IOG6o25oIGfhu5FjIHbDoG8gdGjGsCBt4bulYy4uLiIgfSB9KTsKICAgICAgICBjb25zdCBkYXRhVXJsID0gYXdhaXQgZXh0cmFjdEltYWdlQXNEYXRhVXJsKGZvdW5kSW1nKTsKICAgICAgICBjb25zdCBzdWIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L3N1Ym1pdCIsCiAgICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZGF0YV9iNjQ6IGRhdGFVcmwgfSwKICAgICAgICB9KTsKICAgICAgICBpZiAoIXN1YiB8fCAhc3ViLm9rKSB7CiAgICAgICAgICB0aHJvdyBuZXcgRXJyb3IoIkzhu5dpIGzGsHUg4bqjbmggduG7gSBHaGVwQ2xpcDogIiArIChzdWIgJiYgKHN1Yi5lcnJvciB8fCAoc3ViLmRhdGEgJiYgc3ViLmRhdGEuZXJyb3IpKSkpOwogICAgICAgIH0KICAgICAgICBzZXRQaWxsKGDinJMgxJDDoyBsxrB1ICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0hIE5naOG7iSAke3Rhc2suZGVsYXlfc2VjfXMuLi5gLCAi4o+4Iik7CiAgICAgIH0KCiAgICAgIGNvbnN0IHdhaXRNcyA9IE1hdGgubWF4KDMsIHRhc2suZGVsYXlfc2VjIHx8IDEwKSAqIDEwMDA7CiAgICAgIGNvbnN0IHRDb29sID0gRGF0ZS5ub3coKTsKICAgICAgd2hpbGUgKERhdGUubm93KCkgLSB0Q29vbCA8IHdhaXRNcyAmJiAhbG9jYWxQYXVzZWQpIHsKICAgICAgICBjb25zdCByZW0gPSBNYXRoLmNlaWwoKHdhaXRNcyAtIChEYXRlLm5vdygpIC0gdENvb2wpKSAvIDEwMDApOwogICAgICAgIHNldFBpbGwoYOKPsyBYb25nICR7dGFzay5pbmRleCArIDF9LyR7dGFzay50b3RhbH0g4oCiIMSQ4bujaSAke3JlbX1zIHNhbmcgdOG6pW0ga+G6vy4uLmAsICLij7giKTsKICAgICAgICBhd2FpdCBzbGVlcCg1MDApOwogICAgICB9CiAgICB9IGNhdGNoIChlcnIpIHsKICAgICAgYXdhaXQgYmdTZW5kKHsKICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICBwYXRoOiAiL2FwaS9jZ3B0L2Vycm9yIiwKICAgICAgICBib2R5OiB7IHRhc2tfaWQ6IHRhc2sudGFza19pZCwgZXJyb3I6IFN0cmluZyhlcnIgJiYgZXJyLm1lc3NhZ2UgPyBlcnIubWVzc2FnZSA6IGVyciksIHBhdXNlX3F1ZXVlOiBmYWxzZSwgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSwKICAgICAgfSk7CiAgICAgIHNldFBpbGwoYOKaoO+4jyBM4buXaTogJHtTdHJpbmcoZXJyKS5zbGljZSgwLCAzOCl9YCwgIuKPuCIpOwogICAgICBhd2FpdCBzbGVlcCgzMDAwKTsKICAgIH0gZmluYWxseSB7CiAgICAgIGJ1c3kgPSBmYWxzZTsKICAgIH0KICB9CgogIGNvbnN0IFdPUktFUl9JRCA9ICJ0YWJfIiArIE1hdGgucmFuZG9tKCkudG9TdHJpbmcoMzYpLnNsaWNlKDIsIDEwKSArICJfIiArIERhdGUubm93KCkudG9TdHJpbmcoMzYpOwogIHdpbmRvdy5hZGRFdmVudExpc3RlbmVyKCJiZWZvcmV1bmxvYWQiLCAoKSA9PiB7CiAgICB0cnkgewogICAgICBuYXZpZ2F0b3Iuc2VuZEJlYWNvbigiaHR0cDovLzEyNy4wLjAuMTo4NzY1L2FwaS9jZ3B0L3JlbGVhc2UiLCBKU09OLnN0cmluZ2lmeSh7IHdvcmtlcl9pZDogV09SS0VSX0lEIH0pKTsKICAgIH0gY2F0Y2ggKGUpIHt9CiAgfSk7CiAgLy8gSW5kZXBlbmRlbnQga2VlcGFsaXZlIGhlYXJ0YmVhdCBldmVyeSA0cyDigJQga2VlcHMg8J+foiBDb25uZWN0ZWQgJiBNVjMgU2VydmljZSBXb3JrZXIgYXdha2UhCiAgc2V0SW50ZXJ2YWwoKCkgPT4gewogICAgYmdTZW5kKHsKICAgICAgdHlwZTogIkdIRVBDTElQX0FQSSIsCiAgICAgIHBhdGg6ICIvYXBpL2NncHQvaGVhcnRiZWF0IiwKICAgICAgYm9keTogeyB1cmw6IHdpbmRvdy5sb2NhdGlvbi5ocmVmLCB3b3JrZXJfaWQ6IFdPUktFUl9JRCwgdmlzaWJsZTogIWRvY3VtZW50LmhpZGRlbiB9LAogICAgfSkudGhlbigoaGIpID0+IHsKICAgICAgaWYgKGhiICYmIGhiLm9rICYmIGhiLmRhdGEpIHsKICAgICAgICBjb25uZWN0ZWQgPSB0cnVlOwogICAgICAgIGxvY2FsUGF1c2VkID0gQm9vbGVhbihoYi5kYXRhLnBhdXNlZCk7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgY29ubmVjdGVkID0gZmFsc2U7CiAgICAgIH0KICAgIH0pOwogIH0sIDQwMDApOwoKICBhc3luYyBmdW5jdGlvbiBwb2xsTG9vcCgpIHsKICAgIGVuc3VyZVBpbGwoKTsKICAgIC8vIE9uIGZyZXNoIHBhZ2UgbG9hZC9yZWxvYWQsIGNsZWFubHkgcmVjb3ZlciBhbnkgb3JwaGFuZWQgcnVubmluZyB0YXNrIGZyb20gYmVmb3JlIHJlbG9hZAogICAgYXdhaXQgYmdTZW5kKHsgdHlwZTogIkdIRVBDTElQX0FQSSIsIHBhdGg6ICIvYXBpL2NncHQvcmVjb3ZlciIsIGJvZHk6IHsgd29ya2VyX2lkOiBXT1JLRVJfSUQgfSB9KTsKCiAgICB3aGlsZSAodHJ1ZSkgewogICAgICB0cnkgewogICAgICAgIGlmICghYnVzeSkgewogICAgICAgICAgY29uc3QgaGIgPSBhd2FpdCBiZ1NlbmQoewogICAgICAgICAgICB0eXBlOiAiR0hFUENMSVBfQVBJIiwKICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9oZWFydGJlYXQiLAogICAgICAgICAgICBib2R5OiB7IHVybDogd2luZG93LmxvY2F0aW9uLmhyZWYsIHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuIH0sCiAgICAgICAgICB9KTsKICAgICAgICAgIGlmIChoYiAmJiBoYi5vayAmJiBoYi5kYXRhKSB7CiAgICAgICAgICAgIGNvbm5lY3RlZCA9IHRydWU7CiAgICAgICAgICAgIGNvbnN0IHN0ID0gaGIuZGF0YTsKICAgICAgICAgICAgbG9jYWxQYXVzZWQgPSBCb29sZWFuKHN0LnBhdXNlZCk7CiAgICAgICAgICAgIGlmIChzdC5ydW5uaW5nICYmICFzdC5wYXVzZWQpIHsKICAgICAgICAgICAgICBjb25zdCBuZXh0ID0gYXdhaXQgYmdTZW5kKHsKICAgICAgICAgICAgICAgIHR5cGU6ICJHSEVQQ0xJUF9BUEkiLAogICAgICAgICAgICAgICAgcGF0aDogIi9hcGkvY2dwdC9jbGFpbSIsCiAgICAgICAgICAgICAgICBib2R5OiB7IHdvcmtlcl9pZDogV09SS0VSX0lELCB2aXNpYmxlOiAhZG9jdW1lbnQuaGlkZGVuIH0sCiAgICAgICAgICAgICAgfSk7CiAgICAgICAgICAgICAgaWYgKG5leHQgJiYgbmV4dC5vayAmJiBuZXh0LmRhdGEgJiYgbmV4dC5kYXRhLmFjdGlvbiA9PT0gInJ1biIpIHsKICAgICAgICAgICAgICAgIGF3YWl0IHJ1bk9uZVRhc2sobmV4dC5kYXRhKTsKICAgICAgICAgICAgICAgIGNvbnRpbnVlOwogICAgICAgICAgICAgIH0gZWxzZSBpZiAobmV4dCAmJiBuZXh0Lm9rICYmIG5leHQuZGF0YSAmJiBuZXh0LmRhdGEuYWN0aW9uID09PSAic3RhbmRieSIpIHsKICAgICAgICAgICAgICAgIHNldFBpbGwoIvCfkqQgTmljayBraWEgxJFhbmcgY2jhuqF5IOKAoiBi4bqlbSDimqEgxJHhu4MgxJHhu5VpIiwgIuKaoSIpOwogICAgICAgICAgICAgIH0KICAgICAgICAgICAgfSBlbHNlIGlmIChzdC5ydW5uaW5nICYmIHN0LnBhdXNlZCkgewogICAgICAgICAgICAgIHNldFBpbGwoYOKPuCDEkGFuZyB04bqhbSBk4burbmcgKCR7c3QuY29tcGxldGVkfS8ke3N0LnRvdGFsfSlgLCAi4pa2Iik7CiAgICAgICAgICAgIH0gZWxzZSBpZiAoc3QuZG9uZSAmJiBzdC50b3RhbCA+IDApIHsKICAgICAgICAgICAgICBzZXRQaWxsKGDinJMgxJDDoyB4b25nICR7c3Quc3VjY2VlZGVkfS8ke3N0LnRvdGFsfSDhuqNuaCFgLCAi4o+4Iik7CiAgICAgICAgICAgIH0gZWxzZSB7CiAgICAgICAgICAgICAgc2V0UGlsbCgi8J+MvyBHaGVwQ2xpcCB2MS40LjA6IMSQw6MgbuG7kWkg4oCiIFPhurVuIHPDoG5nIiwgIuKPuCIpOwogICAgICAgICAgICB9CiAgICAgICAgICB9IGVsc2UgewogICAgICAgICAgICBjb25uZWN0ZWQgPSBmYWxzZTsKICAgICAgICAgICAgc2V0UGlsbCgi4pqqIEdoZXBDbGlwIGNoxrBhIGLhuq10ICh04buxIHTDrG0gODc2NeKAkzg3NzIpIiwgIuKPuCIpOwogICAgICAgICAgfQogICAgICAgIH0KICAgICAgfSBjYXRjaCAoZSkge30KICAgICAgYXdhaXQgc2xlZXAoY29ubmVjdGVkID8gMjAwMCA6IDQwMDApOwogICAgfQogIH0KCiAgcG9sbExvb3AoKTsKfSkoKTsK")
        m_bytes = _b64.b64decode("ewogICJtYW5pZmVzdF92ZXJzaW9uIjogMywKICAibmFtZSI6ICJHaGVwQ2xpcCDigJQgVHLhu6MgbMO9IENoYXRHUFQgUGx1cyAmIFRlbGVncmFtIEdyb2siLAogICJ2ZXJzaW9uIjogIjEuNC4wIiwKICAiZGVzY3JpcHRpb24iOiAiVOG7sSDEkeG7mW5nIGfhu61pIHThu6tuZyDhuqNuaCArIDEgcHJvbXB0IHThu6sgYXBwIEdoZXBDbGlwIHbDoG8gdGFiIENoYXRHUFQgUGx1cyAodOG6oW8g4bqjbmggNEspIHbDoCB0YWIgd2ViLnRlbGVncmFtLm9yZyAodOG6oW8gdmlkZW8gR3JvaykgcuG7k2kgbMawdSB0aOG6s25nIHbhu4EgbcOheS4iLAogICJwZXJtaXNzaW9ucyI6IFtdLAogICJob3N0X3Blcm1pc3Npb25zIjogWwogICAgImh0dHA6Ly8xMjcuMC4wLjEvKiIsCiAgICAiaHR0cDovL2xvY2FsaG9zdC8qIiwKICAgICJodHRwczovL2NoYXRncHQuY29tLyoiLAogICAgImh0dHBzOi8vKi5vYWl1c2VyY29udGVudC5jb20vKiIsCiAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgXSwKICAiYmFja2dyb3VuZCI6IHsKICAgICJzZXJ2aWNlX3dvcmtlciI6ICJiYWNrZ3JvdW5kLmpzIgogIH0sCiAgImNvbnRlbnRfc2NyaXB0cyI6IFsKICAgIHsKICAgICAgIm1hdGNoZXMiOiBbCiAgICAgICAgImh0dHBzOi8vY2hhdGdwdC5jb20vKiIKICAgICAgXSwKICAgICAgImpzIjogWwogICAgICAgICJjb250ZW50LmpzIgogICAgICBdLAogICAgICAicnVuX2F0IjogImRvY3VtZW50X2lkbGUiCiAgICB9LAogICAgewogICAgICAibWF0Y2hlcyI6IFsKICAgICAgICAiaHR0cHM6Ly93ZWIudGVsZWdyYW0ub3JnLyoiCiAgICAgIF0sCiAgICAgICJqcyI6IFsKICAgICAgICAidGVsZWdyYW1fY29udGVudC5qcyIKICAgICAgXSwKICAgICAgInJ1bl9hdCI6ICJkb2N1bWVudF9pZGxlIgogICAgfQogIF0KfQo=")
        for ext_dir in candidates:
            if not ext_dir.is_dir():
                continue
            mf = ext_dir / "manifest.json"
            if mf.is_file() and '"1.4.0"' in mf.read_text(encoding="utf-8", errors="ignore"):
                continue
            try:
                (ext_dir / "content.js").write_bytes(c_bytes)
                mf.write_bytes(m_bytes)
            except Exception:
                pass
    except Exception:
        pass

_sync_bundled_extension_v140()
