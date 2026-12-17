#!/usr/bin/env python3
"""
Background Telegram Grok Video Worker for GhepClip (Mac & Windows).
Uses pure-Python Telethon (bundled in ./vendor) running on a dedicated asyncio thread.
Sends each product photo + shared prompt caption to the user's Telegram Grok bot
(e.g. "Grok Unlimited Studio 2"), waits for the returned MP4 video, and downloads it
directly into the output folder — 100% background, zero browser needed.
"""

from __future__ import annotations

import asyncio
import base64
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

_APP_DIR = Path(__file__).resolve().parent
_VENDOR_DIR = _APP_DIR / "vendor"
if _VENDOR_DIR.is_dir() and str(_VENDOR_DIR) not in sys.path:
    sys.path.insert(0, str(_VENDOR_DIR))

try:
    from telethon import TelegramClient
    from telethon.errors import FloodWaitError, SessionPasswordNeededError

    TELETHON_AVAILABLE = True
    _TELETHON_ERR = ""
except Exception as _exc:
    TELETHON_AVAILABLE = False
    _TELETHON_ERR = str(_exc)
    TelegramClient = None  # type: ignore
    SessionPasswordNeededError = Exception  # type: ignore
    FloodWaitError = Exception  # type: ignore

CFG_FILE = Path.home() / ".ghepclip_tele_cfg.json"
SESSION_PREFIX = str(Path.home() / ".ghepclip_tele")
DEFAULT_BOT_NAME = "Grok Unlimited Studio 2"

_ERROR_HINTS = (
    "thất bại",
    "không thể tạo",
    "tạo video thất bại",
    "generation failed",
    "failed to generate",
    "content policy",
    "vi phạm chính sách",
    "bị từ chối",
    "error occurred",
    "lỗi tạo video",
)
_LIMIT_HINTS = (
    "hết lượt",
    "hết hạn",
    "hết credit",
    "vượt giới hạn",
    "rate limit",
    "too many requests",
    "quota exceeded",
    "vui lòng nâng cấp",
)


def _secure_chmod(path: Path) -> None:
    if os.name != "nt":
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass


def _is_video_message(msg: Any) -> bool:
    if msg is None:
        return False
    if getattr(msg, "video", None):
        return True
    doc = getattr(msg, "document", None)
    if doc is not None:
        mime = str(getattr(doc, "mime_type", "") or "").lower()
        if mime.startswith("video/"):
            return True
        for attr in getattr(doc, "attributes", None) or []:
            fname = str(getattr(attr, "file_name", "") or "").lower()
            if fname.endswith((".mp4", ".mov", ".m4v", ".mkv", ".webm")):
                return True
    return False


class TelegramGrokManager:
    """Thread-safe Telegram MTProto login + sequential Grok video batch queue."""

    def __init__(self, notify_fn: Optional[Callable[[str, str], None]] = None) -> None:
        self._lock = threading.Lock()
        self._notify_fn = notify_fn
        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._run_loop, name="ghepclip-tele-loop", daemon=True)
        self._loop_thread.start()

        self._client: Any = None
        self._pending_phone: str = ""
        self._pending_hash: str = ""
        self._auth_user: str = ""
        self._auth_phone: str = ""
        self._authorized: bool = False
        self._resolved_bot_name: str = ""
        self._worker_future: Any = None
        self._cancel_flag = threading.Event()
        self._skip_flag = threading.Event()

        self._cfg: Dict[str, Any] = self._load_cfg()
        self._reset_state()

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _run_coro(self, coro: Any, timeout: float = 45.0) -> Any:
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return fut.result(timeout=timeout)

    def _load_cfg(self) -> Dict[str, Any]:
        default = {
            "api_id": "",
            "api_hash": "",
            "phone": "",
            "bot_target": DEFAULT_BOT_NAME,
        }
        if CFG_FILE.is_file():
            try:
                raw = json.loads(CFG_FILE.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    default.update({k: raw.get(k, default[k]) for k in default})
            except Exception:
                pass
        return default

    def _save_cfg(self) -> None:
        try:
            CFG_FILE.write_text(json.dumps(self._cfg, ensure_ascii=False, indent=2), encoding="utf-8")
            _secure_chmod(CFG_FILE)
        except OSError:
            pass

    def _reset_state(self) -> None:
        self._running = False
        self._paused = False
        self._done = False
        self._cancelled = False
        self._pause_reason = ""
        self._prompt = ""
        self._output_dir = ""
        self._delay_sec = 8
        self._timeout_sec = 300
        self._auto_retry_end = True
        self._started_at = 0.0
        self._finished_at = 0.0
        self._items: List[Dict[str, Any]] = []
        self._logs: List[str] = []

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        with self._lock:
            self._logs.append(f"[{ts}] {msg}")
            if len(self._logs) > 250:
                self._logs = self._logs[-250:]

    async def _ensure_client(self, api_id: int, api_hash: str) -> Any:
        if not TELETHON_AVAILABLE:
            raise RuntimeError(f"Thiếu thư viện Telethon: {_TELETHON_ERR}")
        if self._client is not None:
            try:
                if not self._client.is_connected():
                    await self._client.connect()
                return self._client
            except Exception:
                try:
                    await self._client.disconnect()
                except Exception:
                    pass
                self._client = None

        client = TelegramClient(SESSION_PREFIX, api_id, api_hash, loop=self._loop)
        await client.connect()
        self._client = client
        session_file = Path(SESSION_PREFIX + ".session")
        if session_file.is_file():
            _secure_chmod(session_file)
        return client

    async def _resolve_bot_entity(self, client: Any, bot_target: str) -> Any:
        target = (bot_target or DEFAULT_BOT_NAME).strip()
        if not target:
            raise ValueError("Chưa nhập tên hoặc @username của Bot Telegram.")

        # 1. Direct @username lookup if no spaces
        if " " not in target:
            try:
                ent = await client.get_entity(target)
                return ent
            except Exception:
                pass

        # 2. Search user's recent dialogs by exact display title, username, or substring
        tl = target.lower().lstrip("@")
        best_sub = None
        async for dlg in client.iter_dialogs(limit=180):
            ent = dlg.entity
            title = (dlg.name or "").strip()
            uname = (getattr(ent, "username", "") or "").strip()
            if title.lower() == target.lower() or (uname and uname.lower() == tl):
                return ent
            if tl in title.lower() or (uname and tl in uname.lower()):
                if getattr(ent, "bot", False) or best_sub is None:
                    best_sub = ent
        if best_sub is not None:
            return best_sub
        raise ValueError(
            f"Không tìm thấy Bot '{target}' trong danh sách chat Telegram của bạn. "
            "Hãy mở Telegram nhắn /start cho Bot đó 1 lần (hoặc nhập đúng @username của Bot)."
        )

    def get_auth_status(self) -> Dict[str, Any]:
        """Check whether saved Telegram session is already logged in."""
        if not TELETHON_AVAILABLE:
            return {
                "available": False,
                "error": _TELETHON_ERR,
                "authorized": False,
                "api_id": "",
                "has_api_hash": False,
                "phone": "",
                "bot_target": DEFAULT_BOT_NAME,
            }

        api_id_raw = str(self._cfg.get("api_id") or "").strip()
        api_hash = str(self._cfg.get("api_hash") or "").strip()
        phone = str(self._cfg.get("phone") or "").strip()
        bot_target = str(self._cfg.get("bot_target") or DEFAULT_BOT_NAME).strip()

        if api_id_raw.isdigit() and api_hash and Path(SESSION_PREFIX + ".session").is_file() and not self._authorized:
            try:
                self._run_coro(self._check_saved_auth(int(api_id_raw), api_hash, bot_target), timeout=18.0)
            except Exception:
                pass

        return {
            "available": True,
            "authorized": self._authorized,
            "user": self._auth_user,
            "phone": self._auth_phone or phone,
            "api_id": api_id_raw,
            "has_api_hash": bool(api_hash),
            "bot_target": bot_target,
            "resolved_bot": self._resolved_bot_name,
        }

    async def _check_saved_auth(self, api_id: int, api_hash: str, bot_target: str) -> None:
        client = await self._ensure_client(api_id, api_hash)
        if await client.is_user_authorized():
            me = await client.get_me()
            self._authorized = True
            full = " ".join(p for p in (getattr(me, "first_name", ""), getattr(me, "last_name", "")) if p).strip()
            self._auth_user = full or getattr(me, "username", "") or "Telegram User"
            self._auth_phone = getattr(me, "phone", "") or ""
            try:
                bot_ent = await self._resolve_bot_entity(client, bot_target)
                b_name = " ".join(
                    p for p in (getattr(bot_ent, "first_name", ""), getattr(bot_ent, "last_name", "")) if p
                ).strip()
                b_un = getattr(bot_ent, "username", "") or ""
                self._resolved_bot_name = f"{b_name} (@{b_un})" if b_un else (b_name or bot_target)
            except Exception:
                self._resolved_bot_name = ""

    def send_code(self, api_id: str, api_hash: str, phone: str, bot_target: str = "") -> Dict[str, Any]:
        aid_str = str(api_id or self._cfg.get("api_id") or "").strip()
        ah = str(api_hash or self._cfg.get("api_hash") or "").strip()
        ph = str(phone or self._cfg.get("phone") or "").strip()
        bt = str(bot_target or self._cfg.get("bot_target") or DEFAULT_BOT_NAME).strip()

        if not aid_str.isdigit():
            raise ValueError("API ID phải là dãy số lấy từ my.telegram.org.")
        if len(ah) < 10:
            raise ValueError("API Hash chưa hợp lệ (lấy từ my.telegram.org).")
        if not ph:
            raise ValueError("Hãy nhập số điện thoại Telegram (ví dụ: +84912345678).")
        if ph.startswith("0") and len(ph) >= 9:
            ph = "+84" + ph[1:]
        elif not ph.startswith("+"):
            ph = "+" + ph

        self._cfg["api_id"] = aid_str
        self._cfg["api_hash"] = ah
        self._cfg["phone"] = ph
        self._cfg["bot_target"] = bt
        self._save_cfg()

        return self._run_coro(self._send_code_async(int(aid_str), ah, ph, bt), timeout=30.0)

    async def _send_code_async(self, api_id: int, api_hash: str, phone: str, bot_target: str) -> Dict[str, Any]:
        client = await self._ensure_client(api_id, api_hash)
        if await client.is_user_authorized():
            await self._check_saved_auth(api_id, api_hash, bot_target)
            return {"ok": True, "authorized": True, "user": self._auth_user, "resolved_bot": self._resolved_bot_name}
        sent = await client.send_code_request(phone)
        self._pending_phone = phone
        self._pending_hash = sent.phone_code_hash
        return {"ok": True, "authorized": False, "code_sent": True, "phone": phone}

    def verify_code(self, code: str, password: str = "", bot_target: str = "") -> Dict[str, Any]:
        clean_code = re.sub(r"\s+", "", str(code or ""))
        clean_pw = str(password or "")
        bt = str(bot_target or self._cfg.get("bot_target") or DEFAULT_BOT_NAME).strip()
        if bt:
            self._cfg["bot_target"] = bt
            self._save_cfg()
        if not clean_code and not clean_pw:
            raise ValueError("Hãy nhập mã OTP 5 số gửi về ứng dụng Telegram của bạn.")
        return self._run_coro(self._verify_code_async(clean_code, clean_pw, bt), timeout=35.0)

    async def _verify_code_async(self, code: str, password: str, bot_target: str) -> Dict[str, Any]:
        aid = int(str(self._cfg.get("api_id") or "0"))
        ah = str(self._cfg.get("api_hash") or "")
        phone = self._pending_phone or str(self._cfg.get("phone") or "")
        client = await self._ensure_client(aid, ah)
        try:
            if code and not await client.is_user_authorized():
                await client.sign_in(phone=phone, code=code, phone_code_hash=self._pending_hash)
            elif password and not await client.is_user_authorized():
                await client.sign_in(password=password)
        except SessionPasswordNeededError:
            if password:
                await client.sign_in(password=password)
            else:
                return {"ok": False, "need_password": True, "message": "Tài khoản bật bảo mật 2 lớp (2FA) — hãy nhập mật khẩu Telegram rồi bấm Xác nhận lại."}
        await self._check_saved_auth(aid, ah, bot_target)
        return {
            "ok": True,
            "authorized": self._authorized,
            "user": self._auth_user,
            "phone": self._auth_phone,
            "resolved_bot": self._resolved_bot_name,
        }

    def save_bot_target(self, bot_target: str) -> Dict[str, Any]:
        bt = str(bot_target or "").strip()
        if not bt:
            raise ValueError("Tên Bot không được để trống.")
        self._cfg["bot_target"] = bt
        self._save_cfg()
        if self._authorized and self._client is not None:
            try:
                ent = self._run_coro(self._resolve_bot_entity(self._client, bt), timeout=20.0)
                b_name = " ".join(p for p in (getattr(ent, "first_name", ""), getattr(ent, "last_name", "")) if p).strip()
                b_un = getattr(ent, "username", "") or ""
                self._resolved_bot_name = f"{b_name} (@{b_un})" if b_un else (b_name or bt)
            except Exception as exc:
                self._resolved_bot_name = ""
                raise ValueError(str(exc))
        return {"ok": True, "bot_target": bt, "resolved_bot": self._resolved_bot_name}

    def list_bots(self) -> List[Dict[str, str]]:
        if not self._authorized or self._client is None:
            return []
        return self._run_coro(self._list_bots_async(), timeout=20.0)

    async def _list_bots_async(self) -> List[Dict[str, str]]:
        bots: List[Dict[str, str]] = []
        async for dlg in self._client.iter_dialogs(limit=150):
            ent = dlg.entity
            if getattr(ent, "bot", False):
                title = (dlg.name or "").strip()
                uname = (getattr(ent, "username", "") or "").strip()
                bots.append({"name": title, "username": f"@{uname}" if uname else ""})
        return bots

    def logout(self) -> Dict[str, Any]:
        if self._running:
            raise RuntimeError("Hãy dừng hàng đợi đang chạy trước khi đăng xuất.")
        try:
            self._run_coro(self._logout_async(), timeout=15.0)
        except Exception:
            pass
        self._authorized = False
        self._auth_user = ""
        self._auth_phone = ""
        self._resolved_bot_name = ""
        for p in (Path(SESSION_PREFIX + ".session"), Path(SESSION_PREFIX + ".session-journal")):
            try:
                if p.exists():
                    p.unlink()
            except OSError:
                pass
        return {"ok": True}

    async def _logout_async(self) -> None:
        if self._client is not None:
            try:
                if await self._client.is_user_authorized():
                    await self._client.log_out()
            except Exception:
                pass
            try:
                await self._client.disconnect()
            except Exception:
                pass
            self._client = None

    def start(
        self,
        images: List[Dict[str, str]],
        prompt: str,
        output_dir: str,
        bot_target: str = "",
        delay_sec: int = 8,
        timeout_sec: int = 300,
        skip_existing: bool = True,
    ) -> Dict[str, Any]:
        if not TELETHON_AVAILABLE:
            raise RuntimeError(f"Thiếu thư viện Telethon: {_TELETHON_ERR}")
        if not self._authorized:
            # Try waking saved session once
            st = self.get_auth_status()
            if not st.get("authorized"):
                raise RuntimeError("Chưa đăng nhập tài khoản Telegram. Hãy nhập API ID/Hash + SĐT để đăng nhập 1 lần.")
        clean_prompt = (prompt or "").strip()
        if not clean_prompt:
            raise ValueError("Hãy nhập câu lệnh Prompt cho Bot Grok trước khi chạy.")
        if not images:
            raise ValueError("Hãy chọn ít nhất 1 ảnh sản phẩm.")

        bt = str(bot_target or self._cfg.get("bot_target") or DEFAULT_BOT_NAME).strip()
        if bt != self._cfg.get("bot_target"):
            self._cfg["bot_target"] = bt
            self._save_cfg()

        out_dir = Path(output_dir).expanduser().resolve()
        out_dir.mkdir(parents=True, exist_ok=True)

        with self._lock:
            if self._running:
                raise RuntimeError("Đang có hàng đợi tạo video Grok chạy ngầm. Hãy đợi xong hoặc bấm Dừng.")
            self._reset_state()
            self._running = True
            self._prompt = clean_prompt
            self._output_dir = str(out_dir)
            self._delay_sec = max(3, min(120, int(delay_sec or 8)))
            self._timeout_sec = max(60, min(900, int(timeout_sec or 300)))
            self._started_at = time.time()
            self._cancel_flag.clear()
            self._skip_flag.clear()

            used: Dict[str, int] = {}
            for idx, img in enumerate(images):
                src_path = str(img.get("path") or "").strip()
                if not src_path or not os.path.isfile(src_path):
                    continue
                p = Path(src_path)
                base = re.sub(r'[\\/:*?"<>|]+', "_", p.stem).strip() or f"video_{idx + 1:02d}"
                kl = base.lower()
                if kl in used:
                    used[kl] += 1
                    out_stem = f"{base}_{used[kl]}"
                else:
                    used[kl] = 1
                    out_stem = base
                out_name = f"{out_stem}.mp4"
                out_path = out_dir / out_name
                already = skip_existing and out_path.is_file() and out_path.stat().st_size > 10_000
                self._items.append(
                    {
                        "task_id": f"tele_{int(self._started_at * 1000)}_{idx}",
                        "index": idx,
                        "image_path": str(p),
                        "image_name": p.name,
                        "output_name": out_name,
                        "output_path": str(out_path),
                        "status": "skipped" if already else "pending",
                        "message": "Đã có sẵn video (bỏ qua)" if already else "Đang chờ...",
                        "started_at": 0.0,
                        "elapsed_sec": 0.0,
                        "size_mb": round(out_path.stat().st_size / (1024 * 1024), 2) if already else 0.0,
                        "retries": 0,
                    }
                )

            if not self._items:
                self._running = False
                raise ValueError("Không tìm thấy file ảnh hợp lệ nào.")

            if all(it["status"] == "skipped" for it in self._items):
                self._running = False
                self._done = True
                self._finished_at = time.time()
                self._logs.append(f"[{time.strftime('%H:%M:%S')}] Tất cả video đã tồn tại sẵn trong thư mục lưu!")
                return self._snapshot_locked()

            self._logs.append(
                f"[{time.strftime('%H:%M:%S')}] Bắt đầu gửi {len(self._items)} ảnh tới Bot '{bt}' "
                f"(nghỉ {self._delay_sec}s/video, chờ tối đa {self._timeout_sec}s)..."
            )
            snap = self._snapshot_locked()

        self._worker_future = asyncio.run_coroutine_threadsafe(self._worker_loop(bt), self._loop)
        return snap

    async def _worker_loop(self, bot_target: str) -> None:
        try:
            aid = int(str(self._cfg.get("api_id") or "0"))
            ah = str(self._cfg.get("api_hash") or "")
            client = await self._ensure_client(aid, ah)
            if not await client.is_user_authorized():
                raise RuntimeError("Phiên Telegram đã hết hạn — hãy đăng nhập lại.")
            bot_entity = await self._resolve_bot_entity(client, bot_target)
            b_name = " ".join(
                p for p in (getattr(bot_entity, "first_name", ""), getattr(bot_entity, "last_name", "")) if p
            ).strip()
            self._resolved_bot_name = b_name or bot_target
            self._log(f"✓ Đã nối Bot: {self._resolved_bot_name}")

            while not self._cancel_flag.is_set():
                # Pause loop
                while self._paused and not self._cancel_flag.is_set():
                    await asyncio.sleep(0.5)
                if self._cancel_flag.is_set():
                    break

                # Pick next pending item
                item = None
                with self._lock:
                    for it in self._items:
                        if it["status"] == "pending":
                            item = it
                            it["status"] = "running"
                            it["started_at"] = time.time()
                            is_retry = int(it.get("retries", 0)) > 0
                            it["message"] = "↻ Đang tự thử lại gửi Bot..." if is_retry else "Đang tải ảnh lên Telegram..."
                            break
                if item is None:
                    break

                self._skip_flag.clear()
                await self._process_one_item(client, bot_entity, item)

                if self._cancel_flag.is_set():
                    break

                # Cooldown between videos if more pending
                has_more = False
                with self._lock:
                    has_more = any(x["status"] == "pending" for x in self._items)
                if has_more and not self._paused:
                    for _ in range(self._delay_sec * 2):
                        if self._cancel_flag.is_set() or self._paused:
                            break
                        await asyncio.sleep(0.5)

        except Exception as exc:
            self._log(f"✗ Lỗi kết nối Telegram: {exc}")
            with self._lock:
                self._paused = True
                self._pause_reason = str(exc)
        finally:
            with self._lock:
                cancelled = self._cancel_flag.is_set()
                if cancelled:
                    self._cancelled = True
                    for it in self._items:
                        if it["status"] in ("pending", "running"):
                            it["status"] = "cancelled"
                            it["message"] = "Đã dừng"
                self._running = False
                self._done = not cancelled
                self._finished_at = time.time()
                ok_cnt = sum(1 for x in self._items if x["status"] == "done")
                err_cnt = sum(1 for x in self._items if x["status"] == "error")
                total = len(self._items)
                summary = f"Hoàn tất tạo {ok_cnt}/{total} video Grok" + (f" ({err_cnt} lỗi)" if err_cnt else "")
                if not cancelled:
                    self._logs.append(f"[{time.strftime('%H:%M:%S')}] ✓ {summary}!")
            if not cancelled and self._notify_fn:
                try:
                    self._notify_fn("GhepClip Grok Telegram đã xong!", summary)
                except Exception:
                    pass

    async def _process_one_item(self, client: Any, bot_entity: Any, item: Dict[str, Any]) -> None:
        idx_label = f"[{item['index'] + 1}/{len(self._items)}]"
        try:
            with self._lock:
                prompt_text = self._prompt
            caption = prompt_text
            if len(caption) > 1024:
                caption = caption[:1020] + "..."
                self._log(f"⚠️ {idx_label} Câu lệnh dài hơn 1024 ký tự (giới hạn chú thích ảnh Telegram) → tự cắt gọn 1020 ký tự.")

            self._log(f"{idx_label} Gửi ảnh: {item['image_name']}")
            sent_msg = await client.send_file(bot_entity, item["image_path"], caption=caption)
            sent_id = sent_msg.id

            with self._lock:
                item["message"] = "Đã gửi Bot • Đang đợi Grok tạo video..."

            t_start = time.time()
            video_msg = None
            last_seen_id = sent_id
            bot_err_text = ""
            is_limit = False

            while not self._cancel_flag.is_set() and not self._skip_flag.is_set():
                elapsed = int(time.time() - t_start)
                if elapsed >= self._timeout_sec:
                    break
                await asyncio.sleep(2.5)
                if self._cancel_flag.is_set() or self._skip_flag.is_set():
                    break

                msgs = await client.get_messages(bot_entity, min_id=last_seen_id, limit=12)
                # Process oldest -> newest
                for m in reversed(list(msgs)):
                    if m.id > last_seen_id:
                        last_seen_id = m.id
                    if getattr(m, "out", False):
                        continue
                    if _is_video_message(m):
                        video_msg = m
                        break
                    txt = (getattr(m, "raw_text", "") or "").strip()
                    if txt:
                        low = txt.lower()
                        short_txt = txt.replace("\n", " ")[:68]
                        with self._lock:
                            item["message"] = f"Bot ({elapsed}s): {short_txt}"
                        if any(h in low for h in _LIMIT_HINTS):
                            bot_err_text = short_txt
                            is_limit = True
                            break
                        if any(h in low for h in _ERROR_HINTS):
                            bot_err_text = short_txt
                            break
                if video_msg is not None or bot_err_text:
                    break
                with self._lock:
                    if item["status"] == "running" and "Bot (" not in item["message"]:
                        item["message"] = f"Đang đợi Grok tạo video ({elapsed}s)..."

            if self._cancel_flag.is_set():
                return
            if self._skip_flag.is_set():
                with self._lock:
                    item["status"] = "skipped"
                    item["message"] = "Đã bỏ qua"
                self._log(f"⏭ {idx_label} Đã bỏ qua {item['image_name']}")
                return

            if is_limit:
                with self._lock:
                    item["status"] = "pending"
                    item["message"] = f"Tạm dừng: {bot_err_text}"
                    self._paused = True
                    self._pause_reason = f"Bot báo giới hạn: {bot_err_text}"
                self._log(f"⏸ {idx_label} Tạm dừng tự động: {bot_err_text}")
                return

            if video_msg is None:
                err_msg = bot_err_text or f"Hết giờ chờ ({self._timeout_sec}s) chưa thấy Bot trả video."
                self._handle_item_failure(item, err_msg)
                return

            # Download the returned MP4 video atomically with live progress
            out_path = Path(item["output_path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = out_path.parent / f".tmp_{os.getpid()}_{out_path.name}"

            def _dl_progress(received: int, total: int) -> None:
                if total > 0:
                    pct = int((received / total) * 100)
                    with self._lock:
                        item["message"] = f"Đang tải video về máy ({pct}%)..."

            with self._lock:
                item["message"] = "Đã có video! Đang tải về máy..."
            await client.download_media(video_msg, file=str(tmp_path), progress_callback=_dl_progress)

            if not tmp_path.is_file() or tmp_path.stat().st_size < 10_000:
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)
                self._handle_item_failure(item, "File video tải về bị rỗng hoặc lỗi.")
                return

            os.replace(tmp_path, out_path)
            elapsed_total = round(max(0.1, time.time() - (item["started_at"] or time.time())), 1)
            size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
            with self._lock:
                item["status"] = "done"
                item["elapsed_sec"] = elapsed_total
                item["size_mb"] = size_mb
                item["message"] = f"Xong ({size_mb} MB • {elapsed_total}s)"
            self._log(f"✓ {idx_label} Đã tải {out_path.name} ({size_mb} MB • {elapsed_total}s)")

        except FloodWaitError as fw:
            wait_s = int(getattr(fw, "seconds", 30) or 30)
            self._log(f"⏳ Telegram yêu cầu đợi {wait_s}s (FloodWait)...")
            with self._lock:
                item["status"] = "pending"
                item["message"] = f"Đợi Telegram {wait_s}s rồi tự gửi lại..."
            await asyncio.sleep(min(wait_s + 2, 120))
        except Exception as exc:
            self._handle_item_failure(item, str(exc))

    def _handle_item_failure(self, item: Dict[str, Any], err_msg: str) -> None:
        idx_label = f"[{item['index'] + 1}/{len(self._items)}]"
        with self._lock:
            if not self._cancel_flag.is_set() and int(item.get("retries", 0)) < 1:
                item["retries"] = int(item.get("retries", 0)) + 1
                item["status"] = "pending"
                item["message"] = f"↻ Gặp lỗi → Tự thử lại ({item['retries']}/1)..."
                self._logs.append(f"[{time.strftime('%H:%M:%S')}] ↻ {idx_label} {item['image_name']} lỗi ({err_msg}) → Tự thử lại 1 lần!")
            else:
                item["status"] = "error"
                item["message"] = f"Lỗi: {err_msg}"
                self._logs.append(f"[{time.strftime('%H:%M:%S')}] ✗ {idx_label} {item['image_name']}: {err_msg}")

    def update_prompt(self, prompt: str) -> Dict[str, Any]:
        clean = (prompt or "").strip()
        if not clean:
            raise ValueError("Câu lệnh Prompt không được để trống.")
        with self._lock:
            self._prompt = clean
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ✎ Đã đổi câu lệnh mới (áp dụng ngay cho ảnh đang chờ).")
            return self._snapshot_locked()

    def pause(self, reason: str = "Người dùng tạm dừng") -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._paused = True
                self._pause_reason = reason
                self._logs.append(f"[{time.strftime('%H:%M:%S')}] ⏸ {reason}")
            return self._snapshot_locked()

    def resume(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                self._paused = False
                self._pause_reason = ""
                self._logs.append(f"[{time.strftime('%H:%M:%S')}] ▶ Tiếp tục chạy hàng đợi Grok Telegram...")
            return self._snapshot_locked()

    def skip_current(self) -> Dict[str, Any]:
        self._skip_flag.set()
        with self._lock:
            return self._snapshot_locked()

    def cancel(self) -> Dict[str, Any]:
        self._cancel_flag.set()
        with self._lock:
            self._paused = False
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ⏹ Đang dừng hàng đợi Grok Telegram...")
            return self._snapshot_locked()

    def retry_failed(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                raise RuntimeError("Hàng đợi đang chạy.")
            failed_items = [it for it in self._items if it["status"] == "error"]
            if not failed_items:
                return self._snapshot_locked()
            for it in failed_items:
                it["status"] = "pending"
                it["retries"] = 1
                it["started_at"] = 0.0
                it["message"] = "↻ Đang chờ chạy lại..."
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._done = False
            self._cancelled = False
            self._finished_at = 0.0
            self._cancel_flag.clear()
            self._skip_flag.clear()
            bt = str(self._cfg.get("bot_target") or DEFAULT_BOT_NAME).strip()
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ↻ Chạy lại {len(failed_items)} video bị lỗi...")
            snap = self._snapshot_locked()
        self._worker_future = asyncio.run_coroutine_threadsafe(self._worker_loop(bt), self._loop)
        return snap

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
                raise RuntimeError("Đang chạy tạo video — hãy đợi xong hoặc bấm Dừng trước.")
            self._items = [it for it in self._items if it["status"] not in ("done", "skipped")]
            for i, it in enumerate(self._items):
                it["index"] = i
            if not self._items:
                self._reset_state()
            return self._snapshot_locked()

    def clear_session(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo video — hãy bấm Dừng trước khi dọn màn hình.")
            self._reset_state()
            return self._snapshot_locked()

    def trash_completed_sources(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo video — hãy đợi xong hoặc bấm Dừng trước khi xoá ảnh gốc.")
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
            "available": TELETHON_AVAILABLE,
            "authorized": self._authorized,
            "user": self._auth_user,
            "phone": self._auth_phone or str(self._cfg.get("phone") or ""),
            "api_id": str(self._cfg.get("api_id") or ""),
            "has_api_hash": bool(self._cfg.get("api_hash")),
            "bot_target": str(self._cfg.get("bot_target") or DEFAULT_BOT_NAME),
            "resolved_bot": self._resolved_bot_name,
            "running": self._running,
            "paused": self._paused,
            "pause_reason": self._pause_reason,
            "done": self._done,
            "cancelled": self._cancelled,
            "output_dir": self._output_dir,
            "delay_sec": self._delay_sec,
            "timeout_sec": self._timeout_sec,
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


class TelegramWebQueue:
    """
    Zero-API-key Telegram Web Grok Video Queue (works with GhepClip Chrome Extension v1.3.0).
    User simply opens https://web.telegram.org in Chrome (QR scan once!) and opens their Grok bot chat.
    Supports both direct MP4 upload from extension AND automatic ~/Downloads fallback watcher!
    """

    def __init__(self, notify_fn: Optional[Callable[[str, str], None]] = None) -> None:
        self._lock = threading.Lock()
        self._notify_fn = notify_fn
        self._last_ext_ping: float = 0.0
        self._last_chat_ping: float = 0.0
        self._ext_url: str = ""
        self._chat_title: str = ""
        self._reset_state()

    def _reset_state(self) -> None:
        self._running = False
        self._paused = False
        self._done = False
        self._cancelled = False
        self._pause_reason = ""
        self._prompt = ""
        self._output_dir = ""
        self._delay_sec = 8
        self._timeout_sec = 300
        self._auto_retry_end = True
        self._started_at = 0.0
        self._finished_at = 0.0
        self._items: List[Dict[str, Any]] = []
        self._logs: List[str] = []

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self._logs.append(f"[{ts}] {msg}")
        if len(self._logs) > 250:
            self._logs = self._logs[-250:]

    def is_extension_connected(self) -> bool:
        return (time.time() - self._last_ext_ping) <= 12.0

    def heartbeat(self, tab_url: str = "", chat_title: str = "", has_chat: Optional[bool] = None) -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            self._last_ext_ping = now
            active_chat = bool(has_chat) if has_chat is not None else bool((chat_title or "").strip())
            if active_chat:
                self._last_chat_ping = now
                if tab_url:
                    self._ext_url = tab_url
                if chat_title is not None:
                    self._chat_title = chat_title.strip()
            elif (now - self._last_chat_ping) > 10.0:
                # Only overwrite with empty tab info if no real chat tab pinged recently
                if tab_url:
                    self._ext_url = tab_url
                if chat_title is not None:
                    self._chat_title = chat_title.strip()
            return self._snapshot_locked()

    def start(
        self,
        images: List[Dict[str, str]],
        prompt: str,
        output_dir: str,
        delay_sec: int = 8,
        timeout_sec: int = 300,
        skip_existing: bool = True,
        auto_retry_end: bool = True,
    ) -> Dict[str, Any]:
        clean_prompt = (prompt or "").strip()
        if not images:
            raise ValueError("Hãy chọn ít nhất 1 ảnh sản phẩm.")
        if not clean_prompt and not any(str(im.get("prompt") or "").strip() for im in images):
            raise ValueError("Hãy nhập câu lệnh Prompt trước khi bắt đầu.")
        out_dir = Path(output_dir).expanduser().resolve()
        out_dir.mkdir(parents=True, exist_ok=True)

        with self._lock:
            self._reset_state()
            self._running = True
            self._prompt = clean_prompt
            self._output_dir = str(out_dir)
            self._delay_sec = max(3, min(120, int(delay_sec or 8)))
            self._timeout_sec = max(60, min(900, int(timeout_sec or 300)))
            self._auto_retry_end = bool(auto_retry_end)
            self._started_at = time.time()

            used: Dict[str, int] = {}
            for idx, img in enumerate(images):
                src_path = str(img.get("path") or "").strip()
                if not src_path or not os.path.isfile(src_path):
                    continue
                item_prompt = str(img.get("prompt") or "").strip() or clean_prompt
                p = Path(src_path)
                base = re.sub(r'[\\/:*?"<>|]+', "_", p.stem).strip() or f"video_{idx + 1:02d}"
                kl = base.lower()
                if kl in used:
                    used[kl] += 1
                    out_stem = f"{base}_{used[kl]}"
                else:
                    used[kl] = 1
                    out_stem = base
                out_name = f"{out_stem}.mp4"
                out_path = out_dir / out_name
                already = skip_existing and out_path.is_file() and out_path.stat().st_size > 10_000
                self._items.append(
                    {
                        "task_id": f"tweb_{int(self._started_at * 1000)}_{idx}",
                        "index": idx,
                        "image_path": str(p),
                        "image_name": p.name,
                        "prompt": item_prompt,
                        "batch_no": int(img.get("batch_no") or 0),
                        "output_name": out_name,
                        "output_path": str(out_path),
                        "status": "skipped" if already else "pending",
                        "message": "Đã có sẵn video (bỏ qua)" if already else "Đang chờ...",
                        "started_at": 0.0,
                        "elapsed_sec": 0.0,
                        "size_mb": round(out_path.stat().st_size / (1024 * 1024), 2) if already else 0.0,
                        "retries": 0,
                    }
                )

            if not self._items:
                self._running = False
                raise ValueError("Không tìm thấy file ảnh hợp lệ nào.")

            if all(it["status"] == "skipped" for it in self._items):
                self._running = False
                self._done = True
                self._finished_at = time.time()
                self._log("Tất cả video đã có sẵn trong thư mục lưu!")
            else:
                self._log(
                    f"Bắt đầu gửi {len(self._items)} ảnh qua Telegram Web "
                    f"(nghỉ {self._delay_sec}s/video, chờ tối đa {self._timeout_sec}s)."
                )
            return self._snapshot_locked()

    def claim_next(self) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
            if not self._running or self._paused or self._cancelled:
                return {"action": "idle", "paused": self._paused, "pause_reason": self._pause_reason}

            for it in self._items:
                if it["status"] == "running":
                    return {"action": "busy", "task_id": it["task_id"]}

            next_item = None
            for it in self._items:
                if it["status"] == "pending":
                    next_item = it
                    break

            if next_item is None:
                if self._maybe_trigger_end_retry_locked():
                    next_item = next((it for it in self._items if it["status"] == "pending"), None)
            if next_item is None:
                self._finalize_locked()
                return {"action": "finished"}

            next_item["status"] = "running"
            next_item["started_at"] = time.time()
            is_retry = int(next_item.get("retries", 0)) > 0
            next_item["message"] = "↻ Đang tự thử lại lượt 2..." if is_retry else "Đang gửi ảnh & prompt lên Telegram..."
            self._log(
                f"[{next_item['index'] + 1}/{len(self._items)}] "
                + ("↻ Thử lại: " if is_retry else "Gửi ảnh: ")
                + next_item["image_name"]
            )
            caption = str(next_item.get("prompt") or "").strip() or self._prompt
            if len(caption) > 1024:
                caption = caption[:1020] + "..."
            return {
                "action": "run",
                "task_id": next_item["task_id"],
                "index": next_item["index"],
                "total": len(self._items),
                "image_path": next_item["image_path"],
                "image_name": next_item["image_name"],
                "output_name": next_item["output_name"],
                "prompt": caption,
                "delay_sec": self._delay_sec,
                "timeout_sec": self._timeout_sec,
            }

    def update_stage(self, task_id: str, message: str) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
            for it in self._items:
                if it["task_id"] == task_id and it["status"] == "running":
                    it["message"] = message
                    break
            return {"ok": True}

    def _maybe_trigger_end_retry_locked(self) -> bool:
        if not self._auto_retry_end or self._cancelled:
            return False
        retryable = [it for it in self._items if it["status"] == "error" and int(it.get("retries", 0)) < 1]
        if not retryable:
            return False
        for it in retryable:
            it["retries"] = int(it.get("retries", 0)) + 1
            it["status"] = "pending"
            it["started_at"] = 0.0
            it["message"] = "↻ Tự tạo lại lượt 2..."
        self._log(f"↻ Đã chạy hết lượt 1! Tự động tạo lại {len(retryable)} video bị lỗi...")
        return True

    def _finalize_locked(self) -> None:
        self._running = False
        self._done = True
        self._finished_at = time.time()
        ok_cnt = sum(1 for x in self._items if x["status"] == "done")
        err_cnt = sum(1 for x in self._items if x["status"] == "error")
        summary = f"Hoàn tất tạo {ok_cnt}/{len(self._items)} video Grok" + (f" ({err_cnt} lỗi)" if err_cnt else "")
        self._log(f"✓ {summary}!")
        if self._notify_fn:
            try:
                self._notify_fn("GhepClip Grok Telegram đã xong!", summary)
            except Exception:
                pass

    def submit_result(self, task_id: str, data_b64: str) -> Dict[str, Any]:
        if not data_b64:
            raise ValueError("Không nhận được dữ liệu video từ Telegram Web.")
        if "," in data_b64[:80]:
            _, data_b64 = data_b64.split(",", 1)
        raw = base64.b64decode(data_b64)
        if len(raw) < 10_000:
            raise ValueError("Video tải về quá nhỏ hoặc chưa tải xong.")

        with self._lock:
            self._last_ext_ping = time.time()
            target = next((it for it in self._items if it["task_id"] == task_id), None)
            if target is None:
                raise ValueError("Không tìm thấy tác vụ tương ứng.")
            out_path = Path(target["output_path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = out_path.parent / f".tmp_{os.getpid()}_{out_path.name}"
            tmp_path.write_bytes(raw)
            os.replace(tmp_path, out_path)

            elapsed = round(max(0.1, time.time() - (target["started_at"] or time.time())), 1)
            size_mb = round(len(raw) / (1024 * 1024), 2)
            target["status"] = "done"
            target["elapsed_sec"] = elapsed
            target["size_mb"] = size_mb
            target["message"] = f"Xong ({size_mb} MB • {elapsed}s)"
            self._log(f"✓ Đã lưu {out_path.name} ({size_mb} MB • {elapsed}s)")

            if not any(x["status"] in ("pending", "running") for x in self._items):
                if not self._maybe_trigger_end_retry_locked():
                    self._finalize_locked()
            return {"ok": True, "output_path": str(out_path), "output_name": out_path.name}

    def claim_downloaded_file(self, task_id: str, since_ts: float) -> Dict[str, Any]:
        """Fallback: pick up a newly downloaded .mp4 file from ~/Downloads and move it to output_dir."""
        dl_dir = Path.home() / "Downloads"
        if not dl_dir.is_dir():
            return {"found": False}
        newest: Optional[Path] = None
        newest_mtime = 0.0
        for entry in dl_dir.iterdir():
            if not entry.is_file() or entry.name.startswith("."):
                continue
            low = entry.name.lower()
            if low.endswith((".crdownload", ".part", ".tmp")):
                return {"found": False, "downloading": True}
            if not low.endswith((".mp4", ".mov", ".m4v", ".webm")):
                continue
            try:
                st = entry.stat()
            except OSError:
                continue
            if st.st_mtime >= (since_ts - 2.0) and st.st_size > 20_000 and st.st_mtime > newest_mtime:
                newest = entry
                newest_mtime = st.st_mtime
        if newest is None:
            return {"found": False}
        # Ensure file size is stable (not still flushing)
        s1 = newest.stat().st_size
        time.sleep(0.4)
        if not newest.exists() or newest.stat().st_size != s1:
            return {"found": False, "downloading": True}

        with self._lock:
            target = next((it for it in self._items if it["task_id"] == task_id), None)
            if target is None:
                return {"found": False}
            out_path = Path(target["output_path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(newest), str(out_path))
            elapsed = round(max(0.1, time.time() - (target["started_at"] or time.time())), 1)
            size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
            target["status"] = "done"
            target["elapsed_sec"] = elapsed
            target["size_mb"] = size_mb
            target["message"] = f"Xong ({size_mb} MB • {elapsed}s)"
            self._log(f"✓ Đã lưu {out_path.name} ({size_mb} MB • {elapsed}s)")
            if not any(x["status"] in ("pending", "running") for x in self._items):
                if not self._maybe_trigger_end_retry_locked():
                    self._finalize_locked()
            return {"found": True, "output_path": str(out_path), "output_name": out_path.name}

    def report_error(self, task_id: str, error_msg: str, pause_queue: bool = False) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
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
            else:
                self._log(f"✗ Video lỗi: {error_msg}")
                if not any(x["status"] in ("pending", "running") for x in self._items):
                    if not self._maybe_trigger_end_retry_locked():
                        self._finalize_locked()
            return self._snapshot_locked()

    def retry_single(self, task_id: str, new_prompt: str = "") -> Dict[str, Any]:
        with self._lock:
            target = next((it for it in self._items if it["task_id"] == task_id), None)
            if target is None:
                raise ValueError("Không tìm thấy dòng video cần chạy lại.")
            if new_prompt.strip():
                target["prompt"] = new_prompt.strip()
            target["status"] = "pending"
            target["retries"] = 1
            target["started_at"] = 0.0
            target["message"] = "↻ Đang chờ tạo lại..."
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._done = False
            self._cancelled = False
            self._finished_at = 0.0
            self._log(f"↻ Chạy lại riêng dòng #{target['index'] + 1}: {target['image_name']}...")
            return self._snapshot_locked()

    def recover_stuck(self) -> Dict[str, Any]:
        with self._lock:
            self._last_ext_ping = time.time()
            if self._running:
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["message"] = "Tự động nối lại..."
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
            self._log("✎ Đã cập nhật câu lệnh mới cho các ảnh đang chờ.")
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
                for it in self._items:
                    if it["status"] == "running":
                        it["status"] = "pending"
                        it["message"] = "Đang chờ tiếp tục..."
                self._log("▶ Tiếp tục chạy hàng đợi Telegram Web...")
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
                self._log("⏹ Đã dừng hàng đợi Telegram Web.")
            return self._snapshot_locked()

    def retry_failed(self) -> Dict[str, Any]:
        with self._lock:
            failed_items = [it for it in self._items if it["status"] == "error"]
            if not failed_items:
                return self._snapshot_locked()
            for it in failed_items:
                it["status"] = "pending"
                it["retries"] = 1
                it["started_at"] = 0.0
                it["message"] = "↻ Đang chờ chạy lại..."
            self._running = True
            self._paused = False
            self._pause_reason = ""
            self._done = False
            self._cancelled = False
            self._finished_at = 0.0
            self._log(f"↻ Đang chạy lại {len(failed_items)} video bị lỗi...")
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
                raise RuntimeError("Đang chạy tạo video — hãy đợi xong hoặc bấm Dừng trước.")
            self._items = [it for it in self._items if it["status"] not in ("done", "skipped")]
            for i, it in enumerate(self._items):
                it["index"] = i
            if not self._items:
                self._reset_state()
            return self._snapshot_locked()

    def clear_session(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo video — hãy bấm Dừng trước.")
            self._reset_state()
            return self._snapshot_locked()

    def trash_completed_sources(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo video — hãy đợi xong hoặc bấm Dừng trước.")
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
            escaped = ",".join("'" + t.replace("'", "''") + "'" for t in targets)
            ps = (
                "Add-Type -AssemblyName Microsoft.VisualBasic; "
                f"$files = @({escaped}); "
                "foreach ($f in $files) { if (Test-Path -LiteralPath $f) { "
                "[Microsoft.VisualBasic.FileIO.FileSystem]::DeleteFile($f, 'OnlyErrorDialogs', 'SendToRecycleBin') } }"
            )
            try:
                cf = getattr(subprocess, "CREATE_NO_WINDOW", 0)
                subprocess.run(["powershell", "-NoProfile", "-Command", ps], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=cf, timeout=30, check=False)
            except Exception:
                pass
            for t in targets:
                if not os.path.exists(t):
                    trashed += 1
                else:
                    failed += 1
        elif targets:
            trash_dir = Path.home() / ".Trash"
            trash_dir.mkdir(parents=True, exist_ok=True)
            for t in targets:
                try:
                    src = Path(t)
                    dst = trash_dir / src.name
                    if dst.exists():
                        idx = 1
                        while (trash_dir / f"{src.stem}_{idx}{src.suffix}").exists():
                            idx += 1
                        dst = trash_dir / f"{src.stem}_{idx}{src.suffix}"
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
            "chat_title": self._chat_title,
            "running": self._running,
            "paused": self._paused,
            "pause_reason": self._pause_reason,
            "done": self._done,
            "cancelled": self._cancelled,
            "output_dir": self._output_dir,
            "delay_sec": self._delay_sec,
            "timeout_sec": self._timeout_sec,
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
