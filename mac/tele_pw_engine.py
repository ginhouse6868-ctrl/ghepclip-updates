#!/usr/bin/env python3
"""
Native Playwright Telegram Web K (https://web.telegram.org/k/) 8-Step Grok Video Engine for GhepClip.
Zero Chrome Extension required, zero profile mismatch, zero chat kick-out, supports TRUE headless background mode!

Uses the user's already-installed Google Chrome (or Edge on Windows) via Playwright `channel="chrome"`
with a dedicated persistent profile (~/.ghepclip_tele_pw_profile) — scan Telegram QR once and remember forever.
"""

from __future__ import annotations

import base64
import hashlib
import json
import mimetypes
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

_APP_DIR = Path(__file__).resolve().parent
_VENDOR_DIR = _APP_DIR / "vendor"
if _VENDOR_DIR.is_dir() and str(_VENDOR_DIR) not in sys.path:
    sys.path.insert(0, str(_VENDOR_DIR))

TELEGRAM_WEB_K_URL = "https://web.telegram.org/k/"
MAX_CAPTION_CHARS = 1020

def _file_sha1(path: Path) -> str:
    try:
        h = hashlib.sha1()
        with path.open("rb") as f:
            while True:
                chunk = f.read(131072)
                if not chunk:
                    break
                h.update(chunk)
        return h.hexdigest()
    except Exception:
        return ""


def _load_clip_sources_map(out_dir: Path) -> Dict[str, str]:
    reg = out_dir / ".ghepclip_sources.json"
    try:
        if reg.is_file():
            d = json.loads(reg.read_text(encoding="utf-8"))
            if isinstance(d, dict):
                return {str(k): str(v) for k, v in d.items()}
    except Exception:
        pass
    return {}


def _record_clip_source_sha1(saved_video: Path, image_path: str) -> None:
    try:
        img_hash = _file_sha1(Path(image_path))
        if not img_hash:
            return
        reg = saved_video.parent / ".ghepclip_sources.json"
        data = _load_clip_sources_map(saved_video.parent)
        data[saved_video.name] = img_hash
        reg.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass
# v9.44: progressive auto cool-down (seconds) when Bot lags -> 4 consecutive failed clips
AUTO_COOLDOWN_SCHEDULE = [120, 180, 300, 300, 600, 600, 900, 900]
DEFAULT_PROFILE_DIR = Path.home() / ".ghepclip_tele_pw_profile"
DEFAULT_META_FILE = Path.home() / ".ghepclip_tele_pw_meta.json"
DEFAULT_QUEUE_FILE = Path.home() / ".ghepclip_tele_pw_queue.json"
DEFAULT_BOT_TITLE = "Grok Unlimited 4"
DEFAULT_BOT_HASH_FALLBACK = "#@GrokKian4_bot"
MIN_FREE_DISK_MB = 500


def _free_disk_mb(path_str: str) -> float:
    """Return free disk space in MiB for the volume containing path_str (or -1 on error)."""
    try:
        p = Path(path_str or str(Path.home())).expanduser()
        while not p.exists() and p != p.parent:
            p = p.parent
        usage = shutil.disk_usage(str(p))
        return usage.free / (1024.0 * 1024.0)
    except Exception:
        return -1.0


def clean_tele_profile_caches(profile_dir: Path, min_total_mb: float = 800.0) -> float:
    """
    Safely remove ONLY Chrome/Telegram Web K media & shader caches inside profile_dir
    when cache bloat exceeds min_total_mb (800 MB — leaves normal everyday profile 100%
    untouched just like ToolGrokTele_Mac while preventing multi-GB overnight disk fills,
    and NEVER touching login session in Local Storage / IndexedDB / Cookies).
    Also auto-heals half-cleaned Service Worker folders (Database without CacheStorage).
    NEVER runs if SingletonLock exists (Chrome still running). Returns reclaimed MiB.
    """
    if not profile_dir.is_dir():
        return 0.0
    if (profile_dir / "SingletonLock").exists() or (profile_dir / "lockfile").exists():
        return 0.0
    sw_dir = profile_dir / "Default" / "Service Worker"
    if (sw_dir / "Database").is_dir() and not (sw_dir / "CacheStorage").is_dir():
        try:
            shutil.rmtree(sw_dir, ignore_errors=True)
        except Exception:
            pass
    rel_cache_dirs = (
        Path("Default") / "Service Worker",
        Path("Default") / "Code Cache",
        Path("Default") / "Cache",
        Path("Default") / "GPUCache",
        Path("Default") / "DawnWebGPUCache",
        Path("Default") / "DawnGraphiteCache",
        Path("GrShaderCache"),
        Path("ShaderCache"),
    )
    total_bytes = 0
    existing_dirs: List[Path] = []
    for rel in rel_cache_dirs:
        target = profile_dir / rel
        if not target.is_dir():
            continue
        existing_dirs.append(target)
        try:
            for root, _dirs, files in os.walk(target):
                for fn in files:
                    try:
                        total_bytes += os.path.getsize(os.path.join(root, fn))
                    except OSError:
                        pass
        except Exception:
            pass
    total_mb = total_bytes / (1024.0 * 1024.0)
    if total_mb < float(min_total_mb):
        return 0.0
    for target in existing_dirs:
        try:
            shutil.rmtree(target, ignore_errors=True)
        except Exception:
            pass
    return round(total_mb, 1)

HARD_RESTART_EVERY_CLIPS = 25  # preventive full Chrome restart + media cache wipe

_PROGRESS_PCT_RE = re.compile(r"(\d{1,3})\s*%")

try:
    import playwright  # noqa: F401
    from playwright.sync_api import sync_playwright

    PLAYWRIGHT_AVAILABLE = True
    _PLAYWRIGHT_ERR = ""
except Exception as _pw_exc:
    PLAYWRIGHT_AVAILABLE = False
    _PLAYWRIGHT_ERR = str(_pw_exc)
    sync_playwright = None  # type: ignore


def _desktop_user_agent() -> str:
    if sys.platform == "darwin":
        return (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
        )
    if sys.platform.startswith("linux"):
        return (
            "Mozilla/5.0 (X11; Linux x86_64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
        )
    return (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
    )


def classify_bot_text(text: str, button_texts: Sequence[str] = ()) -> Tuple[str, str]:
    """Classify an incoming bot message from Grok Unlimited Studio / Easy Grok Studio / clones."""
    raw = str(text or "").strip()
    low = raw.lower()
    btn_lows = [str(b or "").strip().lower() for b in (button_texts or []) if str(b or "").strip()]
    joined_btns = " | ".join(btn_lows)

    # 1. Settings confirmation panel
    has_confirm_btn = any(
        (
            ("tạo video" in b and ("từ" in b or "ảnh" in b or "prompt" in b or "nguyên liệu" in b or "last frame" in b))
            or "chuyển cảnh" in b
            or "ghép nguyên liệu" in b
        )
        for b in btn_lows
    )
    has_ratio_or_quality = any(k in joined_btns for k in ("9:16", "16:9", "720p", "1080p"))
    if (
        "hãy chọn thông số" in low
        or "chọn kiểu ghép 2 ảnh" in low
        or "hãy bấm nút bên dưới để bắt đầu" in low
        or "xác nhận tạo" in low
        or (has_confirm_btn and has_ratio_or_quality)
        or (bool(re.search(r"đã nhận\s+\d+\s+(?:bức\s+)?ảnh", low)) and ("kèm kịch bản" in low or has_ratio_or_quality))
    ):
        return ("settings_menu", "")

    # 1b. Bot asks for text prompt separately
    if (
        not has_ratio_or_quality
        and any(k in low for k in ("nhập kịch bản", "gửi kịch bản", "nhắn kịch bản", "nhập prompt", "gửi prompt"))
        and "chế độ tạo video" not in low
        and "hướng dẫn tạo video" not in low
        and "bảng điều khiển" not in low
    ):
        return ("need_prompt", "")

    # 2. Mode picker menu
    if "chế độ tạo video" in low or any("tạo video (1 ảnh)" in b for b in btn_lows):
        return ("mode_menu", "")

    # 3. Completion
    if (
        "nhiệm vụ đã hoàn thành" in low
        or "hoàn thành ·" in low
        or "hoàn thành -" in low
        or "tạo video thành công" in low
        or ("✅" in raw and ("hoàn thành" in low or "nối dài video" in joined_btns or low.startswith("✅ xong") or "xong!" in low))
    ):
        if "bạn đã hoàn thành 01 lượt" in low and "nhập mã" in low:
            return ("quota_exhausted", raw[:140])
        return ("completed", "")

    # 4. Waiting / progress ack (MUST check BEFORE failed because waiting ack mentions '/cancel' & 'báo lỗi')
    if (
        "đã nhận yêu cầu" in low
        or "đang chờ luồng xử lý" in low
        or "đang xếp hàng" in low
        or "nếu quá trình tạo video báo lỗi" in low
    ):
        return ("waiting_ack", "")

    if "đang tạo video" in low or "đang xử lý" in low:
        m = _PROGRESS_PCT_RE.search(raw)
        pct = f"{m.group(1)}%" if m else ""
        return ("progress", pct)

    # 5. Quota exhausted
    if any(
        k in low
        for k in (
            "hết lượt",
            "hết hạn",
            "vui lòng gia hạn",
            "nhập mã kích hoạt",
            "giftcode để tiếp tục",
            "không đủ lượt",
            "không đủ credit",
            "nâng cấp gói",
            "mua gói",
            "bạn còn 0 video",
            "bấm /muagoi",
            "còn 0 lượt",
        )
    ):
        return ("quota_exhausted", raw.splitlines()[0][:120])

    # 5b. Rate-limit / busy
    if any(
        k in low
        for k in (
            "quá nhanh",
            "thao tác quá nhanh",
            "hệ thống đang quá tải",
            "server đang quá tải",
            "quá tải",
            "too many requests",
            "flood",
            "please wait",
            "try again later",
            "vui lòng thử lại sau",
            "đang có nhiệm vụ đang chạy",
            "vui lòng chờ nhiệm vụ hiện tại",
        )
    ):
        return ("rate_limit", raw.splitlines()[0][:120])

    # 6. Genuine failure / rejection
    if "❌" in raw or any(
        k in low
        for k in (
            "tạo video thất bại",
            "nhiệm vụ thất bại",
            "quá trình tạo bị lỗi",
            "không thể tạo video",
            "vi phạm chính sách",
            "bị từ chối",
            "content policy",
            "đã xảy ra lỗi",
            "lỗi hệ thống",
        )
    ):
        if "bảng điều khiển" in low or "chọn nhân vật" in low:
            return ("info", "")
        return ("failed", raw.splitlines()[0][:120])

    return ("info", "")


def match_setting_button(button_texts: Sequence[str], target: str) -> Tuple[int, bool]:
    """Find inline button index matching desired setting (`9:16`, `16:9`, `10s`, `1080p`, `720p`)."""
    t = str(target or "").strip().lower()
    if not t:
        return (-1, False)
    is_dur = bool(re.fullmatch(r"\d+s", t))
    dur_re = re.compile(rf"(?<!\d){re.escape(t)}(?!\w)", re.IGNORECASE) if is_dur else None

    for idx, raw in enumerate(button_texts or []):
        s = str(raw or "").strip()
        low = s.lower()
        matched = bool(dur_re.search(low)) if dur_re is not None else (t in low)
        if matched:
            already_checked = ("✓" in s) or ("✔" in s) or ("✅" in s)
            return (idx, already_checked)
    return (-1, False)


def find_confirm_create_button(button_texts: Sequence[str], quality: str = "1080p") -> int:
    """Find the final trigger button ('🎬 Tạo Video (từ 1 ảnh + prompt)' OR NS BOT 'Tạo video 720p/1080p Full HD/2K')."""
    lows = [str(raw or "").strip().lower() for raw in (button_texts or [])]
    # NS BOT confirm buttons ('Tạo video 720p' / 'Tạo video 1080p Full HD' / 'Tạo video 2K')
    if any(("tạo video 720p" in b or "tạo video 1080p" in b or "tạo video 2k" in b) for b in lows):
        return find_nsbot_confirm_quality_button(button_texts, quality)
    for idx, low in enumerate(lows):
        if "tạo video" in low and any(k in low for k in ("từ", "prompt", "ảnh", "nguyên liệu", "last frame")):
            if "nhiều ảnh" not in low:
                return idx
    for idx, low in enumerate(lows):
        if any(k in low for k in ("bắt đầu tạo", "tạo ngay", "xác nhận tạo", "🎬 tạo video")):
            if "nhiều ảnh" not in low:
                return idx
    return -1


# --- NS BOT (|2| BOT Tạo Ảnh & Video — GROK + OMNI 1.2 / VEO 3) button matchers ---
BOT_PROFILES = {
    "grok_studio": {
        "label": "Bot 1 • Tài khoản 1 (@GrokKian4_bot)",
        "chat_keywords": ("grok unlimited 4", "grok unlimited studio 4", "grokkian4_bot"),
        "default_hash": "#@GrokKian4_bot",
    },
    # v9.46: Bot 2 = any other Telegram bot that works EXACTLY like Bot 1 (same buttons/flow),
    # configured by the user via its @username (chat keywords are resolved dynamically).
    "grok_custom": {
        "label": "Bot 2 • Tài khoản 2",
        "chat_keywords": (),
        "default_hash": "",
    },
}


def parse_bot_username(value: str) -> str:
    """Accept '@TenBot_bot', 'TenBot_bot', 'https://t.me/TenBot_bot', 'web.telegram.org/k/#@TenBot_bot'."""
    s = str(value or "").strip().rstrip("/")
    m = re.search(r"([A-Za-z][A-Za-z0-9_]{3,})$", s)
    return m.group(1) if m else ""


def find_nsbot_tool_button(button_texts: Sequence[str], bot_profile: str) -> int:
    lows = [str(b or "").strip().lower() for b in (button_texts or [])]
    if bot_profile == "nsbot_omni":
        for idx, b in enumerate(lows):
            if "omni" in b or "veo 3" in b or "veo3" in b:
                return idx
    else:
        for idx, b in enumerate(lows):
            if "grok" in b and ("tạo video" in b or "video" in b) and "omni" not in b:
                return idx
    return -1


def find_nsbot_grok_type_button(button_texts: Sequence[str]) -> int:
    lows = [str(b or "").strip().lower() for b in (button_texts or [])]
    for idx, b in enumerate(lows):
        if "ảnh" in b and "video" in b and "chữ" not in b and "nhiều" not in b:
            return idx
    for idx, b in enumerate(lows):
        if re.search(r"\b2\.\s*ảnh", b):
            return idx
    return -1


def find_nsbot_omni_type_duration_button(button_texts: Sequence[str], duration: str) -> int:
    """Match Row 2 of NS BOT OMNI grid: '4. Ảnh 10s' | '5. Ảnh 15s' | '6. Ảnh 30s'."""
    lows = [str(b or "").strip().lower() for b in (button_texts or [])]
    m_num = re.search(r"(\d+)", str(duration or "10"))
    sec = int(m_num.group(1)) if m_num else 10
    if sec >= 25:
        target_sec, target_num = "30", "6."
    elif sec >= 13:
        target_sec, target_num = "15", "5."
    else:
        target_sec, target_num = "10", "4."
    for idx, b in enumerate(lows):
        if "ảnh" in b and "nhiều" not in b and target_sec in b:
            return idx
    for idx, b in enumerate(lows):
        if target_num in b and "ảnh" in b:
            return idx
    for idx, b in enumerate(lows):
        if "4." in b and "ảnh" in b:
            return idx
    return -1


def find_nsbot_single_mode_button(button_texts: Sequence[str]) -> int:
    lows = [str(b or "").strip().lower() for b in (button_texts or [])]
    for idx, b in enumerate(lows):
        if "chế độ đơn" in b:
            return idx
    for idx, b in enumerate(lows):
        if "1 ảnh 1 video" in b or "tạo 1 video lẻ" in b:
            return idx
    return -1


def find_nsbot_duration_button(button_texts: Sequence[str], duration: str) -> int:
    lows = [str(b or "").strip().lower() for b in (button_texts or [])]
    m_num = re.search(r"(\d+)", str(duration or "10"))
    num = m_num.group(1) if m_num else "10"
    pat = re.compile(rf"(?<!\d){re.escape(num)}\s*(?:giây|s)(?!\w)", re.IGNORECASE)
    for idx, b in enumerate(lows):
        if pat.search(b):
            return idx
    return -1


def find_nsbot_paste_prompt_button(button_texts: Sequence[str]) -> int:
    lows = [str(b or "").strip().lower() for b in (button_texts or [])]
    for idx, b in enumerate(lows):
        if "dán prompt" in b:
            return idx
    return -1


def find_nsbot_confirm_quality_button(button_texts: Sequence[str], quality: str) -> int:
    lows = [str(b or "").strip().lower() for b in (button_texts or [])]
    q = str(quality or "1080p").strip().lower()
    if "2k" in q:
        targets = ("tạo video 2k", "2k")
    elif "720" in q:
        targets = ("tạo video 720p", "720p")
    else:
        targets = ("tạo video 1080p", "1080p")
    for tok in targets:
        for idx, b in enumerate(lows):
            if "tạo video" in b and tok in b:
                return idx
    for idx, b in enumerate(lows):
        if "tạo video" in b and "huỷ" not in b and "sửa" not in b:
            return idx
    return -1


# =============================================================================
# JS HELPERS INJECTED INTO TELEGRAM WEB K PAGE (ACTIVE-CHAT SCOPED, ATOMIC)
# =============================================================================
_JS_ACTIVE_CHAT_FN = r"""
  const isVis = el => {
    if (!el || !el.isConnected) return false;
    const r = el.getBoundingClientRect();
    const s = getComputedStyle(el);
    if (r.width <= 0 || r.height <= 0 || s.display === 'none' || s.visibility === 'hidden') return false;
    return typeof el.checkVisibility === 'function'
      ? el.checkVisibility({ opacityProperty: true, visibilityProperty: true })
      : true;
  };
  const getActiveChat = () => {
    const cands = Array.from(
      document.querySelectorAll('#column-center .chat.active, .chats-container .chat.active, #column-center .chat')
    );
    for (const c of cands) {
      const r = c.getBoundingClientRect();
      const s = getComputedStyle(c);
      if (r.width > 120 && r.height > 120 && s.display !== 'none' && s.visibility !== 'hidden') {
        if (typeof c.checkVisibility !== 'function' || c.checkVisibility({ opacityProperty: true, visibilityProperty: true })) {
          return c;
        }
      }
    }
    return document.querySelector('#column-center') || document;
  };
"""

_JS_SNAPSHOT_MESSAGES = (
    "() => {\n"
    + _JS_ACTIVE_CHAT_FN
    + r"""
  const root = getActiveChat();
  const bubbles = Array.from(root.querySelectorAll('.bubble[data-mid]'));
  const out = [];
  for (const b of bubbles) {
    const mid = parseInt(b.getAttribute('data-mid') || '0', 10);
    if (!mid) continue;
    const isIn = b.classList.contains('is-in');
    const isOut = b.classList.contains('is-out');
    const readNodeText = (node) => {
      const clone = node.cloneNode(true);
      clone.querySelectorAll('.time, .reactions-container').forEach(el => el.remove());
      clone.querySelectorAll('img[alt]').forEach(img => {
        img.replaceWith(document.createTextNode(img.getAttribute('alt') || ''));
      });
      return (clone.innerText || clone.textContent || '').replace(/\s+/g, ' ').trim();
    };
    const msgEl = b.querySelector('.message');
    const text = msgEl ? readNodeText(msgEl) : '';
    const btns = Array.from(b.querySelectorAll('.reply-markup-button')).map(btn => readNodeText(btn));
    const hasVideo = Boolean(
      b.querySelector('video, .video-time, .video-play, .media-video, .attachment .btn-circle.video-play')
    );
    out.push({ mid, isIn, isOut, text, btns, hasVideo });
  }
  out.sort((a, b) => a.mid - b.mid);
  return out;
}
"""
)

_JS_GET_PAGE_STATE = (
    "() => {\n"
    + _JS_ACTIVE_CHAT_FN
    + r"""
  const url = window.location.href || '';
  const authEl = document.querySelector('#auth-pages .qr-canvas, #auth-pages .auth-image, .page-signQR, .page-sign');
  const authVisible = isVis(authEl);
  const loggedIn = !authVisible && Boolean(
    Array.from(document.querySelectorAll('#column-left, .chatlist, .chat-input, #column-center, .input-message-input')).some(isVis)
  );

  const root = getActiveChat();
  let peerTitle = '';
  const pt = root.querySelector('.chat-info .peer-title, .top .chat-info .peer-title')
    || document.querySelector('#column-center .chat-info .peer-title');
  if (pt && isVis(pt)) peerTitle = (pt.innerText || pt.textContent || '').trim();

  const inp = Array.from(root.querySelectorAll('.chat-input .input-message-input')).find(isVis) || null;
  const hasChatInput = Boolean(inp);
  const attachBtn = Array.from(root.querySelectorAll('.chat-input .attach-file, .chat-input .btn-menu-toggle.attach-file')).find(isVis) || null;
  const hasAttachBtn = Boolean(attachBtn);
  const bubbleCount = root.querySelectorAll('.bubble[data-mid]').length;

  let isSyncing = false;
  const statusEls = document.querySelectorAll(
    '#column-left .sidebar-header .connection-status, .connection-status, #column-left .header-title, #column-center .chat-info .info'
  );
  for (const el of statusEls) {
    if (!isVis(el)) continue;
    const t = (el.innerText || el.textContent || '').toLowerCase();
    if (/(?:connecting|updating|waiting for network|đang kết nối|đang cập nhật)/.test(t)) {
      isSyncing = true;
      break;
    }
  }
  return { url, authVisible, loggedIn, peerTitle, hasChatInput, hasAttachBtn, bubbleCount, isSyncing };
}
"""
)


_JS_CLICK_BLUE_MENU_BTN = """() => {
  const root = document.querySelector('#column-center .chat-input-container, #column-center .chat-input') || document;
  const direct = root.querySelector(
    'button.commands-button, button.bot-menu-open, button.btn-menu-toggle.bot-commands, ' +
    'button[aria-label*="Menu" i], button[title*="Menu" i], .btn-icon.commands-button'
  );
  const pick = (el) => {
    if (!el || el.offsetParent === null) return false;
    const r = el.getBoundingClientRect();
    if (r.width < 16 || r.height < 16) return false;
    el.click();
    return true;
  };
  if (pick(direct)) return true;
  // Fallback: locate the circular blue 3-line menu button immediately to the left of the paperclip (.attach-file)
  const attach = root.querySelector('.attach-file, button.attach-file, .btn-icon.tgico-attach');
  if (attach) {
    const ar = attach.getBoundingClientRect();
    const btns = Array.from(root.querySelectorAll('button, .btn-icon')).filter(b => b.offsetParent !== null);
    for (const b of btns) {
      const br = b.getBoundingClientRect();
      if (br.width >= 24 && br.width <= 56 && br.right <= ar.left + 8 && Math.abs(br.top - ar.top) < 24) {
        b.click();
        return true;
      }
    }
  }
  return false;
}"""

_JS_CLICK_MENU_CANCEL_ITEM = """() => {
  const items = Array.from(document.querySelectorAll(
    '.autocomplete-peer-helper-list-element, .bot-commands-list .row, .bot-commands-list button, ' +
    '.btn-menu .btn-menu-item, .chat-input-wrapper .row, [class*="command"]'
  )).filter(el => el.offsetParent !== null);
  for (const el of items) {
    const txt = (el.innerText || el.textContent || '').trim().toLowerCase();
    if (txt.startsWith('/cancel') || txt.includes('/cancel\\n') || txt.includes('hủy tác vụ đang kẹt')) {
      el.click();
      return true;
    }
  }
  return false;
}"""

_JS_OPEN_CHAT_FROM_LIST = r"""
(preferredTitle) => {
  const pref = String(preferredTitle || '').trim().toLowerCase();
  const rows = Array.from(
    document.querySelectorAll('#column-left .chatlist .chatlist-chat, .chatlist a.row, .chatlist .row')
  );
  const readTitle = row => {
    const t = row.querySelector('.peer-title, .user-title, .dialog-title');
    const raw = (t ? (t.innerText || t.textContent) : (row.innerText || row.textContent)) || '';
    return raw.split('\n')[0].replace(/\s+/g, ' ').trim();
  };
  let best = null;
  if (pref) {
    best = rows.find(r => {
      const title = readTitle(r).toLowerCase();
      return title === pref || title.includes(pref) || pref.includes(title);
    });
  }
  // Only match the explicit requested chat keyword — otherwise navigate directly by #@username URL!
  if (!best) return '';
  document.querySelectorAll('[data-grok-open-chat="1"]').forEach(el => el.removeAttribute('data-grok-open-chat'));
  best.setAttribute('data-grok-open-chat', '1');
  best.scrollIntoView({ block: 'center' });
  const r = best.getBoundingClientRect();
  const opts = { bubbles: true, cancelable: true, view: window, button: 0, buttons: 1, clientX: r.left + r.width / 2, clientY: r.top + r.height / 2 };
  try { best.dispatchEvent(new PointerEvent('pointerdown', opts)); } catch (e) {}
  try { best.dispatchEvent(new MouseEvent('mousedown', opts)); } catch (e) {}
  try { best.dispatchEvent(new MouseEvent('mouseup', opts)); } catch (e) {}
  try { best.click(); } catch (e) {}
  return readTitle(best);
}
"""

_JS_CLICK_REPLY_KEYBOARD_BTN = (
    "(targetSub) => {\n"
    + _JS_ACTIVE_CHAT_FN
    + r"""
  const root = getActiveChat();
  const lowTarget = (targetSub || '').toLowerCase();
  const btns = Array.from(root.querySelectorAll('.reply-keyboard button, .reply-keyboard .reply-markup-button, .chat-input-container .reply-markup-button'));
  for (const btn of btns) {
    if (!isVis(btn)) continue;
    const t = (btn.innerText || btn.textContent || '').replace(/\s+/g, ' ').trim().toLowerCase();
    if (t.includes(lowTarget)) {
      btn.scrollIntoView({ block: 'center' });
      btn.click();
      return true;
    }
  }
  return false;
}
"""
)

_JS_CLICK_BUBBLE_INLINE_BTN = (
    "([mid, btnIndex]) => {\n"
    + _JS_ACTIVE_CHAT_FN
    + r"""
  const root = getActiveChat();
  const b = root.querySelector(`.bubble[data-mid="${mid}"]`) || document.querySelector(`.bubble[data-mid="${mid}"]`);
  if (!b) return false;
  const btns = Array.from(b.querySelectorAll('.reply-markup-button'));
  if (btnIndex < 0 || btnIndex >= btns.length) return false;
  btns[btnIndex].scrollIntoView({ block: 'center' });
  btns[btnIndex].click();
  return true;
}
"""
)

_JS_MARK_BUBBLE_INLINE_BTN = (
    "([mid, btnIndex]) => {\n"
    + _JS_ACTIVE_CHAT_FN
    + r"""
  document.querySelectorAll('[data-grok-inline-btn="1"]').forEach(el => el.removeAttribute('data-grok-inline-btn'));
  const root = getActiveChat();
  const b = root.querySelector(`.bubble[data-mid="${mid}"]`) || document.querySelector(`.bubble[data-mid="${mid}"]`);
  if (!b) return false;
  const btns = Array.from(b.querySelectorAll('.reply-markup-button'));
  if (btnIndex < 0 || btnIndex >= btns.length) return false;
  const target = btns[btnIndex];
  target.setAttribute('data-grok-inline-btn', '1');
  target.scrollIntoView({ block: 'center', inline: 'nearest' });
  return true;
}
"""
)

_JS_SCROLL_CHAT_BOTTOM = (
    "() => {\n"
    + _JS_ACTIVE_CHAT_FN
    + r"""
  const root = getActiveChat();
  const goDown = root.querySelector('.bubbles-go-down, .btn-circle.bubbles-go-down');
  if (goDown && isVis(goDown)) {
    goDown.click();
    return true;
  }
  const scroller = root.querySelector('.bubbles .scrollable, .bubbles-inner, #bubbles');
  if (scroller) {
    scroller.scrollTop = scroller.scrollHeight;
  }
  return false;
}
"""
)

_JS_FIND_MEDIA_VIEWER_DOWNLOAD = r"""
() => {
  const viewer = document.querySelector('.media-viewer-whole');
  if (!viewer) return false;
  viewer.querySelectorAll('[data-grok-dl-btn="1"]').forEach(el => el.removeAttribute('data-grok-dl-btn'));
  const btns = Array.from(viewer.querySelectorAll('.media-viewer-buttons button, .media-viewer-topbar button, .media-viewer-buttons a, .media-viewer-topbar a'));
  for (const b of btns) {
    const r = b.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) continue;
    const cls = (b.className || '').toLowerCase();
    const title = ((b.getAttribute('title') || '') + ' ' + (b.getAttribute('aria-label') || '') + ' ' + (b.getAttribute('data-i18n') || '')).toLowerCase();
    const inner = (b.innerHTML || '').toLowerCase();
    if (
      b.hasAttribute('download') ||
      cls.includes('download') ||
      title.includes('download') ||
      title.includes('save') ||
      title.includes('tải') ||
      title.includes('lưu') ||
      inner.includes('download') ||
      b.querySelector('.tgico-download, .icon-download, [class*="download"]')
    ) {
      b.setAttribute('data-grok-dl-btn', '1');
      return true;
    }
  }
  return false;
}
"""

_JS_PREPARE_VIDEO_TARGET = (
    "(mid) => {\n"
    + _JS_ACTIVE_CHAT_FN
    + r"""
  const root = getActiveChat();
  const bubble = root.querySelector(`.bubble[data-mid="${mid}"]`) || document.querySelector(`.bubble[data-mid="${mid}"]`);
  if (!bubble) return { ok: false, reason: 'bubble_not_found' };

  const cands = [
    bubble.querySelector('.media-container'),
    bubble.querySelector('.attachment'),
    bubble.querySelector('video'),
    bubble.querySelector('.media-video'),
    bubble.querySelector('.document-container'),
    bubble.querySelector('.video-play'),
    bubble
  ].filter(Boolean);

  let target = bubble;
  for (const el of cands) {
    const r = el.getBoundingClientRect();
    if (r.width >= 24 && r.height >= 24) {
      target = el;
      break;
    }
  }

  try {
    target.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
  } catch (e) {
    try { target.scrollIntoView({ block: 'center' }); } catch (e2) {}
  }

  const r = target.getBoundingClientRect();
  if (r.width <= 0 || r.height <= 0) {
    return { ok: false, reason: 'zero_rect' };
  }

  // Clamp click point strictly inside safe unobscured chat viewport (below sticky topbar, above chat-input)
  let minY = 76;
  let maxY = window.innerHeight - 96;
  let minX = 16;
  let maxX = window.innerWidth - 16;
  const topbar = root.querySelector('.chat-info-container, .sidebar-header, .topbar');
  if (topbar) {
    const tr = topbar.getBoundingClientRect();
    if (tr.bottom > minY && tr.bottom < window.innerHeight * 0.4) minY = tr.bottom + 14;
  }
  const chatInput = root.querySelector('.chat-input');
  if (chatInput) {
    const ir = chatInput.getBoundingClientRect();
    if (ir.top < maxY && ir.top > window.innerHeight * 0.4) maxY = ir.top - 14;
  }
  const colCenter = document.querySelector('#column-center');
  if (colCenter) {
    const cr = colCenter.getBoundingClientRect();
    if (cr.width > 120) {
      minX = Math.max(minX, cr.left + 14);
      maxX = Math.min(maxX, cr.right - 14);
    }
  }

  const visTop = Math.max(r.top + 8, minY);
  const visBot = Math.min(r.bottom - 8, maxY);
  const visLeft = Math.max(r.left + 8, minX);
  const visRight = Math.min(r.right - 8, maxX);

  const cx = visRight > visLeft ? (visLeft + visRight) / 2 : (r.left + r.width / 2);
  const cy = visBot > visTop ? (visTop + visBot) / 2 : (r.top + r.height / 2);

  document.querySelectorAll('[data-grok-vid-target="1"]').forEach(el => el.removeAttribute('data-grok-vid-target'));
  target.setAttribute('data-grok-vid-target', '1');

  const vidEl = bubble.querySelector('video');
  const videoSrc = vidEl ? (vidEl.currentSrc || vidEl.src || '') : '';
  return { ok: true, cx: Math.round(cx), cy: Math.round(cy), videoSrc };
}
"""
)

_JS_DISPATCH_CONTEXTMENU = r"""
([cx, cy]) => {
  const el = document.querySelector('[data-grok-vid-target="1"]') || document.elementFromPoint(cx, cy);
  if (!el) return false;
  const ev = new MouseEvent('contextmenu', {
    bubbles: true,
    cancelable: true,
    view: window,
    button: 2,
    buttons: 2,
    clientX: cx,
    clientY: cy
  });
  el.dispatchEvent(ev);
  return true;
}
"""

_JS_FIND_CONTEXT_DOWNLOAD = r"""
() => {
  document.querySelectorAll('[data-grok-ctx-dl="1"]').forEach(el => el.removeAttribute('data-grok-ctx-dl'));
  const menus = Array.from(document.querySelectorAll('.btn-menu.contextmenu, .btn-menu.active, .btn-menu'));
  let fallbackBtn = null;
  for (const m of menus) {
    const mr = m.getBoundingClientRect();
    const ms = getComputedStyle(m);
    if (mr.width <= 0 || mr.height <= 0 || ms.display === 'none' || ms.visibility === 'hidden') continue;
    const items = Array.from(m.querySelectorAll('.btn-menu-item, button, a'));
    for (const it of items) {
      const r = it.getBoundingClientRect();
      if (r.width <= 0 || r.height <= 0) continue;
      const txt = (it.innerText || it.textContent || '').replace(/\s+/g, ' ').trim().toLowerCase();
      const cls = (it.className || '').toLowerCase();
      const inner = (it.innerHTML || '').toLowerCase();
      const hasDlIcon = Boolean(it.querySelector('.tgico-download, .icon-download, [class*="download"]')) || cls.includes('download') || inner.includes('download');
      const isDlText = txt === 'download' || txt.startsWith('download') || txt.includes('tải xuống') || txt.includes('tải về') || txt.includes('tải video') || txt === 'tải' || txt.includes('save video') || txt.includes('save as');
      if (hasDlIcon || isDlText) {
        it.setAttribute('data-grok-ctx-dl', '1');
        return true;
      }
      if (!fallbackBtn && (txt.includes('download') || (txt.includes('tải') && !txt.includes('tải lại')))) {
        fallbackBtn = it;
      }
    }
  }
  if (fallbackBtn) {
    fallbackBtn.setAttribute('data-grok-ctx-dl', '1');
    return true;
  }
  return false;
}
"""

_JS_EXTRACT_VIDEO_SRC = r"""
(mid) => {
  const viewerVid = document.querySelector('.media-viewer-whole video');
  if (viewerVid) {
    const s = viewerVid.currentSrc || viewerVid.src || '';
    if (s && (s.startsWith('blob:') || s.includes('stream/') || s.startsWith('http'))) return s;
  }
  const b = document.querySelector(`.bubble[data-mid="${mid}"]`);
  if (b) {
    const v = b.querySelector('video');
    if (v) {
      const s = v.currentSrc || v.src || '';
      if (s && (s.startsWith('blob:') || s.includes('stream/') || s.startsWith('http'))) return s;
    }
  }
  return '';
}
"""

_JS_TRIGGER_DIRECT_DOWNLOAD = r"""
([src, fname]) => {
  if (!src) return false;
  const a = document.createElement('a');
  a.href = src;
  a.download = fname || 'grok_video.mp4';
  a.style.display = 'none';
  document.body.appendChild(a);
  a.click();
  setTimeout(() => { try { a.remove(); } catch (e) {} }, 1500);
  return true;
}
"""

_JS_CLOSE_MEDIA_VIEWER = r"""
() => {
  const viewer = document.querySelector('.media-viewer-whole');
  if (!viewer) return true;
  const closeBtn = viewer.querySelector('.media-viewer-close, button[title*="Close" i], button[aria-label*="Close" i]');
  if (closeBtn) {
    try { closeBtn.click(); } catch (e) {}
  }
  return false;
}
"""


@dataclass
class TelePwItem:
    task_id: str
    index: int
    image_path: str
    image_name: str
    prompt: str
    output_name: str
    output_path: str
    batch_no: int = 0
    status: str = "pending"  # pending | running | done | skipped | error
    message: str = "Đang chờ..."
    started_at: float = 0.0
    elapsed_sec: float = 0.0
    size_mb: float = 0.0
    retries: int = 0
    pending_video_mid: int = 0  # Bot already rendered this video but download failed -> re-download later (0 Grok quota)
    duration: str = ""  # Optional per-item duration override (e.g. '8s', '15s'); empty -> global self._duration
    quality: str = ""   # Optional per-item quality override (e.g. '720p', '1080p'); empty -> global self._quality


class TelegramPlaywrightQueue:
    """
    Thread-safe Playwright Telegram Web K worker + batch queue tailored for GhepClip.
    Owns its own dedicated persistent Chrome context on a single worker thread (Playwright sync API rule).
    """

    def __init__(
        self,
        profile_dir: Optional[Path] = None,
        meta_file: Optional[Path] = None,
        notify_fn: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self._notify_fn = notify_fn
        self._base_profile_dir = Path(profile_dir or DEFAULT_PROFILE_DIR)
        self._profile_dir = self._base_profile_dir
        self._launched_profile_dir: Optional[Path] = None
        self._meta_file = Path(meta_file or DEFAULT_META_FILE)
        self._queue_file = DEFAULT_QUEUE_FILE if meta_file is None else (Path(meta_file).parent / ".ghepclip_tele_pw_queue.json")

        self._cmd_queue: "queue.Queue[Tuple[str, Any]]" = queue.Queue()
        self._shutdown_flag = False
        self._stop_flag = False
        self._skip_flag = False

        # Playwright objects (ONLY touched by self._thread!)
        self._pw: Any = None
        self._context: Any = None
        self._page: Any = None
        self._headless_mode: bool = False

        # Live browser state
        self._browser_open: bool = False
        self._browser_launching: bool = False
        self._logged_in: bool = False
        self._has_chat: bool = False
        self._chat_title: str = ""
        self._last_chat_url: str = ""
        self._last_chat_title: str = DEFAULT_BOT_TITLE
        self._browser_error: str = ""
        self._custom_bot_username: str = ""
        self._custom_bot_title: str = ""
        self._executing: bool = False
        self._selected_profile: str = "grok_studio"
        self._load_meta()

        # Queue state (auto-restore unfinished/recent queue from disk just like ToolGrokTele_Mac!)
        self._reset_queue_state()
        self._load_queue_state()
        self._apply_profile_dir()

        # Dedicated Playwright thread (started lazily on first browser/batch command)
        self._thread: Optional[threading.Thread] = None

    def _ensure_thread(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._shutdown_flag = False
            self._thread = threading.Thread(
                target=self._worker_loop, name="ghepclip-tele-pw", daemon=True
            )
            self._thread.start()

    def _load_meta(self) -> None:
        try:
            if self._meta_file.is_file():
                d = json.loads(self._meta_file.read_text(encoding="utf-8"))
                if d.get("last_chat_url"):
                    self._last_chat_url = str(d["last_chat_url"])
                if d.get("last_chat_title"):
                    self._last_chat_title = str(d["last_chat_title"])
                self._custom_bot_username = parse_bot_username(str(d.get("custom_bot_username") or ""))
                self._custom_bot_title = str(d.get("custom_bot_title") or "")
                sp = str(d.get("selected_profile") or "grok_studio")
                self._selected_profile = sp if sp in BOT_PROFILES else "grok_studio"
                if d.get("bot1_migrated") != "grokkian4":
                    self._last_chat_url = f"{TELEGRAM_WEB_K_URL}{DEFAULT_BOT_HASH_FALLBACK}"
                    self._last_chat_title = DEFAULT_BOT_TITLE
                    if self._custom_bot_username.lower() == "grokkian2_bot":
                        self._custom_bot_username = ""
                        self._custom_bot_title = ""
                    self._save_meta()
        except Exception:
            pass

    def _save_meta(self) -> None:
        try:
            self._meta_file.write_text(
                json.dumps(
                    {
                        "last_chat_url": self._last_chat_url,
                        "last_chat_title": self._last_chat_title,
                        "custom_bot_username": self._custom_bot_username,
                        "custom_bot_title": self._custom_bot_title,
                        "selected_profile": self._selected_profile,
                        "bot1_migrated": "grokkian4",
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )
        except Exception:
            pass

    def _reset_queue_state(self) -> None:
        self._running = False
        self._paused = False
        self._pause_reason = ""
        self._done = False
        self._cancelled = False
        self._prompt = ""
        self._output_dir = ""
        self._delay_sec = 4
        self._timeout_sec = 300
        self._aspect_ratio = "9:16"
        self._duration = "15s"
        self._quality = "720p"
        sel_bp = getattr(self, "_selected_profile", "grok_studio")
        self._bot_profile = sel_bp if sel_bp in BOT_PROFILES else "grok_studio"
        self._auto_retry_end = True
        self._headless_pref = False
        self._started_at = 0.0
        self._finished_at = 0.0
        self._consecutive_fails = 0
        self._cooldown_rounds = 0
        self._items: List[TelePwItem] = []
        self._logs: List[str] = []

    def _eff_duration(self) -> str:
        return (getattr(self, "_run_item_duration", "") or self._duration or "15s").strip()

    def _eff_quality(self) -> str:
        return (getattr(self, "_run_item_quality", "") or self._quality or "720p").strip()

    def _save_queue_state_locked(self, auto_resume: bool = False) -> None:
        """Persist current Telegram queue to disk so closing/updating app NEVER loses rows."""
        try:
            if not self._items:
                if self._queue_file.is_file():
                    self._queue_file.unlink()
                return
            payload = {
                "prompt": self._prompt,
                "output_dir": self._output_dir,
                "delay_sec": self._delay_sec,
                "timeout_sec": self._timeout_sec,
                "aspect_ratio": self._aspect_ratio,
                "duration": self._duration,
                "quality": self._quality,
                "bot_profile": self._bot_profile,
                "auto_retry_end": self._auto_retry_end,
                "headless_pref": self._headless_pref,
                "auto_resume": bool(auto_resume),
                "items": [
                    {
                        "task_id": it.task_id,
                        "index": it.index,
                        "image_path": it.image_path,
                        "image_name": it.image_name,
                        "prompt": it.prompt,
                        "output_name": it.output_name,
                        "output_path": it.output_path,
                        "batch_no": it.batch_no,
                        "status": "pending" if it.status == "running" else it.status,
                        "message": (
                            "🔄 Đang tự nối lại sau khi cập nhật..."
                            if (auto_resume and it.status == "running")
                            else ("⏳ Chờ chạy lại..." if it.status == "running" else it.message)
                        ),
                        "elapsed_sec": it.elapsed_sec,
                        "size_mb": it.size_mb,
                        "retries": it.retries,
                        "pending_video_mid": it.pending_video_mid,
                        "duration": it.duration,
                        "quality": it.quality,
                    }
                    for it in self._items
                ],
            }
            tmp = self._queue_file.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self._queue_file)
        except Exception:
            pass

    def prepare_for_restart(self) -> None:
        """Flush exact queue progress to disk and mark auto_resume if currently running."""
        with self._lock:
            if not self._items:
                return
            should_resume = bool(self._running and not self._paused and not self._cancelled)
            self._save_queue_state_locked(auto_resume=should_resume)

    def _load_queue_state(self) -> None:
        try:
            if not self._queue_file.is_file():
                return
            d = json.loads(self._queue_file.read_text(encoding="utf-8"))
            raw_items = d.get("items") or []
            if not isinstance(raw_items, list) or not raw_items:
                return
            restored: List[TelePwItem] = []
            for idx, r in enumerate(raw_items):
                if not isinstance(r, dict) or not r.get("image_path"):
                    continue
                st = str(r.get("status") or "pending")
                if st == "running":
                    st = "pending"
                restored.append(
                    TelePwItem(
                        task_id=str(r.get("task_id") or f"restored_{idx}"),
                        index=idx,
                        image_path=str(r.get("image_path") or ""),
                        image_name=str(r.get("image_name") or ""),
                        prompt=str(r.get("prompt") or ""),
                        output_name=str(r.get("output_name") or ""),
                        output_path=str(r.get("output_path") or ""),
                        batch_no=int(r.get("batch_no") or 0),
                        status=st,
                        message=str(r.get("message") or "Đang chờ..."),
                        elapsed_sec=float(r.get("elapsed_sec") or 0.0),
                        size_mb=float(r.get("size_mb") or 0.0),
                        retries=int(r.get("retries") or 0),
                        pending_video_mid=int(r.get("pending_video_mid") or 0),
                        duration=str(r.get("duration") or "").strip(),
                        quality=str(r.get("quality") or "").strip(),
                    )
                )
            if not restored:
                return
            self._prompt = str(d.get("prompt") or "")
            self._output_dir = str(d.get("output_dir") or "")
            self._delay_sec = int(d.get("delay_sec") or 4)
            self._timeout_sec = int(d.get("timeout_sec") or 300)
            self._aspect_ratio = str(d.get("aspect_ratio") or "9:16")
            self._duration = str(d.get("duration") or "10s")
            self._quality = str(d.get("quality") or "1080p")
            bp = str(d.get("bot_profile") or "grok_studio")
            self._bot_profile = bp if bp in BOT_PROFILES else "grok_studio"
            self._auto_retry_end = bool(d.get("auto_retry_end", True))
            self._headless_pref = bool(d.get("headless_pref", False))
            self._items = restored
            self._running = False
            self._done = all(it.status in ("done", "skipped", "error") for it in restored)
            want_resume = bool(d.get("auto_resume", False))
            pending_n = sum(1 for it in restored if it.status == "pending")
            if want_resume and pending_n > 0:
                self._save_queue_state_locked(auto_resume=False)
                self._logs.append(
                    f"[{time.strftime('%H:%M:%S')}] 🔄 Đã cập nhật xong — tự động chạy tiếp {pending_n} clip còn lại sau 2 giây!"
                )

                def _delayed_auto_resume() -> None:
                    time.sleep(2.5)
                    try:
                        self.resume_pending()
                    except Exception:
                        pass

                threading.Thread(target=_delayed_auto_resume, name="ghepclip-tele-autoresume", daemon=True).start()
            else:
                self._logs.append(
                    f"[{time.strftime('%H:%M:%S')}] 📂 Đã tự khôi phục hàng đợi {len(restored)} clip từ phiên trước!"
                )
        except Exception:
            pass

    def _log(self, msg: str) -> None:
        ts = time.strftime("%H:%M:%S")
        with self._lock:
            self._logs.append(f"[{ts}] {msg}")
            if len(self._logs) > 260:
                self._logs = self._logs[-260:]

    # -------------------------------------------------------------------------
    # PUBLIC API (called from HTTP threads — 100% thread-safe)
    # -------------------------------------------------------------------------
    def open_browser(self, headless: bool = False, force_relaunch: bool = False) -> Dict[str, Any]:
        if not PLAYWRIGHT_AVAILABLE:
            raise RuntimeError(f"Chưa có Playwright: {_PLAYWRIGHT_ERR}")
        with self._lock:
            self._headless_pref = bool(headless)
            self._browser_error = ""
            # Only show launching state if browser isn't already open in the requested mode
            if not (self._browser_open and self._logged_in and not force_relaunch and self._headless_mode == bool(headless)):
                self._browser_launching = True
        self._ensure_thread()
        self._cmd_queue.put(("open_browser", {"headless": bool(headless), "force_relaunch": bool(force_relaunch)}))
        return self.status()

    def set_bot(self, bot_profile: str = "grok_studio", custom_bot_username: str = "") -> Dict[str, Any]:
        """Remember the user's Bot choice (Bot 1 / Bot 2 custom @username) so Open Telegram + Start go to the right chat."""
        bp = str(bot_profile or "grok_studio").strip().lower()
        bp = bp if bp in BOT_PROFILES else "grok_studio"
        user = parse_bot_username(custom_bot_username)
        with self._lock:
            if user != self._custom_bot_username:
                self._custom_bot_username = user
                self._custom_bot_title = ""
            relaunch = False
            if not self._running:
                self._selected_profile = bp
                self._bot_profile = bp
                changed = self._apply_profile_dir()
                relaunch = changed and self._browser_open
            self._save_meta()
            want_headless = self._headless_pref
            snap = self._snapshot_locked()
        if relaunch:
            self._log(f"↻ Đổi sang {self._bot_label()} → mở Chrome Telegram của tài khoản này...")
            self.open_browser(headless=want_headless, force_relaunch=True)
        return snap

    def _profile_dir_for(self, bot_profile: str) -> Path:
        """v9.46b: each Bot/Telegram account keeps its OWN Chrome profile -> separate login remembered forever."""
        if bot_profile == "grok_custom":
            return self._base_profile_dir.parent / f"{self._base_profile_dir.name}_tk2"
        return self._base_profile_dir

    def _apply_profile_dir(self) -> bool:
        """Point self._profile_dir at the active Bot's profile. Returns True if it changed."""
        want = self._profile_dir_for(self._bot_profile)
        if want != self._profile_dir:
            self._profile_dir = want
            return True
        return False

    def _profile_mismatch(self) -> bool:
        return self._launched_profile_dir is not None and self._launched_profile_dir != self._profile_dir

    def _bot_label(self) -> str:
        if self._bot_profile == "grok_custom":
            return f"Bot 2 • Tài khoản 2 (@{self._custom_bot_username})" if self._custom_bot_username else "Bot 2 • Tài khoản 2"
        return BOT_PROFILES.get(self._bot_profile, {}).get("label", "Bot Telegram")

    def close_browser(self) -> Dict[str, Any]:
        self._stop_flag = True
        if self._thread is not None and self._thread.is_alive():
            self._cmd_queue.put(("close_browser", None))
        return self.status()

    def shutdown(self) -> None:
        self._stop_flag = True
        self._shutdown_flag = True
        if self._thread is not None and self._thread.is_alive():
            self._cmd_queue.put(("shutdown", None))
            self._thread.join(timeout=4.0)

    def start(
        self,
        images: List[Dict[str, Any]],
        prompt: str,
        output_dir: str,
        delay_sec: int = 4,
        timeout_sec: int = 300,
        skip_existing: bool = False,
        auto_retry_end: bool = True,
        aspect_ratio: str = "9:16",
        duration: str = "10s",
        quality: str = "1080p",
        headless: bool = False,
        bot_profile: str = "grok_studio",
        custom_bot_username: str = "",
    ) -> Dict[str, Any]:
        if not PLAYWRIGHT_AVAILABLE:
            raise RuntimeError(f"Chưa có Playwright: {_PLAYWRIGHT_ERR}")
        req_bp = str(bot_profile or "grok_studio").strip().lower()
        req_bp = req_bp if req_bp in BOT_PROFILES else "grok_studio"
        req_user = parse_bot_username(custom_bot_username) or self._custom_bot_username
        clean_prompt = (prompt or "").strip()
        if not images:
            raise ValueError("Hãy chọn ít nhất 1 ảnh sản phẩm.")
        if not clean_prompt and not any(str(im.get("prompt") or "").strip() for im in images):
            raise ValueError("Hãy nhập câu lệnh Prompt trước khi bắt đầu.")

        out_dir = Path(output_dir).expanduser().resolve()
        out_dir.mkdir(parents=True, exist_ok=True)

        with self._lock:
            if self._running:
                raise RuntimeError("Đang có đợt tạo video Grok đang chạy — hãy bấm Dừng trước khi tạo đợt mới.")
            self._reset_queue_state()
            self._running = True
            self._stop_flag = False
            self._skip_flag = False
            self._prompt = clean_prompt
            self._output_dir = str(out_dir)
            self._delay_sec = max(2, min(30, int(delay_sec or 4)))
            self._timeout_sec = max(120, min(900, int(timeout_sec or 300)))
            self._aspect_ratio = str(aspect_ratio or "9:16").strip() or "9:16"
            self._duration = str(duration or "10s").strip() or "10s"
            self._quality = str(quality or "1080p").strip() or "1080p"
            self._bot_profile = req_bp
            self._selected_profile = req_bp
            self._apply_profile_dir()
            if req_user and req_user != self._custom_bot_username:
                self._custom_bot_username = req_user
                self._custom_bot_title = ""
            self._save_meta()
            self._auto_retry_end = bool(auto_retry_end)
            self._headless_pref = bool(headless)
            self._started_at = time.time()

            def _is_ugly_machine_stem(stem: str) -> bool:
                s = (stem or "").strip()
                if len(s) < 20:
                    return False
                if any(ord(ch) > 127 for ch in s):
                    return False
                # Long no-space machine ID with >= 10 digits & >= 2 underscores (Zalo/FB/TikTok hashes)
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

            batch_id = f"tpw_{int(time.time() * 1000)}"
            used_names: Dict[str, int] = {}
            used_out_paths: set = set()
            path_to_clean_stem: Dict[str, str] = {}
            short_seq = 1
            sources_map = _load_clip_sources_map(out_dir)
            path_to_hash: Dict[str, str] = {}
            path_same_source: Dict[str, bool] = {}

            def _stem_has_disk_files(st_name: str) -> bool:
                return (
                    (out_dir / f"{st_name} (1).mp4").is_file()
                    or (out_dir / f"{st_name} (2).mp4").is_file()
                    or (out_dir / f"{st_name}.mp4").is_file()
                )

            def _next_free_anh_stem() -> str:
                nonlocal short_seq
                while True:
                    cand = f"anh_{short_seq:02d}"
                    short_seq += 1
                    if not _stem_has_disk_files(cand) and cand not in path_to_clean_stem.values():
                        return cand

            for idx, im in enumerate(images):
                p = Path(str(im.get("path") or "")).expanduser()
                if not p.is_file():
                    continue
                row_prompt = str(im.get("prompt") or "").strip() or clean_prompt
                batch_no = int(im.get("batch_no") or 0)
                src_key = str(p.resolve()).lower()
                if src_key not in path_to_hash:
                    path_to_hash[src_key] = _file_sha1(p)
                img_hash = path_to_hash[src_key]

                if src_key in path_to_clean_stem:
                    base_stem = path_to_clean_stem[src_key]
                    same_src = path_same_source.get(src_key, False)
                else:
                    raw_stem = re.sub(r'[\\/:*?"<>|]+', "_", p.stem).strip() or f"anh_{short_seq:02d}"
                    if _is_ugly_machine_stem(raw_stem):
                        # Check if any existing anh_XX in sources_map came from THIS exact image hash
                        matched_prev = ""
                        if skip_existing and img_hash:
                            for k_name, v_hash in sources_map.items():
                                if v_hash == img_hash and k_name.endswith(" (1).mp4"):
                                    cand_prev = k_name[:-8]
                                    if cand_prev not in path_to_clean_stem.values():
                                        matched_prev = cand_prev
                                        break
                        if matched_prev:
                            base_stem = matched_prev
                            same_src = True
                        else:
                            base_stem = _next_free_anh_stem()
                            same_src = False
                    else:
                        disk_busy = _stem_has_disk_files(raw_stem) or (raw_stem in path_to_clean_stem.values())
                        # ONLY treat existing disk clips as matching if SHA-1 proves they came from THIS exact image!
                        verified_same = bool(
                            skip_existing
                            and img_hash
                            and raw_stem not in path_to_clean_stem.values()
                            and any(
                                sources_map.get(f"{raw_stem} ({k}).mp4") == img_hash
                                for k in (1, 2, 3)
                            )
                        )
                        if verified_same:
                            base_stem = raw_stem
                            same_src = True
                        elif not disk_busy:
                            base_stem = raw_stem
                            same_src = False
                        else:
                            # Different image with colliding name (e.g. new batch's anh_26.png or IMG_5901.png):
                            # give it a fresh group stem so it NEVER false-skips AND NEVER mixes (3),(4) into old (1),(2)!
                            if re.fullmatch(r"anh_\d+", raw_stem, flags=re.IGNORECASE):
                                base_stem = _next_free_anh_stem()
                            else:
                                d_idx = 2
                                while True:
                                    cand = f"{raw_stem}_d{d_idx}"
                                    if not _stem_has_disk_files(cand) and cand not in path_to_clean_stem.values():
                                        base_stem = cand
                                        break
                                    d_idx += 1
                            same_src = False
                    path_to_clean_stem[src_key] = base_stem
                    path_same_source[src_key] = same_src

                seen_n = used_names.get(base_stem, 0) + 1
                used_names[base_stem] = seen_n
                out_name = f"{base_stem} ({seen_n}).mp4"
                out_path = out_dir / out_name
                used_out_paths.add(str(out_path).lower())

                item = TelePwItem(
                    task_id=f"{batch_id}_{idx}",
                    index=idx,
                    image_path=str(p),
                    image_name=p.name,
                    prompt=row_prompt,
                    output_name=out_name,
                    output_path=str(out_path),
                    batch_no=batch_no,
                    duration=str(img.get("duration") or "").strip(),
                    quality=str(img.get("quality") or "").strip(),
                )
                if (
                    skip_existing
                    and same_src
                    and out_path.is_file()
                    and out_path.stat().st_size > 25000
                    and sources_map.get(out_name) == img_hash
                ):
                    item.status = "skipped"
                    item.size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
                    item.message = f"Đã có sẵn ({item.size_mb} MB)"
                self._items.append(item)

            if not self._items:
                self._running = False
                raise ValueError("Không tìm thấy file ảnh hợp lệ nào.")

            if all(it.status == "skipped" for it in self._items):
                self._running = False
                self._done = True
                self._finished_at = time.time()
                self._logs.append(f"[{time.strftime('%H:%M:%S')}] Tất cả {len(self._items)} video đã có sẵn trong thư mục lưu.")
                return self._snapshot_locked()

            bp_label = self._bot_label()
            self._logs.append(
                f"[{time.strftime('%H:%M:%S')}] Bắt đầu tạo {len(self._items)} video trên {bp_label} "
                f"({self._aspect_ratio} | {self._duration} | {self._quality}, chờ tối đa {self._timeout_sec}s)."
            )
            self._save_queue_state_locked()

        self._ensure_thread()
        self._cmd_queue.put(("run_batch", None))
        return self.status()

    def pause(self, reason: str = "Tạm dừng theo yêu cầu") -> Dict[str, Any]:
        with self._lock:
            self._paused = True
            self._pause_reason = reason
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ⏸ {reason}")
            snap = self._snapshot_locked()
        low_r = (reason or "").lower()
        is_manual = (
            "người dùng tạm dừng" in low_r
            or "tạm dừng theo yêu cầu" in low_r
            or "tạm dừng thủ công" in low_r
        )
        if not is_manual and self._notify_fn:
            try:
                self._notify_fn("⚠️ GhepClip gặp lỗi — Đã dừng!", reason)
            except Exception:
                pass
        return snap

    def resume(self) -> Dict[str, Any]:
        with self._lock:
            self._paused = False
            self._pause_reason = ""
            self._consecutive_fails = 0
            idle = not self._executing
            has_pending = any(it.status in ("pending", "error") for it in self._items)
            if not (idle and has_pending):
                self._logs.append(f"[{time.strftime('%H:%M:%S')}] ▶ Tiếp tục tạo video Grok...")
                return self._snapshot_locked()
        # v9.50: worker isn't actually running (app restarted / thread ended while paused) -> restart the remaining clips
        return self.resume_pending()

    def skip_current(self) -> Dict[str, Any]:
        self._skip_flag = True
        self._log("⏭ Yêu cầu bỏ qua clip hiện tại...")
        return self.status()

    def cancel(self) -> Dict[str, Any]:
        self._stop_flag = True
        with self._lock:
            self._cancelled = True
            self._running = False
            self._paused = False
            self._done = True
            self._finished_at = time.time()
            for it in self._items:
                if it.status in ("pending", "running"):
                    it.status = "error"
                    it.message = "Đã dừng theo yêu cầu"
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ✕ Đã dừng toàn bộ hàng đợi Grok.")
            self._save_queue_state_locked()
            return self._snapshot_locked()

    def update_prompt(self, new_prompt: str) -> Dict[str, Any]:
        clean = (new_prompt or "").strip()
        if not clean:
            raise ValueError("Câu lệnh Prompt mới không được để trống.")
        with self._lock:
            self._prompt = clean
            for it in self._items:
                if it.status in ("pending", "error"):
                    it.prompt = clean
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ✎ Đã cập nhật Prompt chung cho các clip đang chờ.")
            return self._snapshot_locked()

    def update_item_prompt(self, task_id: str, new_prompt: str) -> Dict[str, Any]:
        clean = (new_prompt or "").strip()
        with self._lock:
            for it in self._items:
                if it.task_id == task_id:
                    it.prompt = clean or self._prompt
                    break
            return self._snapshot_locked()

    def update_settings(
        self,
        aspect_ratio: Optional[str] = None,
        duration: Optional[str] = None,
        quality: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Update aspect_ratio / duration / quality live for all upcoming pending clips."""
        with self._lock:
            changed = []
            if aspect_ratio and str(aspect_ratio).strip():
                v = str(aspect_ratio).strip()
                if v != self._aspect_ratio:
                    self._aspect_ratio = v
                    changed.append(v)
            if duration and str(duration).strip():
                v = str(duration).strip()
                if v != self._duration:
                    self._duration = v
                    changed.append(v)
            if quality and str(quality).strip():
                v = str(quality).strip()
                if v != self._quality:
                    self._quality = v
                    changed.append(v)
            if changed:
                self._logs.append(
                    f"[{time.strftime('%H:%M:%S')}] ⚙️ Đã đổi thông số các clip kế tiếp: "
                    f"{self._aspect_ratio} | {self._duration} | {self._quality}"
                )
                self._save_queue_state_locked()
            return self._snapshot_locked()

    def resume_pending(
        self,
        aspect_ratio: Optional[str] = None,
        duration: Optional[str] = None,
        quality: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Resume any restored pending/error items after app restart or update without losing finished clips."""
        need_start = False
        with self._lock:
            if aspect_ratio and str(aspect_ratio).strip():
                self._aspect_ratio = str(aspect_ratio).strip()
            if duration and str(duration).strip():
                self._duration = str(duration).strip()
            if quality and str(quality).strip():
                self._quality = str(quality).strip()
            pending_n = 0
            for it in self._items:
                if it.status in ("pending", "error"):
                    if it.status == "error":
                        it.status = "pending"
                        it.retries = 0
                        it.message = "↻ Chờ chạy tiếp..."
                    pending_n += 1
            if pending_n == 0:
                return self._snapshot_locked()
            self._stop_flag = False
            self._skip_flag = False
            self._cancelled = False
            self._done = False
            self._paused = False
            self._pause_reason = ""
            self._consecutive_fails = 0
            if not self._running:
                self._running = True
                need_start = True
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ▶ Tiếp tục chạy {pending_n} clip còn lại!")
            self._save_queue_state_locked()
        if need_start:
            self._ensure_thread()
            self._cmd_queue.put(("run_batch", None))
        return self.status()

    def retry_failed(self) -> Dict[str, Any]:
        need_start = False
        with self._lock:
            cnt = 0
            for it in self._items:
                if it.status == "error":
                    it.status = "pending"
                    it.retries = 0
                    it.message = "↻ Chờ tạo lại..."
                    cnt += 1
            if cnt == 0:
                return self._snapshot_locked()
            self._stop_flag = False
            self._skip_flag = False
            self._cancelled = False
            self._done = False
            self._paused = False
            self._consecutive_fails = 0
            if not self._running:
                self._running = True
                need_start = True
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ↻ Xếp lịch chạy lại {cnt} video lỗi.")
        if need_start:
            self._ensure_thread()
            self._cmd_queue.put(("run_batch", None))
        return self.status()

    def retry_single(self, task_id: str, new_prompt: Optional[str] = None) -> Dict[str, Any]:
        need_start = False
        with self._lock:
            target: Optional[TelePwItem] = None
            for it in self._items:
                if it.task_id == task_id:
                    target = it
                    break
            if target is None:
                raise ValueError("Không tìm thấy dòng cần chạy lại.")
            if new_prompt is not None and new_prompt.strip():
                target.prompt = new_prompt.strip()
            target.status = "pending"
            target.retries = 0
            target.message = "↻ Đang chờ tạo lại..."
            target.elapsed_sec = 0.0
            self._stop_flag = False
            self._skip_flag = False
            self._cancelled = False
            self._done = False
            self._paused = False
            self._consecutive_fails = 0
            if not self._running:
                self._running = True
                need_start = True
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] ↻ Chạy lại riêng dòng #{target.index + 1}: {target.image_name}")
        if need_start:
            self._ensure_thread()
            self._cmd_queue.put(("run_batch", None))
        return self.status()

    def delete_item(self, task_id: str) -> Dict[str, Any]:
        with self._lock:
            target = next((it for it in self._items if it.task_id == task_id), None)
            if target is None:
                return self._snapshot_locked()
            if target.status == "running":
                self._skip_flag = True
            self._items = [it for it in self._items if it.task_id != task_id]
            for idx, it in enumerate(self._items):
                it.index = idx
            if not self._items:
                self._running = False
                self._done = False
                self._paused = False
            self._logs.append(f"[{time.strftime('%H:%M:%S')}] 🗑 Đã xoá bỏ dòng: {target.image_name}")
            self._save_queue_state_locked()
            return self._snapshot_locked()

    def clear_done(self) -> Dict[str, Any]:
        with self._lock:
            self._items = [it for it in self._items if it.status not in ("done", "skipped")]
            for idx, it in enumerate(self._items):
                it.index = idx
            if not self._items:
                self._running = False
                self._done = False
                self._paused = False
            self._save_queue_state_locked()
            return self._snapshot_locked()

    def clear_session(self) -> Dict[str, Any]:
        self._stop_flag = True
        with self._lock:
            self._reset_queue_state()
            self._save_queue_state_locked()
            return self._snapshot_locked()

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def snapshot(self) -> Dict[str, Any]:
        return self.status()

    def trash_completed_sources(self) -> Dict[str, Any]:
        with self._lock:
            if self._running:
                raise RuntimeError("Đang chạy tạo video — hãy đợi xong hoặc bấm Dừng trước khi xoá ảnh gốc.")
            targets: List[str] = []
            seen: set = set()
            for it in self._items:
                if it.status in ("done", "skipped"):
                    p = str(it.image_path or "").strip()
                    out_p = str(it.output_path or "").strip()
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
                        dst = trash_dir / f"{src.stem}_{int(time.time() * 1000)}{src.suffix}"
                    shutil.move(str(src), str(dst))
                    trashed += 1
                except Exception:
                    failed += 1
        return {"ok": True, "trashed": trashed, "failed": failed, "total_targets": len(targets)}

    def _snapshot_locked(self) -> Dict[str, Any]:
        total = len(self._items)
        succeeded = sum(1 for it in self._items if it.status == "done")
        skipped = sum(1 for it in self._items if it.status == "skipped")
        failed = sum(1 for it in self._items if it.status == "error")
        completed = succeeded + skipped + failed
        pct = round((completed / total) * 100.0, 1) if total else 0.0
        elapsed = 0.0
        if self._running and not self._started_at:
            self._started_at = time.time()  # v9.45: resumed/restored queue had no start time -> ETA/elapsed showed 0
        if self._started_at:
            end_t = self._finished_at if (self._done and self._finished_at) else time.time()
            elapsed = round(max(0.0, end_t - self._started_at), 1)
        ready = bool(self._browser_open and self._logged_in)
        return {
            "engine": "playwright_web_k",
            "playwright_available": PLAYWRIGHT_AVAILABLE,
            "browser_open": self._browser_open,
            "browser_launching": self._browser_launching,
            "logged_in": self._logged_in,
            "has_chat": self._has_chat,
            "headless": self._headless_mode,
            "headless_pref": self._headless_pref,
            "browser_error": self._browser_error,
            # Backwards-compatible keys for UI badges:
            "extension_connected": ready,
            "extension_url": self._last_chat_url or TELEGRAM_WEB_K_URL,
            "chat_title": self._chat_title or (self._last_chat_title if ready else ""),
            "running": self._running,
            "paused": self._paused,
            "pause_reason": self._pause_reason,
            "done": self._done,
            "cancelled": self._cancelled,
            "output_dir": self._output_dir,
            "delay_sec": self._delay_sec,
            "timeout_sec": self._timeout_sec,
            "aspect_ratio": self._aspect_ratio,
            "duration": self._duration,
            "quality": self._quality,
            "bot_profile": self._bot_profile,
            "custom_bot_username": self._custom_bot_username,
            "auto_retry_end": self._auto_retry_end,
            "total": total,
            "completed": completed,
            "succeeded": succeeded,
            "skipped": skipped,
            "failed": failed,
            "overall_progress": pct,
            "elapsed_sec": elapsed,
            "items": [
                {
                    "task_id": it.task_id,
                    "index": it.index,
                    "image_path": it.image_path,
                    "image_name": it.image_name,
                    "prompt": it.prompt,
                    "batch_no": it.batch_no,
                    "output_name": it.output_name,
                    "output_path": it.output_path,
                    "status": it.status,
                    "message": it.message,
                    "started_at": it.started_at,
                    "elapsed_sec": it.elapsed_sec,
                    "size_mb": it.size_mb,
                    "retries": it.retries,
                    "duration": it.duration or self._duration,
                    "quality": it.quality or self._quality,
                }
                for it in self._items
            ],
            "logs": list(self._logs[-100:]),
        }

    # -------------------------------------------------------------------------
    # PLAYWRIGHT WORKER THREAD INTERNALS (ONLY RUN ON self._thread!)
    # -------------------------------------------------------------------------
    def _is_page_alive(self) -> bool:
        if self._page is None or self._context is None:
            return False
        try:
            return not self._page.is_closed()
        except Exception:
            return False

    def _remember_chat_from_state(self, st: Dict[str, Any]) -> None:
        url = str(st.get("url") or "").strip()
        title = str(st.get("peerTitle") or "").strip()
        if self._bot_profile == "grok_custom" and not self._custom_bot_username:
            return  # Bot 2 = same bot on another account -> keep Bot 1's memory untouched
        if self._bot_profile == "grok_custom":
            # Bot 2: remember its display title once we're on its chat (used for fast chat matching later)
            u = self._custom_bot_username.lower()
            if u and st.get("hasChatInput") and title and (f"@{u}" in url.lower()) and title != self._custom_bot_title:
                self._custom_bot_title = title
                self._save_meta()
            return  # never overwrite Bot 1's remembered chat URL with Bot 2's
        if self._custom_bot_username and f"@{self._custom_bot_username.lower()}" in url.lower():
            return
        if self._custom_bot_title and title and title == self._custom_bot_title:
            return
        ulow = url.lower()
        tlow = title.lower()
        if "grokkian2" in ulow or "9288807864" in ulow or "unlimited 2" in tlow or "studio 2" in tlow:
            return
        if st.get("loggedIn") and st.get("hasChatInput") and "#" in url and ulow.startswith("http"):
            if "@grokkian4_bot" in ulow or "4" in tlow:
                changed = (url != self._last_chat_url) or (title and title != self._last_chat_title)
            else:
                return
            if changed:
                self._last_chat_url = url
                if title:
                    self._last_chat_title = title
                self._save_meta()

    def _poll_browser_state(self) -> Dict[str, Any]:
        if not self._is_page_alive():
            with self._lock:
                self._browser_open = False
                self._logged_in = False
                self._has_chat = False
                self._chat_title = ""
            return {}
        try:
            st = self._page.evaluate(_JS_GET_PAGE_STATE) or {}
            self._remember_chat_from_state(st)
            with self._lock:
                self._browser_open = True
                self._logged_in = bool(st.get("loggedIn"))
                self._has_chat = bool(st.get("hasChatInput"))
                self._chat_title = str(st.get("peerTitle") or "")
            return st
        except Exception:
            with self._lock:
                self._browser_open = self._is_page_alive()
            return {}

    def _close_browser_internal(self) -> None:
        try:
            if self._context is not None:
                self._context.close()
        except Exception:
            pass
        try:
            if self._pw is not None:
                self._pw.stop()
        except Exception:
            pass
        self._page = None
        self._context = None
        self._pw = None
        with self._lock:
            self._browser_open = False
            self._logged_in = False
            self._has_chat = False
            self._chat_title = ""
        try:
            reclaimed = clean_tele_profile_caches(self._profile_dir)
            if reclaimed >= 20.0:
                self._log(f"🧹 Đã tự dọn {reclaimed:.0f} MB cache video tạm của Telegram Web (giữ nguyên đăng nhập).")
        except Exception:
            pass

    def _launch_context(self, headless: bool) -> bool:
        self._close_browser_internal()
        self._profile_dir.mkdir(parents=True, exist_ok=True)
        try:
            reclaimed = clean_tele_profile_caches(self._profile_dir)
            if reclaimed >= 20.0:
                self._log(f"🧹 Đã tự dọn {reclaimed:.0f} MB cache video tạm trước khi mở Telegram Web.")
        except Exception:
            pass
        mode_lbl = "chế độ ẨN (chạy ngầm 100%)" if headless else "cửa sổ Chrome riêng"
        self._log(f"🌐 Đang mở Telegram Web K ({mode_lbl})...")

        self._pw = sync_playwright().start()
        launch_args = [
            "--disable-blink-features=AutomationControlled",
            "--disable-dev-shm-usage",
            "--disable-background-timer-throttling",
            "--disable-backgrounding-occluded-windows",
            "--disable-renderer-backgrounding",
        ]
        if headless or sys.platform == "darwin":
            launch_args.append("--window-size=1360,860")
        else:
            launch_args.append("--start-maximized")

        last_err: Optional[Exception] = None
        for channel in ("chrome", "msedge", None):
            try:
                kwargs: Dict[str, Any] = {
                    "user_data_dir": str(self._profile_dir),
                    "headless": bool(headless),
                    "accept_downloads": True,
                    "args": launch_args,
                }
                if headless:
                    kwargs["viewport"] = {"width": 1360, "height": 860}
                    kwargs["device_scale_factor"] = 1
                    kwargs["user_agent"] = _desktop_user_agent()
                else:
                    kwargs["no_viewport"] = True
                if channel:
                    kwargs["channel"] = channel
                self._context = self._pw.chromium.launch_persistent_context(**kwargs)
                break
            except Exception as exc:
                last_err = exc
                self._context = None

        if self._context is None:
            self._close_browser_internal()
            err_msg = f"Không mở được Chrome/Edge: {last_err}"
            with self._lock:
                self._browser_error = err_msg
            self._log(f"[!] {err_msg}")
            return False

        self._headless_mode = bool(headless)
        self._launched_profile_dir = self._profile_dir
        self._page = self._context.pages[0] if self._context.pages else self._context.new_page()
        with self._lock:
            self._browser_open = True
            self._browser_error = ""
        return True

    def _resolve_target_url(self) -> str:
        if self._bot_profile == "grok_custom" and self._custom_bot_username:
            return f"{TELEGRAM_WEB_K_URL}#@{self._custom_bot_username}"
        # (Bot 2 without its own @username = same Grok bot as Bot 1, just another Telegram account)
        c = str(self._last_chat_url or "").strip()
        clow = c.lower()
        if (
            clow.startswith("https://web.telegram.org/k/")
            and "#" in c
            and "grokkian2" not in clow
            and "9288807864" not in clow
        ):
            return c
        return f"{TELEGRAM_WEB_K_URL}{DEFAULT_BOT_HASH_FALLBACK}"

    def _wait_headless_ready(self) -> str:
        deadline = time.time() + 36.0
        auth_seen_since = 0.0
        logged_in_since = 0.0
        ready_since = 0.0
        tried_chatlist_click = False

        while time.time() < deadline:
            if self._shutdown_flag:
                return "stopped"
            if not self._is_page_alive():
                return "need_qr"
            try:
                st = self._page.evaluate(_JS_GET_PAGE_STATE) or {}
            except Exception:
                time.sleep(0.55)
                continue

            if st.get("authVisible"):
                ready_since = 0.0
                if auth_seen_since == 0.0:
                    auth_seen_since = time.time()
                elif time.time() - auth_seen_since >= 3.0:
                    return "need_qr"
            else:
                auth_seen_since = 0.0

            if st.get("loggedIn"):
                if logged_in_since == 0.0:
                    logged_in_since = time.time()
                if st.get("hasChatInput") and st.get("hasAttachBtn") and not st.get("isSyncing"):
                    if ready_since == 0.0:
                        ready_since = time.time()
                    if time.time() - ready_since >= 1.6:
                        self._remember_chat_from_state(st)
                        return "ready"
                else:
                    ready_since = 0.0

                if not st.get("hasChatInput") and not tried_chatlist_click and (time.time() - logged_in_since >= 4.0):
                    tried_chatlist_click = True
                    try:
                        picked = str(
                            self._page.evaluate(_JS_OPEN_CHAT_FROM_LIST, self._last_chat_title or DEFAULT_BOT_TITLE)
                            or ""
                        ).strip()
                        if picked:
                            self._log(f"↳ Đang tự mở khung chat '{picked}' trong chế độ chạy ẩn...")
                            time.sleep(1.6)
                            continue
                    except Exception:
                        pass
                if not st.get("hasChatInput") and tried_chatlist_click and (time.time() - logged_in_since >= 14.0):
                    return "need_chat"
            time.sleep(0.5)

        try:
            st = self._page.evaluate(_JS_GET_PAGE_STATE) or {}
            if st.get("loggedIn") and st.get("hasChatInput"):
                self._remember_chat_from_state(st)
                return "ready"
            if st.get("loggedIn"):
                return "need_chat"
        except Exception:
            pass
        return "need_qr"

    def _wait_chat_fully_ready(self, timeout: float = 25.0, settle_sec: float = 1.6) -> Dict[str, Any]:
        deadline = time.time() + max(4.0, float(timeout))
        stable_since = 0.0
        syncing_since = 0.0
        logged_sync = False
        reloaded_once = False
        last_st: Dict[str, Any] = {}
        while time.time() < deadline:
            if self._stop_flag or self._shutdown_flag:
                return last_st
            if not self._is_page_alive():
                return {}
            try:
                st = self._page.evaluate(_JS_GET_PAGE_STATE) or {}
                last_st = st
            except Exception:
                time.sleep(0.5)
                continue
            if st.get("loggedIn") and st.get("hasChatInput") and st.get("hasAttachBtn") and not st.get("isSyncing"):
                syncing_since = 0.0
                if stable_since == 0.0:
                    stable_since = time.time()
                if time.time() - stable_since >= settle_sec:
                    self._remember_chat_from_state(st)
                    return st
            else:
                stable_since = 0.0
                if st.get("loggedIn") and not st.get("hasChatInput"):
                    try:
                        self._page.evaluate("""() => {
                          const btn = document.querySelector('#column-center button.chat-input-control-button, .chat-input button.chat-input-control-button');
                          if (btn && btn.offsetParent !== null) {
                            const t = (btn.innerText || btn.textContent || '').trim().toLowerCase();
                            if (t.includes('start') || t.includes('bắt đầu') || t.includes('khởi động') || t.includes('restart')) btn.click();
                          }
                        }""")
                    except Exception:
                        pass
                if st.get("isSyncing"):
                    if syncing_since == 0.0:
                        syncing_since = time.time()
                    if not logged_sync:
                        logged_sync = True
                        self._log("⏳ Telegram Web đang đồng bộ — chờ tải xong hoàn toàn...")
                    if not reloaded_once and (time.time() - syncing_since >= 16.0):
                        reloaded_once = True
                        self._log("↻ Telegram Web kẹt 'Updating...' quá 16s → tự tải lại trang cho mượt...")
                        try:
                            self._page.reload(wait_until="domcontentloaded", timeout=35000)
                        except Exception:
                            pass
                        syncing_since = time.time()
                        deadline = max(deadline, time.time() + 18.0)
                else:
                    syncing_since = 0.0
            time.sleep(0.5)
        return last_st

    def _ensure_browser(self, headless: bool = False, force_relaunch: bool = False) -> bool:
        if self._is_page_alive():
            self._poll_browser_state()
            if not force_relaunch and self._headless_mode == bool(headless) and not self._profile_mismatch():
                try:
                    cur_u = (self._page.url or "").lower()
                    want_u = self._resolve_target_url()
                    if "grokkian2" in cur_u or "9288807864" in cur_u or ("#" not in cur_u):
                        self._page.goto(want_u, wait_until="domcontentloaded", timeout=35000)
                except Exception:
                    pass
                if not self._headless_mode:
                    try:
                        self._page.bring_to_front()
                    except Exception:
                        pass
                return True
            self._close_browser_internal()
            time.sleep(0.4)

        if not self._launch_context(headless=bool(headless)):
            return False

        target_url = self._resolve_target_url()
        try:
            self._page.goto(target_url, wait_until="domcontentloaded", timeout=45000)
        except Exception as exc:
            self._log(f"[!] Lỗi tải Telegram Web K: {exc}")

        if headless:
            readiness = self._wait_headless_ready()
            if readiness == "ready":
                self._poll_browser_state()
                self._log(f"✓ Chrome đang chạy ẨN hoàn toàn — đã sẵn sàng trên '{self._chat_title or DEFAULT_BOT_TITLE}'!")
                return True
            if readiness == "stopped":
                return False
            if readiness == "need_qr":
                self._log("⚠ Chưa đăng nhập Telegram → tự mở cửa sổ Chrome để bạn quét mã QR 1 lần (sau đó sẽ chạy ẩn)!")
            else:
                self._log("⚠ Chưa chọn khung chat Bot → tự mở Chrome để bạn bấm chọn Bot Grok 1 lần!")
            self._close_browser_internal()
            time.sleep(0.4)
            if not self._launch_context(headless=False):
                return False
            try:
                self._page.goto(target_url, wait_until="domcontentloaded", timeout=45000)
            except Exception:
                pass
            self._poll_browser_state()
            return True

        self._log("✓ Đã mở Telegram Web K! Quét QR (nếu lần đầu) — tool tự nhớ đăng nhập cho mọi lần sau.")
        # Auto-click Grok chat once logged in on visible open
        time.sleep(1.2)
        st = self._poll_browser_state()
        if st.get("loggedIn") and not st.get("hasChatInput"):
            try:
                picked = str(
                    self._page.evaluate(_JS_OPEN_CHAT_FROM_LIST, self._last_chat_title or DEFAULT_BOT_TITLE) or ""
                ).strip()
                if picked:
                    self._log(f"↳ Đã tự mở sẵn khung chat '{picked}'!")
                    time.sleep(1.0)
                    self._poll_browser_state()
            except Exception:
                pass
        return True

    def _worker_loop(self) -> None:
        try:
            while not self._shutdown_flag:
                try:
                    cmd, payload = self._cmd_queue.get(timeout=1.4)
                except queue.Empty:
                    self._poll_browser_state()
                    continue

                if cmd == "shutdown":
                    break
                elif cmd == "close_browser":
                    self._close_browser_internal()
                elif cmd == "open_browser":
                    opts = payload or {}
                    # Drain duplicate queued open_browser requests (use latest preference!) so we never relaunch repeatedly
                    while True:
                        try:
                            nxt_cmd, nxt_payload = self._cmd_queue.get_nowait()
                        except queue.Empty:
                            break
                        if nxt_cmd == "open_browser":
                            opts = nxt_payload or opts
                        else:
                            self._cmd_queue.put((nxt_cmd, nxt_payload))
                            break
                    with self._lock:
                        self._browser_launching = True
                    try:
                        self._ensure_browser(
                            headless=bool(opts.get("headless")),
                            force_relaunch=bool(opts.get("force_relaunch")),
                        )
                    finally:
                        with self._lock:
                            self._browser_launching = False
                elif cmd == "run_batch":
                    self._execute_queue()
                    self._poll_browser_state()
        finally:
            self._close_browser_internal()

    # -------------------------------------------------------------------------
    # 8-STEP SEQUENTIAL TELEGRAM WEB K AUTOMATION
    # -------------------------------------------------------------------------
    def _sleep_cancelable(self, sec: float) -> bool:
        end = time.time() + max(0.0, sec)
        while time.time() < end:
            if self._stop_flag or self._shutdown_flag or self._skip_flag:
                return False
            time.sleep(min(0.2, max(0.02, end - time.time())))
        return not (self._stop_flag or self._shutdown_flag or self._skip_flag)

    def _wait_if_paused(self) -> bool:
        while True:
            if self._stop_flag or self._shutdown_flag:
                return False
            with self._lock:
                paused = self._paused
            if not paused:
                return True
            time.sleep(0.35)

    def _snapshot_msgs(self) -> List[Dict[str, Any]]:
        try:
            return list(self._page.evaluate(_JS_SNAPSHOT_MESSAGES) or [])
        except Exception:
            return []

    def _max_mid(self) -> int:
        snaps = self._snapshot_msgs()
        return int(snaps[-1]["mid"]) if snaps else 0

    def _active_chat_locator(self):
        page = self._page
        for sel in (
            "#column-center .chat.active",
            ".chats-container .chat.active",
            "#column-center .chat:visible",
            "#column-center",
        ):
            try:
                loc = page.locator(sel).first
                if loc.count() > 0 and loc.is_visible():
                    return loc
            except Exception:
                continue
        return page

    def _dismiss_stale_overlays(self) -> None:
        page = self._page
        try:
            page.evaluate(
                """() => {
                  const dc = document.querySelector('.drops-container');
                  if (dc) {
                    dc.classList.remove('is-visible');
                    try { dc.dispatchEvent(new DragEvent('dragleave', { bubbles: true })); } catch (e) {}
                  }
                }"""
            )
        except Exception:
            pass
        for _ in range(2):
            try:
                has_any = False
                for sel in (".media-viewer-whole", ".popup.active", ".btn-menu.active"):
                    loc = page.locator(sel).first
                    if loc.count() > 0 and loc.is_visible():
                        has_any = True
                        break
                if not has_any:
                    break
                page.keyboard.press("Escape")
                time.sleep(0.4)
            except Exception:
                break

    def _send_bot_cancel(self) -> bool:
        """Click Telegram Web K's blue 3-line Menu button -> /cancel (fallback: type /cancel + Enter)."""
        try:
            self._dismiss_stale_overlays()
            opened = bool(self._page.evaluate(_JS_CLICK_BLUE_MENU_BTN))
            if opened:
                time.sleep(0.65)
                clicked = bool(self._page.evaluate(_JS_CLICK_MENU_CANCEL_ITEM))
                if clicked:
                    self._log("  ↳ Đã bấm nút 3 gạch xanh → /cancel để làm mới Bot!")
                    time.sleep(0.6)
                    return True
                try:
                    self._page.keyboard.press("Escape")
                    time.sleep(0.25)
                except Exception:
                    pass
        except Exception:
            pass
        return self._send_chat_text("/cancel")

    def _send_chat_text(self, text: str) -> bool:
        try:
            self._dismiss_stale_overlays()
            chat = self._active_chat_locator()
            inp = chat.locator(".chat-input .input-message-input[contenteditable='true']:visible").first
            if inp.count() == 0:
                inp = self._page.locator(".chat-input .input-message-input[contenteditable='true']:visible").first
            inp.wait_for(state="visible", timeout=6000)
            inp.click(timeout=4000)
            time.sleep(0.25)
            self._page.keyboard.insert_text(text)
            time.sleep(0.3)
            self._page.keyboard.press("Enter")
            time.sleep(0.4)
            return True
        except Exception:
            return False

    def _click_mode_menu_option(self, msg: Dict[str, Any]) -> bool:
        for b_idx, b_txt in enumerate(msg.get("btns") or []):
            low = b_txt.lower()
            if "1 ảnh" in low and "nhiều ảnh" not in low:
                self._sleep_cancelable(0.45)
                self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [msg["mid"], b_idx])
                self._log(f"  ↳ Đã bấm '{b_txt}' — sẵn sàng gửi ảnh...")
                self._sleep_cancelable(1.6)
                return True
        return False

    def _step1_open_create_video_mode(self) -> Tuple[str, str]:
        self._dismiss_stale_overlays()
        try:
            self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
            self._sleep_cancelable(0.35)
        except Exception:
            pass

        snaps_now = self._snapshot_msgs()
        if snaps_now and snaps_now[-1].get("isIn"):
            last_kind, _ = classify_bot_text(snaps_now[-1]["text"], snaps_now[-1]["btns"])
            if last_kind == "mode_menu" and self._click_mode_menu_option(snaps_now[-1]):
                return ("ok", "")

        before_mid = self._max_mid()
        clicked = False
        try:
            clicked = bool(self._page.evaluate(_JS_CLICK_REPLY_KEYBOARD_BTN, "tạo video"))
        except Exception:
            clicked = False

        if not clicked:
            try:
                chat = self._active_chat_locator()
                toggle = chat.locator(".chat-input .toggle-reply-markup:visible, .chat-input .reply-markup-toggle:visible").first
                if toggle.count() > 0 and toggle.is_visible():
                    toggle.click(timeout=3000)
                    self._sleep_cancelable(0.8)
                    clicked = bool(self._page.evaluate(_JS_CLICK_REPLY_KEYBOARD_BTN, "tạo video"))
            except Exception:
                pass

        if not clicked:
            return ("no_button", "")

        deadline = time.time() + 14.0
        saw_reply = False
        while time.time() < deadline and not self._stop_flag and not self._skip_flag:
            for msg in reversed(self._snapshot_msgs()):
                if msg["mid"] <= before_mid or not msg["isIn"]:
                    continue
                saw_reply = True
                kind, detail = classify_bot_text(msg["text"], msg["btns"])
                if kind == "quota_exhausted":
                    return ("quota_exhausted", detail or "Hết lượt / Cần gia hạn")
                if kind == "rate_limit":
                    return ("rate_limit", detail or "Bot báo quá tải / quá nhanh")
                if kind == "mode_menu":
                    self._click_mode_menu_option(msg)
                    return ("ok", "")
            self._sleep_cancelable(0.5)

        if self._stop_flag or self._skip_flag:
            return ("stopped", "Đã dừng")
        if saw_reply:
            self._sleep_cancelable(1.0)
            return ("ok", "")
        return ("no_reply", "Bot không phản hồi '🎥 Tạo Video' sau 14s")

    def _find_visible_photo_menu_item(self):
        page = self._page
        for sel in (
            ".btn-menu.active .btn-menu-item:has-text('Photo or Video'):visible",
            ".btn-menu.active .btn-menu-item:has-text('Ảnh hoặc Video'):visible",
            ".btn-menu.active .btn-menu-item:has-text('Hình ảnh hoặc Video'):visible",
            ".btn-menu.was-open .btn-menu-item:has-text('Photo or Video'):visible",
            ".btn-menu.was-open .btn-menu-item:has-text('Ảnh hoặc Video'):visible",
            ".btn-menu.was-open .btn-menu-item:has-text('Hình ảnh hoặc Video'):visible",
            ".btn-menu.active .btn-menu-item:has-text('Photo'):visible",
            ".btn-menu.active .btn-menu-item:has-text('Ảnh'):visible",
            ".btn-menu.active .btn-menu-item:has(.tgico-image):visible",
            ".btn-menu.active .btn-menu-item:has(.icon-photo):visible",
            ".attach-file .btn-menu.active .btn-menu-item:visible",
            ".chat-input .btn-menu.active .btn-menu-item:visible",
            ".btn-menu .btn-menu-item:has-text('Photo or Video'):visible",
            ".btn-menu .btn-menu-item:has-text('Ảnh hoặc Video'):visible",
        ):
            try:
                loc = page.locator(sel).first
                if loc.count() > 0 and loc.is_visible():
                    return loc
            except Exception:
                continue
        return None

    def _paste_or_drop_image_fallback(self, abs_path: str) -> bool:
        """Direct DataTransfer Paste onto Telegram Web K chat (never dispatches dragenter so 'Drop files here' overlay never gets stuck!)."""
        try:
            raw = Path(abs_path).read_bytes()
            b64 = base64.b64encode(raw).decode("ascii")
            mime = mimetypes.guess_type(abs_path)[0] or "image/jpeg"
            fname = os.path.basename(abs_path)
            self._page.evaluate(
                """([b64, mime, fname]) => {
                  const bin = atob(b64);
                  const arr = new Uint8Array(bin.length);
                  for (let i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
                  const file = new File([new Blob([arr], { type: mime })], fname, { type: mime });
                  const inp = document.querySelector('#column-center .chat.active .input-message-input[contenteditable="true"]')
                    || document.querySelector('.chat-input .input-message-input[contenteditable="true"]');
                  if (inp) {
                    inp.focus();
                    const dt = new DataTransfer();
                    dt.items.add(file);
                    try { inp.dispatchEvent(new ClipboardEvent('paste', { bubbles: true, cancelable: true, clipboardData: dt })); } catch (e) {}
                  }
                }""",
                [b64, mime, fname],
            )
            popup = self._page.locator(".popup.active:visible").first
            popup.wait_for(state="visible", timeout=8000)
            return True
        except Exception:
            return False

    def _step2_3_upload_photo_and_prompt(self, img_path: str, prompt_text: str) -> None:
        page = self._page
        abs_path = os.path.abspath(img_path)
        if not os.path.isfile(abs_path):
            raise FileNotFoundError(f"Không thấy file ảnh: {abs_path}")

        before_mid = self._max_mid()
        popup = page.locator(".popup.active:visible").first

        popup_opened = False
        last_err: Optional[Exception] = None
        for open_try in range(1, 4):
            if self._stop_flag or self._skip_flag:
                raise RuntimeError("Đã dừng/bỏ qua")
            self._dismiss_stale_overlays()
            self._sleep_cancelable(0.35)
            try:
                chat = self._active_chat_locator()
                attach_loc = chat.locator(
                    ".chat-input .attach-file:visible, .chat-input .btn-menu-toggle.attach-file:visible"
                ).first
                if attach_loc.count() == 0:
                    attach_loc = page.locator(
                        ".chat-input .attach-file:visible, .chat-input .btn-menu-toggle.attach-file:visible"
                    ).first
                attach_visible = False
                try:
                    attach_loc.wait_for(state="visible", timeout=6000)
                    attach_visible = True
                except Exception:
                    # If chat got closed/blurred (e.g. Escape/reconnect), re-enter bot chat immediately!
                    self._ensure_correct_bot_chat()
                    chat = self._active_chat_locator()
                    attach_loc = chat.locator(
                        ".chat-input .attach-file:visible, .chat-input .btn-menu-toggle.attach-file:visible"
                    ).first
                    if attach_loc.count() == 0:
                        attach_loc = page.locator(
                            ".chat-input .attach-file:visible, .chat-input .btn-menu-toggle.attach-file:visible"
                        ).first
                    try:
                        attach_loc.wait_for(state="visible", timeout=5000)
                        attach_visible = True
                    except Exception:
                        attach_visible = False

                photo_btn = self._find_visible_photo_menu_item() if attach_visible else None
                if attach_visible and photo_btn is None:
                    try:
                        page.mouse.move(12, 12)
                        time.sleep(0.12)
                        attach_loc.hover(timeout=5000)
                    except Exception:
                        pass
                    hover_end = time.time() + 1.2
                    while time.time() < hover_end:
                        photo_btn = self._find_visible_photo_menu_item()
                        if photo_btn is not None:
                            break
                        time.sleep(0.15)

                if attach_visible and photo_btn is None:
                    attach_loc.click(timeout=5000)
                    click_end = time.time() + 2.2
                    while time.time() < click_end:
                        photo_btn = self._find_visible_photo_menu_item()
                        if photo_btn is not None:
                            break
                        time.sleep(0.18)

                if photo_btn is not None:
                    time.sleep(0.25)
                    with page.expect_file_chooser(timeout=10000) as fc_info:
                        photo_btn.click(timeout=5000)
                    fc_info.value.set_files(abs_path)
                    popup.wait_for(state="visible", timeout=18000)
                    popup_opened = True
                    break

                # Fallback: Direct Paste/Drop image onto Telegram Web K (bypasses 📎 menu completely!)
                if self._paste_or_drop_image_fallback(abs_path):
                    popup_opened = True
                    break

                raise RuntimeError(f"Chưa mở được menu 📎 (lần {open_try}/3)")
            except Exception as exc:
                last_err = exc
                self._dismiss_stale_overlays()
                self._sleep_cancelable(1.2)

        if not popup_opened:
            raise RuntimeError(f"Không mở được khung gửi ảnh: {last_err}")

        self._sleep_cancelable(0.85)

        clean_prompt = re.sub(r"\s*\n+\s*", " ", (prompt_text or "").strip())
        if len(clean_prompt) > MAX_CAPTION_CHARS:
            clean_prompt = clean_prompt[:MAX_CAPTION_CHARS].rstrip()

        if clean_prompt:
            cap_input = popup.locator(".input-field-input[contenteditable='true']:visible, [contenteditable='true']:visible").first
            cap_input.wait_for(state="visible", timeout=8000)
            cap_input.click(timeout=5000)
            time.sleep(0.25)
            page.keyboard.insert_text(clean_prompt)
            time.sleep(0.35)
            try:
                cur_txt = (cap_input.inner_text(timeout=2000) or "").strip()
                if len(cur_txt) < min(12, len(clean_prompt)):
                    cap_input.click(force=True, timeout=3000)
                    time.sleep(0.2)
                    page.keyboard.insert_text(clean_prompt)
                    time.sleep(0.35)
            except Exception:
                pass

        def _click_popup_send() -> bool:
            for sel in (
                ".popup.active .btn-send:visible",
                ".popup.active button.btn-primary:visible",
                ".popup.active .popup-send-photo-send:visible",
                ".popup.active .btn-circle.btn-send:visible",
                ".popup.active .tgico-send:visible",
            ):
                loc = page.locator(sel).first
                try:
                    if loc.count() > 0 and loc.is_visible():
                        try:
                            loc.click(timeout=4000)
                        except Exception:
                            loc.click(force=True, timeout=4000)
                        return True
                except Exception:
                    continue
            return False

        time.sleep(0.25)
        if not _click_popup_send():
            page.keyboard.press("Enter")

        close_deadline = time.time() + 10.0
        retried = False
        while time.time() < close_deadline:
            try:
                still_open = popup.count() > 0 and popup.is_visible()
            except Exception:
                still_open = False
            if not still_open:
                break
            if not retried and (close_deadline - time.time() <= 7.0):
                retried = True
                if not _click_popup_send():
                    page.keyboard.press("Enter")
            time.sleep(0.35)

        out_deadline = time.time() + 6.0
        while time.time() < out_deadline:
            if self._max_mid() > before_mid:
                break
            time.sleep(0.35)
        self._sleep_cancelable(0.6)

    def _step4_select_settings_and_confirm(
        self, after_mid: int, fallback_prompt: str
    ) -> Tuple[str, str, int]:
        deadline = time.time() + 34.0
        settings_mid = 0
        sent_followup = False
        wait_tick = 0

        while time.time() < deadline:
            if self._stop_flag or self._skip_flag:
                return ("stopped", "Đã dừng", after_mid)
            wait_tick += 1
            if wait_tick % 4 == 1:
                try:
                    self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
                except Exception:
                    pass
            for msg in reversed(self._snapshot_msgs()):
                if msg["mid"] <= after_mid or not msg["isIn"]:
                    continue
                kind, detail = classify_bot_text(msg["text"], msg["btns"])
                if kind == "settings_menu":
                    settings_mid = msg["mid"]
                    break
                if kind == "need_prompt" and not sent_followup and (fallback_prompt or "").strip():
                    sent_followup = True
                    clean_p = re.sub(r"\s*\n+\s*", " ", fallback_prompt.strip())
                    after_mid = msg["mid"]
                    self._send_chat_text(clean_p)
                    deadline = time.time() + 28.0
                    break
                if kind in ("waiting_ack", "progress"):
                    return ("started", detail, msg["mid"])
                if kind == "quota_exhausted":
                    return ("quota_exhausted", detail or "Hết lượt / Cần gia hạn", msg["mid"])
                if kind == "rate_limit":
                    return ("rate_limit", detail or "Bot báo quá tải", msg["mid"])
                if kind == "failed":
                    return ("failed", detail or "Bot báo lỗi", msg["mid"])
            if settings_mid:
                break
            self._sleep_cancelable(0.55)

        if not settings_mid:
            return ("failed", "Chưa thấy bảng chọn thông số từ Bot (tránh đứng chờ 5 phút)", after_mid)

        self._sleep_cancelable(0.55)
        init_bubble = next((m for m in self._snapshot_msgs() if m["mid"] == settings_mid), None)
        is_nsbot_confirm = bool(
            init_bubble
            and any(
                ("tạo video 720p" in b.lower() or "tạo video 1080p" in b.lower() or "tạo video 2k" in b.lower())
                for b in (init_bubble.get("btns") or [])
            )
        )
        # On NS BOT 'Xác nhận tạo', clicking 720p/1080p/2K STARTS render immediately -> never click quality in toggle loop!
        opts_to_toggle = (
            ("dùng ảnh gốc", self._aspect_ratio, self._eff_duration())
            if is_nsbot_confirm
            else (self._aspect_ratio, self._eff_duration(), self._eff_quality())
        )
        for opt_val in opts_to_toggle:
            if self._stop_flag or self._skip_flag:
                return ("stopped", "Đã dừng", settings_mid)
            bubble = next((m for m in self._snapshot_msgs() if m["mid"] == settings_mid), None)
            if not bubble:
                break
            b_idx, checked = match_setting_button(bubble["btns"], opt_val)
            if b_idx >= 0 and not checked:
                self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [settings_mid, b_idx])
                # Wait up to 3.5s for Bot to edit bubble & confirm checkmark before clicking next button
                tog_end = time.time() + 3.5
                toggled_ok = False
                retried_native = False
                while time.time() < tog_end:
                    if not self._sleep_cancelable(0.45):
                        return ("stopped", "Đã dừng", settings_mid)
                    b_now = next((m for m in self._snapshot_msgs() if m["mid"] == settings_mid), None)
                    if not b_now:
                        toggled_ok = True
                        break
                    _, chk_now = match_setting_button(b_now["btns"], opt_val)
                    if chk_now:
                        toggled_ok = True
                        break
                    if not retried_native and (tog_end - time.time() <= 1.6):
                        retried_native = True
                        try:
                            if bool(self._page.evaluate(_JS_MARK_BUBBLE_INLINE_BTN, [settings_mid, b_idx])):
                                self._page.locator('[data-grok-inline-btn="1"]').first.click(timeout=2500)
                        except Exception:
                            pass
                if not toggled_ok:
                    self._sleep_cancelable(0.4)

        bubble = next((m for m in self._snapshot_msgs() if m["mid"] == settings_mid), None)
        if not bubble:
            return ("failed", "Không thấy bảng thông số để bấm Tạo Video", settings_mid)
        confirm_idx = find_confirm_create_button(bubble["btns"], quality=self._eff_quality())
        if confirm_idx < 0:
            return ("failed", "Không tìm thấy nút Tạo Video trên bảng thông số", settings_mid)

        trigger_mid = self._max_mid()
        self._sleep_cancelable(0.55)
        btn_label = bubble["btns"][confirm_idx]
        confirmed = False
        for click_try in range(1, 4):
            if self._stop_flag or self._skip_flag or self._shutdown_flag:
                return ("stopped", "Đã dừng", trigger_mid)
            # Re-read bubble before each attempt in case button index shifted after settings toggle
            cur_b = next((m for m in self._snapshot_msgs() if m["mid"] == settings_mid), None)
            if cur_b:
                ci = find_confirm_create_button(cur_b["btns"], quality=self._eff_quality())
                if ci >= 0:
                    confirm_idx = ci
                    btn_label = cur_b["btns"][ci]
            if click_try == 1:
                self._log(f"  ↳ Đang bấm '{btn_label}'...")
                # Strategy 1 (proven instant ack on live Telegram Web K): scroll bottom + Playwright real pointer click
                clicked_native = False
                try:
                    self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
                    self._sleep_cancelable(0.25)
                    if bool(self._page.evaluate(_JS_MARK_BUBBLE_INLINE_BTN, [settings_mid, confirm_idx])):
                        loc = self._page.locator('[data-grok-inline-btn="1"]').first
                        if loc.count() > 0:
                            loc.scroll_into_view_if_needed(timeout=3000)
                            loc.click(timeout=4000)
                            clicked_native = True
                except Exception:
                    clicked_native = False
                if not clicked_native:
                    try:
                        self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [settings_mid, confirm_idx])
                    except Exception:
                        pass
            elif click_try == 2:
                self._log(f"  ↻ Chưa thấy Bot nhận lệnh — tự bấm lại '{btn_label}' (lần 2/3, DOM click)...")
                # Strategy 2: clean scrollIntoView + DOM .click()
                try:
                    self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [settings_mid, confirm_idx])
                except Exception:
                    pass
            else:
                self._log(f"  ↻ Tự bấm lại '{btn_label}' (lần 3/3, bấm toạ độ trực tiếp)...")
                # Strategy 3: bounding box mouse click + DOM click
                try:
                    if bool(self._page.evaluate(_JS_MARK_BUBBLE_INLINE_BTN, [settings_mid, confirm_idx])):
                        loc = self._page.locator('[data-grok-inline-btn="1"]').first
                        box = loc.bounding_box(timeout=3000) if loc.count() > 0 else None
                        if box and box["width"] > 4 and box["height"] > 4:
                            self._page.mouse.click(box["x"] + box["width"] / 2.0, box["y"] + box["height"] / 2.0)
                        else:
                            self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [settings_mid, confirm_idx])
                except Exception:
                    try:
                        self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [settings_mid, confirm_idx])
                    except Exception:
                        pass

            # Verify up to 6.5s that the Bot acknowledged (new message OR confirm button disappeared)
            ack_deadline = time.time() + 6.5
            while time.time() < ack_deadline:
                if self._stop_flag or self._skip_flag or self._shutdown_flag:
                    return ("stopped", "Đã dừng", trigger_mid)
                snaps_after = self._snapshot_msgs()
                for m in reversed(snaps_after):
                    if m["mid"] > trigger_mid and m["isIn"]:
                        k_a, d_a = classify_bot_text(m["text"], m["btns"])
                        if k_a == "quota_exhausted":
                            return ("quota_exhausted", d_a or "Hết lượt / Cần gia hạn", trigger_mid)
                        if k_a == "rate_limit":
                            return ("rate_limit", d_a or "Bot báo quá tải", trigger_mid)
                        if k_a == "failed":
                            return ("failed", d_a or "Bot báo lỗi", trigger_mid)
                        if k_a in ("waiting_ack", "progress", "completed") or m["hasVideo"]:
                            confirmed = True
                            break
                if confirmed:
                    break
                cur_b2 = next((m for m in snaps_after if m["mid"] == settings_mid), None)
                if cur_b2 is None or find_confirm_create_button(cur_b2["btns"], quality=self._eff_quality()) < 0:
                    confirmed = True
                    break
                self._sleep_cancelable(0.55)
            if confirmed:
                self._log(f"  ✓ Bot đã nhận lệnh '{btn_label}' — đang render Grok...")
                break

        if not confirmed:
            return ("failed", f"Không bấm được nút '{btn_label}' sau 3 lần thử (tránh treo 5 phút)", trigger_mid)

        try:
            self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
        except Exception:
            pass
        return ("started", "", trigger_mid)

    def _step5_6_wait_for_video_completion(
        self, item: TelePwItem, after_mid: int
    ) -> Tuple[str, int, str]:
        t0 = time.time()
        deadline = t0 + max(120, int(self._timeout_sec))
        first_video_seen_at = 0.0
        video_mid = 0
        last_pct = ""
        tick = 0

        while time.time() < deadline:
            if self._stop_flag or self._shutdown_flag or self._skip_flag:
                return ("stopped", 0, "Đã dừng/bỏ qua")

            if not self._is_page_alive():
                with self._lock:
                    item.message = "🔄 Chrome Telegram vừa tắt — đang tự mở lại nhận video..."
                if not self._recover_dead_browser_if_needed():
                    return ("failed", 0, "Target page, context or browser has been closed")
                self._sleep_cancelable(1.2)

            tick += 1
            if tick % 4 == 0:
                try:
                    self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
                except Exception:
                    pass

            snaps = self._snapshot_msgs()
            completed_seen = False
            sec = int(time.time() - t0)

            for msg in snaps:
                if msg["mid"] <= after_mid or not msg["isIn"]:
                    continue
                if msg["hasVideo"]:
                    video_mid = msg["mid"]
                    if first_video_seen_at == 0.0:
                        first_video_seen_at = time.time()
                kind, detail = classify_bot_text(msg["text"], msg["btns"])
                if kind == "progress":
                    lbl = f"⚡ Đang tạo {detail} ({sec}s)" if detail else f"⚡ Đang render Grok ({sec}s)"
                    with self._lock:
                        item.message = lbl
                    if detail and detail != last_pct:
                        last_pct = detail
                elif kind == "waiting_ack" and not last_pct:
                    with self._lock:
                        item.message = f"⏳ Bot xếp hàng ({sec}s)..."
                elif kind == "completed":
                    completed_seen = True
                elif kind == "quota_exhausted":
                    return ("quota_exhausted", 0, detail or "Hết lượt / Cần gia hạn")
                elif kind == "rate_limit":
                    return ("rate_limit", 0, detail or "Bot báo quá tải")
                elif kind == "failed" and not video_mid:
                    return ("failed", 0, detail or "Bot báo lỗi tạo video")

            if not last_pct and sec > 5:
                with self._lock:
                    if "Đang tạo" not in item.message and "xếp hàng" not in item.message:
                        item.message = f"⚡ Đang render Grok ({sec}s)..."

            if video_mid and (completed_seen or (time.time() - first_video_seen_at >= 3.0)):
                return ("video_ready", video_mid, "")

            if not self._sleep_cancelable(1.6):
                return ("stopped", 0, "Đã dừng/bỏ qua")

        return ("timeout", 0, f"Hết giờ chờ ({self._timeout_sec}s)")

    def _close_media_viewer_hard(self) -> None:
        """Reliably close Telegram Web K media viewer & stale menus WITHOUT ever pressing stray Escape that exits the chat!"""
        page = self._page
        for _ in range(3):
            try:
                has_viewer = page.locator(".media-viewer-whole").count() > 0
                has_menu = page.locator(".btn-menu.contextmenu:visible, .btn-menu.active:visible").count() > 0
                if not has_viewer and not has_menu:
                    break
                if has_viewer:
                    # First click the viewer's own Close button (never closes the chat!)
                    page.evaluate(_JS_CLOSE_MEDIA_VIEWER)
                    time.sleep(0.55)
                    # ONLY press Escape if the Media Viewer is STILL visibly open!
                    if page.locator(".media-viewer-whole:visible").count() > 0:
                        page.keyboard.press("Escape")
                        time.sleep(0.45)
                elif has_menu:
                    # Close context menu ONLY while still visible
                    page.keyboard.press("Escape")
                    time.sleep(0.35)
            except Exception:
                break
        # Wait briefly for closing fade animation to fully unmount
        end_t = time.time() + 1.8
        while time.time() < end_t:
            try:
                if page.locator(".media-viewer-whole:visible").count() == 0:
                    break
            except Exception:
                break
            time.sleep(0.18)

    def _step7_download_video(self, video_mid: int, final_path: Path) -> Path:
        """
        Bulletproof 4-layer video download from Telegram Web K (immune to Playwright
        `Locator.click: Timeout 6000ms` & occluded/headless DOM quirks), with up to
        3 retries on the SAME `video_mid` so a finished Grok video is never wasted!
        """
        page = self._page
        final_path.parent.mkdir(parents=True, exist_ok=True)
        self._sleep_cancelable(1.0)

        last_err: Optional[Exception] = None
        for attempt in range(1, 5):
            if self._stop_flag or self._shutdown_flag or self._skip_flag:
                raise RuntimeError("Đã dừng/bỏ qua")

            if not self._is_page_alive():
                if not self._recover_dead_browser_if_needed():
                    raise RuntimeError("Target page, context or browser has been closed")
            page = self._page

            download = None
            try:
                self._close_media_viewer_hard()
                self._dismiss_stale_overlays()

                # Scroll video bubble to exact safe center & get clamped visible coordinates
                prep = page.evaluate(_JS_PREPARE_VIDEO_TARGET, int(video_mid)) or {}
                if not prep.get("ok"):
                    try:
                        page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
                    except Exception:
                        pass
                    time.sleep(0.7)
                    prep = page.evaluate(_JS_PREPARE_VIDEO_TARGET, int(video_mid)) or {}
                if not prep.get("ok"):
                    raise RuntimeError(f"Không tìm thấy bong bóng video #{video_mid} trong khung chat")

                cx, cy = int(prep["cx"]), int(prep["cy"])
                time.sleep(0.35)

                # --- LAYER 1 (100% ToolGrokTele_Mac vid_target.click first + safe-coord & DOM fallbacks): Open Media Viewer -> ↓ Download ---
                chat_loc = self._active_chat_locator()
                bub_loc = chat_loc.locator(f'.bubble[data-mid="{video_mid}"]').first
                if bub_loc.count() == 0:
                    bub_loc = page.locator(f'.bubble[data-mid="{video_mid}"]').first
                vid_loc = bub_loc.locator(".attachment, .media-container, video, .video-play").first

                viewer = page.locator(".media-viewer-whole").first
                opened_viewer = False
                try:
                    for open_i in range(3):
                        if open_i == 0:
                            try:
                                bub_loc.scroll_into_view_if_needed(timeout=5000)
                                time.sleep(0.25)
                                vid_loc.click(timeout=5000)
                            except Exception:
                                page.mouse.click(cx, cy)
                        elif open_i == 1:
                            page.mouse.click(cx, cy)
                        else:
                            page.evaluate(
                                "() => { const el = document.querySelector('[data-grok-vid-target=\"1\"]'); if (el) el.click(); }"
                            )
                        try:
                            viewer.wait_for(state="visible", timeout=6500)
                            opened_viewer = True
                            break
                        except Exception:
                            time.sleep(0.55)

                    if opened_viewer:
                        time.sleep(0.85)
                        found_mv = bool(page.evaluate(_JS_FIND_MEDIA_VIEWER_DOWNLOAD))
                        if found_mv:
                            dl_btn = page.locator('.media-viewer-whole [data-grok-dl-btn="1"]').first
                            with page.expect_download(timeout=180000) as dl_info:
                                try:
                                    dl_btn.click(force=True, timeout=6000)
                                except Exception:
                                    page.evaluate("() => { const b = document.querySelector('.media-viewer-whole [data-grok-dl-btn=\"1\"]'); if (b) b.click(); }")
                            download = dl_info.value

                        # --- LAYER 2: Direct <video src> while Media Viewer is open ---
                        if download is None:
                            vsrc = str(page.evaluate(_JS_EXTRACT_VIDEO_SRC, int(video_mid)) or "").strip()
                            if vsrc:
                                self._log("  ↳ Dùng chế độ tải trực tiếp luồng MP4 từ Media Viewer...")
                                with page.expect_download(timeout=180000) as dl_info:
                                    page.evaluate(_JS_TRIGGER_DIRECT_DOWNLOAD, [vsrc, final_path.name])
                                download = dl_info.value
                except Exception as exc_mv:
                    self._log(f"  ↳ Chuyển sang menu chuột phải tải video (lần {attempt}: {str(exc_mv)[:55]})...")
                finally:
                    self._close_media_viewer_hard()

                # --- LAYER 3: ToolGrokTele_Mac right-click + safe coordinate Context Menu -> Download ---
                if download is None:
                    try:
                        prep = page.evaluate(_JS_PREPARE_VIDEO_TARGET, int(video_mid)) or prep
                        cx, cy = int(prep.get("cx", cx)), int(prep.get("cy", cy))
                        time.sleep(0.3)
                        try:
                            vid_loc.click(button="right", timeout=4000)
                        except Exception:
                            page.mouse.click(cx, cy, button="right")
                        time.sleep(0.55)
                        found_ctx = bool(page.evaluate(_JS_FIND_CONTEXT_DOWNLOAD))
                        if not found_ctx:
                            page.evaluate(_JS_DISPATCH_CONTEXTMENU, [cx, cy])
                            time.sleep(0.55)
                            found_ctx = bool(page.evaluate(_JS_FIND_CONTEXT_DOWNLOAD))
                        if found_ctx:
                            ctx_dl = page.locator('[data-grok-ctx-dl="1"]').first
                            with page.expect_download(timeout=180000) as dl_info:
                                try:
                                    ctx_dl.click(force=True, timeout=5000)
                                except Exception:
                                    page.evaluate("() => { const el = document.querySelector('[data-grok-ctx-dl=\"1\"]'); if (el) el.click(); }")
                            download = dl_info.value
                    except Exception:
                        try:
                            page.keyboard.press("Escape")
                            time.sleep(0.3)
                        except Exception:
                            pass

                # --- LAYER 4: Direct bubble <video src> download if still None ---
                if download is None:
                    vsrc = str(page.evaluate(_JS_EXTRACT_VIDEO_SRC, int(video_mid)) or "").strip()
                    if vsrc:
                        self._log("  ↳ Dùng dự phòng tải trực tiếp video từ khung chat...")
                        with page.expect_download(timeout=180000) as dl_info:
                            page.evaluate(_JS_TRIGGER_DIRECT_DOWNLOAD, [vsrc, final_path.name])
                        download = dl_info.value

                if download is None:
                    raise RuntimeError("Không bấm được nút tải video trên Telegram Web K")

                part_path = final_path.with_suffix(".mp4.part")
                download.save_as(str(part_path))
                if not part_path.is_file() or part_path.stat().st_size < 20000:
                    try:
                        part_path.unlink(missing_ok=True)
                    except Exception:
                        pass
                    raise RuntimeError("File video tải về chưa hợp lệ hoặc quá nhỏ.")
                shutil.move(str(part_path), str(final_path))
                return final_path

            except Exception as exc:
                last_err = exc
                self._close_media_viewer_hard()
                if attempt < 4 and not self._stop_flag and not self._shutdown_flag and not self._skip_flag:
                    self._log(f"  ↻ Thử tải lại video #{video_mid} (lần {attempt + 1}/4)...")
                    if attempt == 3:
                        # Root fix: Telegram's media cache (Service Worker) gets clogged after many heavy videos.
                        # Fully restart Chrome + wipe ONLY media caches (login kept) then download the SAME video.
                        self._log("  🧹 Tắt hẳn & mở lại Chrome Telegram + dọn bộ nhớ đệm video (giữ đăng nhập) rồi tải lại đúng video vừa tạo...")
                        self._hard_restart_browser_clean_cache()
                        page = self._page
                    elif attempt == 2:
                        # After Mac/Win sleep or browser crash, refresh Telegram Web K ONCE and still download the SAME finished video_mid!
                        self._log("  ↻ Tự làm mới trang Telegram Web K rồi tải tiếp đúng video vừa tạo...")
                        try:
                            if not self._is_page_alive():
                                self._recover_dead_browser_if_needed()
                            else:
                                self._page.goto(self._resolve_target_url(), wait_until="domcontentloaded", timeout=35000)
                                self._wait_chat_fully_ready(timeout=20.0, settle_sec=1.5)
                                self._ensure_correct_bot_chat()
                            page = self._page
                        except Exception:
                            pass
                    try:
                        page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
                    except Exception:
                        pass
                    self._sleep_cancelable(1.6)
                else:
                    break

        raise RuntimeError(f"Tải video từ Telegram thất bại sau 4 lần thử: {last_err}")

    def _hard_restart_browser_clean_cache(self) -> bool:
        """Close Chrome completely, wipe only media/Service-Worker caches (login kept), relaunch & re-enter Bot chat."""
        with self._lock:
            want_headless = self._headless_pref
        try:
            self._close_browser_internal()
        except Exception:
            pass
        # Wait for Chrome to release its profile lock before cleaning
        lock_deadline = time.time() + 6.0
        while time.time() < lock_deadline:
            if not (self._profile_dir / "SingletonLock").exists() and not (self._profile_dir / "lockfile").exists():
                break
            time.sleep(0.4)
        try:
            reclaimed = clean_tele_profile_caches(self._profile_dir, min_total_mb=0.0)
            if reclaimed > 0:
                self._log(f"  🧹 Đã dọn {reclaimed:.0f} MB bộ nhớ đệm video Telegram (giữ nguyên đăng nhập).")
        except Exception:
            pass
        try:
            ok = self._ensure_browser(headless=want_headless, force_relaunch=True)
            if not ok or not self._is_page_alive():
                return False
            self._wait_chat_fully_ready(timeout=30.0, settle_sec=2.0)
            st = self._ensure_correct_bot_chat()
            return bool(st.get("hasChatInput"))
        except Exception:
            return False

    def _wait_for_bot_message(
        self, after_mid: int, matcher: Callable[[Dict[str, Any]], bool], timeout: float = 20.0
    ) -> Tuple[str, Optional[Dict[str, Any]], str]:
        """Wait for an incoming bot message after `after_mid` satisfying `matcher(msg)`."""
        deadline = time.time() + max(3.0, float(timeout))
        while time.time() < deadline:
            if self._stop_flag or self._shutdown_flag or self._skip_flag:
                return ("stopped", None, "Đã dừng/bỏ qua")
            for msg in reversed(self._snapshot_msgs()):
                if msg["mid"] <= after_mid or not msg["isIn"]:
                    continue
                kind, detail = classify_bot_text(msg["text"], msg["btns"])
                if kind == "quota_exhausted":
                    return ("quota_exhausted", msg, detail or "Hết lượt / Cần mua thêm gói")
                if kind == "rate_limit":
                    return ("rate_limit", msg, detail or "Bot báo quá tải")
                if matcher(msg):
                    return ("ok", msg, "")
            self._sleep_cancelable(0.45)
        return ("timeout", None, "Bot phản hồi chậm hoặc chưa hiện menu tiếp theo")

    def _ensure_correct_bot_chat(self) -> Dict[str, Any]:
        """Make sure the open Telegram Web K chat matches the user's selected `self._bot_profile`."""
        spec = BOT_PROFILES.get(self._bot_profile, BOT_PROFILES["grok_studio"])
        kws = tuple(spec["chat_keywords"])
        if self._bot_profile == "grok_custom":
            if self._custom_bot_username:
                kws = tuple(k for k in (self._custom_bot_title.strip().lower(),) if k)
            else:
                kws = tuple(BOT_PROFILES["grok_studio"]["chat_keywords"])
        if self._bot_profile == "grok_studio" or (self._bot_profile == "grok_custom" and not self._custom_bot_username):
            extra_t = self._last_chat_title.strip().lower()
            if extra_t and "unlimited 2" not in extra_t and "studio 2" not in extra_t and extra_t not in kws:
                kws = kws + (extra_t,)
        st = self._poll_browser_state()
        cur_title = str(st.get("peerTitle") or "").lower()
        cur_url = str(st.get("url") or "").lower()
        is_bot1_url = ("@grokkian4_bot" in cur_url) and (
            self._bot_profile == "grok_studio" or (self._bot_profile == "grok_custom" and not self._custom_bot_username)
        )
        if st.get("hasChatInput") and st.get("hasAttachBtn") and (is_bot1_url or any(k in cur_title for k in kws)):
            return st
        if (
            self._bot_profile == "grok_custom"
            and self._custom_bot_username
            and st.get("hasChatInput")
            and st.get("hasAttachBtn")
            and f"@{self._custom_bot_username.lower()}" in cur_url
        ):
            return st
        for kw in kws:
            try:
                picked = str(self._page.evaluate(_JS_OPEN_CHAT_FROM_LIST, kw) or "").strip()
                if picked:
                    self._log(f"↳ Đang tự chuyển sang khung chat '{picked}'...")
                    # Telegram Web K uses real mousedown on chatlist items -> follow up with Playwright native click if needed
                    time.sleep(0.6)
                    st_now = self._poll_browser_state()
                    if not st_now.get("hasChatInput"):
                        try:
                            loc = self._page.locator('[data-grok-open-chat="1"]').first
                            if loc.count() > 0 and loc.is_visible():
                                loc.click(timeout=4000)
                        except Exception:
                            pass
                    st = self._wait_chat_fully_ready(timeout=12.0, settle_sec=1.3)
                    cur_title = str(st.get("peerTitle") or "").lower()
                    if st.get("hasChatInput") and any(k in cur_title for k in kws):
                        return st
            except Exception:
                pass
        # Final fallback for Bot 1: navigate directly to remembered Bot URL (#@GrokKian2_bot / #9288807864)
        if self._bot_profile in ("grok_studio", "grok_custom"):
            try:
                target_url = self._resolve_target_url()
                self._log(f"↳ Tự mở thẳng link Bot '{target_url}'...")
                self._page.goto(target_url, wait_until="domcontentloaded", timeout=35000)
                st = self._wait_chat_fully_ready(timeout=18.0, settle_sec=1.5)
                if st.get("hasChatInput"):
                    return st
            except Exception:
                pass
        return st

    def _run_one_nsbot_clip(self, item: TelePwItem) -> Tuple[str, int, str]:
        """
        Execute the full NS BOT (|2| BOT Tạo Ảnh & Video) pipeline for BOTH:
          - `nsbot_grok`: Tạo Video AI -> GROK -> Ảnh->Video -> Chế độ đơn -> Thời lượng -> Gửi ảnh -> Dán prompt -> Xác nhận tạo (720p/1080p/2K)
          - `nsbot_omni`: Tạo Video AI -> OMNI 1.2/VEO 3 -> 4/5/6. Ảnh 10s/15s/30s -> Chế độ đơn -> Gửi ảnh -> Dán prompt -> Xác nhận tạo (720p/1080p/2K)
        Returns `(outcome, video_mid, detail)` where outcome is `"video_ready"` | `"quota_exhausted"` | `"rate_limit"` | `"failed"` | `"stopped"`.
        """
        self._dismiss_stale_overlays()
        try:
            self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
            self._sleep_cancelable(0.35)
        except Exception:
            pass

        # Step A: Open tool picker ('Tạo Video AI' reply button -> or /start)
        with self._lock:
            item.message = "📋 Mở menu Tạo Video AI..."
        before_mid = self._max_mid()
        tool_msg = None

        # Check if latest Bot message ALREADY shows the tool buttons
        snaps_now = self._snapshot_msgs()
        if snaps_now and snaps_now[-1].get("isIn") and find_nsbot_tool_button(snaps_now[-1]["btns"], self._bot_profile) >= 0:
            tool_msg = snaps_now[-1]
        else:
            clicked = False
            try:
                clicked = bool(self._page.evaluate(_JS_CLICK_REPLY_KEYBOARD_BTN, "tạo video ai"))
            except Exception:
                clicked = False
            if not clicked:
                try:
                    chat = self._active_chat_locator()
                    toggle = chat.locator(".chat-input .toggle-reply-markup:visible, .chat-input .reply-markup-toggle:visible").first
                    if toggle.count() > 0 and toggle.is_visible():
                        toggle.click(timeout=3000)
                        self._sleep_cancelable(0.75)
                        clicked = bool(self._page.evaluate(_JS_CLICK_REPLY_KEYBOARD_BTN, "tạo video ai"))
                except Exception:
                    pass
            if not clicked:
                self._send_chat_text("/start")
            out, msg, det = self._wait_for_bot_message(
                before_mid, lambda m: find_nsbot_tool_button(m["btns"], self._bot_profile) >= 0, timeout=18.0
            )
            if out != "ok" or not msg:
                return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or "Không thấy nút chọn công cụ GROK / OMNI")
            tool_msg = msg

        # Click 'Tạo video bằng GROK' or 'Tạo video OMNI 1.2 / VEO 3'
        tool_idx = find_nsbot_tool_button(tool_msg["btns"], self._bot_profile)
        after_tool_mid = self._max_mid()
        self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [tool_msg["mid"], tool_idx])
        self._log(f"  ↳ Đã bấm '{tool_msg['btns'][tool_idx]}'")
        self._sleep_cancelable(0.7)

        if self._bot_profile == "nsbot_omni":
            # OMNI Step B1: Wait for 'Chọn kiểu video & thời lượng' (4. Ảnh 10s / 5. Ảnh 15s / 6. Ảnh 30s)
            out, o_msg, det = self._wait_for_bot_message(
                after_tool_mid,
                lambda m: find_nsbot_omni_type_duration_button(m["btns"], self._eff_duration()) >= 0,
                timeout=18.0,
            )
            if out != "ok" or not o_msg:
                return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or "Không thấy menu chọn Ảnh 10s/15s/30s của OMNI")
            b_idx = find_nsbot_omni_type_duration_button(o_msg["btns"], self._eff_duration())
            after_type_mid = self._max_mid()
            self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [o_msg["mid"], b_idx])
            self._log(f"  ↳ OMNI: Đã chọn '{o_msg['btns'][b_idx]}'")
            self._sleep_cancelable(0.7)

            # OMNI Step B2: Wait for 'Chọn chế độ tạo video' -> '1. Chế độ đơn'
            out, m_msg, det = self._wait_for_bot_message(
                after_type_mid,
                lambda m: find_nsbot_single_mode_button(m["btns"]) >= 0,
                timeout=18.0,
            )
            if out != "ok" or not m_msg:
                return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or "Không thấy nút Chế độ đơn của OMNI")
            sm_idx = find_nsbot_single_mode_button(m_msg["btns"])
            self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [m_msg["mid"], sm_idx])
            self._sleep_cancelable(1.2)
        else:
            # GROK Step B1: Wait for 'TẠO VIDEO BẰNG GROK' -> '2. Ảnh -> Video'
            out, g_msg, det = self._wait_for_bot_message(
                after_tool_mid,
                lambda m: find_nsbot_grok_type_button(m["btns"]) >= 0,
                timeout=18.0,
            )
            if out != "ok" or not g_msg:
                return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or "Không thấy nút '2. Ảnh → Video'")
            g_idx = find_nsbot_grok_type_button(g_msg["btns"])
            after_g_mid = self._max_mid()
            self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [g_msg["mid"], g_idx])
            self._sleep_cancelable(0.7)

            # GROK Step B2: Wait for 'Chọn chế độ tạo video' -> '1. Chế độ đơn'
            out, m_msg, det = self._wait_for_bot_message(
                after_g_mid,
                lambda m: find_nsbot_single_mode_button(m["btns"]) >= 0,
                timeout=18.0,
            )
            if out != "ok" or not m_msg:
                return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or "Không thấy nút Chế độ đơn")
            sm_idx = find_nsbot_single_mode_button(m_msg["btns"])
            after_m_mid = self._max_mid()
            self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [m_msg["mid"], sm_idx])
            self._sleep_cancelable(0.7)

            # GROK Step B3: Wait for 'Chọn thời lượng video' -> click '6 giây' / '10 giây' / '15 giây' ...
            out, d_msg, det = self._wait_for_bot_message(
                after_m_mid,
                lambda m: find_nsbot_duration_button(m["btns"], self._eff_duration()) >= 0,
                timeout=18.0,
            )
            if out != "ok" or not d_msg:
                return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or f"Không thấy nút chọn thời lượng {self._eff_duration()}")
            d_idx = find_nsbot_duration_button(d_msg["btns"], self._eff_duration())
            self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [d_msg["mid"], d_idx])
            self._log(f"  ↳ NS GROK: Đã chọn '{d_msg['btns'][d_idx]}'")
            self._sleep_cancelable(1.2)

        # Step C: Upload photo WITH prompt caption (NS BOT fast-path jumps straight to 'Xác nhận tạo'!)
        # If NS BOT still asks 'Dán prompt của tôi', Step D handles that automatically too!
        before_upload_mid = self._max_mid()
        with self._lock:
            item.message = "📎 Đang gửi ảnh & prompt lên NS BOT..."
        self._step2_3_upload_photo_and_prompt(item.image_path, item.prompt)

        # Step D: Wait for EITHER 'Xác nhận tạo' directly OR 'Dán prompt của tôi'
        with self._lock:
            item.message = "⚙ Chờ NS BOT xác nhận ảnh & prompt..."
        out, p_msg, det = self._wait_for_bot_message(
            before_upload_mid,
            lambda m: (
                ("xác nhận tạo" in (m["text"] or "").lower())
                or (find_nsbot_confirm_quality_button(m["btns"], self._eff_quality()) >= 0)
                or (find_nsbot_paste_prompt_button(m["btns"]) >= 0)
            ),
            timeout=25.0,
        )
        if out != "ok" or not p_msg:
            return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or "Không thấy phản hồi từ NS BOT sau khi gửi ảnh")

        c_msg = None
        if ("xác nhận tạo" in (p_msg["text"] or "").lower()) or (find_nsbot_confirm_quality_button(p_msg["btns"], self._eff_quality()) >= 0):
            # Fast-path: NS BOT already accepted caption and jumped straight to 'Xác nhận tạo'!
            c_msg = p_msg
        else:
            p_idx = find_nsbot_paste_prompt_button(p_msg["btns"])
            after_paste_mid = self._max_mid()
            self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [p_msg["mid"], p_idx])
            self._sleep_cancelable(0.9)

            self._wait_for_bot_message(
                after_paste_mid,
                lambda m: "dán prompt" in (m["text"] or "").lower() or "prompt của bạn" in (m["text"] or "").lower(),
                timeout=10.0,
            )
            before_prompt_mid = self._max_mid()
            clean_p = re.sub(r"\s*\n+\s*", " ", (item.prompt or "").strip())
            if len(clean_p) > MAX_CAPTION_CHARS:
                clean_p = clean_p[:MAX_CAPTION_CHARS].rstrip()
            with self._lock:
                item.message = "📝 Đang gửi câu lệnh Prompt..."
            if not self._send_chat_text(clean_p):
                return ("failed", 0, "Không gửi được câu lệnh Prompt vào khung chat")

            with self._lock:
                item.message = "⚙ Xác nhận thông số & bấm Tạo video..."
            out, c_msg, det = self._wait_for_bot_message(
                before_prompt_mid,
                lambda m: ("xác nhận tạo" in (m["text"] or "").lower()) or (find_nsbot_confirm_quality_button(m["btns"], self._eff_quality()) >= 0),
                timeout=25.0,
            )
            if out != "ok" or not c_msg:
                return (out if out in ("quota_exhausted", "rate_limit", "stopped") else "failed", 0, det or "Không thấy bảng 'Xác nhận tạo'")

        # Step E: Check ratio & duration from message TEXT (NS BOT uses Telegram Custom Emoji <canvas>/<span>
        # for green checkmarks AND replaces/re-edits the bubble when toggled!).
        # 'Dùng ảnh gốc tải lên' & 'Dọc 9:16' are already ON by default — ONLY click if user chose something different!
        def _find_latest_confirm_bubble(min_mid: int) -> Optional[Dict[str, Any]]:
            snaps = self._snapshot_msgs()
            exact = next((m for m in snaps if m["mid"] == min_mid and find_nsbot_confirm_quality_button(m["btns"], self._eff_quality()) >= 0), None)
            if exact:
                return exact
            for m in reversed(snaps):
                if m["mid"] >= min_mid and m["isIn"] and (
                    ("xác nhận tạo" in (m["text"] or "").lower())
                    or (find_nsbot_confirm_quality_button(m["btns"], self._eff_quality()) >= 0)
                ):
                    return m
            return None

        c_mid = c_msg["mid"]
        bubble = _find_latest_confirm_bubble(c_mid) or c_msg
        b_text_low = (bubble.get("text") or "").lower()

        # Only toggle aspect ratio if user explicitly wants 16:9 (9:16 / theo ảnh gốc is default)
        want_ar = str(self._aspect_ratio or "9:16").strip()
        if want_ar == "16:9" and "16:9" not in b_text_low:
            b_idx, checked = match_setting_button(bubble["btns"], "16:9")
            if b_idx >= 0 and not checked:
                self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [bubble["mid"], b_idx])
                self._sleep_cancelable(1.3)
                bubble = _find_latest_confirm_bubble(c_mid) or bubble
                b_text_low = (bubble.get("text") or "").lower()

        # Only toggle duration if the chosen duration (e.g. '10 giây') is NOT already shown in message text
        m_dur = re.search(r"(\d+)", str(self._eff_duration() or "10"))
        dur_num = m_dur.group(1) if m_dur else "10"
        if f"{dur_num} giây" not in b_text_low and f"{dur_num}s" not in b_text_low:
            b_idx, checked = match_setting_button(bubble["btns"], f"{dur_num}s")
            if b_idx >= 0 and not checked:
                self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [bubble["mid"], b_idx])
                self._sleep_cancelable(1.3)
                bubble = _find_latest_confirm_bubble(c_mid) or bubble

        try:
            self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
            self._sleep_cancelable(0.25)
        except Exception:
            pass
        bubble = _find_latest_confirm_bubble(c_mid) or bubble
        q_idx = find_nsbot_confirm_quality_button(bubble["btns"], self._eff_quality())
        if q_idx < 0:
            return ("failed", 0, f"Không thấy nút tạo video ({self._eff_quality()}) trên bảng Xác nhận tạo")

        trigger_mid = self._max_mid()
        self._page.evaluate(_JS_CLICK_BUBBLE_INLINE_BTN, [bubble["mid"], q_idx])
        self._log(f"  ↳ Đã bấm '{bubble['btns'][q_idx]}' — đang đợi NS BOT render...")
        self._sleep_cancelable(1.4)
        try:
            self._page.evaluate(_JS_SCROLL_CHAT_BOTTOM)
        except Exception:
            pass

        # Step F: Wait for video completion (reuses shared completion watcher!)
        return self._step5_6_wait_for_video_completion(item, trigger_mid)

    def _next_pending_item(self) -> Optional[TelePwItem]:
        with self._lock:
            for it in self._items:
                if it.status == "pending":
                    return it
            if self._auto_retry_end and not self._stop_flag and not self._cancelled:
                retry_list = [it for it in self._items if it.status == "error" and it.retries < 1]
                if retry_list:
                    for it in retry_list:
                        it.status = "pending"
                        it.retries += 1
                        it.message = "↻ Tự tạo lại vòng 2..."
                    self._logs.append(
                        f"[{time.strftime('%H:%M:%S')}] ↻ Đã xong vòng 1 — tự động tạo lại {len(retry_list)} video bị lỗi!"
                    )
                    return retry_list[0]
            return None

    def _wait_for_network_if_offline(self) -> bool:
        """If Wi-Fi/internet drops mid-batch, wait patiently (up to 45m) until online & reload Telegram cleanly."""
        if not self._is_page_alive():
            return True
        try:
            net = self._page.evaluate(
                """() => {
                  const online = navigator.onLine !== false;
                  const topTxt = ((document.querySelector('.chat-info, .topbar, #column-left .sidebar-header') || {}).innerText || '').toLowerCase();
                  const waitingNet = topTxt.includes('waiting for network') || topTxt.includes('đang chờ mạng');
                  return { online, waitingNet };
                }"""
            ) or {}
        except Exception:
            return True
        if net.get("online", True) and not net.get("waitingNet", False):
            return True

        self._log("📡 Phát hiện mất mạng Wi-Fi — đang tự chờ có mạng lại để chạy tiếp (không làm lỗi clip)...")
        wait_until = time.time() + 2700.0  # up to 45 minutes
        while time.time() < wait_until and not self._stop_flag and not self._shutdown_flag:
            if not self._sleep_cancelable(5.0):
                return False
            if not self._is_page_alive():
                if self._recover_dead_browser_if_needed():
                    return True
                continue
            try:
                net2 = self._page.evaluate(
                    """() => {
                      const online = navigator.onLine !== false;
                      const topTxt = ((document.querySelector('.chat-info, .topbar, #column-left .sidebar-header') || {}).innerText || '').toLowerCase();
                      const waitingNet = topTxt.includes('waiting for network') || topTxt.includes('đang chờ mạng');
                      return { online, waitingNet };
                    }"""
                ) or {}
                if net2.get("online", True) and not net2.get("waitingNet", False):
                    self._log("📶 Đã có mạng Wi-Fi trở lại! Đang tải lại Telegram Web K để chạy tiếp...")
                    try:
                        self._page.goto(self._resolve_target_url(), wait_until="domcontentloaded", timeout=35000)
                        self._wait_chat_fully_ready(timeout=28.0, settle_sec=1.8)
                        self._ensure_correct_bot_chat()
                    except Exception:
                        pass
                    return True
            except Exception:
                continue
        return False

    def _recover_dead_browser_if_needed(self) -> bool:
        """If Playwright Chrome/page was closed or crashed mid-batch, automatically relaunch & re-enter Bot chat."""
        if self._is_page_alive():
            return True
        with self._lock:
            want_headless = self._headless_pref
        self._log("🔄 Cửa sổ Chrome Telegram bị đóng/mất kết nối — đang tự mở lại & vào đúng khung chat Bot...")
        ok = self._ensure_browser(headless=want_headless, force_relaunch=True)
        if not ok or not self._is_page_alive():
            return False
        st = self._wait_chat_fully_ready(timeout=28.0, settle_sec=1.8)
        if not st.get("loggedIn"):
            return False
        st = self._ensure_correct_bot_chat()
        return bool(st.get("hasChatInput"))

    def _execute_queue(self) -> None:
        self._executing = True
        try:
            # Ensure browser is open & matches user's Hidden/Visible preference (just like ToolGrokTele_Mac!)
            with self._lock:
                want_headless = self._headless_pref
            need_mode_switch = self._is_page_alive() and ((self._headless_mode != want_headless) or self._profile_mismatch())
            if not self._is_page_alive() or need_mode_switch:
                ok = self._ensure_browser(headless=want_headless, force_relaunch=need_mode_switch)
                if not ok:
                    self.pause("Không mở được trình duyệt Chrome Telegram Web K.")
                    return

            # Wait up to 90s if user needs to scan QR on visible Chrome
            st = self._wait_chat_fully_ready(timeout=25.0, settle_sec=1.8)
            if not st.get("loggedIn"):
                self._log("⏳ Chưa thấy đăng nhập Telegram — vui lòng quét mã QR trên cửa sổ Chrome Telegram (đợi tối đa 90s)...")
                qr_deadline = time.time() + 90.0
                while time.time() < qr_deadline and not self._stop_flag and not self._shutdown_flag:
                    st = self._poll_browser_state()
                    if st.get("loggedIn"):
                        break
                    time.sleep(1.0)
                if not st.get("loggedIn"):
                    self.pause("Chưa đăng nhập Telegram Web K (hãy quét QR trên cửa sổ Chrome rồi bấm Tiếp tục).")
                    return

            st = self._ensure_correct_bot_chat()

            if not st.get("hasChatInput"):
                bp_label = self._bot_label()
                self.pause(f"Hãy bấm mở khung chat '{bp_label}' trên cửa sổ Chrome Telegram rồi bấm Tiếp tục.")
                return

            self._poll_browser_state()
            self._consecutive_fails = 0
            clips_since_reload = 0
            clips_since_hard_restart = 0

            while not self._stop_flag and not self._shutdown_flag:
                if not self._wait_if_paused():
                    break
                if not self._wait_for_network_if_offline():
                    if not self._stop_flag and not self._shutdown_flag:
                        self.pause("Mất mạng Wi-Fi quá lâu — hãy kiểm tra kết nối mạng rồi bấm Tiếp tục.")
                    continue
                if clips_since_hard_restart >= HARD_RESTART_EVERY_CLIPS:
                    # PREVENTIVE: Telegram's video cache clogs after ~30-40 heavy clips -> restart Chrome & wipe cache BEFORE it breaks
                    clips_since_hard_restart = 0
                    clips_since_reload = 0
                    self._log(f"🧹 Bảo trì định kỳ sau {HARD_RESTART_EVERY_CLIPS} clip: tắt & mở lại Chrome Telegram + dọn bộ nhớ đệm video (giữ đăng nhập) để không bao giờ nghẹt tải video...")
                    if not self._hard_restart_browser_clean_cache():
                        if not self._recover_dead_browser_if_needed():
                            self.pause("Không mở lại được Chrome Telegram sau khi bảo trì — hãy bấm 'Mở Telegram Web K' rồi bấm Tiếp tục.")
                            continue
                    self._log("  ✓ Bảo trì xong — chạy tiếp lô với Chrome sạch.")
                elif clips_since_reload >= 12 and self._is_page_alive():
                    clips_since_reload = 0
                    self._log("🧹 Tự làm mới nhẹ Telegram Web K sau 12 clip để xả RAM & tránh sập Chrome...")
                    try:
                        self._page.goto(self._resolve_target_url(), wait_until="domcontentloaded", timeout=35000)
                        self._wait_chat_fully_ready(timeout=25.0, settle_sec=1.6)
                        self._ensure_correct_bot_chat()
                    except Exception:
                        self._recover_dead_browser_if_needed()
                # Guard against low disk space BEFORE sending to Bot (saves Bot quota & avoids canceled downloads!)
                free_out_mb = _free_disk_mb(self._output_dir)
                free_home_mb = _free_disk_mb(str(self._profile_dir))
                min_free_mb = min(
                    [v for v in (free_out_mb, free_home_mb) if v >= 0.0],
                    default=-1.0,
                )
                if 0.0 <= min_free_mb < MIN_FREE_DISK_MB:
                    self.pause(
                        f"Ổ cứng sắp đầy (chỉ còn {int(min_free_mb)} MB trống)! "
                        f"Hãy dọn trống vài GB rồi bấm Tiếp tục để tránh lỗi tải video."
                    )
                    continue

                item = self._next_pending_item()
                if item is None:
                    break

                self._skip_flag = False
                t_start = time.time()
                with self._lock:
                    item.status = "running"
                    item.started_at = t_start
                    item.message = "📤 Đang chuẩn bị gửi ảnh..."
                    total_n = len(self._items)
                    self._run_item_duration = (item.duration or "").strip() or self._duration
                    self._run_item_quality = (item.quality or "").strip() or self._quality

                self._log(f"[{item.index + 1}/{total_n}] Bắt đầu tạo clip: {item.image_name} ({self._eff_duration()} • {self._eff_quality()})")
                # Immediate 1x in-place retry on transient errors (learned from ToolGrokTele_Mac!)
                max_inline_attempts = 2
                clip_succeeded = False
                quota_paused = False
                disk_paused = False
                browser_paused = False
                last_err_s = ""
                for inline_try in range(1, max_inline_attempts + 1):
                    if self._stop_flag or self._shutdown_flag or self._skip_flag:
                        break
                    vid_mid = 0
                    # Bot already rendered this clip earlier but download failed -> re-download it first (0 Grok quota!)
                    if item.pending_video_mid and inline_try == 1:
                        pmid = int(item.pending_video_mid)
                        with self._lock:
                            item.pending_video_mid = 0
                            item.message = "💾 Đang tải lại video Bot đã tạo sẵn (không tốn lượt Grok)..."
                        self._log(f"  💾 Tải lại video #{pmid} Bot đã tạo sẵn cho {item.image_name} (không tạo mới)...")
                        try:
                            if not self._is_page_alive():
                                self._hard_restart_browser_clean_cache()
                            saved = self._step7_download_video(pmid, Path(item.output_path))
                            elapsed = round(time.time() - t_start, 1)
                            size_mb = round(saved.stat().st_size / (1024 * 1024), 2)
                            with self._lock:
                                item.status = "done"
                                item.elapsed_sec = elapsed
                                item.size_mb = size_mb
                                item.message = f"Xong ({size_mb} MB • tải lại, không tốn lượt)"
                                self._save_queue_state_locked()
                            _record_clip_source_sha1(saved, item.image_path)
                            self._log(f"✓ Đã lưu {saved.name} ({size_mb} MB) — tải lại video có sẵn, không tốn lượt Grok!")
                            self._consecutive_fails = 0
                            self._cooldown_rounds = 0
                            clip_succeeded = True
                            break
                        except Exception as exc_p:
                            self._log(f"  ↳ Video cũ không tải được nữa ({str(exc_p)[:60]}) — tạo lại video mới...")
                    try:
                        if not self._is_page_alive():
                            with self._lock:
                                item.message = "🔄 Đang tự mở lại Chrome Telegram..."
                            if not self._recover_dead_browser_if_needed():
                                with self._lock:
                                    item.status = "pending"
                                    item.message = "⏸ Chờ mở lại Chrome Telegram..."
                                    self._save_queue_state_locked()
                                self.pause("Cửa sổ Chrome Telegram bị đóng/mất kết nối — hãy bấm 'Mở Telegram Web K' rồi bấm Tiếp tục.")
                                browser_paused = True
                                break
                        # 5ms pre-clip guard: if chat ever closed/blurred, re-enter Bot chat immediately!
                        st_pre = self._poll_browser_state()
                        if not st_pre.get("hasChatInput") or not st_pre.get("hasAttachBtn"):
                            self._ensure_correct_bot_chat()
                        if self._bot_profile in ("nsbot_grok", "nsbot_omni"):
                            w_out, vid_mid, w_det = self._run_one_nsbot_clip(item)
                            if w_out == "stopped" or self._stop_flag or self._skip_flag:
                                raise RuntimeError("Đã bỏ qua clip này")
                            if w_out == "quota_exhausted":
                                with self._lock:
                                    item.status = "error"
                                    item.message = f"⚠ Hết lượt: {w_det}"
                                    self._save_queue_state_locked()
                                self.pause(f"NS BOT báo hết lượt: {w_det}")
                                quota_paused = True
                                break
                            if w_out == "rate_limit":
                                self._log(f"⏳ {w_det} — tự nghỉ 25s...")
                                self._sleep_cancelable(25.0)
                                raise RuntimeError(w_det)
                            if w_out != "video_ready":
                                raise RuntimeError(w_det or "NS BOT chưa trả video")
                        else:
                            # Bot 1: Grok Unlimited Studio 2 (8-step flow)
                            s1_out, s1_det = self._step1_open_create_video_mode()
                            if s1_out == "stopped" or self._stop_flag or self._skip_flag:
                                raise RuntimeError("Đã bỏ qua clip này")
                            if s1_out == "quota_exhausted":
                                with self._lock:
                                    item.status = "error"
                                    item.message = f"⚠ Hết lượt: {s1_det}"
                                    self._save_queue_state_locked()
                                self.pause(f"Bot báo hết lượt / cần gia hạn: {s1_det}")
                                quota_paused = True
                                break
                            if s1_out == "rate_limit":
                                with self._lock:
                                    item.message = "⏳ Bot quá tải — nghỉ 25s..."
                                self._log(f"⏳ {s1_det} — tự nghỉ 25s...")
                                self._sleep_cancelable(25.0)
                                raise RuntimeError(s1_det)

                            before_upload_mid = self._max_mid()
                            with self._lock:
                                item.message = "📎 Đang gửi ảnh & prompt..."
                            self._step2_3_upload_photo_and_prompt(item.image_path, item.prompt)

                            with self._lock:
                                item.message = "⚙ Chọn thông số & bấm Tạo Video..."
                            outcome, detail, trigger_mid = self._step4_select_settings_and_confirm(
                                before_upload_mid, item.prompt
                            )
                            if outcome == "stopped" or self._stop_flag or self._skip_flag:
                                raise RuntimeError("Đã bỏ qua clip này")
                            if outcome == "quota_exhausted":
                                with self._lock:
                                    item.status = "error"
                                    item.message = f"⚠ Hết lượt: {detail}"
                                    self._save_queue_state_locked()
                                self.pause(f"Bot báo hết lượt / cần gia hạn: {detail}")
                                quota_paused = True
                                break
                            if outcome == "rate_limit":
                                self._log(f"⏳ {detail} — tự nghỉ 25s...")
                                self._sleep_cancelable(25.0)
                                raise RuntimeError(detail)
                            if outcome == "failed":
                                raise RuntimeError(detail or "Không bấm được bảng thông số")

                            w_out, vid_mid, w_det = self._step5_6_wait_for_video_completion(item, trigger_mid)
                            if w_out == "stopped" or self._stop_flag or self._skip_flag:
                                raise RuntimeError("Đã bỏ qua clip này")
                            if w_out == "quota_exhausted":
                                with self._lock:
                                    item.status = "error"
                                    item.message = f"⚠ Hết lượt: {w_det}"
                                    self._save_queue_state_locked()
                                self.pause(f"Bot báo hết lượt / cần gia hạn: {w_det}")
                                quota_paused = True
                                break
                            if w_out == "rate_limit":
                                self._log(f"⏳ {w_det} — tự nghỉ 25s...")
                                self._sleep_cancelable(25.0)
                                raise RuntimeError(w_det)
                            if w_out != "video_ready":
                                raise RuntimeError(w_det or "Chưa nhận được video từ Bot")

                        # Step 7: Download directly to output_path (re-check disk space before download)
                        free_dl_mb = _free_disk_mb(self._output_dir)
                        if 0.0 <= free_dl_mb < 350.0:
                            with self._lock:
                                item.status = "pending"
                                item.message = f"⚠ Tạm dừng — ổ cứng chỉ còn {int(free_dl_mb)} MB"
                                self._save_queue_state_locked()
                            self.pause(
                                f"Ổ cứng gần đầy (chỉ còn {int(free_dl_mb)} MB)! "
                                f"Hãy dọn bớt dung lượng rồi bấm Tiếp tục."
                            )
                            disk_paused = True
                            break
                        with self._lock:
                            item.message = "💾 Đang tải MP4 về máy..."
                        saved = self._step7_download_video(vid_mid, Path(item.output_path))
                        elapsed = round(time.time() - t_start, 1)
                        size_mb = round(saved.stat().st_size / (1024 * 1024), 2)
                        with self._lock:
                            item.status = "done"
                            item.elapsed_sec = elapsed
                            item.size_mb = size_mb
                            item.message = f"Xong ({size_mb} MB • {elapsed}s)"
                            self._save_queue_state_locked()
                        _record_clip_source_sha1(saved, item.image_path)
                        self._log(f"✓ Đã lưu {saved.name} ({size_mb} MB • {elapsed}s)")
                        self._consecutive_fails = 0
                        self._cooldown_rounds = 0
                        clips_since_reload += 1
                        clips_since_hard_restart += 1
                        clip_succeeded = True
                        break
                    except Exception as exc:
                        err_s = str(exc)
                        low_err = err_s.lower()
                        if "download.save_as: canceled" in low_err or "no space left" in low_err or "enospc" in low_err:
                            err_s = "Ổ cứng đầy nên Chrome hủy tải video (hãy dọn trống 3-5 GB rồi tạo lại)"
                        last_err_s = err_s
                        self._log(f"[!] #{item.index + 1} ({item.image_name}) lần {inline_try}/{max_inline_attempts}: {err_s}")
                        if "tải video từ telegram thất bại" in low_err and vid_mid:
                            # Video already exists on Telegram -> remember it, DON'T re-render now (saves Grok quota)
                            with self._lock:
                                item.pending_video_mid = int(vid_mid)
                            self._log("  ↳ Ghi nhớ video đã tạo — cuối lượt tự tải lại đúng video này (không tốn lượt Grok).")
                            break
                        is_browser_closed = (
                            "has been closed" in low_err
                            or "target closed" in low_err
                            or not self._is_page_alive()
                        )
                        if is_browser_closed and not self._stop_flag and not self._shutdown_flag and not self._skip_flag:
                            with self._lock:
                                item.message = "🔄 Chrome Telegram bị đóng — đang tự mở lại..."
                            if self._recover_dead_browser_if_needed():
                                if inline_try < max_inline_attempts:
                                    self._sleep_cancelable(2.0)
                                    continue
                            else:
                                with self._lock:
                                    item.status = "pending"
                                    item.message = "⏸ Chrome Telegram bị đóng"
                                    self._save_queue_state_locked()
                                self.pause("Cửa sổ Chrome Telegram bị đóng và không thể tự mở lại — hãy bấm 'Mở Telegram Web K' rồi bấm Tiếp tục.")
                                browser_paused = True
                                break
                        if (
                            inline_try < max_inline_attempts
                            and not self._stop_flag
                            and not self._shutdown_flag
                            and not self._skip_flag
                            and "ổ cứng đầy" not in err_s.lower()
                            and "không thấy file ảnh" not in err_s.lower()
                        ):
                            with self._lock:
                                item.message = "↻ Gặp lỗi nhẹ — đang /cancel thử lại ngay..."
                            self._log("  ↻ Tự bấm 3 gạch xanh → /cancel làm mới Bot và nghỉ 6s thử lại ngay...")
                            self._dismiss_stale_overlays()
                            self._send_bot_cancel()
                            self._sleep_cancelable(6.0)
                            continue
                        break

                if quota_paused or disk_paused or browser_paused:
                    continue

                if not clip_succeeded:
                    elapsed = round(time.time() - t_start, 1)
                    skipped_by_user = self._skip_flag
                    with self._lock:
                        item.status = "error"
                        item.elapsed_sec = elapsed
                        if skipped_by_user:
                            item.retries = 2  # Don't auto-retry explicitly skipped item
                            item.message = "⏭ Đã bỏ qua"
                        elif item.pending_video_mid:
                            item.message = "⏳ Chưa tải được video từ Telegram — cuối lượt tự tải lại video có sẵn (không tốn lượt Grok)"
                        else:
                            item.message = f"Lỗi: {last_err_s[:80]}"
                        self._save_queue_state_locked()
                    if not self._stop_flag and not self._shutdown_flag:
                        self._dismiss_stale_overlays()
                        self._send_bot_cancel()
                        self._sleep_cancelable(3.5)
                        if not skipped_by_user:
                            self._consecutive_fails += 1
                            if self._consecutive_fails == 2:
                                self._log("↻ Lỗi 2 clip liên tiếp → tự tải lại Telegram Web K để hồi phục kết nối...")
                                try:
                                    if not self._is_page_alive():
                                        self._recover_dead_browser_if_needed()
                                    else:
                                        self._page.goto(self._resolve_target_url(), wait_until="domcontentloaded", timeout=35000)
                                        self._wait_chat_fully_ready(timeout=28.0, settle_sec=1.8)
                                        self._ensure_correct_bot_chat()
                                    self._send_bot_cancel()
                                    self._sleep_cancelable(3.5)
                                except Exception:
                                    pass
                            elif self._consecutive_fails >= 4:
                                # v9.44: Bot lag/overloaded -> auto cool-down then resume by itself (no manual click needed overnight)
                                if self._cooldown_rounds >= len(AUTO_COOLDOWN_SCHEDULE):
                                    self.pause(
                                        f"Bot không phản hồi sau {len(AUTO_COOLDOWN_SCHEDULE)} lần tự nghỉ "
                                        f"(~{sum(AUTO_COOLDOWN_SCHEDULE) // 60} phút) — có thể Bot hết lượt/die. Kiểm tra Bot rồi bấm Tiếp tục."
                                    )
                                    continue
                                wait_s = AUTO_COOLDOWN_SCHEDULE[self._cooldown_rounds]
                                self._cooldown_rounds += 1
                                self._log(
                                    f"😴 Bot đang lag/quá tải (4 clip lỗi liên tiếp) → tự nghỉ {wait_s // 60} phút rồi tự chạy tiếp "
                                    f"(lần nghỉ {self._cooldown_rounds}/{len(AUTO_COOLDOWN_SCHEDULE)}; các clip lỗi sẽ tự tạo lại cuối lượt)..."
                                )
                                cd_end = time.time() + wait_s
                                last_note = 0.0
                                while time.time() < cd_end:
                                    if self._stop_flag or self._shutdown_flag or self._paused:
                                        break
                                    if self._skip_flag:
                                        self._skip_flag = False
                                        self._log("⏭ Bỏ qua thời gian nghỉ — chạy tiếp ngay!")
                                        break
                                    remain = int(cd_end - time.time())
                                    if time.time() - last_note >= 30:
                                        last_note = time.time()
                                        with self._lock:
                                            self._pause_reason = f"😴 Tự nghỉ chờ Bot hết lag — còn {remain // 60}:{remain % 60:02d} rồi tự chạy tiếp"
                                    time.sleep(0.5)
                                with self._lock:
                                    if not self._paused:
                                        self._pause_reason = ""
                                if self._stop_flag or self._shutdown_flag or self._paused:
                                    continue
                                self._log("▶ Hết thời gian nghỉ → tải lại Telegram Web K và tự chạy tiếp...")
                                try:
                                    if not self._is_page_alive():
                                        self._recover_dead_browser_if_needed()
                                    else:
                                        self._page.goto(self._resolve_target_url(), wait_until="domcontentloaded", timeout=35000)
                                        self._wait_chat_fully_ready(timeout=28.0, settle_sec=1.8)
                                        self._ensure_correct_bot_chat()
                                    self._send_bot_cancel()
                                    self._sleep_cancelable(3.5)
                                except Exception:
                                    pass
                                self._consecutive_fails = 0
                                continue

                # Short calm pause before next clip
                if not self._stop_flag and not self._shutdown_flag:
                    self._sleep_cancelable(max(2.0, float(self._delay_sec)))

        finally:
            self._executing = False
            should_notify = False
            ok_n = 0
            tot_n = 0
            with self._lock:
                if not self._paused:
                    self._running = False
                    self._done = True
                    self._finished_at = time.time()
                    ok_n = sum(1 for it in self._items if it.status in ("done", "skipped"))
                    tot_n = len(self._items)
                    should_notify = (tot_n > 0 and not self._cancelled)
                    if should_notify:
                        self._logs.append(
                            f"[{time.strftime('%H:%M:%S')}] 🎉 Hoàn tất tạo video Grok: {ok_n}/{tot_n} clip!"
                        )
            if should_notify and self._notify_fn:
                try:
                    self._notify_fn("GhepClip — Xong Video Grok!", f"Đã tạo xong {ok_n}/{tot_n} video!")
                except Exception:
                    pass
