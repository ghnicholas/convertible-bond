"""集思录登录与会话管理。"""

from __future__ import annotations

import os
import time
from typing import Any, Dict, Optional

import requests
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad
from dotenv import load_dotenv

load_dotenv()

AES_KEY = b"397151C04723421F"
BASE_URL = "https://www.jisilu.cn"
LOGIN_URL = f"{BASE_URL}/webapi/account/login_process/"
USERINFO_URL = f"{BASE_URL}/webapi/account/userinfo/"
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)


def jsl_encode(text: str, key: bytes = AES_KEY) -> str:
    """集思录前端同款 AES-ECB/PKCS7 十六进制加密。"""
    cipher = AES.new(key, AES.MODE_ECB)
    encrypted = cipher.encrypt(pad(text.encode("utf-8"), AES.block_size))
    return encrypted.hex()


class JisiluAuth:
    """负责登录、保活与带 Cookie 的 Session。"""

    def __init__(
        self,
        username: Optional[str] = None,
        password: Optional[str] = None,
        session: Optional[requests.Session] = None,
        auto_login: bool = True,
    ) -> None:
        self.username = username or os.getenv("JISILU_USERNAME", "")
        self.password = password or os.getenv("JISILU_PASSWORD", "")
        self.session = session or requests.Session()
        self.session.headers.update(
            {
                "User-Agent": DEFAULT_UA,
                "X-Requested-With": "XMLHttpRequest",
                "Origin": BASE_URL,
                "Accept": "application/json, text/plain, */*",
            }
        )
        self._logged_in = False
        self._userinfo: Dict[str, Any] = {}
        self._login_at: float = 0.0
        if auto_login and self.username and self.password:
            self.login()

    @property
    def is_logged_in(self) -> bool:
        return self._logged_in

    @property
    def userinfo(self) -> Dict[str, Any]:
        return self._userinfo

    def login(self, username: Optional[str] = None, password: Optional[str] = None) -> Dict[str, Any]:
        if username:
            self.username = username
        if password:
            self.password = password
        if not self.username or not self.password:
            raise ValueError("缺少集思录用户名或密码，请设置 JISILU_USERNAME / JISILU_PASSWORD")

        self.session.get(f"{BASE_URL}/account/login/", timeout=30)
        payload = {
            "user_name": jsl_encode(self.username),
            "password": jsl_encode(self.password),
            "aes": 1,
            "auto_login": 1,
            "return_url": "/",
        }
        resp = self.session.post(
            LOGIN_URL,
            data=payload,
            headers={"Referer": f"{BASE_URL}/account/login/", "Content-Type": "application/x-www-form-urlencoded"},
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()
        if data.get("code") != 200:
            raise RuntimeError(f"登录失败: {data.get('msg') or data}")

        info = self.session.get(USERINFO_URL, timeout=30).json()
        if info.get("code") != 200:
            raise RuntimeError(f"获取用户信息失败: {info.get('msg') or info}")
        self._userinfo = info.get("data") or {}
        self._logged_in = True
        self._login_at = time.time()
        return self._userinfo

    def ensure_login(self, max_age: int = 6 * 3600) -> None:
        """超过 max_age 秒或未登录时重新登录。"""
        if not self._logged_in or (time.time() - self._login_at) > max_age:
            self.login()

    def cookies_dict(self) -> Dict[str, str]:
        return self.session.cookies.get_dict()
