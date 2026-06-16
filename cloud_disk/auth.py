from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from pathlib import Path
import time
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .config import Config


TOKEN_URL = "https://openapi.baidu.com/oauth/2.0/token"
AUTHORIZE_URL = "https://openapi.baidu.com/oauth/2.0/authorize"


@dataclass
class Token:
    access_token: str
    refresh_token: str
    expires_at: float

    @classmethod
    def from_response(cls, payload: dict[str, Any]) -> "Token":
        return cls(
            access_token=str(payload["access_token"]),
            refresh_token=str(payload["refresh_token"]),
            expires_at=time.time() + int(payload.get("expires_in", 0)) - 300,
        )


class TokenStore:
    def __init__(self, config: Config):
        self.config = config

    def save(self, token: Token) -> None:
        self.config.data_dir.mkdir(parents=True, exist_ok=True)
        temporary = self.config.token_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(asdict(token), indent=2), encoding="utf-8")
        temporary.chmod(0o600)
        temporary.replace(self.config.token_path)

    def load(self) -> Token:
        try:
            payload = json.loads(self.config.token_path.read_text(encoding="utf-8"))
            return Token(**payload)
        except FileNotFoundError as error:
            raise RuntimeError("No token found. Run: python3 -m cloud_disk auth") from error

    def access_token(self) -> str:
        token = self.load()
        if token.expires_at > time.time():
            return token.access_token
        token = self._refresh(token.refresh_token)
        self.save(token)
        return token.access_token

    def exchange_code(self, code: str) -> Token:
        return self._request_token(
            grant_type="authorization_code",
            code=code,
            redirect_uri=self.config.redirect_uri,
        )

    def _refresh(self, refresh_token: str) -> Token:
        return self._request_token(
            grant_type="refresh_token",
            refresh_token=refresh_token,
        )

    def _request_token(self, **fields: str) -> Token:
        fields.update(client_id=self.config.app_key, client_secret=self.config.secret_key)
        request = Request(TOKEN_URL, data=urlencode(fields).encode(), method="POST")
        with urlopen(request, timeout=30) as response:
            payload = json.load(response)
        if "access_token" not in payload:
            raise RuntimeError(f"Baidu OAuth failed: {payload}")
        return Token.from_response(payload)


def authorization_url(config: Config) -> str:
    query = urlencode(
        {
            "response_type": "code",
            "client_id": config.app_key,
            "redirect_uri": config.redirect_uri,
            "scope": "basic,netdisk",
            "display": "page",
        }
    )
    return f"{AUTHORIZE_URL}?{query}"


def authorize(config: Config) -> None:
    print("Open this URL in a browser and approve access:\n")
    print(authorization_url(config))
    print()
    code = input("Paste the authorization code: ").strip()
    if not code:
        raise SystemExit("Authorization code is required.")
    store = TokenStore(config)
    store.save(store.exchange_code(code))
    print(f"Authorization saved to {config.token_path}")

