import asyncio
import base64
import json
import logging
import os
import sys
import threading
import time
import traceback
import uuid
from typing import Optional
from urllib.parse import urlparse

import requests
import uvicorn
from camoufox import DefaultAddons
from camoufox.async_api import AsyncCamoufox
from fastapi import FastAPI, HTTPException, Request
from loguru import logger as loguru_logger
from playwright.async_api import async_playwright, TimeoutError as PWTimeout
from pydantic import BaseModel

DASHBOARD = "https://dashboard.webshare.io"
API = "https://proxy.webshare.io"
LOGIN_URL = f"{DASHBOARD}/login"
LOGIN_API = f"{API}/api/v2/login/"
PROFILE_API = f"{API}/api/v2/profile/"
WS_UA = "WebshareDashboard/3148323491"

SITEKEY = "6LeHZ6UUAAAAAKat_YS--O2tjBy3gv3r_l03j9d"
RECAPTCHA_ACTION = "submit"
SOLVER_TIMEOUT = 300

SLOW_MO = 0
NAV_TIMEOUT = 45000
POST_BOOT_WAIT = 4000
POST_CLICK_WAIT = 800
HEADLESS = True

SOLVER_THREADS = 1
SOLVER_PAGES = 1

logging.basicConfig(
    stream=sys.stdout,
    level=logging.DEBUG,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logging.getLogger("playwright").setLevel(logging.DEBUG)
logging.getLogger("asyncio").setLevel(logging.INFO)
logging.getLogger("camoufox").setLevel(logging.INFO)
log = logging.getLogger("ws.login")

loguru_logger.remove()
loguru_logger.add(sys.stderr, level="DEBUG")

_login_lock = asyncio.Lock()
_solver_lock = threading.Lock()
_solver_loop: Optional[asyncio.AbstractEventLoop] = None
_solver_instance = None


class LoginReq(BaseModel):
    email: str
    password: str


class LoginResp(BaseModel):
    ssotoken: str
    profile: dict


def _mask(s: str, keep: int = 4) -> str:
    if not s:
        return "<empty>"
    if len(s) <= keep * 2:
        return "*" * len(s)
    return f"{s[:keep]}{'*' * (len(s) - keep * 2)}{s[-keep:]}"


def _mask_email(e: str) -> str:
    if "@" not in e:
        return _mask(e)
    local, domain = e.split("@", 1)
    return f"{_mask(local, 2)}@{domain}"


def _b64_png(data: bytes) -> str:
    return base64.b64encode(data).decode() if data else ""


STEALTH_JS = """
Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
const origUA = navigator.userAgent;
if (origUA.includes('HeadlessChrome')) {
    Object.defineProperty(navigator, 'userAgent', {
        get: () => origUA.replace('HeadlessChrome', 'Chrome'),
    });
}
"""

INJECT_JS = """
(t) => {
    const els = document.querySelectorAll('[name="g-recaptcha-response"]');
    for (const el of els) { el.value = t; el.innerHTML = t; }
    const cfg = window.___grecaptcha_cfg;
    if (cfg && cfg.clients) {
        for (const k of Object.keys(cfg.clients)) {
            const c = cfg.clients[k];
            for (const kk in c) {
                if (c[kk] && typeof c[kk].callback === 'function') {
                    try { c[kk].callback(t); } catch (e) {}
                }
            }
        }
    }
}
"""


def _check_proxy(proxy_url: str, timeout: int = 8) -> bool:
    try:
        r = requests.get(
            "https://api.ipify.org",
            proxies={"http": proxy_url, "https": proxy_url},
            timeout=timeout,
        )
        return r.status_code == 200 and bool(r.text.strip())
    except requests.RequestException:
        return False


class SolverServer:
    def __init__(self, headless: bool, thread: int, page_count: int,
                 proxy_support: bool, proxy_file: str = "proxies.txt",
                 cleanup_interval_minutes: int = 10):
        self.headless = headless
        self.thread_count = thread
        self.page_count = page_count
        self.proxy_support = proxy_support
        self.proxy_file = proxy_file
        self.cleanup_interval_minutes = cleanup_interval_minutes
        self.page_pool = asyncio.Queue()
        self.camoufox = None
        self.browser = None
        self.results = {}
        self.contexts = []
        self.proxies = []
        self._proxy_index = 0
        self.max_task_num = self.thread_count * self.page_count

    async def startup(self):
        loguru_logger.info("Inisialisasi solver browser...")
        await self._initialize_browser()

    async def shutdown(self):
        loguru_logger.info("Menutup solver browser...")
        try:
            if self.browser:
                await self.browser.close()
        except Exception as e:
            loguru_logger.warning(f"Error saat menutup browser: {e}")

    def _load_proxies(self):
        if not self.proxy_support:
            return
        if not os.path.isfile(self.proxy_file):
            loguru_logger.warning(f"proxy_support aktif tapi file '{self.proxy_file}' tidak ditemukan.")
            return
        with open(self.proxy_file) as f:
            lines = [ln.strip() for ln in f if ln.strip() and not ln.startswith("#")]
        alive = []
        for p in lines:
            if _check_proxy(p):
                alive.append(p)
                loguru_logger.info(f"  proxy OK: {p.split('@')[-1]}")
            else:
                loguru_logger.warning(f"  proxy DEAD: {p.split('@')[-1]}")
        self.proxies = alive
        loguru_logger.info(f"Memuat {len(self.proxies)}/{len(lines)} proxy hidup")

    def _next_proxy(self):
        if not self.proxies:
            return None
        proxy = self.proxies[self._proxy_index % len(self.proxies)]
        self._proxy_index += 1
        return proxy

    async def _create_context_with_proxy(self, proxy: str = None):
        if not proxy:
            return await self.browser.new_context()
        parsed = urlparse(proxy)
        if not parsed.scheme or not parsed.hostname:
            loguru_logger.warning(f"Format proxy tidak valid: {proxy}")
            return await self.browser.new_context()
        server = f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"
        if parsed.username and parsed.password:
            return await self.browser.new_context(
                proxy={"server": server, "username": parsed.username, "password": parsed.password}
            )
        return await self.browser.new_context(proxy={"server": server})

    async def _initialize_browser(self):
        self._load_proxies()
        loguru_logger.info("Menjalankan Camoufox...")
        self.camoufox = AsyncCamoufox(
            headless=self.headless,
            exclude_addons=[DefaultAddons.UBO],
        )
        self.browser = await self.camoufox.start()
        loguru_logger.info("Camoufox siap, membangun pool...")
        await self._build_page_pool()
        loguru_logger.success(f"Solver pool siap: {self.page_pool.qsize()} halaman")
        asyncio.create_task(self._cleanup_results())
        asyncio.create_task(self._periodic_cleanup(self.cleanup_interval_minutes))

    async def _build_page_pool(self):
        self.contexts = []
        self._proxy_index = 0
        for i in range(self.thread_count):
            proxy = self._next_proxy() if self.proxy_support else None
            label = proxy.split("@")[-1] if proxy else "no-proxy"
            loguru_logger.info(f"context {i + 1}/{self.thread_count} proxy={label}")
            context = await self._create_context_with_proxy(proxy)
            self.contexts.append(context)
            for j in range(self.page_count):
                page = await context.new_page()
                await self.page_pool.put((page, context))
                loguru_logger.info(f"  page {j + 1}/{self.page_count} ready")

    async def _cleanup_results(self):
        while True:
            await asyncio.sleep(300)
            now = time.time()
            to_delete = []
            to_timeout = []
            for tid, res in list(self.results.items()):
                if not isinstance(res, dict):
                    continue
                age = now - res.get("start_time", now)
                status = res.get("status", "")
                if status == "process":
                    if age > 300:
                        to_timeout.append(tid)
                else:
                    if age > 600:
                        to_delete.append(tid)
            for tid in to_timeout:
                if self.results.get(tid, {}).get("status") == "process":
                    start_t = self.results[tid].get("start_time", now)
                    self.results[tid] = {
                        "status": "error",
                        "elapsed_time": round(now - start_t, 3),
                        "value": "timeout",
                        "message": "Tugas timeout: tidak selesai dalam 300 detik",
                        "start_time": start_t,
                    }
            for tid in to_delete:
                self.results.pop(tid, None)

    async def _periodic_cleanup(self, interval_minutes: int = 10):
        DRAIN_TIMEOUT = 60
        while True:
            await asyncio.sleep(interval_minutes * 60)
            loguru_logger.info("[Cleanup] Memulai FORCED cleanup...")
            collected = []
            try:
                while True:
                    item = self.page_pool.get_nowait()
                    collected.append(item)
            except asyncio.QueueEmpty:
                pass
            busy = self.max_task_num - len(collected)
            if busy > 0:
                deadline = time.time() + DRAIN_TIMEOUT
                while len(collected) < self.max_task_num and time.time() < deadline:
                    try:
                        remaining = deadline - time.time()
                        if remaining <= 0:
                            break
                        item = await asyncio.wait_for(self.page_pool.get(), timeout=remaining)
                        collected.append(item)
                    except asyncio.TimeoutError:
                        break
            old_contexts = list(self.contexts)
            self.contexts = []
            for page, _ in collected:
                try:
                    await page.close()
                except Exception:
                    pass
            for ctx in old_contexts:
                try:
                    await ctx.close()
                except Exception:
                    pass
            stale = []
            try:
                while True:
                    stale.append(self.page_pool.get_nowait())
            except asyncio.QueueEmpty:
                pass
            for sp, _ in stale:
                try:
                    await sp.close()
                except Exception:
                    pass
            try:
                await self._build_page_pool()
                loguru_logger.success(f"[Cleanup] Selesai, {self.page_pool.qsize()} halaman siap")
            except Exception as e:
                loguru_logger.error(f"[Cleanup] Gagal rebuild pool: {e}")
                try:
                    try:
                        await self.browser.close()
                    except Exception:
                        pass
                    self.browser = await self.camoufox.start()
                    await self._build_page_pool()
                    loguru_logger.success("[Cleanup] Browser restart berhasil")
                except Exception as e2:
                    loguru_logger.error(f"[Cleanup] FATAL: {e2}")

    async def solve_recaptcha_v3(self, url: str, sitekey: str,
                                 action: str = "submit", timeout: int = 300) -> str:
        start_time = time.time()
        browser = None
        playwright = None
        try:
            playwright = await async_playwright().start()
            proxy_args = None
            if self.proxy_support and self.proxies:
                proxy_str = self._next_proxy()
                if proxy_str:
                    parsed = urlparse(proxy_str)
                    if parsed.scheme and parsed.hostname:
                        server = f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"
                        if parsed.username and parsed.password:
                            proxy_args = {
                                "server": server,
                                "username": parsed.username,
                                "password": parsed.password,
                            }
                        else:
                            proxy_args = {"server": server}
                        loguru_logger.info(f"[reCAPTCHA] proxy {parsed.hostname}:{parsed.port}")
            loguru_logger.info("[reCAPTCHA] Menyiapkan browser Chromium")
            browser = await playwright.chromium.launch(
                channel="chrome",
                headless=self.headless,
                args=["--disable-gpu", "--disable-dev-shm-usage"],
            )
            context = await browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/158.0.0.0 Mobile Safari/537.36"
                ),
                viewport={"width": 412, "height": 915},
                locale="en-US",
                proxy=proxy_args,
            )
            page = await context.new_page()

            async def block_resources(route):
                rt = route.request.resource_type
                if rt in ("image", "media", "font"):
                    try:
                        await route.abort()
                    except Exception:
                        pass
                else:
                    try:
                        await route.continue_()
                    except Exception:
                        pass

            await page.route("**/*", block_resources)
            loguru_logger.info(f"[reCAPTCHA] goto {url}")
            await page.goto(url, wait_until="domcontentloaded", timeout=30000)

            has_recaptcha = False
            try:
                await page.wait_for_function(
                    "() => typeof grecaptcha !== 'undefined' && typeof grecaptcha.execute === 'function'",
                    timeout=15000,
                )
                has_recaptcha = True
            except Exception:
                pass

            if not has_recaptcha:
                loguru_logger.info("[reCAPTCHA] inject api.js manual")
                inject_js = """(key) => {
                    return new Promise((res, rej) => {
                        const s = document.createElement('script');
                        s.src = 'https://www.google.com/recaptcha/api.js?render=' + key;
                        s.onload = () => {
                            const i = setInterval(() => {
                                if (typeof grecaptcha !== 'undefined' && typeof grecaptcha.execute === 'function') {
                                    clearInterval(i); res(true);
                                }
                            }, 100);
                            setTimeout(() => { clearInterval(i); rej(new Error('inject timeout')); }, 10000);
                        };
                        s.onerror = () => rej(new Error('inject load fail'));
                        document.head.appendChild(s);
                    });
                }"""
                await page.evaluate(inject_js, sitekey)

            loguru_logger.info(f"[reCAPTCHA] execute action={action}")
            solve_js = """([key, act]) => {
                return new Promise((res, rej) => {
                    grecaptcha.ready(() => {
                        grecaptcha.execute(key, { action: act })
                            .then(res)
                            .catch(err => rej(new Error(err.message || 'execute fail')));
                    });
                });
            }"""
            token = await page.evaluate(solve_js, [sitekey, action])
            elapsed = round(time.time() - start_time, 3)
            loguru_logger.success(f"[reCAPTCHA] OK ({elapsed}s)")
            return token
        except Exception as e:
            elapsed = round(time.time() - start_time, 3)
            loguru_logger.error(f"[reCAPTCHA] FAIL ({elapsed}s): {e}")
            raise
        finally:
            if browser:
                try:
                    await browser.close()
                except Exception:
                    pass
            if playwright:
                try:
                    await playwright.stop()
                except Exception:
                    pass


def _solve_v3_sync(target_url: str, rid: str) -> str:
    log.info("solver.start rid=%s url=%s", rid, target_url)
    t0 = time.monotonic()

    if not _solver_lock.acquire(timeout=SOLVER_TIMEOUT):
        log.error("solver.lock_timeout rid=%s", rid)
        raise HTTPException(status_code=504, detail="solver busy")

    try:
        if _solver_instance is None or _solver_loop is None:
            log.error("solver.not_ready rid=%s", rid)
            raise HTTPException(status_code=500, detail="solver not initialized")

        fut = asyncio.run_coroutine_threadsafe(
            _solver_instance.solve_recaptcha_v3(
                url=target_url,
                sitekey=SITEKEY,
                action=RECAPTCHA_ACTION,
                timeout=SOLVER_TIMEOUT,
            ),
            _solver_loop,
        )
        try:
            token = fut.result(timeout=SOLVER_TIMEOUT)
        except Exception as e:
            log.error("solver.fail rid=%s %s: %s", rid, type(e).__name__, e)
            log.error("solver.traceback rid=%s\n%s", rid, traceback.format_exc())
            raise HTTPException(status_code=502, detail=f"solver failed: {e!s}")

        if not token:
            log.error("solver.empty rid=%s", rid)
            raise HTTPException(status_code=502, detail="solver returned empty token")

        dt = (time.monotonic() - t0) * 1000
        log.info("solver.ok rid=%s dur_ms=%.1f token=%s", rid, dt, _mask(token))
        return token
    finally:
        _solver_lock.release()


def _start_solver_thread():
    global _solver_instance, _solver_loop

    def runner():
        global _solver_instance, _solver_loop
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _solver_loop = loop

        _solver_instance = SolverServer(
            headless=HEADLESS,
            thread=SOLVER_THREADS,
            page_count=SOLVER_PAGES,
            proxy_support=True,
            proxy_file="proxies.txt",
            cleanup_interval_minutes=10,
        )

        try:
            loop.run_until_complete(_solver_instance.startup())
            log.info("solver.thread.started")
            loop.run_forever()
        except Exception as e:
            log.error("solver.thread.crash %s: %s", type(e).__name__, e)
            log.error("solver.thread.traceback\n%s", traceback.format_exc())
        finally:
            try:
                loop.run_until_complete(_solver_instance.shutdown())
            except Exception:
                pass
            loop.close()

    t = threading.Thread(target=runner, daemon=True, name="solver")
    t.start()


app = FastAPI(title="webshare-login")


@app.middleware("http")
async def request_logger(request: Request, call_next):
    rid = os.urandom(4).hex()
    request.state.rid = rid
    t0 = time.monotonic()
    log.info("req.start rid=%s %s %s", rid, request.method, request.url.path)
    try:
        resp = await call_next(request)
    except Exception as e:
        log.error("req.exception rid=%s %s: %s", rid, type(e).__name__, e)
        log.error("req.traceback rid=%s\n%s", rid, traceback.format_exc())
        raise
    dt = (time.monotonic() - t0) * 1000
    log.info("req.end rid=%s status=%s dur_ms=%.1f", rid, resp.status_code, dt)
    resp.headers["x-request-id"] = rid
    return resp


@app.on_event("startup")
async def _app_startup():
    _start_solver_thread()


@app.get("/healthz")
async def healthz():
    return {"ok": True}


def _verify_token(token: str) -> Optional[dict]:
    log.info("verify.start token=%s", _mask(token))
    try:
        r = requests.get(
            PROFILE_API,
            headers={
                "authorization": f"Token {token}",
                "x-webshare-user-agent": WS_UA,
                "origin": DASHBOARD,
                "referer": f"{DASHBOARD}/",
                "accept": "application/json",
            },
            timeout=15,
        )
        log.info("verify.resp status=%s", r.status_code)
        if r.status_code == 200:
            return r.json()
    except requests.RequestException as e:
        log.error("verify.error %s: %s", type(e).__name__, e)
    return None


async def _browser_login(email: str, password: str, rid: str) -> str:
    token_holder = {"token": None, "2fa": None}
    console_lines = []
    page_errors = []
    failed_requests = []
    login_responses = []

    log.info("browser.launch rid=%s", rid)
    async with async_playwright() as p:
        browser = await p.chromium.launch(
            channel="chrome",
            headless=HEADLESS,
            slow_mo=SLOW_MO,
            args=[
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-dev-shm-usage",
                "--disable-blink-features=AutomationControlled",
                "--no-default-browser-check",
                "--headless=new",
            ],
        )
        log.info("browser.launch.ok rid=%s version=%s", rid, browser.version)

        ctx = await browser.new_context(
            viewport={"width": 412, "height": 915},
            locale="en-US",
            user_agent=(
                "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/158.0.0.0 Mobile Safari/537.36"
            ),
        )
        await ctx.add_init_script(STEALTH_JS)
        page = await ctx.new_page()

        page.on("console", lambda m: (
            console_lines.append(f"{m.type}: {m.text}"),
            log.debug("page.console rid=%s %s: %s", rid, m.type, m.text),
        ))

        def _on_page_error(err):
            page_errors.append(str(err))
            log.error("page.error rid=%s %s", rid, err)
        page.on("pageerror", _on_page_error)

        def _on_request_failed(req):
            url = req.url
            if any(x in url for x in (
                "google-analytics", "analytics.google", "intercom",
                "googletagmanager", "doubleclick", "facebook", "hotjar",
            )):
                return
            entry = f"{req.method} {url} :: {req.failure}"
            failed_requests.append(entry)
            log.warning("page.request_failed rid=%s %s", rid, entry)
        page.on("requestfailed", _on_request_failed)

        def _on_response(resp):
            if resp.url == LOGIN_API and resp.request.method == "POST":
                async def _capture():
                    try:
                        body = await resp.json()
                    except Exception:
                        return
                    login_responses.append({"status": resp.status, "body": body})
                    log.info("login.resp rid=%s status=%s body=%s",
                             rid, resp.status, json.dumps(body)[:400])
                    tok = body.get("token")
                    if tok:
                        token_holder["token"] = tok
                        token_holder["2fa"] = body.get("2fa_needed")
                asyncio.create_task(_capture())
        page.on("response", _on_response)

        try:
            log.info("page.goto rid=%s", rid)
            await page.goto(LOGIN_URL, wait_until="domcontentloaded", timeout=NAV_TIMEOUT)
            await page.wait_for_selector('input[name="email"]', state="visible", timeout=NAV_TIMEOUT)
            await page.wait_for_selector('button[data-testid="signin-button"]', state="visible", timeout=NAV_TIMEOUT)
            log.info("page.form_wait.ok rid=%s", rid)

            await page.wait_for_timeout(POST_BOOT_WAIT)
            log.info("form.fill rid=%s", rid)
            await page.fill('input[name="email"]', email)
            await page.wait_for_timeout(300)
            await page.fill('input[name="password"]', password)
            await page.wait_for_timeout(300)

            log.info("solver.call rid=%s", rid)
            v3_token = await asyncio.to_thread(_solve_v3_sync, LOGIN_URL, rid)

            log.info("form.inject rid=%s", rid)
            await page.evaluate(INJECT_JS, v3_token)
            await page.wait_for_timeout(500)

            log.info("form.submit rid=%s", rid)
            async with page.expect_response(
                lambda r: r.url == LOGIN_API and r.request.method == "POST",
                timeout=NAV_TIMEOUT,
            ) as resp_info:
                await page.click('button[data-testid="signin-button"]')
            resp = await resp_info.value
            log.info("form.submit.resp rid=%s status=%s", rid, resp.status)

            await page.wait_for_timeout(POST_CLICK_WAIT)

            if not token_holder.get("token"):
                cookies = await ctx.cookies()
                for c in cookies:
                    if c["name"] in ("ssotoken", "newDesignLoginToken") and c["value"]:
                        token_holder["token"] = c["value"]
                        break

            if not token_holder.get("token"):
                shot = await page.screenshot(full_page=True)
                raise HTTPException(
                    status_code=502,
                    detail={
                        "error": "no token captured",
                        "request_id": rid,
                        "page_url": page.url,
                        "console": console_lines[-30:],
                        "page_errors": page_errors,
                        "failed_requests": failed_requests,
                        "login_responses": login_responses,
                        "screenshot_b64": _b64_png(shot),
                    },
                )

            log.info("token.captured rid=%s", rid)
            return token_holder["token"]

        except PWTimeout as e:
            log.error("browser.timeout rid=%s %s", rid, e)
            shot = b""
            try:
                shot = await page.screenshot(full_page=True)
            except Exception:
                pass
            raise HTTPException(
                status_code=504,
                detail={
                    "error": f"browser timeout: {e!s}",
                    "request_id": rid,
                    "page_url": page.url,
                    "console": console_lines[-30:],
                    "screenshot_b64": _b64_png(shot),
                },
            )
        except HTTPException:
            raise
        except Exception as e:
            log.error("browser.unexpected rid=%s %s: %s", rid, type(e).__name__, e)
            raise HTTPException(status_code=500, detail=f"unexpected: {e!s}")
        finally:
            try:
                await browser.close()
            except Exception:
                pass


@app.post("/login", response_model=LoginResp)
async def login(req: LoginReq, request: Request):
    rid = getattr(request.state, "rid", "?")
    log.info("login.start rid=%s email=%s", rid, _mask_email(req.email))

    async with _login_lock:
        t0 = time.monotonic()
        try:
            token = await _browser_login(req.email, req.password, rid)
        except HTTPException:
            raise
        except Exception as e:
            log.error("login.exception rid=%s %s: %s", rid, type(e).__name__, e)
            raise HTTPException(status_code=500, detail=f"unexpected: {e!s}")

        profile = await asyncio.to_thread(_verify_token, token)
        if not profile:
            raise HTTPException(status_code=502, detail="token captured but /profile/ rejected it")

        log.info("login.ok rid=%s user_id=%s dur_ms=%.1f",
                 rid, profile.get("id"), (time.monotonic() - t0) * 1000)
        return LoginResp(ssotoken=token, profile=profile)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port, workers=1)