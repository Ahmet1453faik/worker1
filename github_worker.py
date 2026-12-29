"""
Tek Dosyada Bağımsız (All-in-One) Distributed B2B Worker.
Hiçbir harici klasöre (crawler/, discovery/, core_rust/) ihtiyaç duymadan
tek başına çalışır; varsa core_rust / discovery modüllerini kullanır, yoksa
satır içi hafif DOM analizi ve marka uygunluk puanlama fallback'iyle çalışır.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import urllib.parse
from datetime import datetime
from pathlib import Path
from typing import Any

import aiohttp
from pymongo import MongoClient, UpdateOne
from pymongo.errors import PyMongoError
from selectolax.lexbor import LexborHTMLParser
from yarl import URL

logger = logging.getLogger(__name__)
_WORKER_ERRORS = (
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
    TimeoutError,
    LookupError,
    aiohttp.ClientError,
    PyMongoError,
    ImportError,
    json.JSONDecodeError,
)

# Opsiyonel yerel modül köprüleri (deploy_workers.py yalnızca github_worker.py kopyalar)
try:
    from core_rust.bridge import score_leads_batch as _rust_score_leads_batch
except ImportError:
    _rust_score_leads_batch = None  # type: ignore[assignment]

try:
    from crawler.extraction.dom_signals import DomSignalAnalyzer as _DomSignalAnalyzer
except ImportError:
    _DomSignalAnalyzer = None  # type: ignore[assignment,misc]

try:
    from discovery.brand_target_planner import BrandTargetPlanner as _BrandTargetPlanner
except ImportError:
    _BrandTargetPlanner = None  # type: ignore[assignment,misc]


def _normalize_brand_id(raw: str | None) -> str:
    val = (raw or "default").strip().lower()
    if not val:
        return "default"
    cleaned = re.sub(r"[^a-z0-9_-]+", "_", val).strip("_-")
    return cleaned or "default"


# Ortam Değişkenleri
MONGO_URI = os.getenv("MONGO_URI", "")
if not MONGO_URI:
    try:
        from mongo_manager import MongoLeadManager

        MONGO_URI = MongoLeadManager.DEFAULT_URI
    except (ImportError, AttributeError, RuntimeError) as err:
        logger.debug("MongoLeadManager default URI unavailable: %s", err)
        MONGO_URI = ""

BRAND_ID = _normalize_brand_id(os.getenv("BRAND_ID", "default"))
_RAW_MODE = (os.getenv("DISCOVERY_MODE", "general") or "general").strip().lower()
DISCOVERY_MODE = _RAW_MODE if _RAW_MODE in ("general", "brand_targeted") else "general"
BRAND_RULES_JSON = os.getenv("BRAND_RULES_JSON", "")

TARGET_KEYWORD = os.getenv("TARGET_KEYWORD", "Tekstil Toptan")
TARGET_REGION = os.getenv("TARGET_REGION", "İstanbul")
WORKFLOW_ID = os.getenv("WORKFLOW_ID", "")
WORKFLOW_NAME = os.getenv("WORKFLOW_NAME", "")
if not WORKFLOW_ID:
    safe_kw = re.sub(r"[^a-zA-Z0-9]", "_", TARGET_KEYWORD)[:15]
    WORKFLOW_ID = f"wf_auto_{datetime.now().strftime('%Y%m%d_%H')}_{safe_kw}"
if not WORKFLOW_NAME:
    WORKFLOW_NAME = f"Bulut Arama: {TARGET_KEYWORD} ({TARGET_REGION})"
WORKER_ID = os.getenv("WORKER_ID", "github-worker-node")
SUB_WORKER_INDEX = os.getenv("SUB_WORKER_INDEX", "1")

EMAIL_REGEX = re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+", re.IGNORECASE)
PHONE_REGEX = re.compile(
    r"(?:(?:\+|00)[1-9]\d{0,2}[\s.-]?(?:\(?\d{1,4}\)?[\s.-]?)?\d{2,4}[\s.-]?\d{2,4}[\s.-]?\d{2,4}|"
    r"(?:\+|00)?90[\s.-]?(?:\(?\d{3}\)?)[\s.-]?\d{3}[\s.-]?\d{2}[\s.-]?\d{2}|"
    r"\b0[12378]\d{1,3}[\s.-]?\d{3,4}[\s.-]?\d{3,4}\b)"
)
IG_REGEX = re.compile(r"(?:https?:\/\/)?(?:www\.)?instagram\.com\/([a-zA-Z0-9_.]+)\/?", re.IGNORECASE)
LI_REGEX = re.compile(r"(?:https?:\/\/)?(?:www\.)?linkedin\.com\/(?:company|in)\/([a-zA-Z0-9_-]+)\/?", re.IGNORECASE)

SKIP_DOMAINS = {
    "google.com", "google.com.tr", "maps.google.com", "yandex.com.tr", "bing.com",
    "duckduckgo.com", "facebook.com", "instagram.com", "twitter.com", "x.com",
    "linkedin.com", "youtube.com", "trendyol.com", "hepsiburada.com", "amazon.com.tr",
    "n11.com", "sahibinden.com", "ciceksepeti.com", "sikayetvar.com", "wikipedia.org",
    "eksisozluk.com", "yellowpages.com.tr", "firmasec.com",
}

_FREE_EMAIL_PROVIDERS = {
    "gmail.com", "googlemail.com", "yahoo.com", "hotmail.com", "outlook.com",
    "live.com", "icloud.com", "yandex.com", "yandex.com.tr", "mail.ru", "proton.me",
}
_ROLE_PREFIXES = {
    "info", "contact", "support", "sales", "admin", "office", "hello",
    "muhasebe", "iletisim", "bilgi", "yardim", "destek", "satis", "marketing",
}


def decode_cf_email(cf_hex: str) -> str | None:
    try:
        cf_clean = cf_hex.strip()
        if len(cf_clean) < 4 or len(cf_clean) % 2 != 0:
            return None
        key = int(cf_clean[:2], 16)
        email_chars = [chr(int(cf_clean[i : i + 2], 16) ^ key) for i in range(2, len(cf_clean), 2)]
        decoded = "".join(email_chars).strip()
        if "@" in decoded and "." in decoded:
            return decoded.lower()
    except (ValueError, TypeError) as err:
        logger.debug("Cloudflare email decode skipped: %s", err)
    return None


def extract_contacts(html_text: str) -> tuple[list[str], list[str], list[str], list[str]]:
    emails: set[str] = set()
    phones: set[str] = set()
    ig_links: set[str] = set()
    li_links: set[str] = set()

    # Cloudflare data-cfemail
    for cf in re.findall(r'data-cfemail=["\']([a-fA-F0-9]{4,})["\']', html_text, re.IGNORECASE):
        dec = decode_cf_email(cf)
        if dec:
            emails.add(dec)

    # Normal regex
    for em in EMAIL_REGEX.findall(html_text):
        em_l = em.lower().strip()
        if not any(
            em_l.endswith(ext) for ext in [".png", ".jpg", ".webp", ".gif", ".svg", ".js", ".css"]
        ) and not any(ign in em_l for ign in ["sentry.io", "example.com", "wixpress.com", "domain.com"]):
            emails.add(em_l)

    for ph in PHONE_REGEX.findall(html_text):
        p_clean = ph.strip()
        if len(re.sub(r"\D", "", p_clean)) >= 9:
            phones.add(p_clean)

    for ig in IG_REGEX.findall(html_text):
        if ig.lower() not in {"p", "reel", "explore", "about", "developer"}:
            ig_links.add(f"https://instagram.com/{ig}")

    for li in LI_REGEX.findall(html_text):
        li_links.add(f"https://linkedin.com/company/{li}")

    return list(emails), list(phones), list(ig_links), list(li_links)


def _standalone_analyze_dom(html_text: str, page_url: str) -> dict[str, Any]:
    """Harici modüller olmadan çalışan hafif DOM sinyal analizörü."""
    if _DomSignalAnalyzer is not None:
        return _DomSignalAnalyzer.analyze(html_text, page_url)

    raw_html = html_text or ""
    lower_html = raw_html.lower()
    signals: list[str] = []

    is_https = (page_url or "").strip().lower().startswith("https://")
    if page_url and not is_https:
        signals.append("insecure_http_ssl_missing")

    is_mobile_responsive = bool(re.search(r"<meta\s+[^>]*name=[\"']viewport[\"']", raw_html, re.IGNORECASE))
    if raw_html and not is_mobile_responsive:
        signals.append("not_mobile_responsive")

    has_booking = bool(
        re.search(
            r"(?:calendly\.com|doctolib\.|fresha\.com|booksy\.com|doktortakvimi\.com|online\s*randevu|randevu\s*al|book\s*online|afspraak\s*maken)",
            raw_html,
            re.IGNORECASE,
        )
    )
    if not has_booking:
        signals.append("missing_online_booking_widget")

    forms = re.findall(r"<form[\s\S]*?</form>", raw_html, re.IGNORECASE)
    if not forms:
        form_status = "NONE"
        signals.append("no_contact_form")
    elif any(
        re.search(r"action=[\"'](?:#|javascript:void\(0\);?|javascript:;|)[\"']", f, re.IGNORECASE) or ("action=" not in f.lower())
        for f in forms
    ):
        form_status = "BROKEN"
        signals.append("broken_contact_form")
    else:
        form_status = "HEALTHY"

    cms = None
    if "wp-content" in lower_html or "wp-includes" in lower_html:
        cms = "WordPress"
    elif "shopify" in lower_html:
        cms = "Shopify"
    elif "woocommerce" in lower_html:
        cms = "WooCommerce"
    if cms:
        signals.append(f"cms_detected:{cms.lower()}")

    has_ecommerce = cms in {"Shopify", "WooCommerce"} or bool(
        re.search(r"(?:add-to-cart|sepete[-_ ]?ekle|/sepet|/cart|/checkout)", raw_html, re.IGNORECASE)
    )
    if has_ecommerce:
        signals.append("ecommerce_detected")

    return {
        "is_https": is_https,
        "is_mobile_responsive": is_mobile_responsive,
        "has_online_booking": has_booking,
        "booking_provider": None,
        "form_status": form_status,
        "has_contact_form": bool(forms),
        "cms": cms,
        "has_ecommerce": has_ecommerce,
        "decision_maker_title": None,
        "decision_maker_name": None,
        "signals": signals,
    }


def _standalone_score_lead(lead: dict[str, Any], brand_rules: dict[str, Any]) -> dict[str, Any]:
    """core_rust olmadığında satır içi çalışan hafif puanlama fallback'i."""
    raw_emails = str(lead.get("Doğrulanmış E-Postalar") or lead.get("emails") or "").strip()
    email_tokens = [e.strip().lower() for e in re.split(r"[,;\s]+", raw_emails) if "@" in e]
    contact_pts = 0
    if email_tokens:
        first_em = email_tokens[0]
        local, _, dom = first_em.partition("@")
        is_free = dom in _FREE_EMAIL_PROVIDERS
        is_role = local in _ROLE_PREFIXES
        contact_pts += 25 if (not is_free and not is_role) else 20
    if str(lead.get("Telefon") or lead.get("phones") or "").strip():
        contact_pts += 3
    if str(lead.get("Web Sitesi") or lead.get("website") or "").strip():
        contact_pts += 2
    contact_pts = min(30, contact_pts)

    dom_sigs_obj = lead.get("dom_signals")
    if isinstance(dom_sigs_obj, dict):
        dom_sigs = [str(s).lower() for s in (dom_sigs_obj.get("signals") or [])]
    elif isinstance(dom_sigs_obj, list):
        dom_sigs = [str(s).lower() for s in dom_sigs_obj]
    else:
        dom_sigs = []

    corpus = " ".join([
        str(lead.get("Firma Adı") or lead.get("name") or ""),
        str(lead.get("Kategori") or lead.get("category") or ""),
        str(lead.get("Şehir/İlçe") or lead.get("city") or ""),
        str(lead.get("Web Sitesi") or lead.get("website") or ""),
        str(lead.get("description") or ""),
        " ".join(dom_sigs),
    ]).lower()

    matched: list[str] = []
    pos_tokens = [str(t).strip() for t in (brand_rules.get("positive_tokens") or []) if str(t).strip()]
    icp_pts = 0
    for tok in pos_tokens:
        if tok.lower() in corpus:
            icp_pts += 10
            if tok not in matched:
                matched.append(tok)
    icp_pts = min(40, icp_pts)

    target_defects = [str(d).strip() for d in (brand_rules.get("target_defects") or []) if str(d).strip()]
    pain_pts = 0
    if target_defects:
        for defect in target_defects:
            dl = defect.lower()
            if any(dl == s or dl in s or s in dl for s in dom_sigs):
                pain_pts += 12
                if defect not in matched:
                    matched.append(defect)
    elif dom_sigs:
        pain_pts += min(15, len(dom_sigs) * 5)
        matched.extend(dom_sigs[:3])
    pain_pts = min(30, pain_pts)

    neg_tokens = [str(t).strip() for t in (brand_rules.get("negative_tokens") or brand_rules.get("excluded_keywords") or []) if str(t).strip()]
    neg_hits = [nt for nt in neg_tokens if nt.lower() in corpus]
    penalty = len(neg_hits) * int(brand_rules.get("negative_penalty", 20))

    score = max(0, min(100, contact_pts + icp_pts + pain_pts - penalty))
    min_fit = int(brand_rules.get("min_fit_score", 30))
    hot_threshold = int(brand_rules.get("hot_threshold", 75))
    passed = score >= min_fit and (not brand_rules.get("reject_on_negative") or len(neg_hits) == 0)

    return {
        "score": score,
        "is_hot": score >= hot_threshold,
        "matched_signals": matched,
        "negative_hits": neg_hits,
        "passed": passed,
    }


def _resolve_brand_rules(
    brand_rules_override: dict[str, Any] | None = None,
    keywords_raw: str = TARGET_KEYWORD,
    region_raw: str = TARGET_REGION,
) -> dict[str, Any]:
    if isinstance(brand_rules_override, dict) and brand_rules_override:
        return dict(brand_rules_override)

    if BRAND_RULES_JSON.strip():
        try:
            parsed = json.loads(BRAND_RULES_JSON)
            if isinstance(parsed, dict):
                return parsed
        except (ValueError, TypeError) as err:
            logger.debug("BRAND_RULES_JSON parse skipped: %s", err)

    if _BrandTargetPlanner is not None:
        plan = _BrandTargetPlanner.build_search_plan(
            {"brand_id": BRAND_ID, "discovery_rules": {"target_keywords": [k.strip() for k in keywords_raw.split(",") if k.strip()]}},
            [k.strip() for k in keywords_raw.split(",") if k.strip()],
            [r.strip() for r in region_raw.split(",") if r.strip()],
        )
        return dict(plan.get("brand_rules") or {})

    kws = [k.strip() for k in keywords_raw.split(",") if k.strip()]
    return {
        "positive_tokens": kws,
        "negative_tokens": [],
        "target_defects": [],
        "min_fit_score": 30,
        "hot_threshold": 75,
    }


def apply_targeted_scoring(
    leads: list[dict[str, Any]],
    brand_rules: dict[str, Any] | None = None,
    discovery_mode: str = DISCOVERY_MODE,
    brand_id: str = BRAND_ID,
) -> tuple[list[dict[str, Any]], int]:
    """
    `general` modda tüm lead'leri brand_id ile korur.
    `brand_targeted` modda (varsa core_rust.bridge, yoksa satır içi fallback ile)
    puanlar, min_fit_score altını eler ve azalan `brand_fit_score` sırasıyla döner.
    """
    active_brand = _normalize_brand_id(brand_id)
    mode = (discovery_mode or "general").strip().lower()
    if mode != "brand_targeted":
        out = []
        for item in leads:
            copied = dict(item)
            copied.setdefault("brand_id", active_brand)
            out.append(copied)
        return out, 0

    rules = _resolve_brand_rules(brand_rules)
    min_fit = int(rules.get("min_fit_score", 30))

    if _rust_score_leads_batch is not None:
        batch_input = []
        for idx, item in enumerate(leads):
            dom_obj = item.get("dom_signals") if isinstance(item.get("dom_signals"), dict) else {}
            batch_input.append({
                "id": idx,
                "name": item.get("Firma Adı") or item.get("name") or "",
                "category": item.get("Kategori") or item.get("category") or "",
                "city": item.get("Şehir/İlçe") or item.get("city") or "",
                "website": item.get("Web Sitesi") or item.get("website") or "",
                "phone": item.get("Telefon") or item.get("phones") or "",
                "emails": item.get("Doğrulanmış E-Postalar") or item.get("emails") or "",
                "email_status": "VALID" if (item.get("Doğrulanmış E-Postalar") or item.get("emails")) else "",
                "description": item.get("description") or "",
                "dom_signals": list(dom_obj.get("signals") or []),
                "is_https": dom_obj.get("is_https"),
                "is_mobile_responsive": dom_obj.get("is_mobile_responsive"),
                "has_online_booking": dom_obj.get("has_online_booking"),
                "form_status": dom_obj.get("form_status"),
            })
        scored_results = _rust_score_leads_batch(batch_input, rules).get("results", [])
    else:
        scored_results = [_standalone_score_lead(item, rules) for item in leads]

    accepted: list[dict[str, Any]] = []
    filtered_out = 0
    for idx, item in enumerate(leads):
        res = scored_results[idx] if idx < len(scored_results) else _standalone_score_lead(item, rules)
        score_val = int(res.get("score", 0))
        is_hot = bool(res.get("is_hot", False))
        passed = bool(res.get("passed", False)) and score_val >= min_fit
        matched = list(res.get("matched_signals") or [])
        if not passed:
            filtered_out += 1
            continue
        enriched = dict(item)
        enriched["brand_id"] = active_brand
        enriched["brand_fit_score"] = score_val
        enriched["is_hot"] = is_hot
        enriched["matched_signals"] = matched
        enriched["fit_reason"] = (
            f"{'🔥 Sıcak Fırsat' if is_hot else '✓ Uygun'} ({score_val}/100)"
            + (f" | Sinyaller: {', '.join(str(m) for m in matched[:4])}" if matched else "")
        )
        accepted.append(enriched)

    accepted.sort(key=lambda row: -int(row.get("brand_fit_score", 0)))
    return accepted, filtered_out


def decode_bing_url(bing_ck_url: str) -> str | None:
    """Bing ck/a redirect linkinden hedef URL'yi base64 çözerek çıkarır."""
    try:
        import base64

        parsed = urllib.parse.urlparse(bing_ck_url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("u"):
            u_val = qs["u"][0]
            if u_val.startswith("a1"):
                clean_b64 = u_val[2:]
                padding = 4 - (len(clean_b64) % 4)
                if padding != 4:
                    clean_b64 += "=" * padding
                return base64.b64decode(clean_b64).decode("utf-8", errors="ignore")
    except (ValueError, TypeError) as err:
        logger.debug("Bing URL decode skipped: %s", err)
    return None


async def search_web_engines(query: str, session: aiohttp.ClientSession, max_results: int = 120) -> list[dict[str, str]]:
    results: list[dict[str, str]] = []
    seen: set[str] = set()
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9,tr-TR,tr;q=0.8,de;q=0.7",
        "Accept-Encoding": "gzip, deflate",
    }

    # 1. Bing Search Motoru (5 Sayfa Derin Tarama: 1, 11, 21, 31, 41)
    for offset in [1, 11, 21, 31, 41]:
        if len(results) >= max_results:
            break
        try:
            b_url = f"https://www.bing.com/search?q={urllib.parse.quote(query)}&first={offset}"
            async with session.get(b_url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    body = await resp.text()
                    parser = LexborHTMLParser(body)
                    nodes = parser.css("li.b_algo")
                    for node in nodes:
                        title_node = node.css_first("h2 a")
                        if not title_node:
                            continue
                        title = title_node.text(strip=True)
                        raw_href = title_node.attributes.get("href", "")
                        real_target = decode_bing_url(raw_href) if "bing.com/ck/" in raw_href else raw_href
                        if real_target and real_target.startswith("http"):
                            host = URL(real_target).host or ""
                            clean_h = host.lower().removeprefix("www.")
                            if (
                                clean_h
                                and not any(clean_h == s or clean_h.endswith("." + s) for s in SKIP_DOMAINS)
                                and clean_h not in seen
                            ):
                                seen.add(clean_h)
                                clean_name = title.split("-")[0].split("|")[0].split(":")[0].strip()
                                results.append({"name": clean_name or clean_h, "website": real_target})
        except _WORKER_ERRORS as e:
            print(f"[Bing Error] {e}")

    # 2. DuckDuckGo POST Motoru
    if len(results) < max_results:
        try:
            ddg_headers = dict(headers)
            ddg_headers["Content-Type"] = "application/x-www-form-urlencoded"
            async with session.post(
                "https://html.duckduckgo.com/html/",
                data={"q": query},
                headers=ddg_headers,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status == 200:
                    body = await resp.text()
                    parser = LexborHTMLParser(body)
                    nodes = parser.css(".result, .web-result")
                    for node in nodes:
                        if len(results) >= max_results:
                            break
                        t_node = node.css_first(".result__title .result__a")
                        if not t_node:
                            continue
                        title = t_node.text(strip=True)
                        raw_href = t_node.attributes.get("href", "")
                        target = None
                        if "uddg=" in raw_href:
                            qs = urllib.parse.parse_qs(urllib.parse.urlparse(raw_href).query)
                            if "uddg" in qs:
                                target = qs["uddg"][0]
                        elif raw_href.startswith("http"):
                            target = raw_href
                        if target:
                            host = URL(target).host or ""
                            clean_h = host.lower().removeprefix("www.")
                            if (
                                clean_h
                                and not any(clean_h == s or clean_h.endswith("." + s) for s in SKIP_DOMAINS)
                                and clean_h not in seen
                            ):
                                seen.add(clean_h)
                                clean_name = title.split("-")[0].split("|")[0].split(":")[0].strip()
                                results.append({"name": clean_name or clean_h, "website": target})
        except _WORKER_ERRORS as e:
            print(f"[DDG Error] {e}")

    # 3. DuckDuckGo GET /lite/ Fallback (Bulut IP dostu)
    if len(results) < 25:
        try:
            lite_url = f"https://lite.duckduckgo.com/lite/?q={urllib.parse.quote(query)}"
            async with session.get(lite_url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    body = await resp.text()
                    parser = LexborHTMLParser(body)
                    for a in parser.css("a.result-link"):
                        if len(results) >= max_results:
                            break
                        raw_href = a.attributes.get("href", "")
                        title = a.text(strip=True)
                        if "uddg=" in raw_href:
                            qs = urllib.parse.parse_qs(urllib.parse.urlparse(raw_href).query)
                            target = qs.get("uddg", [None])[0]
                        else:
                            target = raw_href
                        if target and target.startswith("http"):
                            host = URL(target).host or ""
                            clean_h = host.lower().removeprefix("www.")
                            if (
                                clean_h
                                and not any(clean_h == s or clean_h.endswith("." + s) for s in SKIP_DOMAINS)
                                and clean_h not in seen
                            ):
                                seen.add(clean_h)
                                clean_name = title.split("-")[0].split("|")[0].split(":")[0].strip()
                                results.append({"name": clean_name or clean_h, "website": target})
        except _WORKER_ERRORS as e:
            print(f"[DDG-Lite Error] {e}")

    return results


async def crawl_site(company: dict[str, str], session: aiohttp.ClientSession, brand_id: str = BRAND_ID) -> dict[str, Any]:
    target_url = company["website"]
    company_region = company.get("region") or TARGET_REGION
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

    lead: dict[str, Any] = {
        "brand_id": _normalize_brand_id(brand_id),
        "Firma Adı": company["name"],
        "Web Sitesi": target_url,
        "Şehir/İlçe": company_region,
        "Kategori": TARGET_KEYWORD,
        "Telefon": "",
        "Doğrulanmış E-Postalar": "",
        "Instagram Linki": "",
        "LinkedIn Linki": "",
        "dom_signals": {},
        "Scrape_Tarihi": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }

    try:
        async with session.get(target_url, headers=headers, timeout=aiohttp.ClientTimeout(total=12), ssl=False) as resp:
            if resp.status == 200:
                html_text = await resp.text(errors="ignore")
                emails, phones, igs, lis = extract_contacts(html_text)
                if emails:
                    lead["Doğrulanmış E-Postalar"] = "; ".join(emails)
                if phones:
                    lead["Telefon"] = phones[0]
                if igs:
                    lead["Instagram Linki"] = igs[0]
                if lis:
                    lead["LinkedIn Linki"] = lis[0]
                lead["dom_signals"] = _standalone_analyze_dom(html_text, target_url)
    except _WORKER_ERRORS as err:
        logger.debug("Site crawl skipped for %s: %s", target_url, err)

    return lead


async def main() -> None:
    start_time = time.time()
    print(
        f"🚀 [Worker Başlatıldı] ID: {WORKER_ID} | SubWorker: {SUB_WORKER_INDEX} | "
        f"Marka: {BRAND_ID} | Mod: {DISCOVERY_MODE} | Hedef: '{TARGET_KEYWORD}' ({TARGET_REGION})"
    )

    # MongoDB Bağlantısı
    mongo_client = None
    leads_col = None
    try:
        mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        mongo_client.admin.command("ping")
        db = mongo_client[os.getenv("MONGO_DB_NAME", "b2b_scraper")]
        leads_col = db["leads"]
        print("✓ MongoDB Atlas bağlantısı doğrulandı!")
    except _WORKER_ERRORS as e:
        print(f"⚠️ MongoDB Atlas Bağlantı Uyarısı: {e}")

    # 1. Bölgeleri Çözümle
    raw_regions = [r.strip() for r in TARGET_REGION.split(",") if r.strip()]
    if not raw_regions:
        raw_regions = ["İstanbul"]

    sub_idx = 0
    try:
        sub_idx = max(int(re.sub(r"\D", "", str(SUB_WORKER_INDEX or "1"))) - 1, 0)
    except (ValueError, TypeError):
        sub_idx = 0

    assigned_regions = raw_regions
    if len(raw_regions) >= 3:
        assigned_regions = [r for i, r in enumerate(raw_regions) if i % 3 == (sub_idx % 3)]
        if not assigned_regions:
            assigned_regions = [raw_regions[sub_idx % len(raw_regions)]]

    raw_kw_list = [k.strip() for k in TARGET_KEYWORD.split(",") if k.strip()]
    if not raw_kw_list:
        raw_kw_list = [TARGET_KEYWORD.strip() or "Tekstil Toptan"]

    sub_queries_with_region = []
    for reg in assigned_regions:
        is_tr = any(c in f"{TARGET_KEYWORD} {reg}".lower() for c in "çğıöşü")

        if len(raw_kw_list) > 1:
            worker_kws = [k for i, k in enumerate(raw_kw_list) if i % 3 == (sub_idx % 3)]
            if not worker_kws:
                worker_kws = [raw_kw_list[sub_idx % len(raw_kw_list)]]
            for kw in worker_kws:
                sub_queries_with_region.append((f"{kw} {reg}".strip(), reg))
                sub_queries_with_region.append((f"{kw} in {reg}".strip(), reg))
        else:
            base_kw = raw_kw_list[0]
            if is_tr:
                if sub_idx % 3 == 0:
                    variations = [
                        f"{base_kw} {reg} toptan satış",
                        f"{base_kw} {reg} iletişim",
                        f"{base_kw} mağazaları {reg}",
                    ]
                elif sub_idx % 3 == 1:
                    variations = [
                        f"{base_kw} toptan imalat {reg}",
                        f"{base_kw} üretici fabrika {reg}",
                        f"{base_kw} imalatçıları {reg}",
                    ]
                else:
                    variations = [
                        f"{base_kw} tedarikçi {reg}",
                        f"{base_kw} sanayi ve ticaret {reg}",
                        f"{base_kw} ihracat dış ticaret {reg}",
                    ]
            else:
                if sub_idx % 3 == 0:
                    variations = [
                        f"{base_kw} {reg}".strip(),
                        f"{base_kw} wholesale suppliers {reg}".strip(),
                        f"{base_kw} stores {reg}".strip(),
                    ]
                elif sub_idx % 3 == 1:
                    variations = [
                        f"{base_kw} manufacturer factory {reg}".strip(),
                        f"{base_kw} producers {reg}".strip(),
                        f"{base_kw} industrial {reg}".strip(),
                    ]
                else:
                    variations = [
                        f"{base_kw} boutique distributors {reg}".strip(),
                        f"{base_kw} trade exporters {reg}".strip(),
                        f"{base_kw} supply chain {reg}".strip(),
                    ]
            for v in variations:
                sub_queries_with_region.append((v, reg))

    connector = aiohttp.TCPConnector(resolver=aiohttp.ThreadedResolver(), ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        found_companies: list[dict[str, str]] = []
        seen_sites: set[str] = set()

        for q, reg in sub_queries_with_region:
            print(f"🔍 [Alt Arama #{sub_idx+1}] ({reg}) -> {q}")
            comps = await search_web_engines(q, session, max_results=50)
            for c in comps:
                w_clean = c.get("website", "").lower()
                if w_clean and w_clean not in seen_sites:
                    seen_sites.add(w_clean)
                    c["region"] = reg
                    found_companies.append(c)
            if len(found_companies) >= 150:
                break

        print(f"✓ Toplam {len(found_companies)} benzersiz aday web sitesi tespit edildi.")

        if not found_companies:
            print("Sonuç bulunamadı.")
            return

        print("🌐 Siteler derinlemesine taranıyor ve iletişim verileri çıkarılıyor...")
        crawl_sem = asyncio.Semaphore(15)

        async def _crawl_bounded(comp: dict[str, str]) -> dict[str, Any]:
            async with crawl_sem:
                return await crawl_site(comp, session, brand_id=BRAND_ID)

        tasks = [_crawl_bounded(comp) for comp in found_companies[:120]]
        scraped_leads = await asyncio.gather(*tasks)

    final_leads, filtered_out = apply_targeted_scoring(
        scraped_leads,
        discovery_mode=DISCOVERY_MODE,
        brand_id=BRAND_ID,
    )
    if DISCOVERY_MODE == "brand_targeted":
        print(f"🎯 Hedef Odaklı Skorlama: {len(final_leads)} kabul, {filtered_out} eşik altı elendi.")

    if final_leads:
        try:
            Path("cloud_leads.json").write_text(
                json.dumps(final_leads, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            print(f"📁 {len(final_leads)} firma cloud_leads.json dosyasına yazıldı.")
        except _WORKER_ERRORS as e:
            print(f"JSON kayıt hatası: {e}")

    if leads_col is not None and final_leads:
        ops = []
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        for lead_item in final_leads:
            lead_item["brand_id"] = BRAND_ID
            lead_item["_worker"] = WORKER_ID
            lead_item["workflow_id"] = WORKFLOW_ID
            lead_item["workflow_name"] = WORKFLOW_NAME
            lead_item["Scrape_Tarihi"] = now_str
            lead_item["Son_Guncelleme_Tarihi"] = now_str
            web = lead_item.get("Web Sitesi", "")
            name = lead_item.get("Firma Adı", "")
            fil = (
                {"brand_id": BRAND_ID, "Web Sitesi": web}
                if web
                else {"brand_id": BRAND_ID, "Firma Adı": name}
            )

            ops.append(
                UpdateOne(
                    fil,
                    {
                        "$set": lead_item,
                        "$addToSet": {"workflows": WORKFLOW_ID},
                        "$setOnInsert": {"Ilk_Eklenme_Tarihi": now_str},
                    },
                    upsert=True,
                )
            )

        if ops:
            res = leads_col.bulk_write(ops, ordered=False)
            total_saved = (res.upserted_count or 0) + (res.modified_count or 0)
            print(f"🎉 BAŞARILI: {total_saved} firma doğrudan MongoDB Atlas havuzuna yazıldı (Marka: {BRAND_ID})!")
    else:
        print(f"Scraped {len(final_leads)} leads (local only).")

    total_dur = time.time() - start_time
    m, s = divmod(int(total_dur), 60)
    print(f"⏱️ Toplam Çalışma Süresi: {m} dakika {s} saniye ({total_dur:.1f}s)")


if __name__ == "__main__":
    asyncio.run(main())
