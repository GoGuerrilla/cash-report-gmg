"""
Website Auditor
Crawls the client's site — homepage, about page, and one service/offering page
— scoring technical health, content quality, and conversion readiness from
site-level findings across all audited pages.

Design principles
─────────────────
  1. Platform detection first — adjust expectations for SSR vs SPA.
  2. URL normalization — tracking params stripped, redirects followed.
  3. Target page discovery — deliberately fetches homepage + about + service
     page rather than crawling randomly.
  4. Three-state signals — Found / Missing / Unable-to-validate.
     'Unable' is scored neutrally, never as a failure.
  5. All-fail auto-retry — if homepage signals all blank, re-fetch once.
  6. Data quality — returns a data_quality dict with reliability score 0–100.
"""
import os
import re
import time
import logging
from urllib.parse import urljoin, urlparse
from typing import Dict, Any, List, Optional, Tuple

try:
    import requests
    REQUESTS_OK = True
except ImportError:
    REQUESTS_OK = False

from auditors.scrape_utils import (
    fetch_url, fetch_url_ex, parse_html, detect_platform,
    extract_schema,
    get_title, get_meta_description, get_canonical,
    get_og_tags, get_twitter_card, get_robots_meta,
    get_headings, get_word_count,
)

_JS_SPA_PLATFORMS = {"react", "vue", "wix"}

log = logging.getLogger(__name__)

# Off-site social-platform domains — never a lead magnet, always a link
# to an external social profile. Horizon Advisers 2026-05-15: the
# homepage's Facebook footer icon was being captured as the lead-magnet
# URL because the static-fetch scan iterated <a> tags without a
# domain guard, and downstream the report celebrated "Lead magnet
# present on website" while also recommending "Build a lead magnet."
_LEAD_MAGNET_SKIP_DOMAINS = (
    "facebook.com", "fb.com", "fb.me",
    "instagram.com", "instagr.am",
    "twitter.com", "x.com",
    "linkedin.com", "lnkd.in",
    "tiktok.com",
    "youtube.com", "youtu.be",
    "pinterest.com",
    "reddit.com",
    "snapchat.com",
    "threads.net",
    "discord.com", "discord.gg",
    "telegram.org", "t.me",
    "whatsapp.com", "wa.me",
    "linktr.ee", "lnk.bio", "beacons.ai", "bio.link",
)


def _is_offsite_social_url(url: str) -> bool:
    """True if the URL points to an external social platform or bio-link
    aggregator. Social profile links are not lead magnets — they're
    outbound platform links that should never be promoted to a lead-
    magnet finding."""
    if not url:
        return False
    url_lc = url.lower()
    return any(d in url_lc for d in _LEAD_MAGNET_SKIP_DOMAINS)


# Lead magnet / funnel detection — scanned in _analyze_page() on the homepage
_LEAD_MAGNET_HREF_KWS = (
    "cash-report", "free-report", "free-audit", "lead-magnet",
    "checklist", "guide", "download", "report", "get-my",
    "free-guide", "ebook", "webinar", "resource", "audit",
    # Per Dave 2026-05-08 (GMG): the agency's email-list CTA reads
    # "Get Marketing Insights" → /insights or /newsletter. Add these
    # paths so the lead-magnet detector catches advisory-style CTAs.
    "insights", "newsletter", "subscribe", "join",
)
_LEAD_MAGNET_TEXT_KWS = (
    "free report", "free audit", "free guide", "free checklist",
    "free download", "get your free", "get my free", "download now",
    "get the report", "cash report", "free resource", "free ebook",
    # Advisory / newsletter CTAs (Dave 2026-05-08 — GMG smoke test).
    # Real-world copy is rarely "free [thing]" — it's "Get [thing]" or
    # "Join the [list]". Cover both patterns.
    "get marketing insights", "marketing insights",
    "get insights", "weekly insights", "weekly tips",
    "join the list", "join our list", "join the newsletter",
    "subscribe", "get updates", "get the newsletter",
    "get my free marketing audit", "get my marketing audit",
    "get a free audit", "get my audit", "free marketing audit",
)

# Keywords used to identify the About page
_ABOUT_SLUGS = frozenset({
    "about", "about-us", "about-me", "who-we-are", "our-story",
    "team", "our-team", "company", "mission",
})

# Keywords used to identify a Services / Offerings page. Per Swift Profit
# Systems beta feedback 2026-05-06: real sites use custom service-page slugs
# (e.g. /assess, /educate, /pca, /audit, /process, /how-it-works) that the
# prior tight vocab missed. Substring-matched in the normalized page data.
_SERVICE_SLUGS = frozenset({
    "services", "service", "solutions", "solution",
    "what-we-do", "offerings", "offering", "products", "product",
    "work", "packages", "package", "pricing", "plans", "plan",
    "audit", "assess", "assessment", "educate", "diagnose", "diagnostic",
    "process", "how-it-works", "approach", "method", "methodology",
    "engagement", "engagements",
})


def _fetch_sitemap_urls(base_url: str, max_urls: int = 30) -> List[str]:
    """
    Best-effort sitemap.xml fetch + URL extraction. Tries common sitemap paths,
    parses <loc> entries, deduplicates, and caps at max_urls so the local crawler's
    startUrls list stays bounded.

    Added 2026-05-05 per Swift Profit Systems beta feedback: the prior crawl
    only used hard-coded _PRIORITY_GROUPS slugs and missed sites with custom
    paths like /about-elliot, /educate, /pca. Sitemap is the canonical source
    of truth for what URLs the site declares.

    Returns [] on any failure — the local crawler falls back to its priority-group
    discovery when the list is empty.
    """
    if not REQUESTS_OK or not base_url:
        return []
    base = base_url.rstrip("/")
    candidates = [
        f"{base}/sitemap.xml",
        f"{base}/sitemap_index.xml",
        f"{base}/sitemap.xml.gz",
    ]
    headers = {"User-Agent": "Mozilla/5.0 (compatible; CASHReportBot/1.0)"}
    domain = urlparse(base).netloc

    def _fetch_xml(xml_url: str) -> str:
        """Fetch a sitemap URL and return the body, or '' on any failure."""
        try:
            r = requests.get(xml_url, headers=headers, timeout=8, allow_redirects=True)
            if r.status_code == 200 and r.text:
                return r.text
        except Exception:
            pass
        return ""

    def _extract_locs(xml_body: str) -> List[str]:
        """Pull all <loc>…</loc> entries from a sitemap body."""
        return re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", xml_body, re.IGNORECASE)

    for url in candidates:
        body = _fetch_xml(url)
        if not body:
            continue

        # Sitemap-index detection. Per Dave 2026-05-07 (GMG smoke test):
        # Wix / Squarespace / Webflow root sitemaps are typically
        # <sitemapindex> documents pointing at sub-sitemaps. The previous
        # regex grabbed those sub-sitemap *.xml URLs and treated them as
        # content pages — the crawler wasted effort trying to
        # render XML as HTML, and the actual content URLs (inside the
        # sub-sitemaps) were never reached. Detect the index format and
        # recurse one level so we extract real page URLs.
        is_index = "<sitemapindex" in body.lower()
        if is_index:
            sub_urls = _extract_locs(body)
            # Only follow sub-sitemaps on the same domain; skip CDN/staging.
            sub_urls = [u for u in sub_urls if urlparse(u).netloc == domain]
            page_locs: List[str] = []
            for sub in sub_urls:
                sub_body = _fetch_xml(sub)
                if sub_body:
                    page_locs.extend(_extract_locs(sub_body))
        else:
            page_locs = _extract_locs(body)

        # Filter: same domain, drop any leftover *.xml entries (belt-and-
        # suspenders against malformed mixed-content sitemaps), dedupe,
        # cap at max_urls.
        same_domain = [
            u for u in page_locs
            if urlparse(u).netloc == domain
            and not u.lower().rstrip("/").endswith(".xml")
        ]
        seen = set()
        urls: List[str] = []
        for u in same_domain:
            u_norm = u.rstrip("/")
            if u_norm == base:
                continue
            if u_norm in seen:
                continue
            seen.add(u_norm)
            urls.append(u)
            if len(urls) >= max_urls:
                break
        if urls:
            return urls
    return []


class WebsiteAuditor:
    def __init__(self, url: str, max_pages: int = 10):
        self.base_url    = url.rstrip("/")
        self._orig_url   = url.rstrip("/")
        self.max_pages   = max_pages
        self.domain      = urlparse(url).netloc
        self.platform    = "unknown"
        self._retry_done = False

    # ─────────────────────────────────────────────────────────────
    #  Public entry point
    # ─────────────────────────────────────────────────────────────

    def run(self) -> Dict[str, Any]:
        results = {
            "url": self.base_url, "status": "ok", "pages_crawled": 0,
            "load_time_seconds": None,
            "https_enabled": self.base_url.startswith("https"),
            "homepage": {}, "pages": [], "pages_detail": [],
            "issues": [], "strengths": [], "scores": {},
            "platform": "unknown",
        }

        if not REQUESTS_OK:
            results["status"] = "skipped"
            return results

        # ── Step 0: URL normalisation ────────────────────────
        html, status, final_url = fetch_url_ex(self.base_url)
        redirects_resolved = (final_url != self.base_url)
        if final_url:
            self.base_url    = final_url
            results["url"]   = final_url
            self.domain      = urlparse(final_url).netloc
            results["https_enabled"] = final_url.startswith("https")

        # ── Step 1: Crawl target pages ───────────────────────
        # Manual workflow path: use the local/static crawler only.
        # We keep the static-richness probe because it helps us distinguish
        # between content-rich HTML and JS-shell sites, but we no longer
        # escalate to any third-party content crawler.
        static_pages_data = None
        static_sufficient = False

        try:
            static_pages_data = self._crawl_target_pages(
                results, cached_html=html, cached_status=status
            )
            static_sufficient = self._is_static_sufficient(
                static_pages_data, homepage_html=html or ""
            )
        except Exception as exc:
            log.warning("static-first probe failed: %s", exc)
            static_pages_data = None
            static_sufficient = False

        if static_sufficient:
            pages_data    = static_pages_data
            self.platform = (
                results.get("platform")
                or (static_pages_data[0].get("platform") if static_pages_data else "unknown")
            )
            log.info(
                "[STATIC_FIRST] base_url=%s pages=%d data_source=static_or_playwright",
                self.base_url, len(pages_data),
            )
        else:
            pages_data = static_pages_data or []
            if not pages_data:
                try:
                    pages_data = self._crawl_target_pages(
                        results, cached_html=html, cached_status=status
                    )
                except Exception as exc:
                    results["status"] = "error"
                    results["issues"].append(f"Crawl error: {str(exc)}")
                    self._attach_data_quality(results, redirects_resolved)
                    return results
            self.platform = (
                results.get("platform")
                or (pages_data[0].get("platform") if pages_data else "unknown")
            )
            # Compatibility key retained for downstream heuristics that still
            # expect this slot even though manual mode no longer fills it from
            # a third-party crawler.
            results["apify_blog_posts"] = []
            log.info(
                "[LOCAL_CONTENT_FALLBACK] base_url=%s pages=%d data_source=static_or_playwright",
                self.base_url, len(pages_data),
            )

        results["pages"]         = pages_data
        results["pages_crawled"] = len(pages_data)
        results["pages_detail"]  = [
            {"url": p["url"], "type": p.get("page_type", "other"),
             "title": p.get("title", ""), "h1_count": p.get("h1_count", 0),
             "word_count": p.get("word_count", 0),
             "has_schema": p.get("has_schema_markup", False)}
            for p in pages_data
        ]
        results["homepage"] = pages_data[0] if pages_data else {}
        results["platform"] = self.platform

        # ── Step 2: All-fail auto-retry ──────────────────────
        hp = results["homepage"]
        if hp and not self._retry_done and self._all_empty(hp):
            time.sleep(2)
            self._retry_done = True
            try:
                pages_data = self._crawl_target_pages(results, cached_html=None,
                                                       cached_status=None)
                results["pages"]         = pages_data
                results["pages_crawled"] = len(pages_data)
                results["homepage"]      = pages_data[0] if pages_data else {}
            except Exception:
                pass

        # ── Step 3: Score and evaluate ───────────────────────
        results["scores"]    = self._score_site(results)
        results["issues"]    = self._detect_issues(results)
        results["strengths"] = self._detect_strengths(results)
        self._attach_data_quality(results, redirects_resolved)
        return results

    # ─────────────────────────────────────────────────────────────
    #  Static-fetch-first probe
    # ─────────────────────────────────────────────────────────────

    def _is_static_sufficient(
        self,
        pages_data: Optional[List[Dict]],
        homepage_html: str = "",
    ) -> bool:
        """
        Decide whether a static fetch is rich enough to trust on its own.

        The bar is intentionally strict — false positives (saying "static is
        sufficient" when it isn't) ship sparse reports, which is worse than
        falling back to the deeper local crawl is acceptable; false negatives
        just mean we do more local work, not less accuracy.

        Returns True only when ALL of:
          - pages_data is non-empty and the homepage page exists
          - The homepage HTML carries no Wix / Squarespace / Webflow /
            Shopify fingerprint (those platforms are JS-hydrated; static
            fetch returns a near-empty shell)
          - Homepage has title + meta description + ≥1 H1 + ≥1 schema
            block + ≥300 words of body text

        Logs the verdict so we can confirm in Railway which audits skipped
        the static probe and which needed deeper local crawling.
        """
        if not pages_data:
            return False
        hp = pages_data[0] if pages_data else None
        if not hp:
            return False

        # Platform fingerprint check — JS-heavy platforms often render thin
        # static HTML, so treat them conservatively in the local-only flow.
        if homepage_html:
            lowered = homepage_html.lower()
            platform_markers = {
                "wix": ["wix.com", "wixsite", "static.parastorage.com"],
                "squarespace": ["squarespace", "static1.squarespace.com"],
                "webflow": ["webflow", "cdn.prod.website-files.com"],
                "shopify": ["shopify", "cdn.shopify.com"],
            }
            js_heavy = {
                name for name, needles in platform_markers.items()
                if any(needle in lowered for needle in needles)
            }
            if js_heavy:
                log.info(
                    "[STATIC_FIRST] %s platform detected — using conservative static fallback",
                    sorted(js_heavy),
                )
                return False

        # Content-richness check — homepage must look complete in static HTML.
        has_title  = bool(hp.get("title"))
        vs         = hp.get("validation_states", {}) or {}
        has_meta   = (vs.get("meta") == "found"
                      or bool(hp.get("meta_description")))
        has_h1     = (hp.get("h1_count", 0) or 0) >= 1
        has_schema = bool(hp.get("schema_types") or hp.get("has_schema_markup"))
        wc         = hp.get("word_count", 0) or 0
        has_body   = wc >= 300

        sufficient = all((has_title, has_meta, has_h1, has_schema, has_body))
        log.info(
            "[STATIC_FIRST] probe: title=%s meta=%s h1=%s schema=%s "
            "words=%d → sufficient=%s",
            has_title, has_meta, has_h1, has_schema, wc, sufficient,
        )
        return sufficient

    # ─────────────────────────────────────────────────────────────
    #  Target page discovery and crawling
    # ─────────────────────────────────────────────────────────────

    def _crawl_target_pages(
        self,
        results: dict,
        cached_html: Optional[str] = None,
        cached_status: Optional[int] = None,
    ) -> List[Dict]:
        """
        Crawl three specific pages: homepage, about page, service/offering page.
        Falls back to random crawl (up to max_pages) if target pages can't be found.
        """
        pages:   List[Dict] = []
        visited: set        = set()

        # ── Homepage ─────────────────────────────────────────
        hp_html   = cached_html
        hp_status = cached_status or 200

        if hp_html is None:
            start     = time.time()
            hp_html, hp_status = fetch_url(self.base_url)
            lt        = round(time.time() - start, 2) if hp_html else None
        else:
            lt = None

        if hp_html:
            soup = parse_html(hp_html)
            if soup:
                results["load_time_seconds"] = lt
                self.platform = detect_platform(soup, hp_html)
                hp_data = self._analyze_page(
                    self.base_url, soup, hp_html, lt, hp_status, "homepage"
                )
                pages.append(hp_data)
                visited.add(self.base_url)

                # ── Discover target page URLs from homepage links ──
                about_url, service_url = self._find_target_pages(soup)

                # ── About page ───────────────────────────────
                if about_url and about_url not in visited:
                    visited.add(about_url)
                    ab_html, ab_status = fetch_url(about_url)
                    if ab_html:
                        ab_soup = parse_html(ab_html)
                        if ab_soup:
                            ab_data = self._analyze_page(
                                about_url, ab_soup, ab_html, None, ab_status, "about"
                            )
                            pages.append(ab_data)

                # ── Service page ─────────────────────────────
                if service_url and service_url not in visited:
                    visited.add(service_url)
                    sv_html, sv_status = fetch_url(service_url)
                    if sv_html:
                        sv_soup = parse_html(sv_html)
                        if sv_soup:
                            sv_data = self._analyze_page(
                                service_url, sv_soup, sv_html, None, sv_status, "service"
                            )
                            pages.append(sv_data)

        # Fallback: if we only have homepage, crawl a few more links
        if len(pages) < 2 and pages:
            hp_soup = parse_html(hp_html) if hp_html else None
            if hp_soup:
                for a in hp_soup.find_all("a", href=True):
                    if len(pages) >= min(self.max_pages, 4):
                        break
                    full_url = urljoin(self.base_url, a["href"])
                    p = urlparse(full_url)
                    if p.netloc != self.domain or full_url in visited:
                        continue
                    if any(ext in p.path.lower() for ext in (".jpg", ".png", ".pdf", ".css", ".js")):
                        continue
                    visited.add(full_url)
                    ex_html, ex_status = fetch_url(full_url)
                    if ex_html:
                        ex_soup = parse_html(ex_html)
                        if ex_soup:
                            ex_data = self._analyze_page(
                                full_url, ex_soup, ex_html, None, ex_status, "other"
                            )
                            pages.append(ex_data)

        return pages

    def _find_target_pages(
        self, homepage_soup: Any
    ) -> Tuple[Optional[str], Optional[str]]:
        """
        Scan homepage links to identify the most likely About and Service pages.

        Matching strategy:
          1. Check href path segments against slug keyword sets
          2. Check visible link text against the same keyword sets

        Returns (about_url, service_url) — either may be None.
        """
        about_url   = None
        service_url = None

        for a in homepage_soup.find_all("a", href=True):
            href = a.get("href", "").strip()
            if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
                continue

            full_url = urljoin(self.base_url, href)
            parsed   = urlparse(full_url)
            if parsed.netloc and parsed.netloc != self.domain:
                continue  # external link

            # Extract path segments and link text for matching
            path_parts = {
                seg.lower().rstrip("/")
                for seg in parsed.path.split("/")
                if seg
            }
            link_text = a.get_text(" ", strip=True).lower()

            if about_url is None and (
                path_parts & _ABOUT_SLUGS
                or any(k in link_text for k in ("about", "who we are", "our story", "our team"))
            ):
                about_url = full_url

            if service_url is None and (
                path_parts & _SERVICE_SLUGS
                or any(k in link_text for k in ("service", "solution", "what we do",
                                                  "offering", "package", "pricing"))
            ):
                service_url = full_url

            if about_url and service_url:
                break

        return about_url, service_url

    # ─────────────────────────────────────────────────────────────
    #  Per-page signal extraction (three-state)
    # ─────────────────────────────────────────────────────────────

    def _analyze_page(
        self, url: str, soup: Any, html: str,
        load_time: Optional[float], status: int, page_type: str,
    ) -> Dict:
        platform  = self.platform
        wc        = get_word_count(soup)
        crawl_quality = "partial" if (platform in _JS_SPA_PLATFORMS and wc < 150) else "ok"

        title     = get_title(soup)
        meta_desc = get_meta_description(soup)
        headings  = get_headings(soup, platform)
        canonical = get_canonical(soup)
        robots_m  = get_robots_meta(soup)
        og        = get_og_tags(soup)
        twitter   = get_twitter_card(soup)
        schema_types, _ = extract_schema(soup)

        viewport_tag = soup.find(
            "meta", attrs={"name": lambda x: x and x.lower() == "viewport"}
        )
        has_viewport = bool(viewport_tag)

        images             = soup.find_all("img")
        images_missing_alt = sum(1 for img in images if not img.get("alt"))

        page_text  = soup.get_text(separator=" ").lower()
        cta_kws    = ["buy", "get started", "contact", "free", "sign up",
                      "subscribe", "book", "shop now", "schedule", "call us"]
        cta_count  = sum(page_text.count(kw) for kw in cta_kws)
        has_phone  = bool(re.search(r'\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}', page_text))
        has_email  = bool(re.search(
            r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}', page_text
        ))

        all_links    = soup.find_all("a", href=True)
        internal_cnt = sum(1 for a in all_links if self.domain in urljoin(url, a["href"]))

        # ── Lead magnet / funnel signal detection ──────────────────────────
        lead_magnet_url = None
        lead_magnet_cta = None

        for a in all_links:
            href    = a.get("href", "")
            href_lc = href.lower()
            text_lc = a.get_text(" ", strip=True).lower()
            # Off-site social URLs are NEVER lead magnets — Horizon
            # Advisers 2026-05-15 caught a Facebook footer icon being
            # promoted to lead_magnet_url because no domain guard ran.
            if _is_offsite_social_url(href):
                continue
            if any(kw in href_lc for kw in _LEAD_MAGNET_HREF_KWS):
                lead_magnet_url = href.strip()
                lead_magnet_cta = a.get_text(" ", strip=True)
                break
            if not lead_magnet_url and any(kw in text_lc for kw in _LEAD_MAGNET_TEXT_KWS):
                lead_magnet_url = href.strip()
                lead_magnet_cta = a.get_text(" ", strip=True)

        if not lead_magnet_url:
            for btn in soup.find_all(["button", "input"]):
                btn_text = (btn.get_text(" ", strip=True) or btn.get("value", "")).lower()
                if any(kw in btn_text for kw in _LEAD_MAGNET_TEXT_KWS):
                    lead_magnet_cta = btn.get_text(" ", strip=True) or btn.get("value", "")
                    break

        iframes = soup.find_all("iframe")
        forms   = soup.find_all("form")

        def vs(value: Any) -> str:
            if crawl_quality == "failed":
                return "unable"
            if not value and platform in _JS_SPA_PLATFORMS and wc < 150:
                return "unable"
            return "found" if value else "missing"

        validation_states = {
            "title":    vs(title),
            "meta":     vs(meta_desc),
            "h1":       vs(headings["h1s"]),
            "schema":   vs(schema_types),
            "og":       vs(og.get("present")),
            "twitter":  vs(twitter.get("present")),
            "viewport": vs(has_viewport),
        }

        return {
            "url":                     url,
            "page_type":               page_type,
            "status_code":             status,
            "load_time":               load_time,
            "platform":                platform,
            "crawl_quality":           crawl_quality,
            "validation_states":       validation_states,
            "title":                   title,
            "title_length":            len(title),
            "meta_description":        meta_desc,
            "meta_description_length": len(meta_desc),
            "h1_count":                len(headings["h1s"]),
            "h1_text":                 headings["h1s"],
            "h2_count":                len(headings["h2s"]),
            # H2 text preserved so the icp_auditor can detect when
            # service-block H2s communicate audience (Horizon Advisers
            # 2026-05-18: "Individual Financial Planning", "Employee
            # Benefit Services", "Elder Care and Asset Protection" all
            # imply the firm serves individuals + businesses + families,
            # even though the title/H1 don't literally say so).
            "h2_text":                 headings["h2s"],
            "canonical_url":           canonical,
            "is_indexable":            robots_m["is_indexable"],
            "has_og_tags":             og.get("present") or False,
            "has_og_image":            og.get("has_og_image", False),
            "has_twitter_card":        twitter.get("present") or False,
            "schema_types":            schema_types,
            "has_schema_markup":       len(schema_types) > 0,
            "has_viewport_meta":       has_viewport,
            "image_count":             len(images),
            "images_missing_alt":      images_missing_alt,
            "internal_links":          internal_cnt,
            "external_links":          len(all_links) - internal_cnt,
            "cta_count":               cta_count,
            "word_count":              wc,
            # Horizon Advisers 2026-05-18: the static-fetch path was
            # returning a page dict with NO 'text' field, so the
            # downstream _merge_website_data ICP-keyword scan ran
            # against only title + meta + h1 (~30 words for HA) instead
            # of the 1021-word page body that BeautifulSoup actually
            # extracts. ICP keywords like 'individuals', 'families',
            # 'businesses', 'finances' never matched — even though all
            # four are in plain HTML on HA's homepage. The local-rich path
            # already includes 'text' (capped at 6000 chars per page,
            # mirrors the normalized-page path; keep both
            # paths feed _merge_website_data the same shape.
            "text":                    (page_text or "")[:6000],
            "has_phone":               has_phone,
            "has_email_visible":       has_email,
            "lead_magnet_url":         lead_magnet_url,
            "lead_magnet_cta":         lead_magnet_cta,
            "has_form":                len(forms) > 0,
            "form_count":              len(forms),
            "has_iframe":              len(iframes) > 0,
            "iframe_sources":          [f.get("src", "")[:80] for f in iframes if f.get("src")][:3],
        }

    # ─────────────────────────────────────────────────────────────
    #  Scoring (site-level — aggregates across all pages)
    # ─────────────────────────────────────────────────────────────

    def _score_site(self, results: dict) -> Dict[str, int]:
        """
        Score from site-level findings across all crawled pages.
        Homepage is the primary reference (weight ~0.6).
        About and service pages contribute secondary signals (+bonuses).
        """
        hp  = results.get("homepage", {})
        vs  = hp.get("validation_states", {})
        all_pages = results.get("pages", [])

        # ── Technical (homepage-primary) ─────────────────────
        tech = 100
        if not results["https_enabled"]:                              tech -= 30
        if vs.get("viewport") == "missing":                           tech -= 20
        lt = results.get("load_time_seconds")
        if lt and lt > 3:                                             tech -= 20
        if hp.get("images_missing_alt", 0) > 3:                      tech -= 10
        # Bonus: multiple pages crawled with valid structure
        valid_pages = sum(1 for p in all_pages if p.get("h1_count", 0) >= 1)
        if valid_pages >= 2:                                          tech += 5

        # ── SEO (site-level: any page with good signals counts) ─
        seo = 100
        # Title: check across all pages
        pages_with_title = sum(1 for p in all_pages
                               if p.get("validation_states", {}).get("title") == "found")
        if pages_with_title == 0:
            if vs.get("title") == "missing":                          seo -= 25
        elif vs.get("title") == "found":
            tl = hp.get("title_length", 0)
            if tl > 65 or tl < 30:                                   seo -= 10

        if vs.get("meta") == "missing":                               seo -= 20
        if vs.get("h1") not in ("unable",) and hp.get("h1_count", 0) != 1:
                                                                      seo -= 15
        if vs.get("schema") == "missing":                             seo -= 10
        # Bonus: schema found on multiple pages
        schema_pages = sum(1 for p in all_pages if p.get("has_schema_markup"))
        if schema_pages >= 2:                                         seo += 5

        # ── Content (site-level) ──────────────────────────────
        content = 100
        avg_wc = (sum(p.get("word_count", 0) for p in all_pages) / len(all_pages)
                  if all_pages else 0)
        if avg_wc < 300:                                              content -= 30
        if hp.get("cta_count", 0) < 2 and hp.get("crawl_quality") != "partial": content -= 20
        # Bonus: about + service pages both found
        page_types = {p.get("page_type") for p in all_pages}
        if "about" in page_types and "service" in page_types:        content += 10

        # ── Conversion ────────────────────────────────────────
        conv = 100
        if hp.get("cta_count", 0) == 0:                              conv -= 40
        if not hp.get("has_phone") and not hp.get("has_email_visible"):
                                                                      conv -= 30

        scores = {
            "technical":  max(25, min(100, tech)),
            "seo":        max(25, min(100, seo)),
            "content":    max(25, min(100, content)),
            "conversion": max(25, min(100, conv)),
        }
        scores["overall"] = round(sum(scores.values()) / len(scores))
        return scores

    # ─────────────────────────────────────────────────────────────
    #  Issues / Strengths (three-state aware, site-level)
    # ─────────────────────────────────────────────────────────────

    def _detect_issues(self, results: dict) -> List[str]:
        issues   = []
        hp       = results.get("homepage", {})
        vs       = hp.get("validation_states", {})
        crawled  = results["pages_crawled"] > 0
        all_pages = results.get("pages", [])

        if not results["https_enabled"]:
            issues.append("🔴 CRITICAL: Site is not using HTTPS")

        if not crawled:
            issues.append("🟡 Site could not be crawled — full technical audit requires manual review")
            return issues

        if hp.get("crawl_quality") == "partial":
            issues.append(
                f"🔵 Platform detected as {self.platform.upper()} — some signals could not be "
                "validated from raw HTML"
            )

        if vs.get("viewport") == "missing":
            issues.append("🔴 CRITICAL: Missing mobile viewport meta tag")

        lt = results.get("load_time_seconds")
        if lt and lt > 3:
            issues.append(f"🟡 Slow page load: {lt}s")

        if vs.get("title") == "unable":
            issues.append("🔵 Page title could not be validated (client-side rendering)")
        elif vs.get("title") == "missing":
            issues.append("🔴 CRITICAL: Homepage missing title tag")

        if vs.get("meta") == "unable":
            issues.append("🔵 Meta description could not be validated")
        elif vs.get("meta") == "missing":
            issues.append("🟡 Missing meta description on homepage")

        if vs.get("h1") == "unable":
            issues.append("🔵 H1 heading could not be validated")
        elif hp.get("h1_count", 0) == 0:
            issues.append("🟡 No H1 heading found on homepage")

        if hp.get("images_missing_alt", 0) > 0:
            issues.append(f"🟡 {hp['images_missing_alt']} images missing alt text on homepage")

        if hp.get("word_count", 0) < 300:
            issues.append(f"🟡 Homepage limited content ({hp.get('word_count',0)} words)")

        if hp.get("cta_count", 0) < 2:
            issues.append("🟡 Few calls-to-action on homepage")

        if vs.get("schema") == "unable":
            issues.append("🔵 Structured data could not be validated")
        elif vs.get("schema") == "missing":
            issues.append("🟡 No structured data found on homepage")

        # Site-level: pages missing titles or H1s
        pages_no_title = [p["url"] for p in all_pages[1:]
                          if p.get("validation_states", {}).get("title") == "missing"]
        if pages_no_title:
            issues.append(f"🟡 {len(pages_no_title)} inner page(s) missing title tags")

        page_types = {p.get("page_type") for p in all_pages}
        if "about" not in page_types:
            issues.append("🟡 About page not found — add /about to build trust and E-E-A-T")
        if "service" not in page_types:
            issues.append("🟡 Services/solutions page not detected — dedicate a page to each offering")

        return issues

    def _detect_strengths(self, results: dict) -> List[str]:
        strengths = []
        hp        = results.get("homepage", {})
        vs        = hp.get("validation_states", {})
        crawled   = results["pages_crawled"] > 0
        all_pages = results.get("pages", [])

        if results["https_enabled"]:
            strengths.append("✅ Site uses HTTPS")
        if not crawled:
            return strengths

        if vs.get("viewport") == "found":
            strengths.append("✅ Mobile viewport configured")

        lt = results.get("load_time_seconds")
        if lt and lt < 2:
            strengths.append(f"✅ Fast page load time ({lt}s)")

        if vs.get("meta") == "found":
            strengths.append("✅ Meta description present")

        if vs.get("h1") == "found" and hp.get("h1_count") == 1:
            strengths.append("✅ Proper single H1 heading")

        if vs.get("schema") == "found":
            types = hp.get("schema_types", [])
            label = f" ({', '.join(types[:2])})" if types else ""
            strengths.append(f"✅ Structured data implemented{label}")

        if hp.get("cta_count", 0) >= 3:
            strengths.append("✅ Strong calls-to-action presence")

        if vs.get("og") == "found":
            strengths.append("✅ Open Graph tags present")

        # Site-level strengths
        page_types = {p.get("page_type") for p in all_pages}
        if "about" in page_types:
            strengths.append("✅ About page found — supports trust and E-E-A-T signals")
        if "service" in page_types:
            strengths.append("✅ Services/solutions page found — structured offering presentation")
        if len(all_pages) >= 3:
            all_valid = all(p.get("h1_count", 0) >= 1 for p in all_pages)
            if all_valid:
                strengths.append(f"✅ H1 headings present across all {len(all_pages)} audited pages")

        return strengths

    # ─────────────────────────────────────────────────────────────
    #  Data quality metadata
    # ─────────────────────────────────────────────────────────────

    def _attach_data_quality(self, results: dict, redirects_resolved: bool) -> None:
        hp       = results.get("homepage", {})
        vs       = hp.get("validation_states", {})
        schema_t = hp.get("schema_types", [])

        if not schema_t:
            sq = "no"
        elif len(schema_t) >= 2:
            sq = "yes"
        else:
            sq = "partial"

        all_found = all(
            v == "found"
            for k, v in vs.items()
            if k in ("title", "meta", "h1", "schema", "viewport")
        )

        dq = {
            "url_normalized":     True,
            "original_url":       self._orig_url,
            "final_url":          self.base_url,
            "redirects_resolved": redirects_resolved,
            "platform_detected":  self.platform,
            "schema_quality":     sq,
            "render_used":        False,   # website auditor doesn't use Playwright
            "render_status":      "not used",
            "raw_crawl_ok":       results["pages_crawled"] > 0,
            "all_signals_found":  all_found,
            "pages_audited":      results["pages_crawled"],
            "pages_detail":       results.get("pages_detail", []),
        }

        # Reliability score (same formula as SEO auditor)
        s = 0
        if dq["raw_crawl_ok"]:                                   s += 30
        if dq["platform_detected"] != "unknown":                 s += 15
        if sq == "yes":                                          s += 20
        elif sq == "partial":                                    s += 10
        if dq["all_signals_found"]:                              s += 10
        if dq["url_normalized"]:                                 s +=  5
        if dq["redirects_resolved"]:                             s +=  5
        if dq.get("pages_audited", 0) >= 3:                      s += 15  # render-equivalent bonus
        dq["reliability_score"] = min(s, 100)

        results["data_quality"] = dq

    # ─────────────────────────────────────────────────────────────
    #  Helpers
    # ─────────────────────────────────────────────────────────────

    @staticmethod
    def _all_empty(hp: dict) -> bool:
        return (
            not hp.get("title")
            and not hp.get("meta_description")
            and hp.get("h1_count", 0) == 0
            and not hp.get("has_schema_markup")
        )
