"""
PropHunt — Complete Server
==========================
This is the only Python file you need to run.
It contains everything:
  - WhatsApp bot (receives and sends messages via Twilio)
  - 7-site property scraper
  - Matching engine
  - SQLite database
  - Background crawler and matcher threads

Environment variables to set in Railway:
  TWILIO_SID   — your Account SID from twilio.com (starts with AC)
  TWILIO_AUTH  — your Auth Token from twilio.com
  TWILIO_FROM  — your Twilio sandbox number e.g. +14155238886
"""

import asyncio
import hashlib
import json
import os
import random
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone

import httpx
import requests as req
from bs4 import BeautifulSoup
from flask import Flask, request

app = Flask(__name__)

# ─────────────────────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────────────────────

TWILIO_SID  = os.getenv("TWILIO_SID",  "")
TWILIO_AUTH = os.getenv("TWILIO_AUTH", "")
TWILIO_FROM = os.getenv("TWILIO_FROM", "+14155238886")
DB_PATH     = "prophunt.db"

SA_PROVINCES = [
    ("gauteng",       "1"),
    ("kwazulu-natal", "2"),
    ("western-cape",  "9"),
    ("eastern-cape",  "3"),
    ("free-state",    "4"),
    ("mpumalanga",    "5"),
    ("limpopo",       "6"),
    ("north-west",    "7"),
    ("northern-cape", "8"),
]

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 Version/17.2 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 Chrome/121.0.6167.144 Mobile Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0",
]


# ─────────────────────────────────────────────────────────────────────────────
# DATABASE
# ─────────────────────────────────────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            phone           TEXT PRIMARY KEY,
            step            TEXT DEFAULT 'welcome',
            intent          TEXT,
            location        TEXT,
            budget          INTEGER,
            property_type   TEXT DEFAULT 'Any',
            bedrooms        TEXT DEFAULT 'Any',
            must_haves      TEXT,
            deal_breakers   TEXT,
            urgency         TEXT,
            active          INTEGER DEFAULT 0,
            plan            TEXT DEFAULT 'free',
            alerts_sent     INTEGER DEFAULT 0,
            joined_at       TEXT,
            last_seen       TEXT
        );

        CREATE TABLE IF NOT EXISTS listings (
            listing_id      TEXT PRIMARY KEY,
            source          TEXT,
            title           TEXT,
            price           TEXT,
            price_raw       INTEGER DEFAULT 0,
            intent          TEXT,
            location        TEXT,
            suburb          TEXT,
            city            TEXT,
            province        TEXT,
            bedrooms        INTEGER DEFAULT 0,
            bathrooms       INTEGER DEFAULT 0,
            property_type   TEXT,
            floor_size      TEXT,
            description     TEXT,
            features        TEXT DEFAULT '[]',
            url             TEXT,
            main_image      TEXT,
            agent_name      TEXT,
            agent_phone     TEXT,
            is_new          INTEGER DEFAULT 0,
            pet_friendly    INTEGER DEFAULT 0,
            scraped_at      TEXT
        );

        CREATE TABLE IF NOT EXISTS seen_ids (
            listing_id  TEXT PRIMARY KEY,
            seen_at     TEXT,
            alerted     INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS alerts_log (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            phone       TEXT,
            listing_id  TEXT,
            score       INTEGER,
            sent_at     TEXT,
            source      TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_seen_alerted   ON seen_ids(alerted);
        CREATE INDEX IF NOT EXISTS idx_listings_price ON listings(price_raw);
        CREATE INDEX IF NOT EXISTS idx_users_active   ON users(active);
    """)
    conn.commit()
    conn.close()


def now_iso():
    return datetime.now(timezone.utc).isoformat()


# ─────────────────────────────────────────────────────────────────────────────
# USER HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def get_user(phone):
    conn = get_db()
    row = conn.execute("SELECT * FROM users WHERE phone=?", (phone,)).fetchone()
    conn.close()
    return dict(row) if row else None


def save_user(phone, fields):
    conn = get_db()
    existing = conn.execute(
        "SELECT phone FROM users WHERE phone=?", (phone,)
    ).fetchone()
    if existing:
        sets = ", ".join(f"{k}=?" for k in fields)
        conn.execute(
            f"UPDATE users SET {sets} WHERE phone=?",
            list(fields.values()) + [phone]
        )
    else:
        fields["phone"] = phone
        fields.setdefault("joined_at", now_iso())
        cols = ", ".join(fields.keys())
        vals = ", ".join("?" * len(fields))
        conn.execute(
            f"INSERT INTO users ({cols}) VALUES ({vals})",
            list(fields.values())
        )
    conn.commit()
    conn.close()


def get_active_users():
    conn = get_db()
    rows = conn.execute(
        "SELECT * FROM users WHERE active=1 AND step='complete'"
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


# ─────────────────────────────────────────────────────────────────────────────
# WHATSAPP — SEND
# ─────────────────────────────────────────────────────────────────────────────

def send_whatsapp(to, text):
    """Send a WhatsApp message through Twilio"""
    to_clean   = to.replace("whatsapp:", "").replace("+", "").strip()
    to_number  = f"whatsapp:+{to_clean}"
    from_number = f"whatsapp:{TWILIO_FROM}"

    if not TWILIO_SID:
        print(f"[NO TWILIO KEY] Would send to {to}: {text[:80]}")
        return

    try:
        req.post(
            f"https://api.twilio.com/2010-04-01/Accounts/{TWILIO_SID}/Messages.json",
            data={"From": from_number, "To": to_number, "Body": text},
            auth=(TWILIO_SID, TWILIO_AUTH),
            timeout=10,
        )
    except Exception as e:
        print(f"Twilio send error: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# CONVERSATION FLOW
# ─────────────────────────────────────────────────────────────────────────────

FLOW = {
    "welcome": {
        "msg": (
            "👋 *Welcome to PropHunt!*\n\n"
            "I scan Property24, Private Property, Gumtree "
            "and more across all of South Africa — every 20 minutes.\n\n"
            "The moment a listing matches what you want "
            "it lands straight in your WhatsApp.\n\n"
            "Let's set up your search. Takes 2 minutes.\n\n"
            "*Are you looking to:*\n"
            "1️⃣  Rent\n"
            "2️⃣  Buy\n\n"
            "Reply *1* or *2*"
        ),
        "save": "intent",
        "map":  {"1": "Rent", "2": "Buy"},
        "next": "location",
    },
    "location": {
        "msg": (
            "📍 *Which area are you looking in?*\n\n"
            "Type a city, suburb, or area.\n\n"
            "Examples:\n"
            "• Cape Town\n"
            "• Sandton\n"
            "• Durban North\n"
            "• Stellenbosch\n\n"
            "Just type it:"
        ),
        "save": "location",
        "next": "budget",
    },
    "budget": {
        "msg": (
            "💰 *What is your maximum budget?*\n\n"
            "Numbers only — no R or commas.\n\n"
            "Examples:\n"
            "• *8500* for R8,500/month rent\n"
            "• *1500000* for R1.5m to buy\n\n"
            "Type the number:"
        ),
        "save":     "budget",
        "next":     "property_type",
        "validate": "budget",
    },
    "property_type": {
        "msg": (
            "🏠 *What type of property?*\n\n"
            "1️⃣  Any — show me everything\n"
            "2️⃣  Flat / Apartment\n"
            "3️⃣  House\n"
            "4️⃣  Townhouse\n"
            "5️⃣  Studio / Bachelor\n\n"
            "Reply *1 to 5*"
        ),
        "save": "property_type",
        "map":  {"1": "Any", "2": "Flat", "3": "House", "4": "Townhouse", "5": "Studio"},
        "next": "bedrooms",
    },
    "bedrooms": {
        "msg": (
            "🛏️ *How many bedrooms do you need?*\n\n"
            "1️⃣  Studio / Bachelor\n"
            "2️⃣  1 bedroom\n"
            "3️⃣  2 bedrooms\n"
            "4️⃣  3 bedrooms\n"
            "5️⃣  4 or more\n\n"
            "Reply *1 to 5*"
        ),
        "save": "bedrooms",
        "map":  {"1": "Studio", "2": "1 bed", "3": "2 bed", "4": "3 bed", "5": "4+ bed"},
        "next": "must_haves",
    },
    "must_haves": {
        "msg": (
            "✅ *Any must-haves?*\n\n"
            "Tell me what is important — or reply *skip*\n\n"
            "Examples:\n"
            "• parking, pet friendly\n"
            "• garden, fibre, pool\n"
            "• furnished, security estate\n\n"
            "Type them or reply *skip*:"
        ),
        "save": "must_haves",
        "next": "deal_breakers",
    },
    "deal_breakers": {
        "msg": (
            "❌ *Any deal-breakers?*\n\n"
            "Anything you absolutely don't want — or reply *skip*\n\n"
            "Examples:\n"
            "• no ground floor\n"
            "• no sectional title\n"
            "• no busy road\n\n"
            "Type them or reply *skip*:"
        ),
        "save": "deal_breakers",
        "next": "urgency",
    },
    "urgency": {
        "msg": (
            "⏰ *How urgently do you need to move?*\n\n"
            "1️⃣  ASAP — alert me the second something goes live\n"
            "2️⃣  Within 1 month\n"
            "3️⃣  1 to 3 months\n"
            "4️⃣  Just browsing\n\n"
            "Reply *1 to 4*"
        ),
        "save": "urgency",
        "map":  {"1": "ASAP", "2": "1 month", "3": "1-3 months", "4": "Browsing"},
        "next": "complete",
    },
}


def handle_message(phone, text):
    """Main conversation handler — called for every incoming WhatsApp message"""
    text  = text.strip()
    lower = text.lower()

    # ── Global commands ────────────────────────────────────────────────────
    if lower == "stop":
        save_user(phone, {"active": 0, "last_seen": now_iso()})
        send_whatsapp(phone,
            "⏸️ *PropHunt paused.*\n\n"
            "Your search is saved. Reply *start* to resume anytime."
        )
        return

    if lower == "start":
        user = get_user(phone)
        if user and user.get("step") == "complete":
            save_user(phone, {"active": 1, "last_seen": now_iso()})
            send_whatsapp(phone,
                "▶️ *PropHunt is hunting again!*\n\n"
                "I'll send you matches as soon as I find them.\n\n"
                "Reply *profile* to see your search settings."
            )
        else:
            begin_onboarding(phone)
        return

    if lower == "profile":
        user = get_user(phone)
        if user and user.get("step") == "complete":
            send_whatsapp(phone, format_profile(user))
        else:
            send_whatsapp(phone,
                "You haven't finished setting up yet.\n"
                "Reply *hi* to start."
            )
        return

    if lower == "reset":
        save_user(phone, {
            "step": "welcome", "intent": None, "location": None,
            "budget": None, "property_type": None, "bedrooms": None,
            "must_haves": None, "deal_breakers": None, "urgency": None,
            "active": 0, "last_seen": now_iso(),
        })
        send_whatsapp(phone, "🔄 Profile cleared. Starting fresh!\n")
        begin_onboarding(phone)
        return

    if lower == "status":
        conn = get_db()
        total     = conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0]
        my_alerts = conn.execute(
            "SELECT COUNT(*) FROM alerts_log WHERE phone=?", (phone,)
        ).fetchone()[0]
        sources_rows = conn.execute(
            "SELECT source, COUNT(*) as c FROM listings GROUP BY source"
        ).fetchall()
        conn.close()
        user = get_user(phone)
        active_str  = "🟢 Active" if user and user.get("active") else "⏸️ Paused"
        sources_str = "\n".join(
            f"   • {r[0]}: {r[1]:,}" for r in sources_rows
        ) if sources_rows else "   Scraping soon..."
        send_whatsapp(phone,
            f"📊 *PropHunt Status*\n\n"
            f"🏠 Listings in database: {total:,}\n"
            f"📱 Alerts sent to you: {my_alerts}\n"
            f"🔍 Your hunt: {active_str}\n\n"
            f"*Sources:*\n{sources_str}\n\n"
            f"Scanning every 20 minutes across all of SA."
        )
        return

    if lower in ("hi", "hello", "hey", "help", "menu", "start hunting"):
        user = get_user(phone)
        if not user or user.get("step") in (None, "welcome"):
            begin_onboarding(phone)
        elif user.get("step") == "complete":
            send_whatsapp(phone,
                "🏠 *PropHunt is active for you*\n\n"
                "Commands:\n"
                "• *stop* — pause alerts\n"
                "• *start* — resume alerts\n"
                "• *profile* — view your search\n"
                "• *reset* — change your search\n"
                "• *status* — database stats\n\n"
                f"Your hunt is {'🟢 active' if user.get('active') else '⏸️ paused'}."
            )
        else:
            process_step(phone, user, text)
        return

    # ── Onboarding ──────────────────────────────────────────────────────────
    user = get_user(phone)
    if not user or user.get("step") in (None, "welcome"):
        begin_onboarding(phone)
        return
    if user.get("step") == "complete":
        send_whatsapp(phone,
            "I'm actively hunting for you 🔍\n\n"
            "Reply *help* for commands, or *reset* to change your search."
        )
        return
    process_step(phone, user, text)


def begin_onboarding(phone):
    save_user(phone, {"step": "location", "active": 0, "last_seen": now_iso()})
    send_whatsapp(phone, FLOW["welcome"]["msg"])


def process_step(phone, user, text):
    current = user.get("step")
    step    = FLOW.get(current)
    if not step:
        return

    answer = text.strip()

    # Numbered answer mapping
    if "map" in step:
        mapped = step["map"].get(answer)
        if not mapped:
            send_whatsapp(phone, step["msg"])
            return
        answer = mapped

    # Skip
    if answer.lower() == "skip":
        answer = "none"

    # Budget validation
    if step.get("validate") == "budget":
        cleaned = re.sub(r"[^\d]", "", answer)
        if not cleaned:
            send_whatsapp(phone,
                "Please enter numbers only — no letters or symbols.\n\n"
                "Example: *12000* for R12,000 per month\n"
                "Or: *850000* for R850,000 to buy"
            )
            return
        answer = int(cleaned)

    save_user(phone, {step["save"]: answer, "last_seen": now_iso()})

    next_step = step["next"]
    if next_step == "complete":
        save_user(phone, {"step": "complete", "active": 1})
        user = get_user(phone)
        send_whatsapp(phone, build_confirmation(user))
    else:
        save_user(phone, {"step": next_step})
        send_whatsapp(phone, FLOW[next_step]["msg"])


def format_profile(user):
    budget = int(user.get("budget") or 0)
    status = "🟢 Active" if user.get("active") else "⏸️ Paused"
    return (
        f"📋 *Your PropHunt Profile*\n\n"
        f"🏠 Looking to: *{user.get('intent', '—')}*\n"
        f"📍 Location: *{user.get('location', '—')}*\n"
        f"💰 Budget: *R{budget:,}*\n"
        f"🏡 Property type: *{user.get('property_type', '—')}*\n"
        f"🛏️ Bedrooms: *{user.get('bedrooms', '—')}*\n"
        f"✅ Must-haves: _{user.get('must_haves') or 'none'}_\n"
        f"❌ Deal-breakers: _{user.get('deal_breakers') or 'none'}_\n"
        f"⏰ Urgency: *{user.get('urgency', '—')}*\n\n"
        f"Status: {status}\n\n"
        f"Reply *reset* to update your search."
    )


def build_confirmation(user):
    budget = int(user.get("budget") or 0)
    verb   = "rent" if user.get("intent") == "Rent" else "buy"
    return (
        f"✅ *PropHunt is now active!*\n\n"
        f"Hunting for a *{user.get('bedrooms')} {user.get('property_type')}* "
        f"to *{verb}* in *{user.get('location')}* "
        f"under *R{budget:,}*.\n\n"
        f"🔍 I scan 7 SA property sites every 20 minutes.\n"
        f"You'll be among the *first* to see new listings.\n\n"
        f"Commands:\n"
        f"• *stop* — pause alerts\n"
        f"• *profile* — view your search\n"
        f"• *reset* — change your search\n"
        f"• *status* — see PropHunt stats\n\n"
        f"_Sit back — I'll come to you_ 🏠"
    )


# ─────────────────────────────────────────────────────────────────────────────
# SCRAPER HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def get_headers():
    return {
        "User-Agent":      random.choice(USER_AGENTS),
        "Accept":          "text/html,application/xhtml+xml,*/*;q=0.8",
        "Accept-Language": "en-ZA,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection":      "keep-alive",
    }


def make_id(source, raw):
    return hashlib.md5(f"{source}:{raw}".encode()).hexdigest()[:14]


def clean_price(text):
    if not text:
        return 0
    cleaned = re.sub(r"[^\d]", "", str(text))
    return int(cleaned) if cleaned else 0


async def fetch_page(url, retries=3):
    for attempt in range(retries):
        try:
            await asyncio.sleep(random.uniform(2.0, 5.0))
            async with httpx.AsyncClient(
                timeout=25,
                follow_redirects=True,
                headers=get_headers(),
            ) as client:
                r = await client.get(url)
                if r.status_code == 200:
                    return r.text
                elif r.status_code == 429:
                    await asyncio.sleep(30)
                elif r.status_code in (403, 503):
                    await asyncio.sleep(15 * (attempt + 1))
        except Exception:
            await asyncio.sleep(8)
    return None


def extract_next_data(html):
    m = re.search(
        r'<script\s+id="__NEXT_DATA__"\s+type="application/json">(.*?)</script>',
        html, re.DOTALL,
    )
    if m:
        try:
            return json.loads(m.group(1))
        except Exception:
            pass
    return None


def find_listings_in_json(data, depth=0):
    if depth > 10:
        return []
    if isinstance(data, list) and len(data) >= 2:
        keys = ["price", "bedrooms", "suburb", "listingNumber",
                "url", "propertyType", "title", "address"]
        if all(isinstance(x, dict) and any(k in x for k in keys)
               for x in data[:2]):
            return data
    if isinstance(data, dict):
        for key in ["listings", "results", "propertyListings",
                    "searchResults", "data", "properties", "items"]:
            if key in data:
                r = find_listings_in_json(data[key], depth + 1)
                if r:
                    return r
        for v in data.values():
            r = find_listings_in_json(v, depth + 1)
            if r:
                return r
    return []


def normalise_next(raw, source, intent, province=""):
    suburb   = raw.get("suburb") or raw.get("area") or ""
    city     = raw.get("city")   or raw.get("town") or ""
    prov     = raw.get("province") or province
    imgs     = raw.get("images") or []
    main_img = (imgs[0] if isinstance(imgs, list) and imgs else "") \
               or raw.get("mainImage") or ""
    if isinstance(main_img, dict):
        main_img = main_img.get("url") or ""
    agent      = raw.get("agent") or {}
    agent_name = (agent.get("name") if isinstance(agent, dict) else "") \
                 or raw.get("agentName") or ""
    agent_ph   = (agent.get("phone") if isinstance(agent, dict) else "") \
                 or raw.get("agentPhone") or ""
    url = raw.get("url") or ""
    if url and not url.startswith("http"):
        url = f"https://www.property24.com{url}"
    feats = raw.get("features") or raw.get("amenities") or []
    if isinstance(feats, dict):
        feats = [k for k, v in feats.items() if v]
    lid = make_id(source, str(
        raw.get("listingNumber") or raw.get("id") or url or str(raw)[:60]
    ))
    return {
        "listing_id":    lid,
        "source":        source,
        "title":         (raw.get("title") or raw.get("heading") or
                          f"{raw.get('bedrooms', '')} bed in {suburb}").strip(),
        "price":         raw.get("displayPrice") or raw.get("price") or "Price on request",
        "price_raw":     clean_price(raw.get("numericPrice") or raw.get("price") or 0),
        "intent":        intent,
        "location":      f"{suburb}, {city}".strip(", "),
        "suburb":        suburb,
        "city":          city,
        "province":      prov,
        "bedrooms":      int(raw.get("bedrooms") or raw.get("beds") or 0),
        "bathrooms":     int(raw.get("bathrooms") or raw.get("baths") or 0),
        "property_type": raw.get("propertyType") or raw.get("type") or "",
        "floor_size":    str(raw.get("floorSize") or raw.get("internalArea") or ""),
        "description":   (raw.get("description") or "")[:800],
        "features":      json.dumps(feats[:20]),
        "url":           url,
        "main_image":    main_img,
        "agent_name":    agent_name,
        "agent_phone":   agent_ph,
        "is_new":        int(bool(raw.get("isNew") or raw.get("newListing"))),
        "pet_friendly":  int(bool(raw.get("petsAllowed") or raw.get("petFriendly"))),
        "scraped_at":    now_iso(),
    }


def parse_html_cards(html, source, intent, base_url=""):
    listings = []
    try:
        soup  = BeautifulSoup(html, "html.parser")
        cards = (
            soup.find_all("article") or
            soup.find_all("div", class_=re.compile(
                r"listing.?card|property.?card|result.?item", re.I)) or
            soup.find_all("li", class_=re.compile(r"listing|property|result", re.I))
        )
        for card in cards:
            try:
                title_el = (
                    card.find(["h2", "h3", "h4"]) or
                    card.find(class_=re.compile(r"title|heading|name", re.I))
                )
                price_el = card.find(class_=re.compile(r"price|amount|cost", re.I))
                loc_el   = card.find(class_=re.compile(
                    r"location|address|suburb|area", re.I))
                link     = card.find("a", href=True)
                img      = card.find("img")

                title      = title_el.get_text(strip=True) if title_el else ""
                price_text = price_el.get_text(strip=True) if price_el else ""
                location   = loc_el.get_text(strip=True)   if loc_el   else ""
                href       = link["href"] if link else ""
                if href and not href.startswith("http"):
                    href = f"{base_url}{href}"
                img_url = ""
                if img:
                    img_url = (img.get("src") or img.get("data-src") or
                               img.get("data-lazy-src") or "")

                text  = card.get_text()
                beds  = re.findall(r"(\d+)\s*bed",  text, re.I)
                baths = re.findall(r"(\d+)\s*bath", text, re.I)

                if not title:
                    continue

                listings.append({
                    "listing_id":    make_id(source, href or title),
                    "source":        source,
                    "title":         title,
                    "price":         price_text,
                    "price_raw":     clean_price(price_text),
                    "intent":        intent,
                    "location":      location,
                    "suburb":        location,
                    "city":          "",
                    "province":      "",
                    "bedrooms":      int(beds[0])  if beds  else 0,
                    "bathrooms":     int(baths[0]) if baths else 0,
                    "property_type": "",
                    "floor_size":    "",
                    "description":   "",
                    "features":      "[]",
                    "url":           href,
                    "main_image":    img_url,
                    "agent_name":    "",
                    "agent_phone":   "",
                    "is_new":        0,
                    "pet_friendly":  0,
                    "scraped_at":    now_iso(),
                })
            except Exception:
                continue
    except Exception as e:
        print(f"  [{source}] parse error: {e}")
    return listings


# ─────────────────────────────────────────────────────────────────────────────
# SCRAPERS — one per site
# ─────────────────────────────────────────────────────────────────────────────

async def scrape_property24():
    listings = []
    urls = []
    for slug, pid in SA_PROVINCES:
        urls.append((
            f"https://www.property24.com/to-rent/{slug}/{pid}?sort=DatePosted+desc",
            "Rent",
        ))
        urls.append((
            f"https://www.property24.com/for-sale/{slug}/{pid}?sort=DatePosted+desc",
            "Buy",
        ))
    print(f"  [Property24] {len(urls)} pages...")
    for url, intent in urls:
        html = await fetch_page(url)
        if not html:
            continue
        nd = extract_next_data(html)
        if not nd:
            continue
        raws = find_listings_in_json(nd)
        prov = url.split("/")[5] if len(url.split("/")) > 5 else ""
        for r in raws:
            listings.append(normalise_next(r, "Property24", intent, prov))
    print(f"  [Property24] {len(listings)} found")
    return listings


async def scrape_private_property():
    listings = []
    urls = []
    for slug, _ in SA_PROVINCES:
        urls.append((
            f"https://www.privateproperty.co.za/to-rent/{slug}?sort=date&order=desc",
            "Rent",
        ))
        urls.append((
            f"https://www.privateproperty.co.za/for-sale/{slug}?sort=date&order=desc",
            "Buy",
        ))
    print(f"  [Private Property] {len(urls)} pages...")
    for url, intent in urls:
        html = await fetch_page(url)
        if not html:
            continue
        nd = extract_next_data(html)
        if not nd:
            continue
        raws = find_listings_in_json(nd)
        for r in raws:
            listings.append(normalise_next(r, "Private Property", intent))
    print(f"  [Private Property] {len(listings)} found")
    return listings


async def scrape_gumtree():
    urls = [
        ("https://www.gumtree.co.za/q-property-for-rent-western-cape/?catId=5000", "Rent"),
        ("https://www.gumtree.co.za/q-property-for-rent-gauteng/?catId=5000",       "Rent"),
        ("https://www.gumtree.co.za/q-property-for-rent-kwazulu-natal/?catId=5000", "Rent"),
        ("https://www.gumtree.co.za/q-property-for-sale-gauteng/?catId=5001",       "Buy"),
        ("https://www.gumtree.co.za/q-property-for-sale-western-cape/?catId=5001",  "Buy"),
    ]
    listings = []
    print(f"  [Gumtree] {len(urls)} pages...")
    for url, intent in urls:
        html = await fetch_page(url)
        if not html:
            continue
        listings.extend(
            parse_html_cards(html, "Gumtree", intent, "https://www.gumtree.co.za")
        )
    print(f"  [Gumtree] {len(listings)} found")
    return listings


async def scrape_myproperty():
    base = "https://www.myproperty.co.za"
    urls = [
        (f"{base}/property-to-rent/gauteng/?sort=date-desc",      "Rent"),
        (f"{base}/property-to-rent/western-cape/?sort=date-desc",  "Rent"),
        (f"{base}/property-to-rent/kwazulu-natal/?sort=date-desc", "Rent"),
        (f"{base}/property-for-sale/gauteng/?sort=date-desc",      "Buy"),
        (f"{base}/property-for-sale/western-cape/?sort=date-desc", "Buy"),
    ]
    listings = []
    print(f"  [MyProperty] {len(urls)} pages...")
    for url, intent in urls:
        html = await fetch_page(url)
        if not html:
            continue
        listings.extend(parse_html_cards(html, "MyProperty", intent, base))
    print(f"  [MyProperty] {len(listings)} found")
    return listings


async def scrape_iol():
    base = "https://www.iolproperty.co.za"
    urls = [
        (f"{base}/rent/all-properties?sort=date_desc",              "Rent"),
        (f"{base}/rent/all-properties/western-cape?sort=date_desc", "Rent"),
        (f"{base}/buy/all-properties?sort=date_desc",               "Buy"),
        (f"{base}/buy/all-properties/gauteng?sort=date_desc",       "Buy"),
    ]
    listings = []
    print(f"  [IOL Property] {len(urls)} pages...")
    for url, intent in urls:
        html = await fetch_page(url)
        if not html:
            continue
        listings.extend(parse_html_cards(html, "IOL Property", intent, base))
    print(f"  [IOL Property] {len(listings)} found")
    return listings


async def scrape_pamgolding():
    base = "https://www.pamgolding.co.za"
    urls = [
        (f"{base}/property-search/residential-to-let/western-cape",   "Rent"),
        (f"{base}/property-search/residential-to-let/gauteng",        "Rent"),
        (f"{base}/property-search/residential-for-sale/western-cape", "Buy"),
        (f"{base}/property-search/residential-for-sale/gauteng",      "Buy"),
    ]
    listings = []
    print(f"  [Pam Golding] {len(urls)} pages...")
    for url, intent in urls:
        html = await fetch_page(url)
        if not html:
            continue
        listings.extend(parse_html_cards(html, "Pam Golding", intent, base))
    print(f"  [Pam Golding] {len(listings)} found")
    return listings


async def scrape_seeff():
    base = "https://www.seeff.com"
    urls = [
        (f"{base}/results?for=rent&sortby=newest",                       "Rent"),
        (f"{base}/results?for=rent&province=Western+Cape&sortby=newest", "Rent"),
        (f"{base}/results?for=sale&sortby=newest",                       "Buy"),
        (f"{base}/results?for=sale&province=Gauteng&sortby=newest",      "Buy"),
    ]
    listings = []
    print(f"  [Seeff] {len(urls)} pages...")
    for url, intent in urls:
        html = await fetch_page(url)
        if not html:
            continue
        listings.extend(parse_html_cards(html, "Seeff", intent, base))
    print(f"  [Seeff] {len(listings)} found")
    return listings


async def scrape_all():
    """Run every scraper and return one deduplicated list"""
    all_listings = []
    seen         = set()

    scrapers = [
        ("Property24",      scrape_property24),
        ("Private Property",scrape_private_property),
        ("Gumtree",         scrape_gumtree),
        ("MyProperty",      scrape_myproperty),
        ("IOL Property",    scrape_iol),
        ("Pam Golding",     scrape_pamgolding),
        ("Seeff",           scrape_seeff),
    ]

    print(f"\n{'='*55}")
    print(f"🕷️  PropHunt scrape starting — {len(scrapers)} sites")
    print(f"{'='*55}\n")

    for name, fn in scrapers:
        try:
            results = await fn()
            added = 0
            for l in results:
                lid = l.get("listing_id", "")
                if lid and lid not in seen:
                    seen.add(lid)
                    all_listings.append(l)
                    added += 1
            print(f"  ✅ {name}: {added} unique")
            await asyncio.sleep(random.uniform(3, 7))
        except Exception as e:
            print(f"  ❌ {name}: {e}")

    print(f"\n📊 Total: {len(all_listings)} unique listings")
    return all_listings


# ─────────────────────────────────────────────────────────────────────────────
# MATCHING ENGINE
# ─────────────────────────────────────────────────────────────────────────────

def match(listing, user):
    """
    Score a listing against a user profile 0–100.
    Returns (score, reason, highlights, is_match)
    """
    score      = 100
    highlights = []

    # Intent must match
    if user.get("intent") and listing.get("intent"):
        if user["intent"] != listing["intent"]:
            return 0, "Wrong listing type", [], False

    # Budget — hard cutoff at 15% over
    budget = user.get("budget") or 0
    price  = listing.get("price_raw") or 0
    if budget > 0 and price > 0:
        if price > budget * 1.15:
            return 5, "Over budget", [], False
        elif price <= budget:
            highlights.append(f"Within budget at R{price:,}")
        else:
            score -= 10

    # Location — fuzzy word match
    user_loc     = (user.get("location") or "").lower()
    listing_loc  = " ".join(filter(None, [
        listing.get("suburb", ""),
        listing.get("city", ""),
        listing.get("province", ""),
        listing.get("location", ""),
    ])).lower()
    if user_loc:
        words   = [w for w in user_loc.split() if len(w) > 2]
        matched = sum(1 for w in words if w in listing_loc)
        if matched == 0:
            score -= 40
        elif matched < len(words):
            score -= 15

    # Property type
    u_type = (user.get("property_type") or "Any").lower()
    l_type = (listing.get("property_type") or "").lower()
    if u_type not in ("any", "") and l_type:
        if u_type not in l_type:
            score -= 15

    # Bedrooms
    bed_map   = {"studio": 0, "1 bed": 1, "2 bed": 2, "3 bed": 3, "4+ bed": 4}
    u_beds    = bed_map.get((user.get("bedrooms") or "").lower(), -1)
    l_beds    = listing.get("bedrooms") or 0
    if u_beds >= 0 and l_beds > 0 and l_beds < u_beds:
        score -= 25

    # Must-haves
    must      = (user.get("must_haves") or "").lower()
    full_text = " ".join(filter(None, [
        listing.get("description", ""),
        listing.get("features", ""),
        listing.get("title", ""),
    ])).lower()
    if must and must != "none":
        for kw in [k.strip() for k in must.split(",") if k.strip()]:
            if kw in full_text:
                highlights.append(f"{kw.title()} included")
                score += 3

    # Deal-breakers — instant reject
    breakers = (user.get("deal_breakers") or "").lower()
    if breakers and breakers != "none":
        for kw in [k.strip() for k in breakers.split(",") if k.strip()]:
            if kw in full_text:
                return 5, f"Has deal-breaker: {kw}", [], False

    # Bonuses
    if listing.get("is_new"):
        highlights.append("Just listed — be first to enquire")
        score += 5

    source = listing.get("source", "")
    if source and source not in ("Property24", "Private Property"):
        highlights.append(f"Found on {source}")

    score  = max(0, min(100, score))
    reason = (
        "Strong match for your search" if score >= 85 else
        "Good match — worth a look"    if score >= 70 else
        "Possible match"
    )
    return score, reason, highlights[:4], score >= 60


def format_alert(listing, score, reason, highlights):
    type_emoji = {
        "house": "🏡", "flat": "🏢", "apartment": "🏢",
        "townhouse": "🏘️", "studio": "🛋️", "farm": "🌾",
    }
    emoji   = type_emoji.get(
        (listing.get("property_type") or "").lower(), "🏠"
    )
    new_tag = "🆕 *JUST LISTED*\n\n" if listing.get("is_new") else ""
    source  = listing.get("source", "")

    h_str = ""
    if highlights:
        h_str = "\n" + "\n".join(f"   ✓ {h}" for h in highlights)

    msg = (
        f"{new_tag}"
        f"{emoji} *{listing['title']}*\n"
        f"_via {source}_\n\n"
        f"💰 *{listing['price']}*\n"
        f"📍 {listing['location']}"
    )
    if listing.get("province"):
        msg += f", {listing['province'].replace('-', ' ').title()}"
    msg += f"\n🛏️ {listing.get('bedrooms', '?')} bed"
    if listing.get("bathrooms"):
        msg += f"  |  🚿 {listing['bathrooms']} bath"
    if listing.get("floor_size"):
        msg += f"  |  📐 {listing['floor_size']}"
    msg += f"\n\n_{reason}_"
    msg += h_str
    if listing.get("agent_name"):
        msg += f"\n\n📞 {listing['agent_name']}"
        if listing.get("agent_phone"):
            msg += f"  •  {listing['agent_phone']}"
    if listing.get("url"):
        msg += f"\n\n👉 {listing['url']}"
    msg += "\n\n_Reply *stop* to pause  •  *reset* to change search_"
    return msg


# ─────────────────────────────────────────────────────────────────────────────
# DATABASE — SAVE & MATCH LOOP
# ─────────────────────────────────────────────────────────────────────────────

def save_listings(listings):
    """Insert new listings into DB. Returns count of new ones."""
    conn = get_db()
    new_count = 0
    for l in listings:
        lid = l.get("listing_id", "")
        if not lid:
            continue
        exists = conn.execute(
            "SELECT 1 FROM seen_ids WHERE listing_id=?", (lid,)
        ).fetchone()
        if not exists:
            try:
                conn.execute("""
                    INSERT OR REPLACE INTO listings
                    (listing_id, source, title, price, price_raw, intent,
                     location, suburb, city, province, bedrooms, bathrooms,
                     property_type, floor_size, description, features,
                     url, main_image, agent_name, agent_phone,
                     is_new, pet_friendly, scraped_at)
                    VALUES
                    (:listing_id,:source,:title,:price,:price_raw,:intent,
                     :location,:suburb,:city,:province,:bedrooms,:bathrooms,
                     :property_type,:floor_size,:description,:features,
                     :url,:main_image,:agent_name,:agent_phone,
                     :is_new,:pet_friendly,:scraped_at)
                """, l)
                conn.execute(
                    "INSERT OR IGNORE INTO seen_ids (listing_id,seen_at,alerted)"
                    " VALUES (?,?,0)",
                    (lid, now_iso()),
                )
                new_count += 1
            except Exception as e:
                print(f"  DB error: {e}")
    conn.commit()
    conn.close()
    return new_count


def run_matcher():
    """Match unalerted listings to active users and send alerts"""
    conn  = get_db()
    users = get_active_users()
    if not users:
        conn.close()
        return

    rows = conn.execute("""
        SELECT l.* FROM listings l
        JOIN seen_ids s ON l.listing_id = s.listing_id
        WHERE s.alerted = 0
        ORDER BY l.scraped_at DESC
        LIMIT 300
    """).fetchall()
    listings = [dict(r) for r in rows]
    conn.close()

    if not listings:
        return

    print(f"\n🎯 Matching {len(listings)} listings × {len(users)} users...")
    alerts_sent = 0
    conn = get_db()

    for listing in listings:
        for user in users:
            score, reason, highlights, is_match = match(listing, user)
            if is_match:
                msg = format_alert(listing, score, reason, highlights)
                send_whatsapp(user["phone"], msg)
                conn.execute(
                    "INSERT INTO alerts_log (phone,listing_id,score,sent_at,source)"
                    " VALUES (?,?,?,?,?)",
                    (user["phone"], listing["listing_id"],
                     score, now_iso(), listing.get("source", "")),
                )
                conn.execute(
                    "UPDATE users SET alerts_sent = alerts_sent + 1 WHERE phone=?",
                    (user["phone"],),
                )
                alerts_sent += 1
                time.sleep(0.3)

        conn.execute(
            "UPDATE seen_ids SET alerted=1 WHERE listing_id=?",
            (listing["listing_id"],),
        )

    conn.commit()
    conn.close()
    if alerts_sent:
        print(f"   📱 {alerts_sent} alerts sent")


# ─────────────────────────────────────────────────────────────────────────────
# BACKGROUND THREADS
# ─────────────────────────────────────────────────────────────────────────────

def crawler_loop():
    """Scrapes all sites every 20 minutes"""
    cycle = 0
    while True:
        cycle += 1
        print(f"\n{'='*55}")
        print(f"🕷️  Scrape cycle #{cycle} — "
              f"{datetime.now().strftime('%H:%M:%S')}")
        print(f"{'='*55}")
        try:
            listings  = asyncio.run(scrape_all())
            new_count = save_listings(listings)
            print(f"✅ Cycle #{cycle} complete — {new_count} new listings saved")
        except Exception as e:
            print(f"❌ Crawler error: {e}")
        print("💤 Next scrape in 20 minutes")
        time.sleep(20 * 60)


def matcher_loop():
    """Matches new listings to users every 5 minutes"""
    print("🎯 Matcher started — every 5 minutes")
    while True:
        time.sleep(5 * 60)
        try:
            run_matcher()
        except Exception as e:
            print(f"❌ Matcher error: {e}")


def stats_loop():
    """Prints database stats every 10 minutes"""
    while True:
        time.sleep(10 * 60)
        try:
            conn    = get_db()
            total   = conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0]
            active  = conn.execute(
                "SELECT COUNT(*) FROM users WHERE active=1"
            ).fetchone()[0]
            alerts  = conn.execute("SELECT COUNT(*) FROM alerts_log").fetchone()[0]
            conn.close()
            print(f"\n📊 {datetime.now().strftime('%H:%M')} — "
                  f"Listings: {total:,} | Active users: {active} | "
                  f"Alerts sent: {alerts:,}")
        except Exception:
            pass


# ─────────────────────────────────────────────────────────────────────────────
# WEBHOOK — receives all WhatsApp messages from Twilio
# ─────────────────────────────────────────────────────────────────────────────

@app.route("/webhook", methods=["POST"])
def webhook():
    from_raw = request.form.get("From", "")
    body     = request.form.get("Body", "").strip()
    phone    = from_raw.replace("whatsapp:", "").replace("+", "").strip()

    if phone and body:
        threading.Thread(
            target=handle_message,
            args=(phone, body),
            daemon=True,
        ).start()

    return (
        '<?xml version="1.0" encoding="UTF-8"?><Response></Response>'
    ), 200, {"Content-Type": "text/xml"}


@app.route("/webhook", methods=["GET"])
def webhook_check():
    return "PropHunt running", 200


@app.route("/", methods=["GET"])
def health():
    conn = get_db()
    data = {
        "status":         "PropHunt running",
        "active_users":   conn.execute(
            "SELECT COUNT(*) FROM users WHERE active=1").fetchone()[0],
        "total_listings": conn.execute(
            "SELECT COUNT(*) FROM listings").fetchone()[0],
        "alerts_sent":    conn.execute(
            "SELECT COUNT(*) FROM alerts_log").fetchone()[0],
    }
    conn.close()
    return data


@app.route("/users", methods=["GET"])
def list_users():
    conn = get_db()
    rows = conn.execute(
        "SELECT phone, step, intent, location, budget, active, "
        "alerts_sent, joined_at FROM users ORDER BY joined_at DESC"
    ).fetchall()
    conn.close()
    return {"users": [dict(r) for r in rows]}


# ─────────────────────────────────────────────────────────────────────────────
# START
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    init_db()
    port = int(os.getenv("PORT", 5000))

    print(f"""
╔══════════════════════════════════════════╗
║        🏠  PropHunt — Starting up       ║
╚══════════════════════════════════════════╝

Twilio SID:   {'✅ Set' if TWILIO_SID  else '❌ Missing — add TWILIO_SID to Railway'}
Twilio Auth:  {'✅ Set' if TWILIO_AUTH else '❌ Missing — add TWILIO_AUTH to Railway'}
Twilio From:  {TWILIO_FROM}
Port:         {port}

Webhook URL to paste into Twilio:
  https://YOUR-RAILWAY-URL.up.railway.app/webhook
""")

    threading.Thread(target=crawler_loop, daemon=True).start()
    threading.Thread(target=matcher_loop, daemon=True).start()
    threading.Thread(target=stats_loop,   daemon=True).start()

    print("✅ Crawler, matcher and stats threads running\n")
    app.run(host="0.0.0.0", port=port, debug=False)
