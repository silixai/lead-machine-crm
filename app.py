# app.py — SilixAI Lead Machine (Enhanced)
# Adds: PostgreSQL CRM, auto star rating SMS, auto estimate, rate limiting, ClickSend support
# Drop-in replacement for your existing app.py
# Mohammad Khandker — silixai.com

from twilio.twiml.voice_response import VoiceResponse
from twilio.request_validator import RequestValidator
import os, json, re, time
import smtplib, ssl
from email.message import EmailMessage
from flask import Flask, request, jsonify, render_template_string
from dotenv import load_dotenv
from openai import OpenAI
from twilio.rest import Client as TwilioClient
from datetime import datetime, timedelta
import threading
import certifi
import requests
from flask_cors import CORS
from collections import defaultdict

try:
    from zoneinfo import ZoneInfo
except Exception:
    ZoneInfo = None

# ------------ PostgreSQL / SQLAlchemy ------------
try:
    from sqlalchemy import (
        create_engine, Column, Integer, String, Text,
        DateTime, Boolean, Float, func
    )
    from sqlalchemy.orm import declarative_base, sessionmaker, scoped_session
    DB_AVAILABLE = True
except ImportError:
    DB_AVAILABLE = False
    print("WARNING: sqlalchemy not installed — CRM/database disabled. Run: pip install sqlalchemy psycopg2-binary")

# ─────────────────────────────────────────────
# Config & Clients
# ─────────────────────────────────────────────
load_dotenv()

LEAD_API_KEY            = os.getenv("LEAD_API_KEY")
app                     = Flask(__name__)

CORS(app, resources={r"/qualify-lead": {"origins": [
    "https://silixai.com",
    "http://127.0.0.1:5500",
    "http://localhost:5500"
]}})

OPENAI_API_KEY          = os.getenv("OPENAI_API_KEY", "")
MODEL_NAME              = os.getenv("MODEL_NAME", "gpt-4o-mini")
PORT                    = int(os.getenv("PORT", "5000"))
AUTO_REPLY_SMS_ENABLED  = os.getenv("AUTO_REPLY_SMS_ENABLED", "true").lower() == "true"
AUTO_REPLY_EMAIL_ENABLED= os.getenv("AUTO_REPLY_EMAIL_ENABLED", "true").lower() == "true"
BUSINESS_NAME           = os.getenv("BUSINESS_NAME", "Your Locksmith")
CALLBACK_NUMBER         = os.getenv("CALLBACK_NUMBER", "")
CLIENT_TRADE            = os.getenv("CLIENT_TRADE", "general").strip().lower()
DEMO_MODE               = os.getenv("DEMO_MODE", "false").lower() == "true"
DEMO_SMS_TEMPLATE       = os.getenv("DEMO_SMS_TEMPLATE", "")
LIVE_SMS_TEMPLATE       = os.getenv("LIVE_SMS_TEMPLATE", "")
FOLLOWUP_REMINDER_ENABLED   = os.getenv("FOLLOWUP_REMINDER_ENABLED", "true").lower() == "true"
FOLLOWUP_REMINDER_MINUTES   = int(os.getenv("FOLLOWUP_REMINDER_MINUTES", "10"))
MISSED_CALL_CAPTURE_ENABLED = os.getenv("MISSED_CALL_CAPTURE_ENABLED", "true").lower() == "true"
PUBLIC_BASE_URL         = os.getenv("PUBLIC_BASE_URL", "")
MISSED_CALL_SMS_ENABLED = os.getenv("MISSED_CALL_SMS_ENABLED", "true").lower() == "true"

# SMS provider — "twilio" or "clicksend"
SMS_PROVIDER            = os.getenv("SMS_PROVIDER", "twilio").lower()

# SMS flags
ENABLE_SMS              = os.getenv("ENABLE_SMS", "false").lower() == "true"
AFTER_HOURS_SMS_ONLY    = os.getenv("AFTER_HOURS_SMS_ONLY", "true").lower() == "true"

# Timezone & business hours
TIMEZONE                = os.getenv("TIMEZONE", "Australia/Sydney")
BUSINESS_START_HOUR     = int(os.getenv("BUSINESS_START_HOUR", "8"))
BUSINESS_END_HOUR       = int(os.getenv("BUSINESS_END_HOUR", "18"))

# Twilio
TWILIO_ACCOUNT_SID      = os.getenv("TWILIO_ACCOUNT_SID", "")
TWILIO_AUTH_TOKEN       = os.getenv("TWILIO_AUTH_TOKEN", "")
TWILIO_FROM             = os.getenv("TWILIO_FROM", "")
ONCALL_MOBILE           = os.getenv("ONCALL_MOBILE", "")

# ClickSend (Australian alternative to Twilio — AUD billing, cheaper)
CLICKSEND_USERNAME      = os.getenv("CLICKSEND_USERNAME", "")
CLICKSEND_API_KEY       = os.getenv("CLICKSEND_API_KEY", "")
CLICKSEND_FROM          = os.getenv("CLICKSEND_FROM", "SilixAI")

# SMTP
SMTP_HOST               = os.getenv("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT               = int(os.getenv("SMTP_PORT", "587"))
SMTP_USERNAME           = os.getenv("SMTP_USERNAME", "")
SMTP_PASSWORD           = os.getenv("SMTP_PASSWORD", "")
EMAIL_FROM              = os.getenv("EMAIL_FROM", "")
EMAIL_TO                = os.getenv("EMAIL_TO", "")

# Star rating
GOOGLE_REVIEW_LINK      = os.getenv("GOOGLE_REVIEW_LINK", "")
STAR_RATING_DELAY_HOURS = int(os.getenv("STAR_RATING_DELAY_HOURS", "2"))

# Database
DATABASE_URL            = os.getenv("DATABASE_URL", "")

# Emergency keywords
EMERGENCY_JOB_KEYS = [s.strip().lower() for s in os.getenv(
    "EMERGENCY_JOB_KEYS",
    "lockout, child inside, keys locked in car, roller door jam, urgent"
).split(",")]

# Rate limiting — max requests per IP per window
RATE_LIMIT_MAX          = int(os.getenv("RATE_LIMIT_MAX", "20"))
RATE_LIMIT_WINDOW       = int(os.getenv("RATE_LIMIT_WINDOW", "3600"))  # seconds
_rate_store             = defaultdict(list)
_rate_lock              = threading.Lock()

# ─────────────────────────────────────────────
# Database Setup
# ─────────────────────────────────────────────
if DB_AVAILABLE and DATABASE_URL:
    # Render/Heroku provide postgres:// but SQLAlchemy needs postgresql://
    _db_url = DATABASE_URL.replace("postgres://", "postgresql://", 1)
    _engine = create_engine(_db_url, pool_pre_ping=True, pool_size=5, max_overflow=10)
    _SessionFactory = sessionmaker(bind=_engine)
    Session = scoped_session(_SessionFactory)
    Base = declarative_base()

    class Lead(Base):
        __tablename__ = "leads"
        id              = Column(Integer, primary_key=True)
        created_at      = Column(DateTime, default=datetime.utcnow)
        updated_at      = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
        name            = Column(String(200))
        mobile          = Column(String(50))
        email           = Column(String(200))
        source          = Column(String(200))
        trade           = Column(String(100))
        message         = Column(Text)
        lead_quality    = Column(String(20))
        priority        = Column(String(50))
        job_type        = Column(String(200))
        suburb          = Column(String(200))
        address         = Column(String(300))
        time_target     = Column(String(100))
        sentiment       = Column(String(50))
        notes           = Column(Text)
        # CRM status
        status          = Column(String(50), default="new")
        # new | contacted | quoted | won | lost
        assigned_to     = Column(String(100))
        crm_notes       = Column(Text)
        # estimate
        estimate_min    = Column(Float)
        estimate_max    = Column(Float)
        estimate_notes  = Column(Text)
        # star rating
        review_sent     = Column(Boolean, default=False)
        review_sent_at  = Column(DateTime)
        # follow up
        followup_sent   = Column(Boolean, default=False)

    Base.metadata.create_all(_engine)
    print("DATABASE: connected and tables ready")

else:
    Session = None
    Lead = None
    print("DATABASE: not configured — set DATABASE_URL env var for CRM features")


def db_save_lead(data: dict, result: dict) -> int:
    if not Session or not Lead:
        return None
    session = None
    try:
        loc = result.get("location", {}) or {}
        session = Session()
        lead = Lead(
            name         = data.get("name", ""),
            mobile       = data.get("mobile", ""),
            email        = data.get("email", ""),
            source       = data.get("source", ""),
            trade        = CLIENT_TRADE,
            message      = data.get("message", ""),
            lead_quality = result.get("lead_quality", ""),
            priority     = result.get("priority", ""),
            job_type     = result.get("job_type", ""),
            suburb       = (loc.get("suburb") or ""),
            address      = (loc.get("address") or ""),
            time_target  = result.get("time_target", ""),
            sentiment    = result.get("sentiment", ""),
            notes        = result.get("notes", ""),
            status       = "new",
        )
        session.add(lead)
        session.commit()
        lead_id = lead.id
        return lead_id
    except Exception as e:
        print(f"DB save error: {e}")
        return None
    finally:
        if session:
            session.close()


def db_get_lead(lead_id: int):
    """Fetch a single lead by ID."""
    if not Session or not Lead:
        return None
    session = None
    try:
        session = Session()
        lead = session.query(Lead).filter(Lead.id == lead_id).first()
        return lead
    except Exception as e:
        print(f"DB get error: {e}")
        return None
    finally:
        if session:
            session.close()


def db_update_lead(lead_id: int, **kwargs):
    if not Session or not Lead:
        return False
    session = None
    try:
        session = Session()
        session.query(Lead).filter(Lead.id == lead_id).update(kwargs)
        session.commit()
        return True
    except Exception as e:
        print(f"DB update error: {e}")
        return False
    finally:
        if session:
            session.close()


def db_all_leads(status_filter=None, limit=200):
    if not Session or not Lead:
        return []
    session = None
    try:
        session = Session()
        q = session.query(Lead).order_by(Lead.created_at.desc())
        if status_filter:
            q = q.filter(Lead.status == status_filter)
        leads = q.limit(limit).all()
        return leads
    except Exception as e:
        print(f"DB list error: {e}")
        return []
    finally:
        if session:
            session.close()


# ─────────────────────────────────────────────
# Rate Limiting
# ─────────────────────────────────────────────
def is_rate_limited(ip: str) -> bool:
    now = time.time()
    with _rate_lock:
        timestamps = _rate_store[ip]
        # remove old entries outside window
        _rate_store[ip] = [t for t in timestamps if now - t < RATE_LIMIT_WINDOW]
        if len(_rate_store[ip]) >= RATE_LIMIT_MAX:
            return True
        _rate_store[ip].append(now)
        return False


# ─────────────────────────────────────────────
# Auth helpers
# ─────────────────────────────────────────────
def is_authorized_request(req):
    api_key = req.headers.get("X-API-Key")
    return api_key and api_key == LEAD_API_KEY

def is_valid_twilio_request(req):
    if not TWILIO_AUTH_TOKEN:
        return False
    validator = RequestValidator(TWILIO_AUTH_TOKEN)
    signature = req.headers.get("X-Twilio-Signature", "")
    url = PUBLIC_BASE_URL + req.path
    params = req.form.to_dict()
    return validator.validate(url, params, signature)


# ─────────────────────────────────────────────
# SMS — Twilio or ClickSend
# ─────────────────────────────────────────────
_client  = OpenAI(api_key=OPENAI_API_KEY) if OPENAI_API_KEY else None
_twilio  = TwilioClient(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN) if (
    ENABLE_SMS and SMS_PROVIDER == "twilio" and TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN
) else None


def send_sms_clicksend(to: str, body: str):
    """Send SMS via ClickSend — Australian provider, AUD billing, no foreign fees."""
    if not (CLICKSEND_USERNAME and CLICKSEND_API_KEY and to):
        print("CLICKSEND skip: missing credentials or destination")
        return
    payload = {
        "messages": [{
            "source": "python",
            "from": CLICKSEND_FROM,
            "body": body[:160],
            "to": to,
        }]
    }
    try:
        r = requests.post(
            "https://rest.clicksend.com/v3/sms/send",
            json=payload,
            auth=(CLICKSEND_USERNAME, CLICKSEND_API_KEY),
            timeout=10
        )
        data = r.json()
        if r.status_code == 200:
            print(f"CLICKSEND success: {data}")
        else:
            print(f"CLICKSEND error: {data}")
    except Exception as e:
        print(f"CLICKSEND exception: {e}")


def send_sms(to: str, body: str):
    """Unified SMS sender — routes to ClickSend or Twilio based on SMS_PROVIDER env."""
    if not ENABLE_SMS:
        print("SEND_SMS skip: ENABLE_SMS=false")
        return
    if SMS_PROVIDER == "clicksend":
        send_sms_clicksend(to, body)
    else:
        # Twilio path (original)
        print(f"SEND_SMS Twilio | has_twilio={bool(_twilio)} | TWILIO_FROM={bool(TWILIO_FROM)} | to={to}")
        if not (_twilio and TWILIO_FROM and to):
            print("SEND_SMS skip: missing _twilio or TWILIO_FROM or destination")
            return
        try:
            msg = _twilio.messages.create(to=to, from_=TWILIO_FROM, body=body[:1000])
            print(f"SEND_SMS Twilio success: sid={msg.sid}")
        except Exception as e:
            print(f"SEND_SMS Twilio error: {e}")


def now_tz():
    if ZoneInfo:
        return datetime.now(ZoneInfo(TIMEZONE))
    return datetime.now()

def is_after_hours(dt=None):
    dt = dt or now_tz()
    return not (BUSINESS_START_HOUR <= dt.hour < BUSINESS_END_HOUR)


# ─────────────────────────────────────────────
# AI Helpers
# ─────────────────────────────────────────────
def parse_lead_quality(text: str) -> str:
    t = text.lower()
    if "hot" in t:  return "Hot"
    if "warm" in t: return "Warm"
    if "cold" in t: return "Cold"
    return "Hot"

def extract_json(s: str):
    s = s.strip()
    try:
        return json.loads(s)
    except Exception:
        pass
    m = re.search(r'\{.*\}', s, flags=re.DOTALL)
    if m:
        try:
            return json.loads(m.group(0))
        except Exception:
            pass
    raise ValueError("Model did not return valid JSON")

def decide_should_sms(result: dict, lead_quality: str) -> bool:
    priority = (result.get("priority") or "").strip().lower()
    text_analysis = json.dumps(result).lower()
    has_emergency_kw = any(k in text_analysis for k in EMERGENCY_JOB_KEYS)
    emergency = (priority == "emergency") or has_emergency_kw
    if emergency:
        return True
    if lead_quality == "Hot":
        if AFTER_HOURS_SMS_ONLY:
            return is_after_hours()
        else:
            return True
    return False

def make_prompt_trade(message: str, client_trade: str = "general") -> str:
    trade = (client_trade or "general").strip().lower()
    trade_subtypes = {
        "locksmith":  "Residential lockout | Commercial lockout | Car lockout | Rekey | Lock replacement | Broken key extraction | Smart lock issue | General locksmith enquiry",
        "plumbing":   "Burst pipe | Blocked drain | Leak | Hot water issue | Toilet issue | Tap repair | Gas plumbing | General plumbing enquiry",
        "electrical": "Power outage | Switchboard issue | Lighting issue | Safety fault | Power point issue | Smoke alarm issue | General electrical enquiry",
        "hvac":       "Air conditioning repair | Heating issue | Cooling issue | Installation quote | Service/maintenance | General HVAC enquiry",
        "tinyhomes":  "New build | Custom design | Site inspection | Delivery/setup | Repair/maintenance | Quote request | General tiny home enquiry",
        "general":    "Website enquiry | Quote request | Urgent service request | General enquiry"
    }
    allowed_job_types = trade_subtypes.get(trade, trade_subtypes["general"])
    return f"""
You are a dispatcher assistant for an Australian {trade} business.

Important rule:
- The business trade is already known: {trade}
- Do NOT classify this lead as another trade.
- Only classify the job subtype inside the {trade} category.
- Return STRICT JSON ONLY. No prose. No markdown.

Return this schema:
{{
  "lead_quality": "Hot | Warm | Cold",
  "priority": "Emergency | Same-day | Non-urgent",
  "job_type": "{allowed_job_types}",
  "location": {{"address": "optional string", "suburb": "optional string"}},
  "vehicle": {{"make": "optional string", "model": "optional string"}},
  "time_target": "Now | 60-120 minutes | Today | Later",
  "access_context": {{"child_inside": false, "pet_inside": false}},
  "sentiment": "calm | urgent | frustrated | angry | confused",
  "notes": "one-sentence summary"
}}

Rules:
- If the customer asks for help now, same day, emergency, urgent, no access, leaking, no power,
  unsafe, or cannot operate business/home normally, mark priority as Emergency or Same-day.
- If uncertain between Hot/Warm/Cold, prefer Warm.
- Use the customer's words to make a short practical summary.

Customer message:
\"\"\"{message}\"\"\"
"""

def analyze_with_openai(message: str, client_trade: str = "general") -> dict:
    if not _client:
        raise RuntimeError("OPENAI_API_KEY not configured")
    resp = _client.chat.completions.create(
        model=MODEL_NAME,
        messages=[
            {"role": "system", "content": "You output ONLY valid JSON, nothing else."},
            {"role": "user",   "content": make_prompt_trade(message, client_trade)},
        ],
        temperature=0.2,
    )
    content = resp.choices[0].message.content.strip()
    data = extract_json(content)
    data["lead_quality"] = parse_lead_quality(json.dumps(data))
    if not data.get("priority"):      data["priority"]   = "Same-day"
    if not data.get("job_type"):
        defaults = {
            "locksmith": "General locksmith enquiry", "plumbing": "General plumbing enquiry",
            "electrical": "General electrical enquiry", "hvac": "General HVAC enquiry",
            "tinyhomes": "General tiny home enquiry"
        }
        data["job_type"] = defaults.get(client_trade, "General enquiry")
    if not data.get("time_target"):   data["time_target"] = "Today"
    if "access_context" not in data:  data["access_context"] = {"child_inside": False, "pet_inside": False}
    if "location" not in data:        data["location"]    = {"address": "", "suburb": ""}
    if "vehicle" not in data:         data["vehicle"]     = {"make": "", "model": ""}
    if not data.get("sentiment"):     data["sentiment"]   = "calm"
    if not data.get("notes"):         data["notes"]       = f"{client_trade.title()} request."
    return data


# ─────────────────────────────────────────────
# Auto Estimate
# ─────────────────────────────────────────────
TRADE_PRICING = {
    "locksmith": {
        "Residential lockout":      (150, 250),
        "Commercial lockout":       (200, 350),
        "Car lockout":              (120, 200),
        "Rekey":                    (100, 180),
        "Lock replacement":         (150, 300),
        "Broken key extraction":    (120, 200),
        "Smart lock issue":         (150, 300),
        "General locksmith enquiry":(100, 250),
    },
    "plumbing": {
        "Burst pipe":               (300, 800),
        "Blocked drain":            (150, 400),
        "Leak":                     (150, 350),
        "Hot water issue":          (200, 600),
        "Toilet issue":             (100, 300),
        "Tap repair":               (80,  200),
        "Gas plumbing":             (200, 500),
        "General plumbing enquiry": (100, 300),
    },
    "electrical": {
        "Power outage":             (150, 400),
        "Switchboard issue":        (200, 600),
        "Lighting issue":           (80,  200),
        "Safety fault":             (200, 500),
        "Power point issue":        (100, 250),
        "Smoke alarm issue":        (80,  200),
        "General electrical enquiry":(100, 300),
    },
    "hvac": {
        "Air conditioning repair":  (150, 500),
        "Heating issue":            (150, 400),
        "Cooling issue":            (150, 400),
        "Installation quote":       (1500, 5000),
        "Service/maintenance":      (120, 250),
        "General HVAC enquiry":     (120, 300),
    },
    "tinyhomes": {
        "New build":                (80000, 150000),
        "Custom design":            (5000, 20000),
        "Site inspection":          (300, 800),
        "Delivery/setup":           (2000, 8000),
        "Repair/maintenance":       (200, 2000),
        "Quote request":            (0, 0),
        "General tiny home enquiry":(0, 0),
    },
}

def get_auto_estimate(job_type: str, trade: str) -> dict:
    """Return price range estimate based on trade and job type."""
    trade_prices = TRADE_PRICING.get(trade, {})
    # try exact match first
    for key, (lo, hi) in trade_prices.items():
        if key.lower() in job_type.lower() or job_type.lower() in key.lower():
            if lo == 0 and hi == 0:
                return {"min": None, "max": None, "notes": "Quote required — price varies by scope"}
            return {
                "min": lo,
                "max": hi,
                "notes": f"Estimated range for {key} in Australia (inc. GST). Final price depends on site conditions."
            }
    return {"min": None, "max": None, "notes": "Contact us for a quote"}


# ─────────────────────────────────────────────
# Star Rating / Google Review
# ─────────────────────────────────────────────
def send_star_rating_sms(lead_id: int, mobile: str, name: str, job_type: str):
    """Send Google review request SMS after job completion."""
    if not GOOGLE_REVIEW_LINK:
        print("STAR RATING skip: GOOGLE_REVIEW_LINK not set")
        return
    if not mobile:
        print("STAR RATING skip: no mobile number")
        return
    first_name = (name or "").split()[0] if name else "there"
    body = (
        f"Hi {first_name}, thanks for choosing {BUSINESS_NAME}! "
        f"Happy with your {job_type}? A quick Google review really helps us: "
        f"{GOOGLE_REVIEW_LINK} — takes 30 seconds!"
    )
    send_sms(mobile, body)
    db_update_lead(lead_id, review_sent=True, review_sent_at=datetime.utcnow())
    print(f"STAR RATING sent to {mobile} for lead {lead_id}")


def schedule_star_rating(lead_id: int, mobile: str, name: str, job_type: str):
    """Schedule review SMS after STAR_RATING_DELAY_HOURS (default 2 hrs after job)."""
    if not GOOGLE_REVIEW_LINK or not mobile:
        return
    def _send():
        with app.app_context():
            try:
                lead = db_get_lead(lead_id)
                if lead and not lead.review_sent:
                    send_star_rating_sms(lead_id, mobile, name, job_type)
            except Exception as e:
                print(f"STAR RATING timer error: {e}")
    delay_seconds = STAR_RATING_DELAY_HOURS * 3600
    t = threading.Timer(delay_seconds, _send)
    t.daemon = True
    t.start()
    print(f"STAR RATING scheduled in {STAR_RATING_DELAY_HOURS}h for lead {lead_id}")


# ─────────────────────────────────────────────
# Email & Slack (unchanged from original)
# ─────────────────────────────────────────────
def send_email(subject: str, html_body: str, to_addr: str = None, reply_to: str = None):
    host     = os.getenv("SMTP_HOST", "smtp.gmail.com")
    port     = int(os.getenv("SMTP_PORT", "587"))
    user     = os.getenv("SMTP_USERNAME", "")
    pwd      = os.getenv("SMTP_PASSWORD", "")
    from_addr= os.getenv("EMAIL_FROM", "") or user
    to_addr  = to_addr or os.getenv("EMAIL_TO", "")
    if not (host and port and user and pwd and from_addr and to_addr):
        print("EMAIL skip: missing SMTP/EMAIL envs")
        return
    msg = EmailMessage()
    msg["Subject"] = subject or "Lead"
    msg["From"]    = from_addr
    msg["To"]      = to_addr
    if reply_to:
        msg["Reply-To"] = reply_to
    msg.set_content("This email contains HTML. Please enable HTML view.")
    msg.add_alternative(html_body or "", subtype="html")
    context = ssl.create_default_context(cafile=certifi.where())
    try:
        if port == 465:
            with smtplib.SMTP_SSL(host, port, context=context, timeout=20) as s:
                s.login(user, pwd); s.send_message(msg)
        else:
            with smtplib.SMTP(host, port, timeout=20) as s:
                s.ehlo(); s.starttls(context=context); s.login(user, pwd); s.send_message(msg)
        print(f"EMAIL sent to {to_addr}")
    except Exception as e:
        print("EMAIL error:", repr(e))


def send_slack_card(result: dict, name: str, mobile: str, email_addr: str, source: str, message_txt: str, extra_fields: list = None):
    url = os.getenv("SLACK_WEBHOOK_URL", "")
    if not url:
        return
    pr  = (result.get("priority","") or "").upper()
    lq  = (result.get("lead_quality","") or "").upper()
    jt  = result.get("job_type","") or "Lead"
    loc = result.get("location", {}) or {}
    addr   = (loc.get("address") or "").strip()
    suburb = (loc.get("suburb") or "").strip()
    tt  = result.get("time_target","") or "-"
    fields = [
        {"title":"Priority",  "value": pr or "-",      "short": True},
        {"title":"Quality",   "value": lq or "-",      "short": True},
        {"title":"When",      "value": tt or "-",      "short": True},
        {"title":"Location",  "value": addr or suburb or "-", "short": True},
        {"title":"Contact",   "value": f"{name or '-'} | {mobile or '-'} | {email_addr or '-'}", "short": False},
        {"title":"Source",    "value": source or "-",  "short": True},
    ]
    if extra_fields:
        fields.extend(extra_fields)
    payload = {"attachments": [{"fallback": f"[{pr} • {lq}] {jt}", "color": "#439FE0",
                                "title": jt, "text": message_txt or "", "fields": fields}]}
    try:
        r = requests.post(url, json=payload, timeout=10)
        print("SLACK status:", r.status_code)
    except Exception as e:
        print("SLACK error:", e)


def send_customer_sms(to_number, is_emergency=False):
    if not AUTO_REPLY_SMS_ENABLED or not to_number:
        return False
    business = BUSINESS_NAME.strip() or "Your Locksmith"
    callback = CALLBACK_NUMBER.strip()
    template = (DEMO_SMS_TEMPLATE if DEMO_MODE else LIVE_SMS_TEMPLATE) or \
               "Thanks for contacting {business}. We received your request and will call you back shortly."
    body = template.format(business=business, callback=callback)
    send_sms(to_number, body)
    return True


def send_customer_email(to_email):
    if not to_email or not SMTP_USERNAME or not SMTP_PASSWORD:
        return False
    subject  = f"Thanks for contacting {BUSINESS_NAME}"
    business = BUSINESS_NAME.strip() or "Your Locksmith"
    callback = CALLBACK_NUMBER.strip()
    template = (os.getenv("DEMO_EMAIL_TEMPLATE") if DEMO_MODE else os.getenv("LIVE_EMAIL_TEMPLATE")) or \
               "Thanks for reaching out to {business}. We'll call you back on {callback} shortly."
    body = template.format(business=business, callback=callback).replace("\\n", "\n")
    try:
        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"]    = EMAIL_FROM
        msg["To"]      = to_email
        msg.set_content(body)
        context = ssl.create_default_context(cafile=certifi.where())
        if SMTP_PORT == 465:
            with smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, context=context) as s:
                s.login(SMTP_USERNAME, SMTP_PASSWORD); s.send_message(msg)
        else:
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=20) as s:
                s.ehlo(); s.starttls(context=context); s.login(SMTP_USERNAME, SMTP_PASSWORD); s.send_message(msg)
        return True
    except Exception as e:
        print("CUSTOMER EMAIL error:", e)
        return False


def schedule_followup_reminder(lead_id, name, mobile, result):
    if not FOLLOWUP_REMINDER_ENABLED:
        return
    def _reminder_job():
        with app.app_context():
            try:
                priority = (result.get("priority") or "").upper()
                job_type = result.get("job_type") or "Lead"
                loc      = result.get("location", {}) or {}
                suburb   = (loc.get("suburb") or "").strip()
                addr     = (loc.get("address") or "").strip()
                where    = addr or suburb or "No location"
                reminder_body = (
                    f"Reminder: unanswered lead — {job_type} | {where} | "
                    f"{name or '-'} | {mobile or '-'} | {priority or 'NO PRIORITY'}"
                )
                if ENABLE_SMS and ONCALL_MOBILE:
                    send_sms(ONCALL_MOBILE, reminder_body)
                send_slack_card(
                    {"priority": "Reminder", "lead_quality": result.get("lead_quality", "Hot"),
                     "job_type": f"Follow-up: {job_type}", "location": result.get("location", {}),
                     "time_target": f"{FOLLOWUP_REMINDER_MINUTES} min follow-up"},
                    name, mobile, "", "Lead Follow-up Reminder", reminder_body
                )
                if lead_id:
                    db_update_lead(lead_id, followup_sent=True)
            except Exception as e:
                print(f"FOLLOW-UP reminder error: {e}")
    t = threading.Timer(FOLLOWUP_REMINDER_MINUTES * 60, _reminder_job)
    t.daemon = True
    t.start()


# ─────────────────────────────────────────────
# CRM Dashboard (simple HTML)
# ─────────────────────────────────────────────
CRM_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SilixAI CRM</title>
<style>
  body{font-family:system-ui,sans-serif;margin:0;padding:0;background:#f5f5f5;color:#222}
  .header{background:#1a1a2e;color:#fff;padding:16px 24px;display:flex;align-items:center;justify-content:space-between}
  .header h1{margin:0;font-size:20px;font-weight:600}
  .stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px;padding:20px 24px}
  .stat{background:#fff;border-radius:10px;padding:16px;text-align:center;box-shadow:0 1px 3px rgba(0,0,0,.08)}
  .stat .num{font-size:28px;font-weight:700;color:#1a1a2e}
  .stat .label{font-size:12px;color:#888;margin-top:4px}
  .filters{padding:0 24px 12px;display:flex;gap:8px;flex-wrap:wrap}
  .filters a{padding:6px 14px;border-radius:20px;background:#fff;border:1px solid #ddd;text-decoration:none;
             font-size:13px;color:#444;transition:all .2s}
  .filters a.active{background:#1a1a2e;color:#fff;border-color:#1a1a2e}
  .table-wrap{padding:0 24px 40px;overflow-x:auto}
  table{width:100%;border-collapse:collapse;background:#fff;border-radius:10px;overflow:hidden;
        box-shadow:0 1px 3px rgba(0,0,0,.08)}
  th{background:#1a1a2e;color:#fff;padding:10px 12px;text-align:left;font-size:13px;font-weight:500}
  td{padding:10px 12px;font-size:13px;border-bottom:1px solid #f0f0f0;vertical-align:top}
  tr:last-child td{border-bottom:none}
  tr:hover td{background:#fafafa}
  .badge{display:inline-block;padding:2px 10px;border-radius:20px;font-size:11px;font-weight:600}
  .badge-hot{background:#fee2e2;color:#b91c1c}
  .badge-warm{background:#fef3c7;color:#b45309}
  .badge-cold{background:#dbeafe;color:#1d4ed8}
  .badge-new{background:#f3f4f6;color:#374151}
  .badge-contacted{background:#dbeafe;color:#1d4ed8}
  .badge-quoted{background:#fef3c7;color:#b45309}
  .badge-won{background:#d1fae5;color:#065f46}
  .badge-lost{background:#fee2e2;color:#b91c1c}
  .badge-emergency{background:#fee2e2;color:#b91c1c}
  .badge-same-day{background:#fef3c7;color:#b45309}
  .badge-non-urgent{background:#d1fae5;color:#065f46}
  .actions-cell{white-space:nowrap}
  .btn{display:inline-block;padding:4px 10px;border-radius:6px;font-size:12px;border:none;
       cursor:pointer;text-decoration:none;margin:2px}
  .btn-review{background:#fef3c7;color:#b45309}
  .btn-status{background:#dbeafe;color:#1d4ed8}
  .btn-won{background:#d1fae5;color:#065f46}
  .empty{text-align:center;padding:60px;color:#aaa;font-size:15px}
  .search{padding:0 24px 12px}
  .search input{width:100%;max-width:400px;padding:8px 14px;border-radius:8px;
                border:1px solid #ddd;font-size:14px;box-sizing:border-box}
</style>
</head>
<body>
<div class="header">
  <h1>SilixAI CRM — Lead Dashboard</h1>
  <span style="font-size:13px;opacity:.7">{{ total }} leads total</span>
</div>

<div class="stats">
  <div class="stat"><div class="num">{{ counts.new }}</div><div class="label">New</div></div>
  <div class="stat"><div class="num">{{ counts.contacted }}</div><div class="label">Contacted</div></div>
  <div class="stat"><div class="num">{{ counts.quoted }}</div><div class="label">Quoted</div></div>
  <div class="stat"><div class="num" style="color:#065f46">{{ counts.won }}</div><div class="label">Won</div></div>
  <div class="stat"><div class="num" style="color:#b91c1c">{{ counts.lost }}</div><div class="label">Lost</div></div>
</div>

<div class="filters">
  <a href="/crm" class="{{ 'active' if not status_filter else '' }}">All</a>
  <a href="/crm?status=new" class="{{ 'active' if status_filter=='new' else '' }}">New</a>
  <a href="/crm?status=contacted" class="{{ 'active' if status_filter=='contacted' else '' }}">Contacted</a>
  <a href="/crm?status=quoted" class="{{ 'active' if status_filter=='quoted' else '' }}">Quoted</a>
  <a href="/crm?status=won" class="{{ 'active' if status_filter=='won' else '' }}">Won</a>
  <a href="/crm?status=lost" class="{{ 'active' if status_filter=='lost' else '' }}">Lost</a>
</div>

<div class="table-wrap">
{% if leads %}
<table>
  <thead>
    <tr>
      <th>#</th>
      <th>Date</th>
      <th>Name</th>
      <th>Mobile</th>
      <th>Trade / Job</th>
      <th>Location</th>
      <th>Priority</th>
      <th>Quality</th>
      <th>Status</th>
      <th>Estimate</th>
      <th>Actions</th>
    </tr>
  </thead>
  <tbody>
  {% for lead in leads %}
    <tr>
      <td style="color:#aaa">{{ lead.id }}</td>
      <td style="white-space:nowrap">{{ lead.created_at.strftime('%d %b %H:%M') if lead.created_at else '-' }}</td>
      <td><strong>{{ lead.name or '-' }}</strong><br>
          <span style="color:#888;font-size:11px">{{ lead.email or '' }}</span></td>
      <td><a href="tel:{{ lead.mobile }}">{{ lead.mobile or '-' }}</a></td>
      <td><span style="font-size:12px;color:#555">{{ lead.trade or '' }}</span><br>{{ lead.job_type or '-' }}</td>
      <td>{{ lead.suburb or lead.address or '-' }}</td>
      <td><span class="badge badge-{{ (lead.priority or 'non-urgent').lower().replace(' ','-') }}">{{ lead.priority or '-' }}</span></td>
      <td><span class="badge badge-{{ (lead.lead_quality or 'cold').lower() }}">{{ lead.lead_quality or '-' }}</span></td>
      <td><span class="badge badge-{{ (lead.status or 'new').lower() }}">{{ lead.status or 'new' }}</span></td>
      <td>
        {% if lead.estimate_min %}
          ${{ '{:,.0f}'.format(lead.estimate_min) }} – ${{ '{:,.0f}'.format(lead.estimate_max) }}
        {% else %}
          <span style="color:#aaa">–</span>
        {% endif %}
      </td>
      <td class="actions-cell">
        <a class="btn btn-status" href="/crm/status/{{ lead.id }}/contacted">Contacted</a>
        <a class="btn btn-status" href="/crm/status/{{ lead.id }}/quoted">Quoted</a>
        <a class="btn btn-won" href="/crm/status/{{ lead.id }}/won">Won</a>
        <a class="btn" style="background:#fee2e2;color:#b91c1c" href="/crm/status/{{ lead.id }}/lost">Lost</a>
        {% if not lead.review_sent and lead.mobile %}
        <a class="btn btn-review" href="/crm/send-review/{{ lead.id }}">Send Review SMS</a>
        {% elif lead.review_sent %}
        <span style="font-size:11px;color:#888">Review sent</span>
        {% endif %}
      </td>
    </tr>
  {% endfor %}
  </tbody>
</table>
{% else %}
<div class="empty">No leads yet — submit a demo on silixai.com to test!</div>
{% endif %}
</div>
</body>
</html>
"""


# ─────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────

@app.route("/qualify-lead", methods=["POST"])
def qualify_lead():
    # Rate limiting
    client_ip = request.headers.get("X-Forwarded-For", request.remote_addr or "unknown").split(",")[0].strip()
    if is_rate_limited(client_ip):
        return jsonify({"error": "Too many requests"}), 429

    if not is_authorized_request(request):
        return jsonify({"error": "Unauthorized"}), 401

    try:
        payload    = request.get_json(silent=True) or {}
        contact    = payload.get("contact") or {}
        meta       = payload.get("meta") or {}
        name       = (payload.get("name") or contact.get("name") or "").strip()
        mobile     = (payload.get("mobile") or payload.get("phone") or
                      contact.get("mobile") or contact.get("phone") or "").strip()
        email_addr = (payload.get("email") or contact.get("email") or "").strip()
        source     = (payload.get("source") or "SilixAI Website").strip()
        message    = (payload.get("message") or "").strip()

        if not message:
            parts = [
                meta.get("job_type") or "",
                meta.get("address") or meta.get("suburb") or "",
                f"Time: {meta.get('time_target')}" if meta.get("time_target") else "",
                "Child inside" if meta.get("child_inside") else "",
                meta.get("notes") or "",
            ]
            message = ". ".join([p for p in parts if p]).strip()

        if not message:
            return jsonify({"status": "error", "message": "No usable message provided"}), 400

        # AI analysis
        result       = analyze_with_openai(message, CLIENT_TRADE)
        lead_quality = result.get("lead_quality", "Hot")
        is_emergency = str(result.get("priority", "")).lower() == "emergency"

        # Auto estimate
        job_type = result.get("job_type", "")
        estimate = get_auto_estimate(job_type, CLIENT_TRADE)
        result["estimate"] = estimate

        # Save to database
        lead_id = db_save_lead(
            {"name": name, "mobile": mobile, "email": email_addr,
             "source": source, "message": message},
            result
        )
        # Save estimate to DB
        if lead_id and estimate.get("min"):
            db_update_lead(lead_id,
                estimate_min=estimate["min"],
                estimate_max=estimate["max"],
                estimate_notes=estimate["notes"]
            )

        # Customer auto-reply
        send_customer_sms(mobile, is_emergency=is_emergency)
        if AUTO_REPLY_EMAIL_ENABLED and email_addr:
            send_customer_email(email_addr)

        # Follow-up reminder
        schedule_followup_reminder(lead_id, name, mobile, result)

        # Star rating (scheduled for after job — default 2 hours)
        if lead_id and mobile:
            schedule_star_rating(lead_id, mobile, name, job_type)

        # Internal email alert
        try:
            priority = (result.get("priority") or "").upper()
            loc      = result.get("location", {}) or {}
            addr     = (loc.get("address") or "").strip()
            suburb   = (loc.get("suburb") or "").strip()
            tt       = result.get("time_target", "")
            maps_link= f"https://maps.google.com/?q={(addr+' '+suburb).strip().replace(' ', '+')}" if (addr or suburb) else ""
            est_txt  = f"${estimate['min']:,.0f} – ${estimate['max']:,.0f}" if estimate.get("min") else "Quote required"
            subject  = f"[{priority} • {lead_quality.upper()}] {job_type}".strip() or "Lead"
            html = f"""
<h3>{job_type or 'Lead'}</h3>
<p><b>Priority:</b> {priority or '-'} &nbsp; <b>Quality:</b> {lead_quality or '-'}</p>
<p><b>When:</b> {tt or '-'}</p>
<p><b>Address:</b> {addr or '-'} {suburb or ''} {(" | <a href='"+maps_link+"'>Open Maps</a>") if maps_link else ""}</p>
<p><b>Contact:</b> {name or '-'} &nbsp; {mobile or '-'} &nbsp; {email_addr or '-'}</p>
<p><b>Auto Estimate:</b> {est_txt} &nbsp; <small>{estimate.get('notes','')}</small></p>
<p><b>Source:</b> {source}</p>
<p><b>Message:</b><br>{message}</p>
{"<p><b>CRM Lead ID:</b> " + str(lead_id) + "</p>" if lead_id else ""}
"""
            send_email(subject, html, reply_to=(email_addr or None))
            send_slack_card(result, name, mobile, email_addr, source, message, extra_fields=[
                {"title": "Estimate", "value": est_txt, "short": True},
                {"title": "CRM ID",   "value": str(lead_id) if lead_id else "-", "short": True},
            ])
        except Exception as _e:
            print("EMAIL/SLACK compose error:", _e)

        # Internal SMS alert
        if ENABLE_SMS and decide_should_sms(result, lead_quality):
            loc      = result.get("location", {}) or {}
            addr_sms = (loc.get("address") or loc.get("suburb") or "")
            maps_sms = f"https://maps.google.com/?q={addr_sms.replace(' ', '+')}" if addr_sms else ""
            sms_body = (
                f"[{result.get('priority','').upper()} • {lead_quality.upper()}] {job_type}"
                f" — {addr_sms or 'No address'} ({result.get('time_target','')})\n"
                f"Call {mobile or '-'}{' • Map: ' + maps_sms if maps_sms else ''}"
            )
            send_sms(ONCALL_MOBILE, sms_body)

        return jsonify({"status": "success", "lead_id": lead_id, **result}), 200

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ─── CRM Dashboard ───
@app.route("/crm")
def crm_dashboard():
    # Simple password protection via query param
    crm_key = os.getenv("CRM_KEY", "")
    if not crm_key:
        return "CRM disabled: set CRM_KEY environment variable", 503
    if request.args.get("key") != crm_key:
        return "Unauthorized", 401

    status_filter = request.args.get("status")
    leads = db_all_leads(status_filter=status_filter)
    all_leads = db_all_leads()

    counts = {
        "new":       sum(1 for l in all_leads if (l.status or "new") == "new"),
        "contacted": sum(1 for l in all_leads if l.status == "contacted"),
        "quoted":    sum(1 for l in all_leads if l.status == "quoted"),
        "won":       sum(1 for l in all_leads if l.status == "won"),
        "lost":      sum(1 for l in all_leads if l.status == "lost"),
    }

    return render_template_string(
        CRM_TEMPLATE,
        leads=leads,
        total=len(all_leads),
        counts=counts,
        status_filter=status_filter,
    )


# ─── CRM Status Update ───
@app.route("/crm/status/<int:lead_id>/<string:new_status>")
def crm_update_status(lead_id, new_status):
    crm_key = os.getenv("CRM_KEY", "")
    
    if not crm_key:
        return "CRM disabled: set CRM_KEY environment variable", 503

    if request.args.get("key") != crm_key:
        return "Unauthorized", 401

    allowed = ["new", "contacted", "quoted", "won", "lost"]

    if new_status not in allowed:
        return f"Invalid status. Use: {allowed}", 400

    db_update_lead(lead_id, status=new_status)

    key_param = f"?key={crm_key}" if crm_key else ""

    return f"""
        <meta http-equiv="refresh" content="0;url=/crm{key_param}">
        <p>Updated lead {lead_id} to {new_status}. 
        <a href="/crm{key_param}">Back to CRM</a></p>
    """


# ─── Send Review SMS manually from CRM ───
@app.route("/crm/send-review/<int:lead_id>")
def crm_send_review(lead_id):
    crm_key = os.getenv("CRM_KEY", "")

    if not crm_key:
        return "CRM disabled: set CRM_KEY environment variable", 503

    if request.args.get("key") != crm_key:
        return "Unauthorized", 401

    lead = db_get_lead(lead_id)

    if not lead:
        return "Lead not found", 404

    if lead.review_sent:
        return "Review already sent", 400

    send_star_rating_sms(
        lead_id,
        lead.mobile,
        lead.name,
        lead.job_type or "job"
    )

    key_param = f"?key={crm_key}" if crm_key else ""

    return f"""
        <meta http-equiv="refresh" content="0;url=/crm{key_param}">
        <p>Review SMS sent to {lead.mobile}. 
        <a href="/crm{key_param}">Back to CRM</a></p>
    """


# ─── Auto Estimate API endpoint ───
@app.route("/estimate", methods=["POST"])
def estimate_endpoint():
    if not is_authorized_request(request):
        return jsonify({"error": "Unauthorized"}), 401
    payload  = request.get_json(silent=True) or {}
    job_type = payload.get("job_type", "")
    trade    = payload.get("trade", CLIENT_TRADE)
    estimate = get_auto_estimate(job_type, trade)
    return jsonify({"status": "success", "estimate": estimate}), 200


# ─── Leads JSON API (for future dashboard/app) ───
@app.route("/leads", methods=["GET"])
def leads_api():
    if not is_authorized_request(request):
        return jsonify({"error": "Unauthorized"}), 401
    status_filter = request.args.get("status")
    leads = db_all_leads(status_filter=status_filter, limit=500)
    return jsonify({
        "status": "success",
        "count": len(leads),
        "leads": [
            {
                "id":           l.id,
                "created_at":   l.created_at.isoformat() if l.created_at else None,
                "name":         l.name,
                "mobile":       l.mobile,
                "email":        l.email,
                "trade":        l.trade,
                "job_type":     l.job_type,
                "lead_quality": l.lead_quality,
                "priority":     l.priority,
                "suburb":       l.suburb,
                "status":       l.status,
                "estimate_min": l.estimate_min,
                "estimate_max": l.estimate_max,
                "review_sent":  l.review_sent,
            }
            for l in leads
        ]
    }), 200


# ─── Twilio Voice / Missed Call (unchanged) ───
@app.route("/voice", methods=["POST"])
def voice_webhook():
    if not MISSED_CALL_CAPTURE_ENABLED:
        return ("", 204)
    if not is_valid_twilio_request(request):
        return ("Unauthorized", 403)
    resp = VoiceResponse()
    resp.dial(ONCALL_MOBILE, timeout=20,
              action=f"{PUBLIC_BASE_URL}/voice-status", method="POST")
    return str(resp)


@app.route("/voice-status", methods=["POST"])
def voice_status():
    if not MISSED_CALL_CAPTURE_ENABLED:
        return ("", 204)
    if not is_valid_twilio_request(request):
        return ("Unauthorized", 403)
    call_status = request.form.get("DialCallStatus", "")
    caller      = request.form.get("From", "")
    if call_status in ["no-answer", "busy", "failed"]:
        message = "Sorry we missed your call. Reply here or call again and we'll assist shortly."
        if MISSED_CALL_SMS_ENABLED and ENABLE_SMS and caller:
            send_sms(caller, message)
        send_slack_card(
            {"priority": "Missed Call", "lead_quality": "Hot",
             "job_type": "Missed Call", "location": {}, "time_target": "Immediate follow-up"},
            "", caller, "", "Missed Call Alert",
            f"Customer called but no answer: {caller}"
        )
    return ("", 204)


# ─── Health check ───
@app.route("/health")
def health():
    return jsonify({
        "status":       "ok",
        "db":           bool(Session and Lead),
        "sms_provider": SMS_PROVIDER,
        "sms_enabled":  ENABLE_SMS,
        "trade":        CLIENT_TRADE,
        "demo_mode":    DEMO_MODE,
    }), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, debug=False)
