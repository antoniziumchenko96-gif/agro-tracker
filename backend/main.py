import asyncio
import csv
import hashlib
import bcrypt
import io
import json
import math
import os
import smtplib
from email.message import EmailMessage
import re
from urllib.parse import parse_qs
import secrets
from datetime import datetime, date, timedelta
from typing import Optional, List, Dict, Any

import httpx
from fastapi import Request, FastAPI, Depends, HTTPException, UploadFile, File, Query, Header
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from sqlalchemy import (
    Column,
    Integer,
    String,
    Float,
    DateTime,
    Text,
    ForeignKey,
    UniqueConstraint,
    create_engine,
    text,
)
from sqlalchemy.orm import declarative_base, sessionmaker, Session, relationship

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://agro:agro_pass@db:5432/agro_db",
)
RESET_ALL_ON_BOOT = os.getenv("RESET_ALL_ON_BOOT", "false").lower() in ("1", "true", "yes")
ADMIN_INVITE_CODE = os.getenv("ADMIN_INVITE_CODE", "change-me")
DEMO_MODE = os.getenv("DEMO_MODE", "false").lower() in ("1", "true", "yes")
DEMO_EMAIL = os.getenv("DEMO_EMAIL", "demo@example.com").strip().lower()
DEMO_PASSWORD = os.getenv("DEMO_PASSWORD", "Demo1234!")
DEMO_NAME = os.getenv("DEMO_NAME", "Portfolio Demo")
PUBLIC_ORIGIN = os.getenv("PUBLIC_ORIGIN", "https://185-70-196-178.sslip.io").strip()

EFENTO_API_URL = os.getenv("EFENTO_API_URL", "").strip()
EFENTO_API_TOKEN = os.getenv("EFENTO_API_TOKEN", "").strip()
EFENTO_SYNC_INTERVAL_MIN = int(os.getenv("EFENTO_SYNC_INTERVAL_MIN", "30"))
EFENTO_DEFAULT_SECTION_CODE = os.getenv("EFENTO_DEFAULT_SECTION_CODE", "A1").strip()

LATITUDE = float(os.getenv("LATITUDE", "51.1079"))
LONGITUDE = float(os.getenv("LONGITUDE", "17.0385"))

engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

KARIMA_FERTILIZERS = [
    # Zbiornik A
    {"name": "Saletra Wapniowa (15,5%N, 19%Ca)", "unit": "kg", "stock_qty": 0.0, "min_stock": 20.0, "price_per_unit": 0.0},
    {"name": "Saletra Amonowa (34%N)", "unit": "kg", "stock_qty": 0.0, "min_stock": 10.0, "price_per_unit": 0.0},
    {"name": "Saletra Magnezowa (11%N, 9.4%Mg)", "unit": "kg", "stock_qty": 0.0, "min_stock": 5.0, "price_per_unit": 0.0},
    {"name": "Saletra Potasowa (K 13.4N%, 38.2K)", "unit": "kg", "stock_qty": 0.0, "min_stock": 10.0, "price_per_unit": 0.0},
    {"name": "Zelazo DTPA (7%Fe)", "unit": "kg", "stock_qty": 0.0, "min_stock": 2.0, "price_per_unit": 0.0},
    {"name": "Zelazo EDDHA (6%Fe)", "unit": "kg", "stock_qty": 0.0, "min_stock": 2.0, "price_per_unit": 0.0},
    # Zbiornik B
    {"name": "Fosforan monopotaso­wy (MKP - 22.8%P, 28.7%K)", "unit": "kg", "stock_qty": 0.0, "min_stock": 10.0, "price_per_unit": 0.0},
    {"name": "Siarczan Potasu (K - 41.5%, 18%S)", "unit": "kg", "stock_qty": 0.0, "min_stock": 5.0, "price_per_unit": 0.0},
    {"name": "Siarczan Magnezu (9.8%Mg, 13%S)", "unit": "kg", "stock_qty": 0.0, "min_stock": 10.0, "price_per_unit": 0.0},
    {"name": "Siarczan Amonu", "unit": "kg", "stock_qty": 0.0, "min_stock": 5.0, "price_per_unit": 0.0},
    {"name": "Chelat Manganu EDTA (13%Mn)", "unit": "kg", "stock_qty": 0.0, "min_stock": 1.0, "price_per_unit": 0.0},
    {"name": "Siarczan manganu (32% Mn)", "unit": "kg", "stock_qty": 0.0, "min_stock": 1.0, "price_per_unit": 0.0},
    {"name": "Siarczan cynku (23% Zn)", "unit": "kg", "stock_qty": 0.0, "min_stock": 1.0, "price_per_unit": 0.0},
    {"name": "Siarczan miedzi (25.5% Cu)", "unit": "kg", "stock_qty": 0.0, "min_stock": 0.5, "price_per_unit": 0.0},
    {"name": "Borax (11,3 % B)", "unit": "kg", "stock_qty": 0.0, "min_stock": 0.5, "price_per_unit": 0.0},
    {"name": "Molibdenian sodu (40% Mo)", "unit": "kg", "stock_qty": 0.0, "min_stock": 0.2, "price_per_unit": 0.0},
    # Niezależny dozownik kwasu
    {"name": "Kwas azotowy (60%)", "unit": "L", "stock_qty": 0.0, "min_stock": 10.0, "price_per_unit": 0.0},
]

DEFAULT_SECTIONS = [
    {"code": "A1", "crop": "Malina", "stage": "Fruit", "linear_meters": 180.0, "drip_multiplier": 9.0},
    {"code": "A2", "crop": "Malina", "stage": "Vegetative", "linear_meters": 160.0, "drip_multiplier": 9.0},
    {"code": "B1", "crop": "Truskawka", "stage": "Fruit", "linear_meters": 140.0, "drip_multiplier": 10.0},
    {"code": "B2", "crop": "Truskawka", "stage": "Flowering", "linear_meters": 120.0, "drip_multiplier": 10.0},
]


# ==================== МОДЕЛИ БД ====================
class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    full_name = Column(String(120), nullable=False)
    email = Column(String(180), unique=True, index=True, nullable=False)
    password_hash = Column(String(256), nullable=False)
    role = Column(String(32), default="user", nullable=False)
    token = Column(String(128), unique=True, index=True, nullable=True)
    reset_code = Column(String(32), nullable=True)
    reset_code_expires = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)


class Section(Base):
    __tablename__ = "sections"
    id = Column(Integer, primary_key=True, index=True)
    code = Column(String(40), unique=True, index=True, nullable=False)
    crop = Column(String(100), nullable=False)
    stage = Column(String(50), default="Fruit")
    linear_meters = Column(Float, nullable=True)
    drip_multiplier = Column(Float, default=9.0)
    plant_type = Column(String(120), nullable=True)
    nursery = Column(String(160), nullable=True)
    plant_passport = Column(String(160), nullable=True)
    canes_per_meter = Column(Float, nullable=True)
    drippers_per_meter = Column(Float, nullable=True)
    last_cane_reduction = Column(String(32), nullable=True)
    akord_price = Column(Float, nullable=True)
    ec_sum_min = Column(Float, default=2.5)
    ec_sum_max = Column(Float, default=5.2)
    wet_ec_min = Column(Float, default=1.5)
    wet_ec_max = Column(Float, default=1.8)
    wet_vwc_min = Column(Float, default=45.0)
    wet_vwc_max = Column(Float, default=60.0)
    drain_min_pct = Column(Float, default=20.0)
    drain_max_pct = Column(Float, default=35.0)
    measurements = relationship("Measurement", back_populates="section", cascade="all, delete-orphan")
    climate_logs = relationship("ClimateLog", back_populates="section", cascade="all, delete-orphan")


class Measurement(Base):
    __tablename__ = "measurements"
    id = Column(Integer, primary_key=True, index=True)
    section_id = Column(Integer, ForeignKey("sections.id"), nullable=False, index=True)
    measure_date = Column(String(20), nullable=False, index=True)
    measured_at = Column(DateTime, default=datetime.utcnow)
    ec_in = Column(Float, nullable=True)
    ph_in = Column(Float, nullable=True)
    ml_in = Column(Float, nullable=True)
    ec_out = Column(Float, nullable=True)
    ph_out = Column(Float, nullable=True)
    ml_out = Column(Float, nullable=True)
    ec_sum = Column(Float, nullable=True)
    drain_pct = Column(Float, nullable=True)
    wet_ec = Column(Float, nullable=True)
    wet_vwc = Column(Float, nullable=True)
    plant_condition = Column(String(120), nullable=True)
    pests_cleanliness = Column(String(120), nullable=True)
    note = Column(Text, nullable=True)
    created_by = Column(String(120), nullable=True)
    section = relationship("Section", back_populates="measurements")
    __table_args__ = (UniqueConstraint("section_id", "measure_date", name="uq_section_measure_date"),)


class Fertilizer(Base):
    __tablename__ = "fertilizers"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String(160), nullable=False)
    location = Column(String(80), default="Blok A", nullable=False, index=True)
    pump_room = Column(String(40), default="Pompownia 1", nullable=False, index=True)
    unit = Column(String(16), default="kg", nullable=False)
    stock_qty = Column(Float, default=0.0, nullable=False)
    min_stock = Column(Float, default=5.0, nullable=False)
    price_per_unit = Column(Float, default=0.0, nullable=False)


class RecipeItem(Base):
    __tablename__ = "recipe_items"
    id = Column(Integer, primary_key=True, index=True)
    stage = Column(String(32), default="Fruit", nullable=False)
    tank = Column(String(8), default="A", nullable=False)
    recipe_name = Column(String(100), default="Receptura demo", nullable=False)
    fertilizer_id = Column(Integer, ForeignKey("fertilizers.id"), nullable=False)
    base_qty = Column(Float, nullable=False)
    unit = Column(String(16), default="kg", nullable=False)
    fertilizer = relationship("Fertilizer")


class TankBatch(Base):
    __tablename__ = "tank_batches"
    id = Column(Integer, primary_key=True, index=True)
    stage = Column(String(32), nullable=False)
    tank = Column(String(8), nullable=False)
    recipe_name = Column(String(100), nullable=False)
    multiplier = Column(Float, default=1.0, nullable=False)
    cost_pln = Column(Float, default=0.0, nullable=False)
    prepared_at = Column(DateTime, default=datetime.utcnow)
    created_by = Column(String(120), nullable=True)


class ClimateLog(Base):
    __tablename__ = "climate_logs"
    id = Column(Integer, primary_key=True, index=True)
    section_id = Column(Integer, ForeignKey("sections.id"), nullable=False, index=True)
    recorded_at = Column(DateTime, nullable=False, index=True)
    temp_c = Column(Float, nullable=True)
    humidity_pct = Column(Float, nullable=True)
    source = Column(String(64), default="efento")
    sensor_serial = Column(String(80), nullable=True)
    sensor_location = Column(String(120), nullable=True)
    section = relationship("Section", back_populates="climate_logs")
    __table_args__ = (UniqueConstraint("section_id", "recorded_at", name="uq_section_recorded_at"),)


class AuditLog(Base):
    __tablename__ = "audit_logs"
    id = Column(Integer, primary_key=True, index=True)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    actor_name = Column(String(120), nullable=False)
    action = Column(String(80), nullable=False)
    target = Column(String(120), nullable=True)
    details = Column(Text, nullable=True)


# ==================== СХЕМЫ PYDANTIC ====================
class LoginRequest(BaseModel):
    email: str
    password: str


class RegisterRequest(BaseModel):
    full_name: str
    email: str
    password: str
    invite_code: Optional[str] = None


class ForgotRequest(BaseModel):
    email: str


class ResetRequest(BaseModel):
    email: str
    code: str
    new_password: str


class MeasurementIn(BaseModel):
    section_id: int
    measured_at: str
    ec_in: Optional[float] = None
    ph_in: Optional[float] = None
    ml_in: Optional[float] = None
    ec_out: Optional[float] = None
    ph_out: Optional[float] = None
    ml_out: Optional[float] = None
    wet_ec: Optional[float] = None
    wet_vwc: Optional[float] = None
    plant_condition: Optional[str] = None
    pests_cleanliness: Optional[str] = None
    note: Optional[str] = None


class Hh2SaveItem(BaseModel):
    section_id: int
    measured_at: Optional[str] = None
    wet_ec: Optional[float] = None
    wet_vwc: Optional[float] = None
    note: Optional[str] = None


class Hh2SavePayload(BaseModel):
    items: List[Hh2SaveItem]


class RecipeItemIn(BaseModel):
    stage: str = "Fruit"
    tank: str = "A"
    recipe_name: str = "Receptura demo"
    fertilizer_id: int
    base_qty: float
    unit: str = "kg"


class PrepareTankIn(BaseModel):
    stage: str = "Fruit"
    tank: str = "A"
    recipe_name: str = "Receptura demo"
    multiplier: float = 1.0
    pump_room: str = "Pompownia 1"


class FertilizerCreateIn(BaseModel):
    name: str
    location: Optional[str] = "Blok A"
    pump_room: str = "Pompownia 1"
    unit: str = "kg"
    stock_qty: float = 0.0
    min_stock: float = 5.0
    price_per_unit: float = 0.0



class FertilizerUpdateIn(BaseModel):
    name: Optional[str] = None
    location: Optional[str] = None
    pump_room: Optional[str] = None
    unit: Optional[str] = None
    stock_qty: Optional[float] = None
    min_stock: Optional[float] = None
    price_per_unit: Optional[float] = None

class RestockIn(BaseModel):
    fertilizer_id: int
    add_qty: float


class PriceIn(BaseModel):
    fertilizer_id: int
    price_per_unit: float


class SectionCreateIn(BaseModel):
    code: str
    crop: str
    stage: str = "Fruit"
    linear_meters: Optional[float] = 100.0
    drip_multiplier: float = 9.0
    plant_type: Optional[str] = None
    nursery: Optional[str] = None
    plant_passport: Optional[str] = None
    canes_per_meter: Optional[float] = None
    drippers_per_meter: Optional[float] = None
    last_cane_reduction: Optional[str] = None
    akord_price: Optional[float] = None
    drain_min_pct: Optional[float] = 20.0
    drain_max_pct: Optional[float] = 35.0


class SectionThresholdsIn(BaseModel):
    crop: Optional[str] = None
    stage: Optional[str] = None
    linear_meters: Optional[float] = None
    drip_multiplier: Optional[float] = None
    plant_type: Optional[str] = None
    nursery: Optional[str] = None
    plant_passport: Optional[str] = None
    canes_per_meter: Optional[float] = None
    drippers_per_meter: Optional[float] = None
    last_cane_reduction: Optional[str] = None
    akord_price: Optional[float] = None
    ec_sum_min: Optional[float] = None
    ec_sum_max: Optional[float] = None
    wet_ec_min: Optional[float] = None
    wet_ec_max: Optional[float] = None
    wet_vwc_min: Optional[float] = None
    wet_vwc_max: Optional[float] = None
    drain_min_pct: Optional[float] = None
    drain_max_pct: Optional[float] = None


class ClearDataIn(BaseModel):
    confirm_word: str


# ==================== ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ====================
def hash_password(pw: str) -> str:
    return bcrypt.hashpw(pw.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")


def verify_password(pw: str, stored: str) -> bool:
    if not stored:
        return False
    if stored.startswith("$2"):
        try:
            return bcrypt.checkpw(pw.encode("utf-8"), stored.encode("utf-8"))
        except ValueError:
            return False
    salt = os.getenv("AUTH_SALT", "demo_salt")
    legacy = hashlib.sha256(f"{salt}:{pw}".encode("utf-8")).hexdigest()
    return secrets.compare_digest(legacy, stored)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def get_current_user(
    authorization: Optional[str] = Header(None),
    x_auth_token: Optional[str] = Header(None),
    token: Optional[str] = None,
    db: Session = Depends(get_db),
) -> User:
    raw_token = None
    if authorization and authorization.lower().startswith("bearer "):
        raw_token = authorization.split(" ", 1)[1].strip()
    elif authorization:
        raw_token = authorization.strip()
    elif x_auth_token:
        raw_token = x_auth_token.strip()
    elif token:
        raw_token = token.strip()
    if not raw_token:
        raise HTTPException(status_code=401, detail="Brak autoryzacji")
    user = db.query(User).filter(User.token == raw_token).first()
    if not user:
        raise HTTPException(status_code=401, detail="Nieprawidłowy token")
    return user



def require_role(user: User, allowed_roles: tuple[str, ...] = ("admin",)) -> User:
    role = (getattr(user, "role", None) or "user").strip().lower()
    if role not in allowed_roles:
        raise HTTPException(
            status_code=403,
            detail=f"Brak uprawnień (wymagana rola: {', '.join(allowed_roles)}, obecna: {role})",
        )
    return user

def log_audit(db: Session, actor: str, action: str, target: Optional[str] = None, details: Optional[str] = None):
    db.add(AuditLog(actor_name=actor, action=action, target=target, details=details))
    db.commit()

def _audit_actor(user: User) -> str:
    name = (getattr(user, "full_name", None) or "").strip()
    email = (getattr(user, "email", None) or "").strip()
    if name and email:
        return f"{name} ({email})"
    return name or email or "user"



def to_stock_units(qty: float, item_unit: str, stock_unit: str) -> float:
    u_in = (item_unit or "kg").lower()
    u_st = (stock_unit or "kg").lower()
    if u_in == u_st:
        return qty
    if u_in == "g" and u_st == "kg":
        return qty / 1000.0
    if u_in == "kg" and u_st == "g":
        return qty * 1000.0
    if u_in == "ml" and u_st == "l":
        return qty / 1000.0
    if u_in == "l" and u_st == "ml":
        return qty * 1000.0
    return qty


def relax_legacy_not_null_columns():
    """Снимает NOT NULL со старых колонок, которых нет в текущей модели SQLAlchemy."""
    expected_cols: Dict[str, set] = {}
    for tbl in Base.metadata.tables.values():
        expected_cols[tbl.name] = {col.name for col in tbl.columns}

    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE fertilizers ADD COLUMN IF NOT EXISTS pump_room VARCHAR(40) NOT NULL DEFAULT 'Pompownia 1'"))
        conn.execute(text("ALTER TABLE fertilizers ADD COLUMN IF NOT EXISTS location VARCHAR(80) NOT NULL DEFAULT 'Blok A'"))
        conn.execute(text("ALTER TABLE fertilizers DROP CONSTRAINT IF EXISTS uq_fertilizer_name_pump_room"))
        rows = conn.execute(
            text("""
                SELECT table_name, column_name
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND is_nullable = 'NO'
                  AND column_default IS NULL
            """)
        ).fetchall()
        for tbl_name, col_name in rows:
            if tbl_name in expected_cols and col_name not in expected_cols[tbl_name]:
                conn.execute(
                    text(f'ALTER TABLE "{tbl_name}" ALTER COLUMN "{col_name}" DROP NOT NULL')
                )


def seed_catalog_and_sections(db: Session):
    for s in DEFAULT_SECTIONS:
        if not db.query(Section).filter(Section.code == s["code"]).first():
            db.add(Section(**s))
    for f in KARIMA_FERTILIZERS:
        if not db.query(Fertilizer).filter(Fertilizer.name == f["name"]).first():
            db.add(Fertilizer(**f))
    db.commit()


def wipe_all_data_and_accounts(db: Session):
    db.query(Measurement).delete()
    db.query(ClimateLog).delete()
    db.query(TankBatch).delete()
    db.query(RecipeItem).delete()
    db.query(AuditLog).delete()
    db.query(Fertilizer).delete()
    db.query(Section).delete()
    db.query(User).delete()
    db.commit()
    seed_catalog_and_sections(db)


def compute_gdd_series(logs: List[ClimateLog], t_min: float = 4.5, t_max: float = 30.0) -> Dict[str, Any]:
    if not logs:
        return {
            "summary": {
                "total_gdd_hours": 0.0,
                "total_gdd_days": 0.0,
                "temp_min_obs": None,
                "temp_max_obs": None,
                "temp_avg_obs": None,
                "humidity_avg_obs": None,
            },
            "daily": [],
        }

    by_day: Dict[str, List[ClimateLog]] = {}
    temps = []
    hums = []
    for l in logs:
        d_str = l.recorded_at.strftime("%Y-%m-%d")
        by_day.setdefault(d_str, []).append(l)
        if l.temp_c is not None:
            temps.append(l.temp_c)
        if l.humidity_pct is not None:
            hums.append(l.humidity_pct)

    daily_rows = []
    cum_days = 0.0
    total_hours = 0.0

    for d_str in sorted(by_day.keys()):
        day_logs = sorted(by_day[d_str], key=lambda x: x.recorded_at)
        day_temps = [x.temp_c for x in day_logs if x.temp_c is not None]
        gdd_h_sum = 0.0
        for idx, item in enumerate(day_logs):
            if item.temp_c is None:
                continue
            dt_hours = 1.0
            if idx + 1 < len(day_logs):
                diff_h = (day_logs[idx + 1].recorded_at - item.recorded_at).total_seconds() / 3600.0
                if 0.05 <= diff_h <= 4.0:
                    dt_hours = diff_h
            eff_t = min(max(item.temp_c, t_min), t_max)
            gdd_h_sum += max(0.0, eff_t - t_min) * dt_hours

        gdd_d = gdd_h_sum / 24.0
        cum_days += gdd_d
        total_hours += gdd_h_sum

        daily_rows.append({
            "date": d_str,
            "count": len(day_logs),
            "t_min_obs": round(min(day_temps), 1) if day_temps else None,
            "t_max_obs": round(max(day_temps), 1) if day_temps else None,
            "avg_temp_c": round(sum(day_temps) / len(day_temps), 1) if day_temps else None,
            "gdd_hours": round(gdd_h_sum, 2),
            "gdd_days": round(gdd_d, 3),
            "cum_gdd_days": round(cum_days, 3),
        })

    return {
        "summary": {
            "total_gdd_hours": round(total_hours, 2),
            "total_gdd_days": round(total_hours / 24.0, 3),
            "temp_min_obs": round(min(temps), 1) if temps else None,
            "temp_max_obs": round(max(temps), 1) if temps else None,
            "temp_avg_obs": round(sum(temps) / len(temps), 1) if temps else None,
            "humidity_avg_obs": round(sum(hums) / len(hums), 1) if hums else None,
        },
        "daily": daily_rows,
    }


def parse_dt_flexible(val: str) -> Optional[datetime]:
    if not val:
        return None
    s = val.strip().strip('"')
    formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M",
        "%d.%m.%Y %H:%M:%S",
        "%d.%m.%Y %H:%M",
        "%d/%m/%Y %H:%M:%S",
        "%d/%m/%Y %H:%M",
        "%Y-%m-%d",
        "%d.%m.%Y",
    ]
    for fmt in formats:
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)
    except Exception:
        return None


def parse_float_safe(val: Any) -> Optional[float]:
    if val is None:
        return None
    s = str(val).strip().replace(",", ".").replace("%", "")
    if not s or s.lower() in ("nan", "null", "none", "-", "—"):
        return None
    try:
        f = float(s)
        return None if math.isnan(f) or math.isinf(f) else f
    except ValueError:
        return None


# ==================== АВТОСИНХРОНИЗАЦИЯ EFENTO CLOUD ====================
DEFAULT_EFENTO_SERIAL_MAP: Dict[str, str] = {
    "282C024104C3": "K14.1",
    "282C024104BC": "K14.2",
    "282C024104BE": "K14.3",
    "282C024104C0": "K14.4",
    "282C024277DF": "K14.5",
    "282C024104D0": "K14.6",
    "282C024277DA": "K14.7",
}
EFENTO_WEBHOOK_SECRET = os.getenv("EFENTO_WEBHOOK_SECRET", "").strip()


def get_efento_serial_map() -> Dict[str, str]:
    raw_map = os.getenv("EFENTO_SERIAL_MAP_JSON", "").strip()
    mapping = {k.upper(): v for k, v in DEFAULT_EFENTO_SERIAL_MAP.items()}
    if raw_map:
        try:
            extra = json.loads(raw_map)
            if isinstance(extra, dict):
                for k, v in extra.items():
                    if k and v:
                        mapping[str(k).strip().upper()] = str(v).strip()
        except Exception:
            pass
    return mapping


def resolve_efento_section(db: Session, serial: Optional[str], location_or_name: Optional[str]) -> Optional[Section]:
    s_map = get_efento_serial_map()
    if serial:
        code = s_map.get(serial.strip().upper())
        if code:
            sec = db.query(Section).filter(Section.code == code).first()
            if sec:
                return sec
    text_blob = f"{serial or ''} {location_or_name or ''}".upper()
    # Ищем коды вида K11.1, K12.05 -> K12.5, K13.6, K14.4, K15.2 A и т.п.
    m = re.search(r"K?\s*(1[1-5])\s*[._-]\s*0*([1-9]\d*)(?:\s*([A-C]))?", text_blob)
    if m:
        grp = m.group(1)
        num = str(int(m.group(2)))
        suffix = f" {m.group(3)}" if m.group(3) else ""
        candidates = [f"K{grp}.{num}{suffix}"]
        if suffix:
            candidates.append(f"K{grp}.{num}{m.group(3)}")
        else:
            candidates.extend([f"K{grp}.{num} A", f"K{grp}.{num}A"])
        for cand in candidates:
            sec = db.query(Section).filter(Section.code == cand).first()
            if sec:
                return sec
    sec_def = db.query(Section).filter(Section.code == EFENTO_DEFAULT_SECTION_CODE).first()
    return sec_def or db.query(Section).order_by(Section.id.asc()).first()


def extract_efento_items(payload: Any) -> List[Dict[str, Any]]:
    if isinstance(payload, list):
        return [x for x in payload if isinstance(x, dict)]
    if not isinstance(payload, dict):
        return []
    for key in ("data", "measurements", "items", "readings", "samples", "sensors", "devices"):
        val = payload.get(key)
        if isinstance(val, list) and val:
            return [x for x in val if isinstance(x, dict)]
    return [payload]


def sanitize_temp_c(val: Optional[float]) -> Optional[float]:
    if val is None:
        return None
    try:
        f = float(val)
    except Exception:
        return None
    if f < -40.0 or f > 80.0:
        return None
    return round(f, 2)


def ingest_efento_records(db: Session, records: List[Dict[str, Any]], source_name: str = "efento_cloud") -> Dict[str, Any]:
    inserted = 0
    updated = 0
    for rec in records:
        if not isinstance(rec, dict):
            continue
        serial_raw = (
            rec.get("deviceSerialNumber")
            or rec.get("serial_number")
            or rec.get("serialNumber")
            or rec.get("serial")
            or rec.get("deviceSerial")
            or rec.get("sensorSerial")
        )
        serial = str(serial_raw).strip() if serial_raw else None
        location_raw = (
            rec.get("measurementPointName")
            or rec.get("location")
            or rec.get("locationName")
            or rec.get("name")
            or rec.get("sensorName")
            or rec.get("deviceName")
        )
        location = str(location_raw).strip() if location_raw else None

        sec = resolve_efento_section(db, serial, location)
        if not sec:
            continue

        # Формат Efento Cloud: measurementsEvents -> [{"channelType": "TEMPERATURE", "events": [{"timestamp": "...", "value": ...}]}]
        me_list = rec.get("measurementsEvents") or rec.get("measurements_events")
        if isinstance(me_list, list) and me_list:
            points_by_ts: Dict[datetime, Dict[str, Optional[float]]] = {}
            for ch_block in me_list:
                if not isinstance(ch_block, dict):
                    continue
                ch_type = str(
                    ch_block.get("channelType")
                    or ch_block.get("channel_type")
                    or ch_block.get("type")
                    or ch_block.get("name")
                    or ""
                ).lower()
                is_temp = ("temp" in ch_type or "°c" in ch_type or "celsius" in ch_type)
                is_hum = ("hum" in ch_type or "rh" in ch_type or "wilg" in ch_type or "%" in ch_type)
                if not is_temp and not is_hum:
                    continue

                ev_list = ch_block.get("events") or ch_block.get("measurements") or ch_block.get("values") or []
                if not isinstance(ev_list, list):
                    continue
                for ev in ev_list:
                    if not isinstance(ev, dict):
                        continue
                    ts_raw = (
                        ev.get("timestamp")
                        or ev.get("measured_at")
                        or ev.get("measurementTimestamp")
                        or ev.get("time")
                        or rec.get("lastMeasurementTimestamp")
                        or rec.get("measurementsReceivedAt")
                    )
                    dt_val = None
                    if isinstance(ts_raw, (int, float)):
                        ts_num = float(ts_raw)
                        if ts_num > 1e12:
                            ts_num /= 1000.0
                        if ts_num > 1e8:
                            dt_val = datetime.utcfromtimestamp(ts_num)
                    elif ts_raw:
                        dt_val = parse_dt_flexible(str(ts_raw))
                    if not dt_val:
                        dt_val = datetime.utcnow().replace(microsecond=0)

                    val_raw = None
                    for k in ("value", "measurementValue", "val", "temperature", "temp", "humidity", "rh"):
                        if ev.get(k) is not None:
                            val_raw = ev.get(k)
                            break
                    val_num = parse_float_safe(val_raw)
                    if val_num is None:
                        continue

                    slot = points_by_ts.setdefault(dt_val, {"temp_c": None, "humidity_pct": None})
                    if is_temp and slot["temp_c"] is None:
                        slot["temp_c"] = sanitize_temp_c(val_num)
                    elif is_hum and slot["humidity_pct"] is None:
                        slot["humidity_pct"] = val_num

            for dt_val, vals in points_by_ts.items():
                if vals["temp_c"] is None and vals["humidity_pct"] is None:
                    continue
                existing = (
                    db.query(ClimateLog)
                    .filter(ClimateLog.section_id == sec.id, ClimateLog.recorded_at == dt_val)
                    .first()
                )
                if existing:
                    if vals["temp_c"] is not None:
                        existing.temp_c = vals["temp_c"]
                    if vals["humidity_pct"] is not None:
                        existing.humidity_pct = vals["humidity_pct"]
                    existing.source = source_name
                    if serial:
                        existing.sensor_serial = serial
                    if location:
                        existing.sensor_location = location
                    updated += 1
                else:
                    db.add(
                        ClimateLog(
                            section_id=sec.id,
                            recorded_at=dt_val,
                            temp_c=vals["temp_c"],
                            humidity_pct=vals["humidity_pct"],
                            source=source_name,
                            sensor_serial=serial,
                            sensor_location=location,
                        )
                    )
                    inserted += 1
            continue

        ts_raw = (
            rec.get("timestamp")
            or rec.get("measured_at")
            or rec.get("measurementTimestamp")
            or rec.get("lastMeasurementTimestamp")
            or rec.get("datetime")
            or rec.get("date")
            or rec.get("time")
        )
        dt_val = None
        if isinstance(ts_raw, (int, float)):
            ts_num = float(ts_raw)
            if ts_num > 1e12:
                ts_num /= 1000.0
            if ts_num > 1e8:
                dt_val = datetime.utcfromtimestamp(ts_num)
        elif ts_raw:
            dt_val = parse_dt_flexible(str(ts_raw))
        if not dt_val:
            dt_val = datetime.utcnow().replace(microsecond=0)

        temp_c = sanitize_temp_c(parse_float_safe(
            rec.get("temperature") if rec.get("temperature") is not None
            else rec.get("temp_c") if rec.get("temp_c") is not None
            else rec.get("temp")
        )
        )
        hum_pct = parse_float_safe(
            rec.get("humidity") if rec.get("humidity") is not None
            else rec.get("humidity_pct") if rec.get("humidity_pct") is not None
            else rec.get("rh")
        )

        nested = rec.get("channels") or rec.get("values") or (rec.get("measurements") if isinstance(rec.get("measurements"), list) else None)
        if isinstance(nested, list):
            for ch in nested:
                if not isinstance(ch, dict):
                    continue
                ch_type = str(ch.get("type") or ch.get("channelType") or ch.get("name") or ch.get("unit") or "").lower()
                ch_val = parse_float_safe(ch.get("value") if ch.get("value") is not None else ch.get("val"))
                ch_ts = ch.get("timestamp") or ch.get("measured_at") or ch.get("time")
                if ch_ts:
                    parsed_ch_ts = parse_dt_flexible(str(ch_ts))
                    if parsed_ch_ts:
                        dt_val = parsed_ch_ts
                if ch_val is not None:
                    if ("temp" in ch_type or "°c" in ch_type or "celsius" in ch_type) and temp_c is None:
                        temp_c = ch_val
                    elif ("hum" in ch_type or "rh" in ch_type or "wilg" in ch_type or "%" in ch_type) and hum_pct is None:
                        hum_pct = ch_val

        if temp_c is None and hum_pct is None:
            continue

        existing = (
            db.query(ClimateLog)
            .filter(ClimateLog.section_id == sec.id, ClimateLog.recorded_at == dt_val)
            .first()
        )
        if existing:
            if temp_c is not None:
                existing.temp_c = temp_c
            if hum_pct is not None:
                existing.humidity_pct = hum_pct
            existing.source = source_name
            if serial:
                existing.sensor_serial = serial
            if location:
                existing.sensor_location = location
            updated += 1
        else:
            db.add(
                ClimateLog(
                    section_id=sec.id,
                    recorded_at=dt_val,
                    temp_c=temp_c,
                    humidity_pct=hum_pct,
                    source=source_name,
                    sensor_serial=serial,
                    sensor_location=location,
                )
            )
            inserted += 1

    db.commit()
    return {"synced": inserted + updated, "inserted": inserted, "updated": updated}



async def sync_efento_cloud_once(db: Session) -> Dict[str, Any]:
    if not EFENTO_API_URL or not EFENTO_API_TOKEN:
        return {"synced": 0, "status": "disabled"}

    headers = {"Authorization": f"Bearer {EFENTO_API_TOKEN}", "Accept": "application/json"}
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.get(EFENTO_API_URL, headers=headers)
        resp.raise_for_status()
        payload = resp.json()

    records = extract_efento_items(payload)
    res = ingest_efento_records(db, records, source_name="efento_cloud")
    if res["inserted"] or res["updated"]:
        log_audit(
            db,
            actor="Efento Cloud Sync",
            action="CLIMATE_SYNC",
            target="K14.1-K14.7",
            details=f"inserted={res['inserted']}, updated={res['updated']}",
        )
    return {**res, "status": "ok"}


async def efento_background_loop():
    while True:
        await asyncio.sleep(max(60, EFENTO_SYNC_INTERVAL_MIN * 60))
        if EFENTO_API_URL and EFENTO_API_TOKEN:
            db = SessionLocal()
            try:
                await sync_efento_cloud_once(db)
            except Exception as exc:
                db.rollback()
                try:
                    log_audit(db, actor="Efento Cloud Sync", action="CLIMATE_SYNC_ERR", target="efento", details=str(exc)[:300])
                except Exception:
                    db.rollback()
            finally:
                db.close()


# ==================== ИНИЦИАЛИЗАЦИЯ ПРИЛОЖЕНИЯ ====================
SMTP_HOST = os.getenv("SMTP_HOST", "").strip()
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMTP_USER", "").strip()
SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "").strip()
SMTP_FROM = os.getenv("SMTP_FROM", SMTP_USER or "noreply@example.com").strip()
SMTP_SSL = os.getenv("SMTP_SSL", "false").strip().lower() in ("1", "true", "yes")

def send_reset_email(to_email: str, code: str) -> None:
    if not SMTP_HOST:
        raise RuntimeError("SMTP_HOST is not configured")
    msg = EmailMessage()
    msg["Subject"] = "Agro Tracker — kod resetu hasła"
    msg["From"] = SMTP_FROM
    msg["To"] = to_email
    msg.set_content(
        f"Twój kod resetu hasła do panelu Agro Tracker: {code}\n\n"
        f"Jeśli nie żądałeś resetu hasła, zignoruj tę wiadomość."
    )
    if SMTP_SSL:
        with smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=15) as srv:
            if SMTP_USER and SMTP_PASSWORD:
                srv.login(SMTP_USER, SMTP_PASSWORD)
            srv.send_message(msg)
    else:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as srv:
            srv.ehlo()
            srv.starttls()
            srv.ehlo()
            if SMTP_USER and SMTP_PASSWORD:
                srv.login(SMTP_USER, SMTP_PASSWORD)
            srv.send_message(msg)


app = FastAPI(title="Agro Tracker API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=[PUBLIC_ORIGIN],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


def ensure_section_passport_columns():
    stmts = [
        "ALTER TABLE sections ADD COLUMN IF NOT EXISTS plant_type VARCHAR(120)",
        "ALTER TABLE sections ADD COLUMN IF NOT EXISTS akord_price DOUBLE PRECISION",
        "ALTER TABLE sections ADD COLUMN IF NOT EXISTS nursery VARCHAR(160)",
        "ALTER TABLE sections ADD COLUMN IF NOT EXISTS plant_passport VARCHAR(160)",
        "ALTER TABLE sections ADD COLUMN IF NOT EXISTS canes_per_meter DOUBLE PRECISION",
        "ALTER TABLE sections ADD COLUMN IF NOT EXISTS drippers_per_meter DOUBLE PRECISION",
        "ALTER TABLE sections ADD COLUMN IF NOT EXISTS last_cane_reduction VARCHAR(32)",
    ]
    try:
        with engine.begin() as conn:
            for sql in stmts:
                conn.execute(text(sql))
    except Exception as exc:
        print("Section column migration note:", exc)



def ensure_demo_portfolio(db: Session):
    """Публичная копия: постоянный демо-вход и примерные цифры, без данных хозяйства."""
    if not DEMO_MODE:
        return
    user = db.query(User).filter(User.email == DEMO_EMAIL).first()
    if user is None:
        user = User(
            full_name=DEMO_NAME,
            email=DEMO_EMAIL,
            password_hash=hash_password(DEMO_PASSWORD),
            role="admin",
            token=secrets.token_hex(32),
        )
        db.add(user)
    else:
        user.full_name = DEMO_NAME
        user.role = "admin"
        user.password_hash = hash_password(DEMO_PASSWORD)
    db.commit()

    for fert in db.query(Fertilizer).all():
        fert.location = "Blok A"
        fert.pump_room = "Pompownia 1"
        if (fert.stock_qty or 0) <= 0:
            fert.stock_qty = 40.0
            fert.price_per_unit = 6.5
    db.commit()

    if db.query(Measurement).count() == 0:
        sections = db.query(Section).order_by(Section.code).all()
        today = datetime.utcnow().date()
        for sec_i, sec in enumerate(sections):
            for days_ago in range(0, 6):
                day = today - timedelta(days=days_ago)
                ml_in = 420.0 + sec_i * 20
                ml_out = 100.0 + days_ago * 6
                ec_in = round(1.55 + sec_i * 0.06, 2)
                ec_out = round(2.2 + days_ago * 0.07, 2)
                db.add(Measurement(
                    section_id=sec.id,
                    measure_date=day.isoformat(),
                    measured_at=datetime(day.year, day.month, day.day, 8, 30),
                    ec_in=ec_in,
                    ph_in=5.8,
                    ml_in=ml_in,
                    ec_out=ec_out,
                    ph_out=6.2,
                    ml_out=ml_out,
                    ec_sum=round(ec_in + ec_out, 2),
                    drain_pct=round(ml_out / ml_in * 100.0, 1),
                    wet_ec=round(1.55 + days_ago * 0.02, 2),
                    wet_vwc=51.0 + sec_i,
                    plant_condition="dobry",
                    pests_cleanliness="czysto",
                    note="Dane pokazowe",
                    created_by=DEMO_NAME,
                ))
        db.commit()

    if db.query(ClimateLog).count() == 0:
        sections = db.query(Section).order_by(Section.code).all()
        now = datetime.utcnow().replace(minute=0, second=0, microsecond=0)
        for sec_i, sec in enumerate(sections):
            for hours_ago in range(0, 72, 3):
                ts = now - timedelta(hours=hours_ago)
                wave = math.sin((ts.hour - 8) / 24.0 * 2.0 * math.pi)
                db.add(ClimateLog(
                    section_id=sec.id,
                    recorded_at=ts,
                    temp_c=round(13.5 + sec_i * 0.4 + 7.0 * wave, 1),
                    humidity_pct=round(68.0 - 16.0 * wave, 1),
                    source="demo",
                    sensor_serial=f"DEMO-00{sec_i + 1}",
                    sensor_location=sec.code,
                ))
        db.commit()


@app.on_event("startup")
async def on_startup():
    Base.metadata.create_all(bind=engine)
    init_akord_tables()
    ensure_section_passport_columns()
    try:
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE sections ADD COLUMN IF NOT EXISTS drain_min_pct DOUBLE PRECISION DEFAULT 20.0"))
            conn.execute(text("ALTER TABLE sections ADD COLUMN IF NOT EXISTS drain_max_pct DOUBLE PRECISION DEFAULT 35.0"))
            conn.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS reset_code_expires TIMESTAMP"))
    except Exception as exc:
        print("Schema migration note:", exc)
    relax_legacy_not_null_columns()
    db = SessionLocal()
    try:
        if RESET_ALL_ON_BOOT:
            wipe_all_data_and_accounts(db)
        else:
            seed_catalog_and_sections(db)
            ensure_demo_portfolio(db)
    finally:
        db.close()
    efento_on = bool(EFENTO_API_URL and EFENTO_API_TOKEN)
    print("Startup ready. Efento background loop:", efento_on)
    if efento_on:
        asyncio.create_task(efento_background_loop())



# ==================== АВТОРИЗАЦИЯ ====================

@app.middleware("http")
async def enforce_admin_restricted_routes(request, call_next):
    path = request.url.path or ""
    if path.startswith("/api/akord") or path == "/api/data/clear":
        auth_hdr = request.headers.get("Authorization") or ""
        token = auth_hdr[7:].strip() if auth_hdr.lower().startswith("bearer ") else auth_hdr.strip()
        if not token:
            from fastapi.responses import JSONResponse
            return JSONResponse(status_code=401, content={"detail": "Brak autoryzacji"})
        db = SessionLocal()
        try:
            u = db.query(User).filter(User.token == token).first()
            role = ((getattr(u, "role", None) or "user").strip().lower()) if u else ""
            if not u or role != "admin":
                from fastapi.responses import JSONResponse
                return JSONResponse(status_code=403, content={"detail": "Brak uprawnień (wymagana rola: admin)"})
        finally:
            db.close()
    return await call_next(request)


@app.post("/api/auth/register")
def register_user(req: RegisterRequest, db: Session = Depends(get_db)):
    email_norm = req.email.strip().lower()
    if db.query(User).filter(User.email == email_norm).first():
        raise HTTPException(status_code=400, detail="Użytkownik z takim e-mailem już istnieje")

    if len(req.password) < 8:
        raise HTTPException(status_code=400, detail="Hasło musi mieć co najmniej 8 znaków")

    invite = (req.invite_code or "").strip()
    if (
        not invite
        or not ADMIN_INVITE_CODE
        or len(invite) != len(ADMIN_INVITE_CODE)
        or not secrets.compare_digest(invite, ADMIN_INVITE_CODE)
    ):
        raise HTTPException(status_code=403, detail="Nieprawidłowy kod zaproszenia")

    users_count = db.query(User).count()
    role = "admin" if users_count == 0 else "user"
    tok = secrets.token_hex(32)

    user = User(
        full_name=req.full_name.strip(),
        email=email_norm,
        password_hash=hash_password(req.password),
        role=role,
        token=tok,
    )
    db.add(user)
    db.commit()
    db.refresh(user)
    log_audit(db, actor=user.full_name, action="REGISTER", target=user.email, details=f"role={user.role}")

    return {
        "token": tok,
        "user": {"id": user.id, "full_name": user.full_name, "email": user.email, "role": user.role},
    }


@app.post("/api/auth/login")
def login_user(req: LoginRequest, db: Session = Depends(get_db)):
    email_norm = req.email.strip().lower()
    user = db.query(User).filter(User.email == email_norm).first()
    if not user or not verify_password(req.password, user.password_hash):
        raise HTTPException(status_code=401, detail="Nieprawidłowy e-mail lub hasło")
    if not user.password_hash.startswith("$2"):
        user.password_hash = hash_password(req.password)
    user.token = secrets.token_hex(32)
    db.commit()
    log_audit(db, actor=user.full_name, action="LOGIN", target=user.email)
    return {
        "token": user.token,
        "user": {"id": user.id, "full_name": user.full_name, "email": user.email, "role": user.role},
    }


@app.get("/api/auth/me")
def get_me(current_user: User = Depends(get_current_user)):
    return {
        "user": {
            "id": current_user.id,
            "full_name": current_user.full_name,
            "email": current_user.email,
            "role": current_user.role,
        }
    }


@app.post("/api/auth/forgot-password")
def forgot_password(req: ForgotRequest, db: Session = Depends(get_db)):
    generic = "Jeśli konto istnieje, kod resetu został wysłany na adres e-mail"
    email_norm = req.email.strip().lower()
    user = db.query(User).filter(User.email == email_norm).first()
    if user:
        code = f"{secrets.randbelow(900000) + 100000}"
        user.reset_code = code
        user.reset_code_expires = datetime.utcnow() + timedelta(minutes=15)
        db.commit()
        try:
            send_reset_email(user.email, code)
        except Exception as exc:
            print("Password reset email failed:", type(exc).__name__)
            raise HTTPException(status_code=500, detail="Nie udało się wysłać kodu resetu. Spróbuj później.")
    return {"status": "ok", "message": generic}


@app.post("/api/auth/reset-password")
def reset_password(req: ResetRequest, db: Session = Depends(get_db)):
    email_norm = req.email.strip().lower()
    user = db.query(User).filter(User.email == email_norm).first()
    code_ok = bool(
        user
        and user.reset_code
        and user.reset_code_expires
        and user.reset_code_expires >= datetime.utcnow()
        and secrets.compare_digest(user.reset_code, req.code.strip())
    )
    if not code_ok:
        raise HTTPException(status_code=400, detail="Nieprawidłowy lub wygasły kod resetu")
    if len(req.new_password) < 8:
        raise HTTPException(status_code=400, detail="Hasło musi mieć co najmniej 8 znaków")
    user.password_hash = hash_password(req.new_password)
    user.reset_code = None
    user.reset_code_expires = None
    user.token = secrets.token_hex(32)
    db.commit()
    return {"status": "ok"}


# ==================== ОБЗОР И СЕКЦИИ ====================
@app.get("/api/overview")
def get_overview(current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    sections = db.query(Section).order_by(Section.id.asc()).all()
    fertilizers = db.query(Fertilizer).all()
    batches_count = db.query(TankBatch).count()

    total_meters = sum((s.linear_meters or 0.0) for s in sections)
    low_stock_count = sum(1 for f in fertilizers if f.stock_qty <= f.min_stock)
    alert_sections_count = 0
    sec_cards = []

    today_date = date.today()
    today_str = today_date.isoformat()

    for s in sections:
        today_m = (
            db.query(Measurement)
            .filter(Measurement.section_id == s.id, Measurement.measure_date == today_str)
            .order_by(Measurement.id.desc())
            .first()
        )
        fallback_m = (
            db.query(Measurement)
            .filter(Measurement.section_id == s.id)
            .order_by(Measurement.measure_date.desc(), Measurement.id.desc())
            .first()
        )
        active_m = today_m or fallback_m

        c_logs = db.query(ClimateLog).filter(ClimateLog.section_id == s.id).all()
        gdd_info = compute_gdd_series(c_logs)
        latest_c = max(c_logs, key=lambda x: (x.recorded_at, x.id)) if c_logs else None

        today_gdd_row = next(
            (d for d in (gdd_info.get("daily") or []) if str(d.get("date")) == today_str),
            None,
        )
        gdd_today_hours = today_gdd_row.get("gdd_hours", 0.0) if today_gdd_row else 0.0
        gdd_today_days = today_gdd_row.get("gdd_days", 0.0) if today_gdd_row else 0.0

        latest_wet_ec_row = (
            db.query(Measurement)
            .filter(Measurement.section_id == s.id, Measurement.wet_ec.isnot(None))
            .order_by(Measurement.measure_date.desc(), Measurement.id.desc())
            .first()
        )
        latest_wet_vwc_row = (
            db.query(Measurement)
            .filter(Measurement.section_id == s.id, Measurement.wet_vwc.isnot(None))
            .order_by(Measurement.measure_date.desc(), Measurement.id.desc())
            .first()
        )

        ec_sum = active_m.ec_sum if active_m else None
        drain_pct = active_m.drain_pct if active_m else None
        wet_ec = active_m.wet_ec if (active_m and active_m.wet_ec is not None) else (latest_wet_ec_row.wet_ec if latest_wet_ec_row else None)
        wet_vwc = active_m.wet_vwc if (active_m and active_m.wet_vwc is not None) else (latest_wet_vwc_row.wet_vwc if latest_wet_vwc_row else None)
        m_date_str = (active_m.measure_date.isoformat() if hasattr(active_m.measure_date, 'isoformat') else str(active_m.measure_date)) if (active_m and active_m.measure_date) else None
        has_today_m = bool(today_m)

        alert_reasons = []
        d_min = s.drain_min_pct if s.drain_min_pct is not None else 20.0
        d_max = s.drain_max_pct if s.drain_max_pct is not None else 35.0
        if ec_sum is not None:
            if ec_sum < s.ec_sum_min:
                alert_reasons.append(f"EC Sum za niskie ({ec_sum} < {s.ec_sum_min})")
            elif ec_sum > s.ec_sum_max:
                alert_reasons.append(f"EC Sum za wysokie ({ec_sum} > {s.ec_sum_max})")
        if drain_pct is not None:
            if drain_pct < d_min:
                alert_reasons.append(f"Przelew za niski ({drain_pct}% < {d_min}%)")
            elif drain_pct > d_max:
                alert_reasons.append(f"Przelew za wysoki ({drain_pct}% > {d_max}%)")
        if wet_ec is not None:
            if wet_ec < s.wet_ec_min:
                alert_reasons.append(f"WET EC za niskie ({wet_ec} < {s.wet_ec_min})")
            elif wet_ec > s.wet_ec_max:
                alert_reasons.append(f"WET EC za wysokie ({wet_ec} > {s.wet_ec_max})")
        if wet_vwc is not None:
            if wet_vwc < s.wet_vwc_min:
                alert_reasons.append(f"WET VWC za niskie ({wet_vwc}% < {s.wet_vwc_min}%)")
            elif wet_vwc > s.wet_vwc_max:
                alert_reasons.append(f"WET VWC za wysokie ({wet_vwc}% > {s.wet_vwc_max}%)")
        has_alert = len(alert_reasons) > 0
        if has_alert:
            alert_sections_count += 1

        sec_cards.append({
            "id": s.id,
            "code": s.code,
            "crop": s.crop,
            "stage": s.stage,
            "linear_meters": s.linear_meters,
            "akord_price": s.akord_price,
            "drip_multiplier": s.drip_multiplier,
            "plant_type": s.plant_type,
            "nursery": s.nursery,
            "plant_passport": s.plant_passport,
            "canes_per_meter": s.canes_per_meter,
            "drippers_per_meter": s.drippers_per_meter,
            "last_cane_reduction": s.last_cane_reduction,
            "ec_sum_min": s.ec_sum_min,
            "ec_sum_max": s.ec_sum_max,
            "wet_ec_min": s.wet_ec_min,
            "wet_ec_max": s.wet_ec_max,
            "wet_vwc_min": s.wet_vwc_min,
            "wet_vwc_max": s.wet_vwc_max,
            "drain_min_pct": s.drain_min_pct if s.drain_min_pct is not None else 20.0,
            "drain_max_pct": s.drain_max_pct if s.drain_max_pct is not None else 35.0,
            "ec_sum": ec_sum,
            "drain_pct": drain_pct,
            "wet_ec": wet_ec,
            "wet_vwc": wet_vwc,
            "temp_c": latest_c.temp_c if latest_c else None,
            "gdd_hours": gdd_info["summary"]["total_gdd_hours"],
            "measure_date": m_date_str,
            "is_today_measurement": has_today_m,
            "temp_recorded_at": latest_c.recorded_at.isoformat() if (latest_c and latest_c.recorded_at) else None,
            "gdd_days": gdd_info["summary"]["total_gdd_days"],
            "gdd_today_hours": gdd_today_hours,
            "gdd_today_days": gdd_today_days,
            "has_alert": has_alert,
            "alert_reasons": alert_reasons,
        })

    return {
        "kpis": {
            "alert_sections_count": alert_sections_count,
            "sections_count": len(sections),
            "total_linear_meters": round(total_meters, 1),
            "low_fertilizers_count": low_stock_count,
            "tank_batches_count": batches_count,
        },
        "sections": sec_cards,
    }


@app.post("/api/sections")
def create_section(req: SectionCreateIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    code = req.code.strip()
    if db.query(Section).filter(Section.code == code).first():
        raise HTTPException(status_code=400, detail="Sekcja już istnieje")
    sec = Section(
        code=code,
        crop=req.crop.strip(),
        stage=req.stage.strip() or "Fruit",
        linear_meters=req.linear_meters,
        drip_multiplier=req.drip_multiplier,
        plant_type=(req.plant_type or "").strip() or None,
        nursery=(req.nursery or "").strip() or None,
        plant_passport=(req.plant_passport or "").strip() or None,
        canes_per_meter=req.canes_per_meter,
        drippers_per_meter=req.drippers_per_meter,
        last_cane_reduction=(req.last_cane_reduction or "").strip() or None,
        drain_min_pct=req.drain_min_pct if req.drain_min_pct is not None else 20.0,
        drain_max_pct=req.drain_max_pct if req.drain_max_pct is not None else 35.0,
    )
    db.add(sec)
    db.commit()
    db.refresh(sec)
    log_audit(db, actor=current_user.full_name, action="CREATE_SECTION", target=sec.code)
    return {"id": sec.id, "code": sec.code}


@app.patch("/api/sections/{section_id}/thresholds")
def update_section_thresholds(
    section_id: int,
    req: SectionThresholdsIn,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    sec = db.query(Section).filter(Section.id == section_id).first()
    if not sec:
        raise HTTPException(status_code=404, detail="Nie znaleziono sekcji")
    for field_name, val in req.model_dump(exclude_none=True).items():
        setattr(sec, field_name, val)
    db.commit()
    log_audit(db, actor=current_user.full_name, action="UPDATE_SECTION", target=sec.code)
    return {"status": "ok"}


@app.delete("/api/sections/{section_id}")
def delete_section(section_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    require_role(current_user, ("admin",))
    sec = db.query(Section).filter(Section.id == section_id).first()
    if not sec:
        raise HTTPException(status_code=404, detail="Nie znaleziono sekcji")
    sec_code = sec.code
    db.query(Measurement).filter(Measurement.section_id == section_id).delete()
    db.query(ClimateLog).filter(ClimateLog.section_id == section_id).delete()
    db.delete(sec)
    db.commit()
    log_audit(db, actor=current_user.full_name, action="DELETE_SECTION", target=sec_code)
    return {"status": "deleted", "code": sec_code}


@app.get("/api/sections/{section_id}/history")
def section_history(section_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    sec = db.query(Section).filter(Section.id == section_id).first()
    if not sec:
        raise HTTPException(status_code=404, detail="Nie znaleziono sekcji")
    m_rows = (
        db.query(Measurement)
        .filter(Measurement.section_id == section_id)
        .order_by(Measurement.measure_date.asc(), Measurement.id.asc())
        .all()
    )
    c_rows = (
        db.query(ClimateLog)
        .filter(ClimateLog.section_id == section_id)
        .order_by(ClimateLog.recorded_at.asc())
        .all()
    )
    gdd_daily = compute_gdd_series(c_rows)["daily"]
    gdd_map = {d["date"]: d["cum_gdd_days"] * 24.0 for d in gdd_daily}

    return {
        "measurements": [
            {
                "label": m.measure_date,
                "ec_sum": m.ec_sum,
                "wet_ec": m.wet_ec,
                "drain_pct": m.drain_pct,
            }
            for m in m_rows
        ],
        "climate": [
            {
                "label": c.recorded_at.strftime("%Y-%m-%d %H:%M"),
                "temp_c": c.temp_c,
                "cum_gdd_h": round(gdd_map.get(c.recorded_at.strftime("%Y-%m-%d"), 0.0), 2),
            }
            for c in c_rows[-120:]
        ],
    }


# ==================== ИЗМЕРЕНИЯ ====================
@app.post("/api/measurements")
def upsert_measurement(req: MeasurementIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    sec = db.query(Section).filter(Section.id == req.section_id).first()
    if not sec:
        raise HTTPException(status_code=404, detail="Nie znaleziono sekcji")

    dt_parsed = parse_dt_flexible(req.measured_at) or datetime.utcnow()
    m_date = dt_parsed.strftime("%Y-%m-%d")
    mult = sec.drip_multiplier if (sec.drip_multiplier and sec.drip_multiplier > 0) else 1.0

    ec_sum = None
    if req.ec_in is not None or req.ec_out is not None:
        ec_sum = round((req.ec_in or 0.0) + (req.ec_out or 0.0), 2)

    drain_pct = None
    if req.ml_in and req.ml_in > 0 and req.ml_out is not None:
        drain_pct = round((req.ml_out / (req.ml_in * mult)) * 100.0, 1)

    existing = (
        db.query(Measurement)
        .filter(Measurement.section_id == req.section_id, Measurement.measure_date == m_date)
        .first()
    )

    if existing:
        existing.measured_at = dt_parsed
        if req.ec_in is not None:
            existing.ec_in = req.ec_in
        if req.ph_in is not None:
            existing.ph_in = req.ph_in
        if req.ml_in is not None:
            existing.ml_in = req.ml_in
        if req.ec_out is not None:
            existing.ec_out = req.ec_out
        if req.ph_out is not None:
            existing.ph_out = req.ph_out
        if req.ml_out is not None:
            existing.ml_out = req.ml_out
        if req.wet_ec is not None:
            existing.wet_ec = req.wet_ec
        if req.wet_vwc is not None:
            existing.wet_vwc = req.wet_vwc
        if req.plant_condition is not None:
            existing.plant_condition = req.plant_condition
        if req.pests_cleanliness is not None:
            existing.pests_cleanliness = req.pests_cleanliness
        if req.note is not None:
            existing.note = req.note
        if existing.ec_in is not None or existing.ec_out is not None:
            existing.ec_sum = round((existing.ec_in or 0.0) + (existing.ec_out or 0.0), 2)
        if existing.ml_in and existing.ml_in > 0 and existing.ml_out is not None:
            existing.drain_pct = round((existing.ml_out / (existing.ml_in * mult)) * 100.0, 1)
        existing.created_by = current_user.full_name
        db.commit()
        db.refresh(existing)
        rec_id = existing.id
    else:
        rec = Measurement(
            section_id=req.section_id,
            measure_date=m_date,
            measured_at=dt_parsed,
            ec_in=req.ec_in,
            ph_in=req.ph_in,
            ml_in=req.ml_in,
            ec_out=req.ec_out,
            ph_out=req.ph_out,
            ml_out=req.ml_out,
            ec_sum=ec_sum,
            drain_pct=drain_pct,
            wet_ec=req.wet_ec,
            wet_vwc=req.wet_vwc,
            plant_condition=req.plant_condition,
            pests_cleanliness=req.pests_cleanliness,
            note=req.note,
            created_by=current_user.full_name,
        )
        db.add(rec)
        db.commit()
        db.refresh(rec)
        rec_id = rec.id

    log_audit(db, actor=current_user.full_name, action="SAVE_MEASUREMENT", target=f"{sec.code} ({m_date})")
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="UPSERT_MEASUREMENT",
        target=sec.code,
        details=f"data={m_date}, ec_in={req.ec_in}, ec_out={req.ec_out}, vwc={req.wet_vwc}, ec_p={req.wet_ec}",
    )
    return {"id": rec_id, "measure_date": m_date}


@app.get("/api/measurements")
def list_measurements(
    limit: int = Query(500, ge=1, le=3000),
    section_id: Optional[int] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    q = db.query(Measurement, Section.code).join(Section, Measurement.section_id == Section.id)
    if section_id:
        q = q.filter(Measurement.section_id == section_id)
    if date_from:
        q = q.filter(Measurement.measure_date >= date_from)
    if date_to:
        q = q.filter(Measurement.measure_date <= date_to)

    rows = q.order_by(Measurement.measure_date.desc(), Measurement.id.desc()).limit(limit).all()
    return [
        {
            "id": m.id,
            "section_id": m.section_id,
            "section_code": code,
            "measure_date": m.measure_date,
            "ec_in": m.ec_in,
            "ph_in": m.ph_in,
            "ml_in": m.ml_in,
            "ec_out": m.ec_out,
            "ph_out": m.ph_out,
            "ml_out": m.ml_out,
            "ec_sum": m.ec_sum,
            "drain_pct": m.drain_pct,
            "wet_ec": m.wet_ec,
            "wet_vwc": m.wet_vwc,
            "plant_condition": m.plant_condition,
            "pests_cleanliness": m.pests_cleanliness,
            "note": m.note,
            "created_by": m.created_by,
        }
        for m, code in rows
    ]


@app.delete("/api/measurements/{measurement_id}")
def delete_measurement(measurement_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    rec = db.query(Measurement).filter(Measurement.id == measurement_id).first()
    if not rec:
        raise HTTPException(status_code=404, detail="Nie znaleziono pomiaru")
    db.delete(rec)
    db.commit()
    log_audit(db, actor=current_user.full_name, action="DELETE_MEASUREMENT", target=str(measurement_id))
    return {"status": "deleted"}


# ==================== DELTA-T HH2 ====================
@app.post("/api/hh2/parse")
async def parse_hh2_file(file: UploadFile = File(...), current_user: User = Depends(get_current_user)):
    raw = await file.read()
    text_data = raw.decode("utf-8-sig", errors="replace")
    raw_lines = [ln for ln in text_data.splitlines() if ln.strip()]
    if not raw_lines:
        raise HTTPException(status_code=400, detail="Pusty plik HH2")

    # Ищем строку заголовка таблицы WET (Time,Sample,Plot,...,VWC,...,ECp,...)
    header_idx = None
    for i, ln in enumerate(raw_lines):
        low = ln.lower()
        if "plot" in low and ("vwc" in low or "ecp" in low or "ec" in low):
            header_idx = i
            break

    if header_idx is None:
        for i, ln in enumerate(raw_lines):
            low = ln.lower()
            if ("ecp" in low or "vwc" in low or "wet_ec" in low) and ("," in low or ";" in low):
                header_idx = i
                break

    if header_idx is None:
        raise HTTPException(status_code=400, detail="Nie znaleziono kolumn WET w pliku HH2")

    header_line = raw_lines[header_idx]
    delim = ";" if header_line.count(";") > header_line.count(",") else ","

    # Пропускаем строку единиц измерения (например: ,,,,% Vol,,mS.cm-1,,degC,,), если она идёт сразу после заголовка
    data_start_idx = header_idx + 1
    if data_start_idx < len(raw_lines):
        unit_tokens = [t.strip().lower() for t in raw_lines[data_start_idx].split(delim) if t.strip()]
        if unit_tokens and all(
            any(u in tok for u in ("vol", "ms", "cm", "degc", "%", "mv", "sq.rt"))
            for tok in unit_tokens
        ):
            data_start_idx += 1

    data_lines = [header_line] + raw_lines[data_start_idx:]
    reader = csv.DictReader(io.StringIO("\n".join(data_lines)), delimiter=delim)

    groups: Dict[str, List[Dict[str, Any]]] = {}
    for idx, row in enumerate(reader, start=1):
        norm = {str(k).strip().lower(): (v.strip() if isinstance(v, str) else v) for k, v in row.items() if k}

        plot_val = str(norm.get("plot") or norm.get("group") or norm.get("series") or "").strip()
        if not plot_val:
            continue

        sample_raw = norm.get("sample") or norm.get("nr") or norm.get("id")
        sample_num = int(parse_float_safe(sample_raw) or idx)

        ec_val = parse_float_safe(norm.get("ecp") or norm.get("wet_ec") or norm.get("ec") or norm.get("salinity"))
        vwc_val = parse_float_safe(norm.get("vwc") or norm.get("wet_vwc") or norm.get("moisture") or norm.get("theta"))

        dt_raw = norm.get("time") or norm.get("date") or norm.get("datetime") or norm.get("timestamp") or ""
        dt_clean = re.sub(r"\s+", " ", str(dt_raw).strip())
        dt_val = parse_dt_flexible(dt_clean)

        groups.setdefault(plot_val, []).append({
            "sample": sample_num,
            "ec": ec_val,
            "vwc": vwc_val,
            "dt": dt_val or datetime.utcnow(),
        })

    if not groups:
        raise HTTPException(status_code=400, detail="Brak wierszy pomiarowych Plot/VWC/ECp w pliku HH2")

    batches = []
    for plot_key, items in groups.items():
        ecs = [x["ec"] for x in items if x["ec"] is not None]
        vwcs = [x["vwc"] for x in items if x["vwc"] is not None]
        first_s = items[0]["sample"]
        last_s = items[-1]["sample"]
        samples_label = f"{first_s}–{last_s}" if first_s != last_s else f"{first_s}"
        batches.append({
            "plot": plot_key,
            "samples": samples_label,
            "count": len(items),
            "measured_at": items[0]["dt"].strftime("%Y-%m-%dT%H:%M:%S"),
            "wet_ec": round(sum(ecs) / len(ecs), 3) if ecs else None,
            "wet_vwc": round(sum(vwcs) / len(vwcs), 2) if vwcs else None,
        })

    return {"batches": batches}


@app.post("/api/hh2/save")
def save_hh2_batches(payload: Hh2SavePayload, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    saved = 0
    seen_in_req = {}
    for item in payload.items:
        sec = db.query(Section).filter(Section.id == item.section_id).first()
        if not sec:
            continue
        dt_parsed = parse_dt_flexible(item.measured_at or "") or datetime.utcnow()
        m_date = dt_parsed.strftime("%Y-%m-%d")
        key = (sec.id, m_date)
        existing = seen_in_req.get(key) or (
            db.query(Measurement)
            .filter(Measurement.section_id == sec.id, Measurement.measure_date == m_date)
            .first()
        )
        if existing:
            if item.wet_ec is not None:
                if key in seen_in_req and existing.wet_ec is not None:
                    existing.wet_ec = round((existing.wet_ec + item.wet_ec) / 2.0, 3)
                else:
                    existing.wet_ec = item.wet_ec
            if item.wet_vwc is not None:
                if key in seen_in_req and existing.wet_vwc is not None:
                    existing.wet_vwc = round((existing.wet_vwc + item.wet_vwc) / 2.0, 2)
                else:
                    existing.wet_vwc = item.wet_vwc
            if item.note:
                existing.note = (existing.note + " | " if existing.note else "") + item.note
            existing.created_by = current_user.full_name
            seen_in_req[key] = existing
        else:
            rec = Measurement(
                section_id=sec.id,
                measure_date=m_date,
                measured_at=dt_parsed,
                wet_ec=item.wet_ec,
                wet_vwc=item.wet_vwc,
                note=item.note,
                created_by=current_user.full_name,
            )
            db.add(rec)
            db.flush()
            seen_in_req[key] = rec
        saved += 1
    db.commit()
    if saved:
        log_audit(db, actor=current_user.full_name, action="HH2_SAVE", details=f"batches={saved}")
    return {"saved_count": saved}


# ==================== РЕЦЕПТУРЫ И БАКИ A / B ====================
@app.delete("/api/recipes")
def delete_recipe(
    stage: str = "Fruit",
    tank: str = "A",
    recipe_name: str = ...,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    name = (recipe_name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="Recipe name is required")
    deleted_count = (
        db.query(RecipeItem)
        .filter(
            RecipeItem.stage == stage,
            RecipeItem.tank == tank,
            RecipeItem.recipe_name == name,
        )
        .delete(synchronize_session=False)
    )
    if deleted_count == 0:
        raise HTTPException(status_code=404, detail="Recipe not found")
    try:
        db.add(
            AuditLog(
                actor=getattr(current_user, "username", None) or getattr(current_user, "email", "user"),
                action="DELETE_RECIPE",
                details=f"{stage} / Tank {tank} / {name} ({deleted_count} items)",
            )
        )
    except Exception:
        pass
    db.commit()
    return {"deleted": True, "deleted_items": deleted_count, "recipe_name": name}


@app.get("/api/recipes/names")
def list_recipe_names(
    stage: str = "Fruit",
    tank: str = "A",
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    rows = (
        db.query(RecipeItem.recipe_name)
        .filter(RecipeItem.stage == stage, RecipeItem.tank == tank)
        .distinct()
        .all()
    )
    names = [r[0] for r in rows if r[0]]
    if "Receptura demo" not in names:
        names.insert(0, "Receptura demo")
    return {"names": names}


@app.get("/api/recipes/items")
def list_recipe_items(
    stage: str = "Fruit",
    tank: str = "A",
    recipe_name: str = "Receptura demo",
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    items = (
        db.query(RecipeItem, Fertilizer.name)
        .join(Fertilizer, RecipeItem.fertilizer_id == Fertilizer.id)
        .filter(
            RecipeItem.stage == stage,
            RecipeItem.tank == tank,
            RecipeItem.recipe_name == recipe_name,
        )
        .order_by(RecipeItem.id.asc())
        .all()
    )
    return [
        {
            "id": r.id,
            "recipe_name": r.recipe_name,
            "stage": r.stage,
            "tank": r.tank,
            "fertilizer_id": r.fertilizer_id,
            "fertilizer_name": fname,
            "base_qty": r.base_qty,
            "unit": r.unit,
        }
        for r, fname in items
    ]


@app.post("/api/recipes/items")
def add_recipe_item(req: RecipeItemIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    fert = db.query(Fertilizer).filter(Fertilizer.id == req.fertilizer_id).first()
    if not fert:
        raise HTTPException(status_code=404, detail="Nie znaleziono nawozu")
    item = RecipeItem(
        stage=req.stage,
        tank=req.tank,
        recipe_name=req.recipe_name.strip() or "Receptura demo",
        fertilizer_id=req.fertilizer_id,
        base_qty=req.base_qty,
        unit=req.unit,
    )
    db.add(item)
    db.commit()
    db.refresh(item)
    log_audit(db, actor=current_user.full_name, action="RECIPE_ADD_ITEM", target=f"{req.stage}/{req.tank} {req.recipe_name}", details=f"{fert.name} {req.base_qty} {req.unit}")
    return {"id": item.id}


@app.delete("/api/recipes/items/{item_id}")
def delete_recipe_item(item_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    item = db.query(RecipeItem).filter(RecipeItem.id == item_id).first()
    if not item:
        raise HTTPException(status_code=404, detail="Nie znaleziono składnika")
    db.delete(item)
    db.commit()
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="DELETE_RECIPE_ITEM",
        target=f"{item.stage}/{item.tank} {item.recipe_name}",
        details=f"składnik id={item.id}, fert_id={item.fertilizer_id}, qty={item.base_qty} {item.unit}",
    )
    return {"status": "deleted"}


def resolve_fert_for_pump(
    db: Session,
    base_fert: Fertilizer,
    pump_room: Optional[str],
    location: Optional[str] = None,
) -> Optional[Fertilizer]:
    pr = (pump_room or "").strip() or (base_fert.pump_room or "Pompownia 1")
    loc = (location or "").strip() or (base_fert.location or "")
    if loc and (base_fert.location or "") == loc and (base_fert.pump_room or "Pompownia 1") == pr:
        return base_fert
    if not location and (base_fert.pump_room or "Pompownia 1") == pr:
        return base_fert

    q = db.query(Fertilizer).filter(Fertilizer.pump_room == pr)
    if loc:
        q_loc = q.filter(Fertilizer.location == loc)
        exact_loc = q_loc.filter(Fertilizer.name == base_fert.name).first()
        if exact_loc:
            return exact_loc
        target_norm = " ".join((base_fert.name or "").strip().lower().split())
        loc_candidates = q_loc.all()
        for c in loc_candidates:
            if " ".join((c.name or "").strip().lower().split()) == target_norm:
                return c
        base_prefix = target_norm.split("(", 1)[0].strip()
        if base_prefix:
            for c in loc_candidates:
                c_prefix = " ".join((c.name or "").strip().lower().split()).split("(", 1)[0].strip()
                if c_prefix == base_prefix:
                    return c
        return None

    exact = q.filter(Fertilizer.name == base_fert.name).first()
    if exact:
        return exact
    target_norm = " ".join((base_fert.name or "").strip().lower().split())
    candidates = q.all()
    for c in candidates:
        if " ".join((c.name or "").strip().lower().split()) == target_norm:
            return c
    base_prefix = target_norm.split("(", 1)[0].strip()
    if base_prefix:
        for c in candidates:
            c_prefix = " ".join((c.name or "").strip().lower().split()).split("(", 1)[0].strip()
            if c_prefix == base_prefix:
                return c
    return None


@app.get("/api/recipes/preview")
def preview_recipe(
    stage: str = "Fruit",
    tank: str = "A",
    recipe_name: str = "Receptura demo",
    multiplier: float = 1.0,
    pump_room: Optional[str] = None,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    rows = (
        db.query(RecipeItem, Fertilizer)
        .join(Fertilizer, RecipeItem.fertilizer_id == Fertilizer.id)
        .filter(
            RecipeItem.stage == stage,
            RecipeItem.tank == tank,
            RecipeItem.recipe_name == recipe_name,
        )
        .order_by(RecipeItem.id.asc())
        .all()
    )
    preview_items = []
    total_cost = 0.0
    for r, base_f in rows:
        f = resolve_fert_for_pump(db, base_f, pump_room)
        scaled_qty = r.base_qty * multiplier
        if not f:
            preview_items.append({
                "fertilizer_name": f"{base_f.name} (brak w {pump_room})",
                "recipe_qty": round(scaled_qty, 3),
                "recipe_unit": r.unit,
                "current_stock": 0.0,
                "stock_unit": base_f.unit,
                "enough": False,
                "cost_pln": 0.0,
            })
            continue
        in_stock_units = to_stock_units(scaled_qty, r.unit, f.unit)
        cost = round(in_stock_units * (f.price_per_unit or 0.0), 2)
        total_cost += cost
        preview_items.append({
            "fertilizer_name": f.name,
            "recipe_qty": round(scaled_qty, 3),
            "recipe_unit": r.unit,
            "current_stock": round(f.stock_qty, 3),
            "stock_unit": f.unit,
            "enough": f.stock_qty >= in_stock_units,
            "cost_pln": cost,
        })
    return {"items": preview_items, "total_cost_pln": round(total_cost, 2)}


@app.post("/api/recipes/prepare")
def prepare_tank_batch(req: PrepareTankIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    pr = req.pump_room.strip() if req.pump_room and req.pump_room.strip() in ("Pompownia 1", "Pompownia 2", "Pompownia 3", "Pompownia 4", "Pompownia 5") else "Pompownia 1"
    rows = (
        db.query(RecipeItem, Fertilizer)
        .join(Fertilizer, RecipeItem.fertilizer_id == Fertilizer.id)
        .filter(
            RecipeItem.stage == req.stage,
            RecipeItem.tank == req.tank,
            RecipeItem.recipe_name == req.recipe_name,
        )
        .all()
    )
    if not rows:
        raise HTTPException(status_code=400, detail="Receptura jest pusta")

    resolved_rows = []
    for r, base_f in rows:
        target_f = resolve_fert_for_pump(db, base_f, pr, getattr(req, 'location', None))
        if not target_f:
            raise HTTPException(
                status_code=400,
                detail=f"Brak pozycji w magazynie ({pr}): {base_f.name}",
            )
        needed = to_stock_units(r.base_qty * req.multiplier, r.unit, target_f.unit)
        if target_f.stock_qty < needed:
            raise HTTPException(
                status_code=400,
                detail=f"Za mało w magazynie ({pr}): {target_f.name} (wymagane {round(needed, 3)} {target_f.unit}, stan {round(target_f.stock_qty, 3)} {target_f.unit})",
            )
        resolved_rows.append((r, target_f, needed))

    total_cost = 0.0
    for r, target_f, needed in resolved_rows:
        target_f.stock_qty = round(target_f.stock_qty - needed, 4)
        total_cost += needed * (target_f.price_per_unit or 0.0)

    batch = TankBatch(
        stage=req.stage,
        tank=req.tank,
        recipe_name=f"{req.recipe_name} [{pr}]",
        multiplier=req.multiplier,
        cost_pln=round(total_cost, 2),
        created_by=current_user.full_name,
    )
    db.add(batch)
    db.commit()
    log_audit(
        db,
        actor=current_user.full_name,
        action="PREPARE_TANK",
        target=f"{req.stage}/{req.tank} ({req.recipe_name}) [{pr}]",
        details=f"mult=x{req.multiplier}, cost={round(total_cost, 2)} PLN",
    )
    return {"status": "ok", "cost_pln": round(total_cost, 2)}


@app.delete("/api/recipes/history/{batch_id}")
def delete_tank_batch(batch_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    require_role(current_user, ("admin",))
    batch = db.query(TankBatch).filter(TankBatch.id == batch_id).first()
    if not batch:
        raise HTTPException(status_code=404, detail="Nie znaleziono wpisu w historii")

    raw_name = (batch.recipe_name or "").strip()
    pr = "Pompownia 1"
    base_name = raw_name
    for pr_opt in ("Pompownia 1", "Pompownia 2", "Pompownia 3", "Pompownia 4", "Pompownia 5"):
        suffix = f" [{pr_opt}]"
        if raw_name.endswith(suffix):
            pr = pr_opt
            base_name = raw_name[: -len(suffix)].strip()
            break

    rows = (
        db.query(RecipeItem, Fertilizer)
        .join(Fertilizer, RecipeItem.fertilizer_id == Fertilizer.id)
        .filter(
            RecipeItem.stage == batch.stage,
            RecipeItem.tank == batch.tank,
            RecipeItem.recipe_name == base_name,
        )
        .all()
    )

    restored = []
    for r, base_f in rows:
        target_f = resolve_fert_for_pump(db, base_f, pr, getattr(batch, 'location', None))
        if target_f:
            add_back = to_stock_units(r.base_qty * batch.multiplier, r.unit, target_f.unit)
            target_f.stock_qty = round(target_f.stock_qty + add_back, 4)
            restored.append(f"{target_f.name} +{round(add_back, 3)} {target_f.unit}")

    log_audit(
        db,
        actor=current_user.full_name,
        action="REVERT_TANK_BATCH",
        target=f"{batch.stage}/{batch.tank} ({batch.recipe_name})",
        details=f"id={batch.id}, mult=x{batch.multiplier}, restored={', '.join(restored) if restored else 'brak'}",
    )
    db.delete(batch)
    db.commit()
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="DELETE_TANK_BATCH",
        target=raw_name or f"batch_id={batch_id}",
        details=f"usunięto partię id={batch_id} [{pr}]",
    )
    return {"status": "reverted", "id": batch_id, "restored": restored}


@app.get("/api/recipes/history")
def list_tank_history(current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    batches = db.query(TankBatch).order_by(TankBatch.prepared_at.desc(), TankBatch.id.desc()).limit(100).all()
    return [
        {
            "id": b.id,
            "stage": b.stage,
            "tank": b.tank,
            "recipe_name": b.recipe_name,
            "multiplier": b.multiplier,
            "cost_pln": b.cost_pln,
            "prepared_at": b.prepared_at.isoformat() if b.prepared_at else "",
            "created_by": b.created_by,
        }
        for b in batches
    ]


# ==================== СКЛАД И ЗАТРАТЫ ====================
@app.get("/api/fertilizers")
def list_fertilizers(
    pump_room: Optional[str] = None,
    location: Optional[str] = None,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    q = db.query(Fertilizer)
    if pump_room:
        q = q.filter(Fertilizer.pump_room == pump_room)
    if location:
        q = q.filter(Fertilizer.location == location)
    items = q.order_by(Fertilizer.id.asc()).all()
    return [
        {
            "id": f.id,
            "name": f.name,
            "location": f.location or "Blok A",
            "pump_room": f.pump_room or "Pompownia 1",
            "unit": f.unit,
            "stock_qty": f.stock_qty,
            "min_stock": f.min_stock,
            "price_per_unit": f.price_per_unit,
        }
        for f in items
    ]


@app.post("/api/fertilizers")
def create_fertilizer(req: FertilizerCreateIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    name = req.name.strip()
    loc = (getattr(req, "location", None) or "Blok A").strip() or "Blok A"
    pr = req.pump_room.strip() if req.pump_room and req.pump_room.strip() in ("Pompownia 1", "Pompownia 2", "Pompownia 3", "Pompownia 4", "Pompownia 5") else "Pompownia 1"
    if db.query(Fertilizer).filter(Fertilizer.name == name, Fertilizer.location == loc, Fertilizer.pump_room == pr).first():
        raise HTTPException(status_code=400, detail="Nawóz o tej nazwie już istnieje")
    f = Fertilizer(
        name=name,
        location=loc,
        pump_room=pr,
        unit=req.unit,
        stock_qty=req.stock_qty,
        min_stock=req.min_stock,
        price_per_unit=req.price_per_unit,
    )
    db.add(f)
    db.commit()
    db.refresh(f)
    log_audit(db, actor=current_user.full_name, action="CREATE_FERTILIZER", target=f.name)
    return {"id": f.id}



@app.patch("/api/fertilizers/{fertilizer_id}")
def update_fertilizer(
    fertilizer_id: int,
    req: FertilizerUpdateIn,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    f = db.query(Fertilizer).filter(Fertilizer.id == fertilizer_id).first()
    if not f:
        raise HTTPException(status_code=404, detail="Nie znaleziono nawozu")
    target_loc = (getattr(req, "location", None) or f.location or "Blok A").strip() or "Blok A"
    if req.name is not None and req.name.strip():
        new_name = req.name.strip()
        target_room = req.pump_room.strip() if (req.pump_room and req.pump_room.strip() in ("Pompownia 1", "Pompownia 2", "Pompownia 3", "Pompownia 4", "Pompownia 5")) else (f.pump_room or "Pompownia 1")
        dup = db.query(Fertilizer).filter(
            Fertilizer.name == new_name,
            Fertilizer.location == target_loc,
            Fertilizer.pump_room == target_room,
            Fertilizer.id != fertilizer_id,
        ).first()
        if dup:
            raise HTTPException(status_code=400, detail="Nawóz o tej nazwie już istnieje")
        f.name = new_name
    if getattr(req, "location", None) and req.location.strip():
        f.location = req.location.strip()
    if req.pump_room is not None and req.pump_room.strip() in ("Pompownia 1", "Pompownia 2", "Pompownia 3", "Pompownia 4", "Pompownia 5"):
        f.pump_room = req.pump_room.strip()
    if req.unit is not None and req.unit.strip():
        f.unit = req.unit.strip()
    if req.stock_qty is not None:
        f.stock_qty = round(req.stock_qty, 4)
    if req.min_stock is not None:
        f.min_stock = round(req.min_stock, 4)
    if req.price_per_unit is not None:
        f.price_per_unit = round(req.price_per_unit, 4)
    db.commit()
    log_audit(db, actor=current_user.full_name, action="UPDATE_FERTILIZER", target=f.name, details=f"pump={f.pump_room}, stock={f.stock_qty}")
    return {"status": "ok", "id": f.id}

@app.post("/api/fertilizers/restock")
def restock_fertilizer(req: RestockIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    f = db.query(Fertilizer).filter(Fertilizer.id == req.fertilizer_id).first()
    if not f:
        raise HTTPException(status_code=404, detail="Nie znaleziono nawozu")
    f.stock_qty = round(f.stock_qty + req.add_qty, 4)
    db.commit()
    log_audit(db, actor=current_user.full_name, action="RESTOCK", target=f.name, details=f"+{req.add_qty} {f.unit}")
    return {"stock_qty": f.stock_qty}


@app.post("/api/fertilizers/price")
def update_fertilizer_price(req: PriceIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    f = db.query(Fertilizer).filter(Fertilizer.id == req.fertilizer_id).first()
    if not f:
        raise HTTPException(status_code=404, detail="Nie znaleziono nawozu")
    f.price_per_unit = req.price_per_unit
    db.commit()
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="UPDATE_FERTILIZER_PRICE",
        target=f.name,
        details=f"nowa cena={req.price_per_unit} / {f.unit}",
    )
    return {"price_per_unit": f.price_per_unit}


@app.delete("/api/fertilizers/{fertilizer_id}")
def delete_fertilizer(
    fertilizer_id: int,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    f = db.query(Fertilizer).filter(Fertilizer.id == fertilizer_id).first()
    if not f:
        raise HTTPException(status_code=404, detail="Nie znaleziono nawozu")
    db.query(RecipeItem).filter(RecipeItem.fertilizer_id == fertilizer_id).delete(synchronize_session=False)
    name = f.name
    pump = f.pump_room
    loc = f.location
    db.delete(f)
    db.commit()
    log_audit(
        db,
        actor=current_user.full_name,
        action="DELETE_FERTILIZER",
        target=name,
        details=f"location={loc}, pump={pump}, id={fertilizer_id}",
    )
    return {"status": "deleted", "id": fertilizer_id}


@app.get("/api/fertilizers/usage-summary")
def fertilizer_usage_summary(
    pump_room: Optional[str] = None,
    location: Optional[str] = None,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    fq = db.query(Fertilizer)
    if pump_room:
        fq = fq.filter(Fertilizer.pump_room == pump_room)
    if location:
        fq = fq.filter(Fertilizer.location == location)
    ferts = fq.order_by(Fertilizer.id.asc()).all()
    all_ferts = db.query(Fertilizer).all()
    fert_by_id = {x.id: x for x in all_ferts}
    batches = db.query(TankBatch).all()
    recipe_rows = db.query(RecipeItem).all()

    def _strip_pump_suffix(name_str: str) -> str:
        s = (name_str or "").strip()
        if " [" in s and s.endswith("]"):
            s = s.rsplit(" [", 1)[0].strip()
        return s

    def _extract_batch_pump(name_str: str) -> Optional[str]:
        s = (name_str or "").strip()
        for pr_opt in ("Pompownia 1", "Pompownia 2", "Pompownia 3", "Pompownia 4", "Pompownia 5"):
            if s.endswith(f"[{pr_opt}]"):
                return pr_opt
        return None

    used_map: Dict[int, float] = {f.id: 0.0 for f in ferts}
    target_ferts_by_id = {f.id: f for f in ferts}

    for b in batches:
        b_loc = getattr(b, "location", None)
        if location and b_loc and b_loc.strip() != location.strip():
            continue
        b_pump = _extract_batch_pump(b.recipe_name)
        if pump_room and b_pump and b_pump != pump_room.strip():
            continue
        effective_pump = b_pump or (pump_room.strip() if pump_room else None)
        b_base_name = _strip_pump_suffix(b.recipe_name)
        matching_items = [
            r for r in recipe_rows
            if r.stage == b.stage
            and r.tank == b.tank
            and (_strip_pump_suffix(r.recipe_name) == b_base_name or r.recipe_name == b.recipe_name)
        ]
        for r in matching_items:
            base_f = fert_by_id.get(r.fertilizer_id)
            if not base_f:
                continue
            resolved_f = resolve_fert_for_pump(db, base_f, effective_pump, location) if (effective_pump or location) else base_f
            if resolved_f and resolved_f.id in target_ferts_by_id:
                f_obj = target_ferts_by_id[resolved_f.id]
                used_map[f_obj.id] += to_stock_units(r.base_qty * b.multiplier, r.unit, f_obj.unit)

    total_stock_pln = 0.0
    total_used_pln = 0.0
    out_items = []
    for f in ferts:
        stock_val = round(f.stock_qty * (f.price_per_unit or 0.0), 2)
        used_qty = round(used_map.get(f.id, 0.0), 3)
        used_val = round(used_qty * (f.price_per_unit or 0.0), 2)
        total_stock_pln += stock_val
        total_used_pln += used_val
        out_items.append({
            "id": f.id,
            "name": f.name,
            "location": f.location or "Blok A",
            "pump_room": f.pump_room or "Pompownia 1",
            "unit": f.unit,
            "stock_qty": round(f.stock_qty, 3),
            "min_stock": f.min_stock,
            "total_used_qty": used_qty,
            "used_cost_pln": used_val,
            "price_per_unit": f.price_per_unit,
            "stock_cost_pln": stock_val,
        })

    return {
        "total_stock_pln": round(total_stock_pln, 2),
        "total_used_pln": round(total_used_pln, 2),
        "items": out_items,
    }


# ==================== КЛИМАТ EFENTO, GDD И АВТОСИНХРОНИЗАЦИЯ ====================
@app.post("/api/climate/upload")
async def upload_climate_csv(
    section_id: int,
    file: UploadFile = File(...),
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    sec = db.query(Section).filter(Section.id == section_id).first()
    if not sec:
        raise HTTPException(status_code=404, detail="Nie znaleziono sekcji")

    raw = await file.read()
    text_data = raw.decode("utf-8-sig", errors="replace")
    lines = text_data.splitlines()
    if not lines:
        raise HTTPException(status_code=400, detail="Pusty plik CSV")

    detected_location = None
    detected_serial = None
    header_idx = 0
    for idx, ln in enumerate(lines[:15]):
        if "location" in ln.lower() or "lokalizacja" in ln.lower():
            parts = re.split(r"[;,\t]", ln)
            if len(parts) > 1:
                detected_location = parts[1].strip().strip('"')
        if "serial" in ln.lower() or "numer" in ln.lower():
            parts = re.split(r"[;,\t]", ln)
            if len(parts) > 1:
                detected_serial = parts[1].strip().strip('"')
        low = ln.lower()
        if ("time" in low or "date" in low or "czas" in low or "data" in low) and (
            "temp" in low or "hum" in low or "wilg" in low or ";" in low or "," in low
        ):
            header_idx = idx
            break

    data_block = "\n".join(lines[header_idx:])
    delim = ";" if data_block.splitlines()[0].count(";") >= data_block.splitlines()[0].count(",") else ","
    reader = csv.DictReader(io.StringIO(data_block), delimiter=delim)

    inserted = 0
    updated = 0
    for row in reader:
        norm = {str(k).strip().lower(): v for k, v in row.items() if k}
        dt_raw = None
        for k, v in norm.items():
            if any(w in k for w in ("time", "date", "timestamp", "czas", "data")):
                dt_raw = v
                break
        dt_parsed = parse_dt_flexible(str(dt_raw)) if dt_raw else None
        if not dt_parsed:
            continue

        temp_val = None
        hum_val = None
        for k, v in norm.items():
            if any(w in k for w in ("temp", "°c")) and temp_val is None:
                temp_val = parse_float_safe(v)
            if any(w in k for w in ("hum", "rh", "wilg", "%")) and hum_val is None:
                hum_val = parse_float_safe(v)

        existing = (
            db.query(ClimateLog)
            .filter(ClimateLog.section_id == sec.id, ClimateLog.recorded_at == dt_parsed)
            .first()
        )
        if existing:
            if temp_val is not None:
                existing.temp_c = temp_val
            if hum_val is not None:
                existing.humidity_pct = hum_val
            existing.source = "efento_csv"
            if detected_serial:
                existing.sensor_serial = detected_serial
            if detected_location:
                existing.sensor_location = detected_location
            updated += 1
        else:
            db.add(
                ClimateLog(
                    section_id=sec.id,
                    recorded_at=dt_parsed,
                    temp_c=temp_val,
                    humidity_pct=hum_val,
                    source="efento_csv",
                    sensor_serial=detected_serial,
                    sensor_location=detected_location,
                )
            )
            inserted += 1

    db.commit()
    log_audit(
        db,
        actor=current_user.full_name,
        action="CLIMATE_UPLOAD",
        target=sec.code,
        details=f"inserted={inserted}, updated={updated}",
    )
    return {
        "inserted": inserted,
        "updated": updated,
        "detected_location": detected_location,
        "detected_serial": detected_serial,
    }


@app.post("/api/climate/sync-efento")
async def trigger_efento_sync(current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    try:
        return await sync_efento_cloud_once(db)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Błąd synchronizacji Efento Cloud: {exc}")



@app.post("/api/climate/webhook/efento")
async def receive_efento_webhook(
    request: Request,
    secret: Optional[str] = None,
    x_efento_secret: Optional[str] = Header(None),
    authorization: Optional[str] = Header(None),
    db: Session = Depends(get_db),
):
    if EFENTO_WEBHOOK_SECRET:
        bearer = authorization.split(" ", 1)[1].strip() if (authorization and authorization.lower().startswith("bearer ")) else (authorization or "").strip()
        provided = (secret or x_efento_secret or bearer).strip()
        if not secrets.compare_digest(provided, EFENTO_WEBHOOK_SECRET):
            raise HTTPException(status_code=401, detail="Invalid webhook secret")

    raw_bytes = await request.body()
    raw_text = raw_bytes.decode("utf-8", errors="replace").strip()
    parsed_payload: Any = None

    if raw_text:
        try:
            parsed_payload = json.loads(raw_text)
        except Exception:
            qs = parse_qs(raw_text, keep_blank_values=False)
            if qs:
                flat = {k: (v[0] if len(v) == 1 else v) for k, v in qs.items()}
                if isinstance(flat.get("payload"), str):
                    try:
                        parsed_payload = json.loads(flat["payload"])
                    except Exception:
                        parsed_payload = flat
                else:
                    parsed_payload = flat
            else:
                parsed_payload = {"raw_text": raw_text}
    else:
        parsed_payload = {}

    records = extract_efento_items(parsed_payload)
    res = ingest_efento_records(db, records, source_name="efento_webhook")
    log_audit(
        db,
        actor="Efento Webhook",
        action="CLIMATE_WEBHOOK_RAW",
        target="K14.1-K14.7",
        details=f"ins={res['inserted']}, upd={res['updated']} | body={raw_text[:450]}",
    )
    return {**res, "parsed_records": len(records), "status": "ok"}

@app.get("/api/climate/gdd")
def get_climate_gdd(
    section_id: int,
    t_min: float = 4.5,
    t_max: float = 30.0,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    logs = (
        db.query(ClimateLog)
        .filter(ClimateLog.section_id == section_id)
        .order_by(ClimateLog.recorded_at.asc())
        .all()
    )
    return compute_gdd_series(logs, t_min=t_min, t_max=t_max)


# ==================== ПОГОДА И РАДИАЦИЯ ====================
@app.get("/api/weather/forecast")
async def get_weather_forecast(
    section_id: Optional[int] = None,
    days: int = 7,
    lat: Optional[float] = None,
    lon: Optional[float] = None,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    if section_id is not None:
        sec = db.query(Section).filter(Section.id == section_id).first()
        if not sec:
            raise HTTPException(status_code=404, detail="Nie znaleziono sekcji")

    eff_lat = lat if lat is not None else LATITUDE
    eff_lon = lon if lon is not None else LONGITUDE

    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={eff_lat}&longitude={eff_lon}"
        f"&daily=shortwave_radiation_sum,temperature_2m_max,temperature_2m_min,precipitation_sum"
        f"&timezone=Europe/Warsaw&forecast_days={max(1, min(days, 14))}"
    )
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.get(url)
        r.raise_for_status()
        payload = r.json()

    daily = payload.get("daily") or {}
    dates = daily.get("time") or []
    rads_mj = daily.get("shortwave_radiation_sum") or []
    t_maxs = daily.get("temperature_2m_max") or []
    t_mins = daily.get("temperature_2m_min") or []
    precips = daily.get("precipitation_sum") or []

    out_days = []
    for i, d_str in enumerate(dates):
        mj = rads_mj[i] if i < len(rads_mj) and rads_mj[i] is not None else 0.0
        rad_j_cm2 = round(float(mj) * 100.0, 1)
        level = "Niskie" if rad_j_cm2 < 1200 else ("Umiarkowane" if rad_j_cm2 < 2200 else "Wysokie")
        out_days.append({
            "date": d_str,
            "radiation_j_cm2": rad_j_cm2,
            "t_min": t_mins[i] if i < len(t_mins) else None,
            "t_max": t_maxs[i] if i < len(t_maxs) else None,
            "precip_mm": precips[i] if i < len(precips) else 0.0,
            "irrigation_level": level,
        })

    today_item = out_days[0] if out_days else {"date": date.today().isoformat(), "radiation_j_cm2": None}
    return {
        "summary": {
            "today_date": today_item["date"],
            "today_radiation_j_cm2": today_item["radiation_j_cm2"],
        },
        "days": out_days,
    }


# ==================== ЖУРНАЛ И ОЧИСТКА ====================
@app.get("/api/audit")
def list_audit(limit: int = 80, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    require_role(current_user, ("admin",))
    rows = db.query(AuditLog).order_by(AuditLog.created_at.desc(), AuditLog.id.desc()).limit(limit).all()
    return [
        {
            "id": r.id,
            "created_at": r.created_at.isoformat() if r.created_at else "",
            "actor_name": r.actor_name,
            "action": r.action,
            "target": r.target,
            "details": r.details,
        }
        for r in rows
    ]


@app.post("/api/data/clear")
def clear_test_data(req: ClearDataIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    raise HTTPException(status_code=403, detail="Czyszczenie danych jest wyłączone")



PHOTO_STORAGE_DIR = "/app/data/photos"


@app.post("/api/photos/upload")
async def upload_field_photo(
    file: UploadFile = File(...),
    section_id: Optional[int] = Query(default=None),
    category: str = Query(default="field"),
    note: str = Query(default=""),
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    import os, uuid
    from fastapi.responses import JSONResponse

    os.makedirs(PHOTO_STORAGE_DIR, exist_ok=True)
    orig_name = os.path.basename(file.filename or "photo.jpg")
    ext = os.path.splitext(orig_name)[1].lower()
    if ext not in {".jpg", ".jpeg", ".png", ".webp"}:
        ext = ".jpg"

    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="Pusty plik zdjęcia")
    if len(content) > 15 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="Zdjęcie jest zbyt duże (max 15 MB)")

    stored_name = f"{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}{ext}"
    stored_path = os.path.join(PHOTO_STORAGE_DIR, stored_name)
    with open(stored_path, "wb") as f:
        f.write(content)

    sec_code = None
    if section_id is not None:
        sec = db.query(Section).filter(Section.id == section_id).first()
        if sec:
            sec_code = sec.code or sec.name

    actor = getattr(current_user, "full_name", None) or getattr(current_user, "email", "user")
    log_audit(
        db,
        actor=actor,
        action="PHOTO_UPLOAD",
        target=sec_code or category,
        details=f"file={stored_name}, size={len(content)}, note={note}".strip(),
    )

    return {
        "ok": True,
        "filename": stored_name,
        "url": f"/api/photos/{stored_name}",
        "section_id": section_id,
        "section_code": sec_code,
        "category": category,
        "size_bytes": len(content),
    }


@app.get("/api/photos/{filename}")
def get_field_photo(filename: str, current_user: User = Depends(get_current_user)):
    import os
    from fastapi.responses import FileResponse

    safe_name = os.path.basename(filename)
    if safe_name != filename or ".." in safe_name:
        raise HTTPException(status_code=400, detail="Nieprawidłowa nazwa pliku")
    full_path = os.path.join(PHOTO_STORAGE_DIR, safe_name)
    if not os.path.isfile(full_path):
        raise HTTPException(status_code=404, detail="Nie znaleziono zdjęcia")
    return FileResponse(full_path)


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.get("/", response_class=HTMLResponse)
def serve_frontend():
    front_path = "/app/frontend/index.html"
    if not os.path.exists(front_path):
        front_path = os.path.join(os.path.dirname(__file__), "..", "frontend", "index.html")
    with open(front_path, "r", encoding="utf-8") as f:
        return f.read()

@app.get("/agro-tracker.apk")
def download_android_apk():
    from fastapi.responses import FileResponse
    apk_path = "/app/frontend/agro-tracker.apk"
    return FileResponse(
        path=apk_path,
        media_type="application/vnd.android.package-archive",
        filename="agro-tracker.apk",
    )





# === AKORD I PRACOWNICY (ROW QR + WORKER CODES + PAYOUTS) ===
from typing import Optional
from pydantic import BaseModel, Field
from sqlalchemy import text

class AkordRowIn(BaseModel):
    section_id: Optional[int] = None
    section_code: Optional[str] = ""
    row_code: str = Field(..., min_length=1, max_length=64)
    row_name: Optional[str] = ""
    length_m: float = Field(..., gt=0)
    rate_per_m: float = Field(default=0.0, ge=0)
    notes: Optional[str] = ""

class AkordWorkerIn(BaseModel):
    worker_code: str = Field(..., min_length=1, max_length=32)
    full_name: str = Field(..., min_length=1, max_length=120)
    role: Optional[str] = "Cięcie"
    default_rate_per_m: Optional[float] = None
    active: bool = True

class AkordWorkLogIn(BaseModel):
    row_code: str = Field(..., min_length=1, max_length=64)
    worker_code: str = Field(..., min_length=1, max_length=32)
    meters_cut: Optional[float] = None
    rate_per_m: Optional[float] = None
    work_date: Optional[str] = None
    notes: Optional[str] = ""

def init_akord_tables():
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS akord_rows (
                id SERIAL PRIMARY KEY,
                section_id INTEGER NULL,
                section_code VARCHAR(64) NOT NULL DEFAULT '',
                row_code VARCHAR(64) NOT NULL UNIQUE,
                row_name VARCHAR(120) NOT NULL DEFAULT '',
                length_m DOUBLE PRECISION NOT NULL DEFAULT 0,
                rate_per_m DOUBLE PRECISION NOT NULL DEFAULT 0,
                notes TEXT NOT NULL DEFAULT '',
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """))
        conn.execute(text("""
            DO $$
            DECLARE
                c RECORD;
            BEGIN
                FOR c IN
                    SELECT con.conname
                    FROM pg_constraint con
                    JOIN pg_class rel ON rel.oid = con.conrelid
                    JOIN pg_attribute att ON att.attrelid = rel.oid AND att.attnum = ANY(con.conkey)
                    WHERE rel.relname = 'akord_rows'
                      AND con.contype = 'u'
                      AND array_length(con.conkey, 1) = 1
                      AND att.attname = 'row_code'
                LOOP
                    EXECUTE format('ALTER TABLE akord_rows DROP CONSTRAINT IF EXISTS %I', c.conname);
                END LOOP;
            END $$;
        """))
        conn.execute(text("""
            CREATE UNIQUE INDEX IF NOT EXISTS uq_akord_rows_section_code
            ON akord_rows (UPPER(COALESCE(section_code, '')), UPPER(row_code))
        """))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS akord_workers (
                id SERIAL PRIMARY KEY,
                worker_code VARCHAR(32) NOT NULL UNIQUE,
                full_name VARCHAR(120) NOT NULL,
                role VARCHAR(64) NOT NULL DEFAULT 'Cięcie',
                default_rate_per_m DOUBLE PRECISION NULL,
                active BOOLEAN NOT NULL DEFAULT TRUE,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS akord_work_logs (
                id SERIAL PRIMARY KEY,
                row_code VARCHAR(64) NOT NULL,
                worker_code VARCHAR(32) NOT NULL,
                meters_cut DOUBLE PRECISION NOT NULL DEFAULT 0,
                rate_per_m DOUBLE PRECISION NOT NULL DEFAULT 0,
                amount_pln DOUBLE PRECISION NOT NULL DEFAULT 0,
                work_date VARCHAR(32) NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                created_by VARCHAR(120) NOT NULL DEFAULT '',
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """))

def _akord_summary_payload(db):
    rows = db.execute(text("""
        SELECT id, section_id, section_code, row_code, row_name, length_m, rate_per_m, notes
        FROM akord_rows
        ORDER BY section_code ASC, row_code ASC, id ASC
    """)).mappings().all()

    workers = db.execute(text("""
        SELECT id, worker_code, full_name, role, default_rate_per_m, active
        FROM akord_workers
        ORDER BY active DESC, worker_code ASC, id ASC
    """)).mappings().all()

    logs = db.execute(text("""
        SELECT l.id, l.row_code, l.worker_code, l.meters_cut, l.rate_per_m, l.amount_pln,
               l.work_date, l.notes, l.created_by, l.created_at,
               w.full_name AS worker_name, r.section_code, r.row_name, r.length_m AS row_length_m
        FROM akord_work_logs l
        LEFT JOIN LATERAL (
            SELECT full_name
            FROM akord_workers
            WHERE UPPER(worker_code) = UPPER(l.worker_code)
            ORDER BY active DESC, id ASC
            LIMIT 1
        ) w ON TRUE
        LEFT JOIN LATERAL (
            SELECT section_code, row_name, length_m
            FROM akord_rows
            WHERE UPPER(row_code) = UPPER(l.row_code)
            ORDER BY CASE WHEN ABS(COALESCE(length_m, 0) - COALESCE(l.meters_cut, 0)) < 0.01 THEN 0 ELSE 1 END, id ASC
            LIMIT 1
        ) r ON TRUE
        ORDER BY l.work_date DESC, l.id DESC
        LIMIT 300
    """)).mappings().all()

    by_worker = {}
    total_meters = 0.0
    total_pln = 0.0
    for lg in logs:
        m_val = float(lg["meters_cut"] or 0.0)
        a_val = float(lg["amount_pln"] or 0.0)
        total_meters += m_val
        total_pln += a_val
        wcode = str(lg["worker_code"] or "").upper()
        if wcode not in by_worker:
            by_worker[wcode] = {
                "worker_code": wcode,
                "worker_name": lg["worker_name"] or wcode,
                "rows_count": 0,
                "meters_cut": 0.0,
                "amount_pln": 0.0,
            }
        by_worker[wcode]["rows_count"] += 1
        by_worker[wcode]["meters_cut"] = round(by_worker[wcode]["meters_cut"] + m_val, 2)
        by_worker[wcode]["amount_pln"] = round(by_worker[wcode]["amount_pln"] + a_val, 2)

    return {
        "rows": [dict(r) for r in rows],
        "workers": [dict(w) for w in workers],
        "logs": [
            {
                **dict(l),
                "created_at": l["created_at"].isoformat() if getattr(l["created_at"], "isoformat", None) else str(l["created_at"] or ""),
            }
            for l in logs
        ],
        "worker_totals": sorted(by_worker.values(), key=lambda x: x["amount_pln"], reverse=True),
        "totals": {
            "meters_cut": round(total_meters, 2),
            "amount_pln": round(total_pln, 2),
            "logs_count": len(logs),
        },
    }

@app.get("/api/akord/overview")
def akord_overview(current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    init_akord_tables()
    return _akord_summary_payload(db)

@app.post("/api/akord/rows")
def akord_create_row(req: AkordRowIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    init_akord_tables()
    rcode = req.row_code.strip().upper()
    scode = (req.section_code or "").strip()
    rname = (req.row_name or rcode).strip()
    params = {
        "section_id": req.section_id,
        "section_code": scode,
        "row_code": rcode,
        "row_name": rname,
        "length_m": float(req.length_m),
        "rate_per_m": float(req.rate_per_m),
        "notes": (req.notes or "").strip(),
    }
    with engine.begin() as conn:
        existing_id = conn.execute(text("""
            SELECT id
            FROM akord_rows
            WHERE UPPER(COALESCE(section_code, '')) = UPPER(:section_code)
              AND UPPER(row_code) = UPPER(:row_code)
            ORDER BY id ASC
            LIMIT 1
        """), params).scalar()
        if existing_id is not None:
            conn.execute(text("""
                UPDATE akord_rows
                SET section_id = COALESCE(:section_id, section_id),
                    section_code = CASE WHEN :section_code <> '' THEN :section_code ELSE section_code END,
                    row_name = CASE WHEN :row_name <> '' THEN :row_name ELSE row_name END,
                    length_m = :length_m,
                    rate_per_m = :rate_per_m,
                    notes = :notes
                WHERE id = :id
            """), {**params, "id": int(existing_id)})
        else:
            conn.execute(text("""
                INSERT INTO akord_rows (section_id, section_code, row_code, row_name, length_m, rate_per_m, notes)
                VALUES (:section_id, :section_code, :row_code, :row_name, :length_m, :rate_per_m, :notes)
            """), params)
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="AKORD_ROW_SAVE",
        target=f"{rcode} [{scode or '—'}]".strip(),
        details=f"rządek={rname}, dł={float(req.length_m):.2f} m, stawka={float(req.rate_per_m):.2f} zł/m",
    )
    return {"ok": True, "row_code": rcode, **_akord_summary_payload(db)}

@app.delete("/api/akord/rows/{row_id}")
def akord_delete_row(row_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    init_akord_tables()
    row_info = db.execute(
        text("SELECT row_code, section_code, length_m FROM akord_rows WHERE id = :id"),
        {"id": row_id},
    ).mappings().first()
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM akord_rows WHERE id = :id"), {"id": row_id})
    rcode = (row_info["row_code"] if row_info else f"id={row_id}")
    scode = (row_info["section_code"] if row_info and row_info["section_code"] else "—")
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="AKORD_ROW_DELETE",
        target=f"{rcode} [{scode}]",
        details=f"usunięto rządek id={row_id}",
    )
    return {"ok": True, **_akord_summary_payload(db)}

@app.post("/api/akord/workers")
def akord_create_worker(req: AkordWorkerIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    init_akord_tables()
    wcode = req.worker_code.strip().upper()
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO akord_workers (worker_code, full_name, role, default_rate_per_m, active)
            VALUES (:worker_code, :full_name, :role, :default_rate_per_m, :active)
            ON CONFLICT (worker_code) DO UPDATE SET
                full_name = EXCLUDED.full_name,
                role = EXCLUDED.role,
                default_rate_per_m = EXCLUDED.default_rate_per_m,
                active = EXCLUDED.active
        """), {
            "worker_code": wcode,
            "full_name": req.full_name.strip(),
            "role": (req.role or "Cięcie").strip(),
            "default_rate_per_m": float(req.default_rate_per_m) if req.default_rate_per_m is not None else None,
            "active": bool(req.active),
        })
    rate_txt = f"{float(req.default_rate_per_m):.2f} zł/m" if req.default_rate_per_m is not None else "auto"
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="AKORD_WORKER_SAVE",
        target=wcode,
        details=f"pracownik={req.full_name.strip()}, rola={(req.role or 'Cięcie').strip()}, stawka={rate_txt}, aktywny={bool(req.active)}",
    )
    return {"ok": True, "worker_code": wcode, **_akord_summary_payload(db)}

@app.delete("/api/akord/workers/{worker_id}")
def akord_delete_worker(worker_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    init_akord_tables()
    w_info = db.execute(
        text("SELECT worker_code, full_name FROM akord_workers WHERE id = :id"),
        {"id": worker_id},
    ).mappings().first()
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM akord_workers WHERE id = :id"), {"id": worker_id})
    wcode = (w_info["worker_code"] if w_info else f"id={worker_id}")
    wname = (w_info["full_name"] if w_info and w_info["full_name"] else "")
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="AKORD_WORKER_DELETE",
        target=wcode,
        details=f"usunięto pracownika {wname} (id={worker_id})".strip(),
    )
    return {"ok": True, **_akord_summary_payload(db)}

@app.post("/api/akord/logs")
def akord_add_log(req: AkordWorkLogIn, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    init_akord_tables()
    rcode = req.row_code.strip().upper()
    wcode = req.worker_code.strip().upper()

    row_obj = db.execute(
        text("SELECT row_code, length_m, rate_per_m FROM akord_rows WHERE UPPER(row_code) = :rc"),
        {"rc": rcode},
    ).mappings().first()
    worker_obj = db.execute(
        text("SELECT worker_code, full_name, default_rate_per_m FROM akord_workers WHERE UPPER(worker_code) = :wc"),
        {"wc": wcode},
    ).mappings().first()

    if not row_obj:
        raise HTTPException(status_code=404, detail=f"Rządek {rcode} nie istnieje")
    if not worker_obj:
        raise HTTPException(status_code=404, detail=f"Pracownik {wcode} nie istnieje")

    meters_val = float(req.meters_cut) if (req.meters_cut is not None and req.meters_cut > 0) else float(row_obj["length_m"] or 0.0)
    if meters_val <= 0:
        raise HTTPException(status_code=400, detail="Liczba metrów musi być większa od 0")

    sec_rate_val = 0.0
    row_meta = db.execute(
        text("SELECT section_id, section_code FROM akord_rows WHERE UPPER(row_code) = :rc ORDER BY id DESC LIMIT 1"),
        {"rc": rcode},
    ).mappings().first()
    sec_obj = None
    if row_meta and row_meta["section_id"]:
        sec_obj = db.query(Section).filter(Section.id == row_meta["section_id"]).first()
    if not sec_obj and row_meta and (row_meta["section_code"] or "").strip():
        sec_obj = db.query(Section).filter(Section.code == row_meta["section_code"].strip()).first()
    if sec_obj and sec_obj.akord_price is not None and sec_obj.linear_meters and float(sec_obj.linear_meters) > 0:
        if float(sec_obj.akord_price) > 0:
            sec_rate_val = float(sec_obj.akord_price) / float(sec_obj.linear_meters)

    if req.rate_per_m is not None and req.rate_per_m > 0:
        rate_val = float(req.rate_per_m)
    elif sec_rate_val > 0:
        rate_val = sec_rate_val
    elif worker_obj["default_rate_per_m"] is not None and float(worker_obj["default_rate_per_m"]) > 0:
        rate_val = float(worker_obj["default_rate_per_m"])
    else:
        rate_val = float(row_obj["rate_per_m"] or 0.0)

    amount_val = round(meters_val * rate_val, 2)
    wdate = (req.work_date or "").strip() or datetime.now().strftime("%Y-%m-%d")
    actor = getattr(current_user, "email", None) or getattr(current_user, "username", None) or "user"

    with engine.begin() as conn:
        dup = conn.execute(text("""
            SELECT id FROM akord_work_logs
            WHERE UPPER(row_code) = :row_code
              AND UPPER(worker_code) = :worker_code
              AND ABS(COALESCE(meters_cut, 0) - :meters_cut) < 0.001
              AND ABS(COALESCE(amount_pln, 0) - :amount_pln) < 0.001
              AND work_date = :work_date
              AND COALESCE(notes, '') = :notes
              AND created_at >= (NOW() - INTERVAL '5 seconds')
            ORDER BY id DESC
            LIMIT 1
        """), {
            "row_code": rcode,
            "worker_code": wcode,
            "meters_cut": round(meters_val, 2),
            "amount_pln": amount_val,
            "work_date": wdate,
            "notes": (req.notes or "").strip(),
        }).first()
        if dup:
            return {"ok": True, "amount_pln": amount_val, "deduplicated": True, **_akord_summary_payload(db)}

        conn.execute(text("""
            INSERT INTO akord_work_logs
                (row_code, worker_code, meters_cut, rate_per_m, amount_pln, work_date, notes, created_by)
            VALUES
                (:row_code, :worker_code, :meters_cut, :rate_per_m, :amount_pln, :work_date, :notes, :created_by)
        """), {
            "row_code": rcode,
            "worker_code": wcode,
            "meters_cut": round(meters_val, 2),
            "rate_per_m": round(rate_val, 4),
            "amount_pln": amount_val,
            "work_date": wdate,
            "notes": (req.notes or "").strip(),
            "created_by": str(actor),
        })

    wname = worker_obj["full_name"] or wcode
    note_clean = (req.notes or "").strip()
    note_part = f", uwagi={note_clean}" if note_clean else ""
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="AKORD_CUT_ADD",
        target=rcode,
        details=f"pracownik={wname} ({wcode}), {round(meters_val, 2):.2f} m × {round(rate_val, 2):.2f} zł/m = {amount_val:.2f} zł, data={wdate}{note_part}",
    )
    return {"ok": True, "amount_pln": amount_val, **_akord_summary_payload(db)}

@app.delete("/api/akord/logs/{log_id}")
def akord_delete_log(log_id: int, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    init_akord_tables()
    l_info = db.execute(
        text("SELECT row_code, worker_code, meters_cut, amount_pln, work_date FROM akord_work_logs WHERE id = :id"),
        {"id": log_id},
    ).mappings().first()
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM akord_work_logs WHERE id = :id"), {"id": log_id})
    rcode = (l_info["row_code"] if l_info and l_info["row_code"] else f"id={log_id}")
    wcode = (l_info["worker_code"] if l_info and l_info["worker_code"] else "—")
    m_val = float(l_info["meters_cut"] or 0) if l_info else 0.0
    a_val = float(l_info["amount_pln"] or 0) if l_info else 0.0
    log_audit(
        db,
        actor=_audit_actor(current_user),
        action="AKORD_CUT_DELETE",
        target=rcode,
        details=f"usunięto wycięcie id={log_id}: pracownik={wcode}, {m_val:.2f} m, {a_val:.2f} zł",
    )
    return {"ok": True, **_akord_summary_payload(db)}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
