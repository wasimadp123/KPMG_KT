create schema if not exists DTP_STAGING.WEATHER_DATA;

-- Extract the XML data 

CREATE OR REPLACE FUNCTION DTP_STAGING.WEATHER_DATA.EXTRACT_XML_UDTF_METAR_SPECI("FILENAME" VARCHAR, "LINE_CONTENT" VARCHAR)
RETURNS TABLE ("O_FILENAME" VARCHAR, "XML_STRING" VARCHAR)
LANGUAGE PYTHON
RUNTIME_VERSION = '3.9'
HANDLER = 'XmlBlockExtractorWeather'
AS '
class XmlBlockExtractorWeather:
    def __init__(self):
        self.buffer = []
        self.in_xml_block = False

    def process(self, filename: str, line_content_input: str):
        current_line = str(line_content_input) # Ensure its a string

        if ''<?xml version="1.0" encoding="UTF-8"?>'' in current_line:
            if self.in_xml_block and self.buffer:
                pass # Optionally handle/log incomplete block before starting new one
            self.buffer = [current_line.strip()]
            self.in_xml_block = True
        elif self.in_xml_block:
            self.buffer.append(current_line.strip())

        if self.in_xml_block and ''</collect:MeteorologicalBulletin>'' in current_line:
            full_xml_doc = "\\n".join(self.buffer)
            self.buffer = []
            self.in_xml_block = False
            yield (filename, full_xml_doc)

    def end_partition(self):
        if self.in_xml_block and self.buffer:
            # Optionally yield incomplete block or log
            pass 
        self.buffer = []
        self.in_xml_block = False
';

-- Parse the XML data 

CREATE OR REPLACE FUNCTION DTP_STAGING.WEATHER_DATA.PARSE_METAR_FROM_XML("XML_STRING" VARCHAR)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.9'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'parse_weather_row'
AS '
import re
import math
from typing import List, Dict, Any, Optional
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

# METAR regexes
wind_re = re.compile(
    r''^(?P<dir>\\d{3}|VRB)(?P<speed>\\d{2,3})(G(?P<gust>\\d{2,3}))?(?P<unit>KT|MPS|KMH)$''
)
time_re = re.compile(r''^(?P<day>\\d{2})(?P<hour>\\d{2})(?P<minute>\\d{2})Z?$'')
tempdew_re = re.compile(r''^(?P<t>M?\\d{2})/(?P<d>M?\\d{2})$'')
rvr_re = re.compile(
    r''^R(?P<rwy>\\d{2}[RCL]?)/''
    r''(?P<min_qual>P|M)?(?P<min>\\d{4})''
    r''(V(?P<max_qual>P|M)?(?P<max>\\d{4}))?''
    r''(?P<trend>[UDN])?$''
)

CLOUD_PREFIXES = ("FEW", "SCT", "BKN", "OVC", "NSC", "NCD", "SKC", "VV")

# Weather configuration
INTENSIFIERS = {
    "light": "-",
    "moderate": None,
    "heavy": "+",
    "vicinity": "VC"
}

MODIFIERS = {
    "shallow": "MI",
    "partial": "PR",
    "patches": "BC",
    "drifting": "DR",
    "blowing": "BL",
    "showers": "SH",
}

PHENOMENA = {
    "drizzle": "DZ",
    "rain": "RA",
    "smallhail": "GS",
    "hail": "GR",
    "mist": "BR",
    "fog": "FG",
    "dust": "DU",
    "sand": "SA",
    "haze": "HZ",
    "thunderstorm": "TS",
    "squall": "SQ",
    "sandstorm": "SS",
    "duststorm": "DS",
    "volcanicash": "VA",
}

XLINK_HREF = "{http://www.w3.org/1999/xlink}href"

# Helper functions
def _parse_signed_temp(t: str) -> int:
    return -int(t[1:]) if t.startswith("M") else int(t)

def compute_relative_humidity(temp_c: float, dewpoint_c: float) -> float:
    if temp_c is None or dewpoint_c is None:
        return None
    es = 6.112 * math.exp((17.67 * temp_c) / (temp_c + 243.5))
    e = 6.112 * math.exp((17.67 * dewpoint_c) / (dewpoint_c + 243.5))
    rh = 100.0 * (e / es)
    if rh < 0:
        rh = 0.0
    elif rh > 100:
        rh = 100.0
    return rh

def _detect_intensity(wx: str, flags: Dict[str, bool]):
    if wx.startswith("+"):
        flags["weather_heavy"] = True
    elif wx.startswith("-"):
        flags["weather_light"] = True
    elif wx.startswith("VC"):
        flags["weather_vicinity"] = True
    else:
        flags["weather_moderate"] = True

def _detect_modifiers(wx_clean: str, flags: Dict[str, bool]):
    for key, code in MODIFIERS.items():
        if code in wx_clean:
            flags[f"weather_{key}"] = True

def _detect_phenomena(wx_clean: str, flags: Dict[str, bool]):
    for key, code in PHENOMENA.items():
        if code in wx_clean:
            flags[f"weather_{key}"] = True

def _flatten_clouds(layers: List[Dict[str, Any]], max_layers: int = 4) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for i in range(1, max_layers + 1):
        out[f"cloud{i}_amount"] = None
        out[f"cloud{i}_base_ft"] = None
        out[f"cloud{i}_type"] = None
    for i, c in enumerate(layers[:max_layers]):
        out[f"cloud{i+1}_amount"] = c["amount"]
        out[f"cloud{i+1}_base_ft"] = c["base_ft"]
        out[f"cloud{i+1}_type"] = c["type"]
    ceiling = None
    for c in sorted([x for x in layers if x["base_ft"]], key=lambda x: x["base_ft"]):
        if c["amount"] in ("BKN", "OVC", "VV"):
            ceiling = c["base_ft"]
            break
    out["ceiling_ft"] = ceiling
    if layers:
        parts = []
        for c in layers:
            amt = c["amount"]
            base = c["base_ft"]
            base_str = f"{base//100:03d}" if base else ""
            ctype = c["type"] or ""
            parts.append(f"{amt}{base_str}{ctype}")
        out["cloud_summary"] = " ".join(parts)
    else:
        out["cloud_summary"] = None
    return out

def _flatten_rvr(entries: List[Dict[str, Any]], max_slots: int = 4) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for i in range(1, max_slots + 1):
        p = f"rvr{i}_"
        out[p + "runway"] = None
        out[p + "min_m"] = None
        out[p + "min_qual"] = None
        out[p + "max_m"] = None
        out[p + "max_qual"] = None
        out[p + "trend"] = None
    for i, e in enumerate(entries[:max_slots]):
        p = f"rvr{i+1}_"
        out[p + "runway"] = e["runway"]
        out[p + "min_m"] = e["min"]
        out[p + "min_qual"] = e["min_qual"]
        out[p + "max_m"] = e["max"]
        out[p + "max_qual"] = e["max_qual"]
        out[p + "trend"] = e["trend"]
    lowest = None
    rwy = None
    tr = None
    for e in entries:
        if e["min"] is None:
            continue
        if lowest is None or e["min"] < lowest:
            lowest = e["min"]
            rwy = e["runway"]
            tr = e["trend"]
    out["rvr_lowest_m"] = lowest
    out["rvr_lowest_runway"] = rwy
    out["rvr_lowest_trend"] = tr
    return out

def parse_metar(raw: str) -> Dict[str, Any]:
    tokens = raw.strip().split()
    i = 0
    cloud_layers: List[Dict[str, Any]] = []
    rvr_entries: List[Dict[str, Any]] = []
    present_weather: List[str] = []
    
    data: Dict[str, Any] = {
        "raw": raw,
        "report_type": None,
        "station": None,
        "obs_day": None,
        "obs_hour_utc": None,
        "obs_minute_utc": None,
        "auto": False,
        "corrected": False,
        "wind_dir": None,
        "wind_speed": None,
        "wind_gust": None,
        "wind_unit": None,
        "wind_var_from": None,
        "wind_var_to": None,
        "windshear_present": False,
        "windshear_all_runways": False,
        "windshear_runway": None,
        "windshear_raw": None,
        "visibility_m": None,
        "visibility_min_m": None,
        "visibility_min_dir": None,
        "cavok": False,
        "cloud1_amount": None, "cloud1_base_ft": None, "cloud1_type": None,
        "cloud2_amount": None, "cloud2_base_ft": None, "cloud2_type": None,
        "cloud3_amount": None, "cloud3_base_ft": None, "cloud3_type": None,
        "cloud4_amount": None, "cloud4_base_ft": None, "cloud4_type": None,
        "ceiling_ft": None,
        "cloud_summary": None,
        "rvr1_runway": None, "rvr1_min_m": None, "rvr1_min_qual": None, "rvr1_max_m": None, "rvr1_max_qual": None, "rvr1_trend": None,
        "rvr2_runway": None, "rvr2_min_m": None, "rvr2_min_qual": None, "rvr2_max_m": None, "rvr2_max_qual": None, "rvr2_trend": None,
        "rvr3_runway": None, "rvr3_min_m": None, "rvr3_min_qual": None, "rvr3_max_m": None, "rvr3_max_qual": None, "rvr3_trend": None,
        "rvr4_runway": None, "rvr4_min_m": None, "rvr4_min_qual": None, "rvr4_max_m": None, "rvr4_max_qual": None, "rvr4_trend": None,
        "rvr_lowest_m": None, "rvr_lowest_runway": None, "rvr_lowest_trend": None,
        "present_weather": [],
        "weather_light": False,
        "weather_moderate": False,
        "weather_heavy": False,
        "weather_vicinity": False,
        "weather_shallow": False,
        "weather_partial": False,
        "weather_patches": False,
        "weather_drifting": False,
        "weather_blowing": False,
        "weather_showers": False,
        "weather_drizzle": False,
        "weather_rain": False,
        "weather_smallhail": False,
        "weather_hail": False,
        "weather_mist": False,
        "weather_fog": False,
        "weather_dust": False,
        "weather_sand": False,
        "weather_haze": False,
        "weather_thunderstorm": False,
        "weather_squall": False,
        "weather_sandstorm": False,
        "weather_duststorm": False,
        "weather_volcanicash": False,
        "temp_c": None,
        "dewpoint_c": None,
        "qnh_hpa": None,
        "relative_humidity_perc": None,
        "trend_type": None,
        "trend": None,
        "remarks": None,
        "unparsed_tokens": [],
    }
    
    if i < len(tokens) and tokens[i] in ("METAR", "SPECI"):
        data["report_type"] = tokens[i]
        i += 1
    
    while i < len(tokens) and tokens[i] in ("AUTO", "COR"):
        if tokens[i] == "AUTO":
            data["auto"] = True
        elif tokens[i] == "COR":
            data["corrected"] = True
        i += 1
    
    if i < len(tokens):
        data["station"] = tokens[i]
        i += 1
    
    if i < len(tokens):
        m = time_re.match(tokens[i])
        if m:
            data["obs_day"] = int(m.group("day"))
            data["obs_hour_utc"] = int(m.group("hour"))
            data["obs_minute_utc"] = int(m.group("minute"))
            i += 1
    
    while i < len(tokens) and tokens[i] in ("AUTO", "COR"):
        if tokens[i] == "AUTO":
            data["auto"] = True
        elif tokens[i] == "COR":
            data["corrected"] = True
        i += 1
    
    while i < len(tokens):
        t = tokens[i]
        if t == "RMK":
            data["remarks"] = " ".join(tokens[i+1:])
            break
        if (t.startswith("TEMPO") or t.startswith("BECMG")) and t[5:].isdigit():
            data["trend_type"] = t[:5]
            data["trend"] = f"{t[:5]} {t[5:]}"
            break
        if t in ("NOSIG", "TEMPO", "BECMG") or t.startswith("FM") or t.startswith("PROB"):
            data["trend_type"] = t
            data["trend"] = " ".join(tokens[i:])
            break
        m = re.match(r''^(?P<wind>(?:\\d{3}|VRB)\\d{2,3}(?:G\\d{2,3})?(?:KT|MPS|KMH))(?P<var>\\d{3}V\\d{3})$'', t)
        if m and data["wind_speed"] is None:
            m_wind = wind_re.match(m.group("wind"))
            if m_wind:
                data["wind_dir"] = m_wind.group("dir")
                data["wind_speed"] = int(m_wind.group("speed"))
                data["wind_gust"] = int(m_wind.group("gust")) if m_wind.group("gust") else None
                data["wind_unit"] = m_wind.group("unit")
            var = m.group("var")
            data["wind_var_from"] = int(var[:3])
            data["wind_var_to"] = int(var[4:7])
            i += 1
            continue
        m_wind = wind_re.match(t)
        if m_wind and data["wind_speed"] is None:
            data["wind_dir"] = m_wind.group("dir")
            data["wind_speed"] = int(m_wind.group("speed"))
            data["wind_gust"] = int(m_wind.group("gust")) if m_wind.group("gust") else None
            data["wind_unit"] = m_wind.group("unit")
            i += 1
            continue
        if re.match(r''^\\d{3}V\\d{3}$'', t):
            data["wind_var_from"] = int(t[:3])
            data["wind_var_to"] = int(t[4:7])
            i += 1
            continue
        if t == "WS":
            # WS ALLRWY (no space between ALL and RWY)
            if i + 1 < len(tokens) and tokens[i+1] in ("ALLRWY",):
                data["windshear_present"] = True
                data["windshear_all_runways"] = True
                data["windshear_raw"] = " ".join(tokens[i:i+2])
                data["windshear_runway"] = None
                i += 2
                continue
            # WS ALL RWY (with space)
            if i + 2 < len(tokens) and tokens[i+1] == "ALL" and tokens[i+2].startswith("RWY"):
                data["windshear_present"] = True
                data["windshear_all_runways"] = True
                data["windshear_raw"] = " ".join(tokens[i:i+3])
                data["windshear_runway"] = None
                i += 3
                continue
            # WS RWYxx
            if i + 1 < len(tokens) and tokens[i+1].startswith("RWY"):
                data["windshear_present"] = True
                data["windshear_all_runways"] = False
                data["windshear_runway"] = tokens[i+1][3:]
                data["windshear_raw"] = " ".join(tokens[i:i+2])
                i += 2
                continue
        if t == "CAVOK":
            data["cavok"] = True
            data["visibility_m"] = 10000
            i += 1
            continue
        if data["visibility_m"] is None and re.match(r''^\\d{4}$'', t):
            data["visibility_m"] = int(t)
            i += 1
            # Optional minimum visibility with direction (e.g. "1500E", "0800NW")
            if i < len(tokens):
                t2 = tokens[i]
                m_min = re.match(r''^(?P<vis>\\d{4})(?P<dir>N|NE|E|SE|S|SW|W|NW)$'', t2)
                if m_min:
                    data["visibility_min_m"] = int(m_min.group("vis"))
                    data["visibility_min_dir"] = m_min.group("dir")
                    i += 1
            continue
        # Minimum visibility (optional second visibility value, sometimes with direction e.g. 1500E, 0900NE)
        if data["visibility_m"] is not None and data.get("visibility_min_m") is None:
            m_minvis = re.match(r''^(?P<vis>\\d{3,4})(?P<dir>[NSEW]{1,2})?$'', t)
            if m_minvis:
                data["visibility_min_m"] = int(m_minvis.group("vis"))
                data["visibility_min_dir"] = m_minvis.group("dir")  # may be None
                i += 1
                continue
        # Visibility without leading zero (e.g. 600 == 0600)
        if data["visibility_m"] is None and re.match(r''^\\d{3}$'', t):
            data["visibility_m"] = int(t)
            i += 1
            continue
        m_rvr = rvr_re.match(t)
        if m_rvr:
            rvr_entries.append({
                "runway": m_rvr.group("rwy"),
                "min": int(m_rvr.group("min")),
                "min_qual": m_rvr.group("min_qual"),
                "max": int(m_rvr.group("max")) if m_rvr.group("max") else None,
                "max_qual": m_rvr.group("max_qual"),
                "trend": m_rvr.group("trend"),
            })
            i += 1
            continue
        if any(t.startswith(prefix) for prefix in CLOUD_PREFIXES):
            # Handle split cloud layer like: FEW 040TCU  (or SCT 015, BKN 008CB)
            if t in CLOUD_PREFIXES and i + 1 < len(tokens) and re.match(r''^\\d{3}[A-Z]{0,3}$'', tokens[i+1]):
                t = t + tokens[i+1]   # e.g. FEW + 040TCU -> FEW040TCU
                i += 1                # consume the extra token
            amt = t[:3]
            rest = t[3:]
            layer = {"amount": amt, "base_ft": None, "type": None}
            if len(rest) >= 3 and rest[:3].isdigit():
                layer["base_ft"] = int(rest[:3]) * 100
                layer["type"] = rest[3:] or None
            else:
                layer["type"] = rest or None
            cloud_layers.append(layer)
            i += 1
            continue
        cleaned = t
        if cleaned.startswith(("+", "-")):
            cleaned = cleaned[1:]
        if cleaned.startswith("VC"):
            cleaned = cleaned[2:]
        if cleaned.isalpha() and len(cleaned) >= 2:
            if any(code in cleaned for code in MODIFIERS.values()) or \\
               any(code in cleaned for code in PHENOMENA.values()):
                present_weather.append(t)
                _detect_intensity(t, data)
                _detect_modifiers(cleaned, data)
                _detect_phenomena(cleaned, data)
                i += 1
                continue
        m_td = tempdew_re.match(t)
        if m_td and data["temp_c"] is None:
            data["temp_c"] = _parse_signed_temp(m_td.group("t"))
            data["dewpoint_c"] = _parse_signed_temp(m_td.group("d"))
            i += 1
            continue
        if t.startswith("Q") and len(t) == 5 and t[1:].isdigit():
            data["qnh_hpa"] = int(t[1:])
            i += 1
            continue
        if t.startswith("A") and len(t) == 5 and t[1:].isdigit():
            inches = float(t[1:]) / 100.0
            data["qnh_hpa"] = round(inches * 33.8639)
            i += 1
            continue
        data["unparsed_tokens"].append(t)
        i += 1
    
    data["present_weather"] = present_weather
    data.update(_flatten_clouds(cloud_layers))
    data.update(_flatten_rvr(rvr_entries))
    data["relative_humidity_perc"] = compute_relative_humidity(data["temp_c"], data["dewpoint_c"])
    return data

def _tag_endswith(elem, suffix: str) -> bool:
    return isinstance(elem.tag, str) and elem.tag.endswith(suffix)

def _first_by_suffix(root, suffix: str) -> Optional[ET.Element]:
    for e in root.iter():
        if _tag_endswith(e, suffix):
            return e
    return None

def _all_by_suffix(root, suffix: str) -> List[ET.Element]:
    return [e for e in root.iter() if _tag_endswith(e, suffix)]

def _text(e: Optional[ET.Element]) -> Optional[str]:
    if e is None or e.text is None:
        return None
    s = e.text.strip()
    return s if s != "" else None

def _text_int(e: Optional[ET.Element]) -> Optional[int]:
    s = _text(e)
    if s is None:
        return None
    try:
        return int(float(s))
    except ValueError:
        return None

def _parse_iso_z_to_utc(iso_z: Optional[str]) -> Optional[str]:
    if not iso_z:
        return None
    try:
        dt = datetime.fromisoformat(iso_z.replace("Z", "+00:00")).astimezone(timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return None

def _parse_time_parts(iso_z: Optional[str]):
    if not iso_z:
        return (None, None, None)
    try:
        dt = datetime.fromisoformat(iso_z.replace("Z", "+00:00")).astimezone(timezone.utc)
        return (dt.day, dt.hour, dt.minute)
    except Exception:
        return (None, None, None)

def _uom_to_wind_unit(uom: Optional[str]) -> Optional[str]:
    if not uom:
        return None
    u = uom.strip()
    if u in ("[kn_i]", "kn", "kt", "KT"):
        return "KT"
    if u in ("m/s", "MPS", "mps"):
        return "MPS"
    if u in ("km/h", "KMH", "kmh"):
        return "KMH"
    return None

def _uri_code(e: Optional[ET.Element]) -> Optional[str]:
    if e is None:
        return None
    href = e.attrib.get(XLINK_HREF) or e.attrib.get("href")
    if not href:
        return None
    return href.rstrip("/").split("/")[-1] or None

def _append_recent_weather_to_remarks(existing: Optional[str], recent_codes: List[str]) -> Optional[str]:
    tokens = [f"RE{c}" for c in recent_codes if c]
    if not tokens:
        return existing
    if existing and existing.strip():
        return f"{existing} RMK " + " ".join(tokens)
    return "RMK " + " ".join(tokens)

def _sanitize_xml_text(s: str) -> str:
    return "".join(ch for ch in s if (ord(ch) >= 32) or ch in ("\\n", "\\r", "\\t"))

def _parse_utc_ntz(ts: str):
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).replace(tzinfo=None)

def parse_weather_row(xml_string: str) -> Dict[str, Any]:
    """
    Hybrid parser: Uses translationFailedTAC if available, otherwise parses XML.
    Returns parsed METAR data as a dictionary.
    """
    if xml_string is None or "<?xml" not in xml_string:
        return None
    
    xml_text = _sanitize_xml_text(xml_string)
    end_tag = "</collect:MeteorologicalBulletin>"
    jx = xml_text.rfind(end_tag)
    if jx != -1:
        xml_text = xml_text[: jx + len(end_tag)]
    
    try:
        root = ET.fromstring(xml_text)
    except Exception as e:
        return {"error": str(e), "raw": xml_string}
    
    report = None
    for cand in root.iter():
        if _tag_endswith(cand, "METAR") or _tag_endswith(cand, "SPECI"):
            report = cand
            break
    if report is None:
        return {"error": "No METAR/SPECI element found", "raw": xml_string}
    
    report_type = "METAR" if _tag_endswith(report, "METAR") else "SPECI"
    
    issue_time = None
    issue_time_node = _first_by_suffix(report, "issueTime")
    if issue_time_node is not None:
        issue_tp = _first_by_suffix(issue_time_node, "timePosition")
        issue_time = _parse_iso_z_to_utc(_text(issue_tp))
    
    obs_time = None
    obs_time_node = _first_by_suffix(report, "observationTime")
    if obs_time_node is not None:
        obs_tp = _first_by_suffix(obs_time_node, "timePosition")
        obs_time = _parse_iso_z_to_utc(_text(obs_tp))
    
    # HYBRID APPROACH: Check for translationFailedTAC first
    tac = report.attrib.get("translationFailedTAC")
    if tac and tac.strip():
        # Use TAC parser
        out = parse_metar(tac.strip())
        out["input_parse_source"] = "TAC"
    else:
        # Parse from XML structure
        station = None
        aerodrome = _first_by_suffix(report, "aerodrome")
        if aerodrome is not None:
            designator = _first_by_suffix(aerodrome, "designator")
            loc_icao = _first_by_suffix(aerodrome, "locationIndicatorICAO")
            station = (_text(designator) or _text(loc_icao))
        
        dd, hh, mm = _parse_time_parts(obs_time)
        ddhhmmz = f"{dd:02d}{hh:02d}{mm:02d}Z" if dd is not None else None
        base_raw = f"{report_type} {station or ''''} {ddhhmmz or ''''}".strip()
        
        out = parse_metar(base_raw)
        out["input_parse_source"] = "IWXXM"
        out["report_type"] = report_type
        out["station"] = station
        out["obs_day"] = dd
        out["obs_hour_utc"] = hh
        out["obs_minute_utc"] = mm
        
        automated = report.attrib.get("automatedStation")
        out["auto"] = True if isinstance(automated, str) and automated.lower() == "true" else False
        out["corrected"] = False
        
        obs = _first_by_suffix(report, "MeteorologicalAerodromeObservation")
        if obs is not None:
            cavok_attr = obs.attrib.get("cloudAndVisibilityOK")
            if isinstance(cavok_attr, str) and cavok_attr.lower() == "true":
                out["cavok"] = True
                out["visibility_m"] = 10000
            else:
                out["cavok"] = False
            
            out["temp_c"] = _text_int(_first_by_suffix(obs, "airTemperature"))
            out["dewpoint_c"] = _text_int(_first_by_suffix(obs, "dewpointTemperature"))
            out["qnh_hpa"] = _text_int(_first_by_suffix(obs, "qnh"))
            
            sw = _first_by_suffix(obs, "AerodromeSurfaceWind")
            if sw is not None:
                var_dir = sw.attrib.get("variableWindDirection")
                mean_dir_e = _first_by_suffix(sw, "meanWindDirection")
                mean_spd_e = _first_by_suffix(sw, "meanWindSpeed")
                gust_e = _first_by_suffix(sw, "windGustSpeed")
                
                out["wind_unit"] = _uom_to_wind_unit(mean_spd_e.attrib.get("uom") if mean_spd_e is not None else None)
                
                if mean_dir_e is not None and _text(mean_dir_e) and _text(mean_dir_e).isdigit():
                    out["wind_dir"] = f"{int(_text(mean_dir_e)):03d}"
                else:
                    if isinstance(var_dir, str) and var_dir.lower() == "true":
                        out["wind_dir"] = "VRB"
                    else:
                        out["wind_dir"] = None
                
                sp = _text(mean_spd_e)
                if sp and sp.replace(".", "", 1).isdigit():
                    out["wind_speed"] = int(float(sp))
                
                gs = _text(gust_e)
                if gs and gs.replace(".", "", 1).isdigit():
                    out["wind_gust"] = int(float(gs))
                
                ccw = _first_by_suffix(sw, "extremeCounterClockwiseWindDirection")
                cw = _first_by_suffix(sw, "extremeClockwiseWindDirection")
                if _text(ccw) and _text(cw):
                    try:
                        out["wind_var_from"] = int(float(_text(ccw)))
                        out["wind_var_to"] = int(float(_text(cw)))
                    except ValueError:
                        pass
            
            if not out["cavok"]:
                prev_vis = _first_by_suffix(obs, "prevailingVisibility")
                out["visibility_m"] = _text_int(prev_vis)
                min_vis = _first_by_suffix(obs, "minimumVisibility")
                out["visibility_min_m"] = _text_int(min_vis)
                out["visibility_min_dir"] = None
            
            pw_tokens = []
            for pw in _all_by_suffix(obs, "presentWeather"):
                code = _uri_code(pw)
                if not code:
                    continue
                cleaned = code
                if any(m in cleaned for m in MODIFIERS.values()) or any(p in cleaned for p in PHENOMENA.values()):
                    pw_tokens.append(code)
                    _detect_intensity(code, out)
                    _detect_modifiers(cleaned, out)
                    _detect_phenomena(cleaned, out)
            out["present_weather"] = pw_tokens
            
            cloud_layers = []
            cloud = _first_by_suffix(obs, "cloud")
            if cloud is not None:
                for layer in _all_by_suffix(cloud, "CloudLayer"):
                    amt = _uri_code(_first_by_suffix(layer, "amount"))
                    base_ft = _text_int(_first_by_suffix(layer, "base"))
                    if amt:
                        cloud_layers.append({"amount": amt, "base_ft": base_ft, "type": None})
            out.update(_flatten_clouds(cloud_layers))
            
            rvr_entries = []
            for rvr in _all_by_suffix(obs, "AerodromeRunwayVisualRange"):
                des = _first_by_suffix(rvr, "designator")
                runway = _text(des)
                mean_rvr = _first_by_suffix(rvr, "meanRVR")
                rvr_val = _text_int(mean_rvr)
                tend = rvr.attrib.get("pastTendency")
                trend = None
                if tend == "DOWNWARD":
                    trend = "D"
                elif tend == "UPWARD":
                    trend = "U"
                elif tend == "NO_CHANGE":
                    trend = "N"
                if runway or rvr_val is not None:
                    rvr_entries.append({
                        "runway": runway,
                        "min": rvr_val,
                        "min_qual": None,
                        "max": None,
                        "max_qual": None,
                        "trend": trend
                    })
            out.update(_flatten_rvr(rvr_entries))
            
            recent_codes = []
            for rw in _all_by_suffix(obs, "recentWeather"):
                code = _uri_code(rw)
                if code:
                    recent_codes.append(code)
            out["remarks"] = _append_recent_weather_to_remarks(out.get("remarks"), recent_codes)
        
        tf = _first_by_suffix(report, "trendForecast")
        if tf is not None:
            nil_reason = tf.attrib.get("nilReason")
            if isinstance(nil_reason, str) and nil_reason.rstrip("/").endswith("noSignificantChange"):
                out["trend_type"] = "NOSIG"
                out["trend"] = "NOSIG"
            else:
                tfx = _first_by_suffix(tf, "MeteorologicalAerodromeTrendForecast") or tf
                change = tfx.attrib.get("changeIndicator")
                if change == "TEMPORARY_FLUCTUATIONS":
                    trend_type = "TEMPO"
                elif change == "BECOMING":
                    trend_type = "BECMG"
                else:
                    trend_type = change if change else None
                parts = []
                if trend_type:
                    parts.append(trend_type)
                pv = _first_by_suffix(tfx, "prevailingVisibility")
                pv_val = _text_int(pv)
                if pv_val is not None:
                    parts.append(str(pv_val))
                wcode = _uri_code(_first_by_suffix(tfx, "weather"))
                if wcode:
                    parts.append(wcode)
                if parts:
                    out["trend_type"] = trend_type
                    out["trend"] = " ".join(parts)
        
        out["relative_humidity_perc"] = compute_relative_humidity(out["temp_c"], out["dewpoint_c"])
    
    out["issue_time_utc"] = _parse_utc_ntz(issue_time)
    out["observation_time_utc"] = _parse_utc_ntz(obs_time)
    
    if obs_time:
        dd, hh, mm = _parse_time_parts(obs_time)
        out["obs_day"] = dd
        out["obs_hour_utc"] = hh
        out["obs_minute_utc"] = mm
    
    return out
';
