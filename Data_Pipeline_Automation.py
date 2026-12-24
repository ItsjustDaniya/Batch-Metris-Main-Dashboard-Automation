import os
import time
import json
import calendar
import requests
import pandas as pd
import gspread
import re
from datetime import datetime
from zoneinfo import ZoneInfo
from gspread_dataframe import set_with_dataframe
from google.oauth2.service_account import Credentials
import traceback

# -------------------- START TIMER --------------------
start_time = time.time()

# -------------------- ENV & AUTH --------------------
METABASE_API_KEY = os.getenv("METABASE_API_KEY")
service_account_json = os.getenv("SERVICE_ACCOUNT_JSON")

if not METABASE_API_KEY or not service_account_json:
    raise ValueError("❌ Missing environment variables. Check GitHub secrets.")

# -------------------- GOOGLE AUTH --------------------
service_info = json.loads(service_account_json)
creds = Credentials.from_service_account_info(
    service_info,
    scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive"
    ]
)
gc = gspread.authorize(creds)

# -------------------- METABASE AUTH --------------------
METABASE_HEADERS = {
    'Content-Type': 'application/json',
    'x-api-key': METABASE_API_KEY
}

# -------------------- SHEET KEYS --------------------
SHEET_BATCH_REPORT    = '1D-nPNTKoma5mS6B5_gAH5vRWysoGbE6inPghK969n8A'
SHEET_PROJECTS_MAIN   = '1e9BxI2N6ms1hh_OdfHgktntxi41_2Y2Jv5Oo-WnQDAo'
SHEET_EVALUATIONS     = '1gUshIBjLIVh4CqhVACVirqkPuHx6muCZIvXcXRY9qG4'
SHEET_LECTURE_SUBJ    = '1QKoJUTCM_rz7y0DVh_xEwqV1aGGd9dPHcZaLxBUtpiU'
SHEET_MENTOR          = '1XQRBzWqhn5DkEypVfCUJzdG5Y0P94oztPpXP4IscIVA'
SHEET_NPS             = '1fK-H9xyW9h0dnO97GHc0i07x7JHVhAgfclywKZ7bA-4'
# In-class / post-class MCQ quizzes (card 6230 "DS - MCQS - Score") -> "MCQs" sheet, Assessments tab
# (the "MCQs - Assessments" Looker source). The service account needs Editor access on this sheet.
SHEET_MCQ             = '1OlOtzHe6fhiaMst4UAlI8aSdl9xwJCoLzPv060qJm4A'
MCQ_TAB               = 'Assessments'

# -------------------- UTILITIES --------------------
_CARD_CACHE = {}

_FAILED_CARDS = set()


def mb_post(card_url, max_tries=2):
    """Share one bounded retry budget per URL across this process."""
    if card_url in _FAILED_CARDS:
        raise RuntimeError(f"Card previously failed this run: {card_url}")
    if card_url in _CARD_CACHE:
        print(f"Cache hit: {card_url}")
        return _CARD_CACHE[card_url]
    try:
        return _fetch(card_url, max_tries)
    except Exception:
        _FAILED_CARDS.add(card_url)
        raise


def _fetch(card_url, max_tries):
    retryable = (
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError,
        requests.exceptions.ChunkedEncodingError,
    )
    for attempt in range(1, max_tries + 1):
        try:
            t0 = time.time()
            r = requests.post(card_url, headers=METABASE_HEADERS, timeout=(15, 300))
            if r.status_code in (429, 500, 502, 503, 504):
                raise requests.exceptions.HTTPError(f"HTTP {r.status_code}", response=r)
            r.raise_for_status()
            # Metabase returns HTTP 202/200 with an error object when the query itself fails
            try:
                body = r.json()
                if isinstance(body, dict) and (body.get("error") or body.get("status") == "failed"):
                    raise requests.exceptions.HTTPError(f"Metabase query error: {str(body.get('error'))[:300]}", response=r)
            except ValueError as exc:
                raise requests.exceptions.ChunkedEncodingError(f"Invalid JSON from {card_url}") from exc
            print(f"   ✅ {card_url.split('/api/card/')[-1].split('/')[0]} fetched in {time.time() - t0:.0f}s")
            if not isinstance(body, list) or not body:
                raise ValueError(f"Unexpected or empty card response: {card_url}")
            if any(not isinstance(row, dict) or not row for row in body):
                raise ValueError(f"Malformed rows: {card_url}")
            card = card_url.split("/api/card/")[-1].split("/")[0]
            required = {
                "8646": {"lecture_id", "lecture_date", "course_name", "program", "gem_status",
                         "batch_strength", "live_attendees", "overall_viewers", "recorded_viewers"},
                "6289": {"user_id", "gem_label"},
                "6031": {"lecture_id", "lecture_date", "course_name", "module_name"},
                "9192": {"lecture_id", "lecture_date"},
            }.get(card, set())
            if required and any(not required.issubset(row) for row in body):
                raise ValueError(f"Missing required fields on {card}")
            if card_url.split("/api/card/")[-1].split("/")[0] in {"8646", "6289"}:
                _CARD_CACHE[card_url] = r
            return r
        except retryable + (requests.exceptions.HTTPError,) as e:
            response = getattr(e, "response", None)
            print(f"Failed {card_url} attempt {attempt} in {time.time()-t0:.2f}s: {e}", flush=True)
            # A gateway timeout can leave the original query running upstream.
            if response is not None and response.status_code not in (429, 500, 502, 503):
                raise
            if attempt == max_tries:
                print(f"❌ Request failed for {card_url} after {max_tries} attempts: {e}")
                raise
            wait = 10 * attempt
            print(f"⏳ Attempt {attempt}/{max_tries} failed for {card_url}: {e.__class__.__name__}: {str(e)[:150]} — retrying in {wait}s")
            time.sleep(wait)
        except requests.exceptions.RequestException as e:
            print(f"❌ Request failed for {card_url}: {e}")
            raise

# Tabs whose number formats are reset before each write (stale formats were rounding values).
RESET_NUMBER_FORMAT_TABS = {"Lecture_Quality"}


def _publish(sheet, ws, df):
    """Load into a temporary tab. Commit values and remove stale cells atomically."""
    from uuid import uuid4
    if ws.title in {'Projects-1', 'Projects_view', 'Projects', 'Project_evaluations'}:
        # Keep existing Looker fields in position. Append only newly verified fields.
        previous = ws.row_values(1)
        if not df.columns.is_unique or len(previous) != len(set(previous)):
            raise ValueError(f'Duplicate column names on {ws.title}')
        ordered = [c for c in previous if c in df.columns]
        df = df[ordered + [c for c in df.columns if c not in ordered]]
    rows, cols = len(df) + 1, len(df.columns)
    stage = sheet.add_worksheet(title="_load_" + uuid4().hex, rows=rows, cols=cols)
    try:
        sheet.batch_update({"requests": [{"updateSheetProperties": {
            "properties": {"sheetId": stage.id, "hidden": True}, "fields": "hidden"}}]})
        set_with_dataframe(stage, df, include_index=False, include_column_header=True)
        if stage.row_values(1) != list(map(str, df.columns)):
            raise ValueError(f"Staging header mismatch on {ws.title}")
        ops = []
        for dimension, needed, current in (("ROWS", rows, ws.row_count),
                                           ("COLUMNS", cols, ws.col_count)):
            if needed > current:
                ops.append({"appendDimension": {"sheetId": ws.id, "dimension": dimension,
                                                "length": needed - current}})
        fields = "userEnteredValue"
        if ws.title in RESET_NUMBER_FORMAT_TABS:
            fields += ",userEnteredFormat.numberFormat"
        ops.append({"repeatCell": {"range": {"sheetId": ws.id}, "cell": {}, "fields": fields}})
        bounds = {"startRowIndex": 0, "startColumnIndex": 0,
                  "endRowIndex": rows, "endColumnIndex": cols}
        ops.append({"copyPaste": {"source": dict(bounds, sheetId=stage.id),
                                  "destination": dict(bounds, sheetId=ws.id),
                                  "pasteType": "PASTE_VALUES"}})
        if ws.title in {'Projects-1', 'Projects_view', 'Projects', 'Project_evaluations'}:
            for col, field in enumerate(df.columns):
                if field not in {'project_release_date', 'project_deadline_date', 'Submission Time 1', 'latest_feedback_month_year'}:
                    continue
                pattern = 'mmmm yyyy' if field == 'latest_feedback_month_year' else 'yyyy-mm-dd'
                ops.append({'repeatCell': {'range': dict(bounds, sheetId=ws.id, startRowIndex=1, startColumnIndex=col, endColumnIndex=col+1),
                    'cell': {'userEnteredFormat': {'numberFormat': {'type': 'DATE', 'pattern': pattern}}},
                    'fields': 'userEnteredFormat.numberFormat'}})
        ops.append({"deleteSheet": {"sheetId": stage.id}})
        sheet.batch_update({"requests": ops})
    except Exception:
        try:
            sheet.del_worksheet(stage)
        except Exception as cleanup:
            print(f"Check temporary tab {stage.title}: {cleanup}")
        raise
    if ws.row_values(1) != list(map(str, df.columns)):
        raise RuntimeError(f"Destination header mismatch on {ws.title}")


def _publish_mcq(sheet, ws, df):
    """Refresh the existing tab in batches without allocating a second grid."""
    rows, cols = len(df) + 1, len(df.columns)
    grid_rows, grid_cols = max(rows, ws.row_count), max(cols, ws.col_count)
    if (grid_rows, grid_cols) != (ws.row_count, ws.col_count):
        ws.resize(rows=grid_rows, cols=grid_cols)

    chunk_rows = 5000
    for start in range(0, len(df), chunk_rows):
        end = min(start + chunk_rows, len(df))
        for attempt in range(3):
            try:
                set_with_dataframe(
                    ws, df.iloc[start:end], row=1 if start == 0 else start + 2,
                    include_index=False, include_column_header=start == 0,
                    allow_formulas=False,
                )
                break
            except (gspread.exceptions.APIError, requests.exceptions.RequestException) as exc:
                code = getattr(getattr(exc, "response", None), "status_code", None)
                if attempt == 2 or code not in (None, 408, 429, 500, 502, 503, 504):
                    raise
                print(f"Retrying Assessments rows {start + 1}–{end}: {exc}")
                time.sleep(60 if code == 429 else 10 * (attempt + 1))
        if end == len(df) or end % 50000 == 0:
            print(f"Wrote {end}/{len(df)} rows for {ws.title}")
        if end < len(df):
            time.sleep(1.1)

    if ws.row_values(1)[:cols] != list(map(str, df.columns)):
        raise RuntimeError(f"Destination header mismatch on {ws.title}")
    # Clear the old tail only after every replacement batch has succeeded.
    stale = []
    if rows < grid_rows:
        stale.append({"startRowIndex": rows, "endRowIndex": grid_rows})
    if cols < grid_cols:
        stale.append({"endRowIndex": rows, "startColumnIndex": cols, "endColumnIndex": grid_cols})
    if stale:
        sheet.batch_update({"requests": [{"repeatCell": {
            "range": dict(bounds, sheetId=ws.id), "cell": {}, "fields": "userEnteredValue",
        }} for bounds in stale]})


def write_sheet(sheet_key, worksheet_name, df):
    if df is None or df.empty:
        raise RuntimeError(f"Empty output for {worksheet_name}")
    df = add_gem_status(df, worksheet_name)
    if sheet_key == SHEET_MCQ and worksheet_name == MCQ_TAB:
        sheet = gc.open_by_key(sheet_key)
        _publish_mcq(sheet, sheet.worksheet(worksheet_name), df)
        print(f"Updated {worksheet_name}: {len(df)} rows, header verified")
        return
    for attempt in range(1, 6):
        try:
            sheet = gc.open_by_key(sheet_key)
            _publish(sheet, sheet.worksheet(worksheet_name), df)
            print(f"Updated {worksheet_name}: {len(df)} rows, header verified")
            return
        except (gspread.exceptions.APIError, requests.exceptions.RequestException) as exc:
            code = getattr(getattr(exc, "response", None), "status_code", None)
            if attempt == 5 or code not in (None, 408, 429, 500, 502, 503, 504):
                raise
            print(f"Sheets retry {attempt} for {worksheet_name}: {exc}")
            time.sleep((60 if code == 429 else 10) * attempt)


def validate_response(response, card_id):
    data = response.json()
    if not isinstance(data, list) or not data:
        raise ValueError(f"Invalid card {card_id}")
    return data


def move_segment_cols_to_end(df):
    """Rename program / gem_status (from card 8646) and put them as the last columns."""
    df = df.rename(columns={'program': 'Program', 'gem_status': 'GEM Status'})
    cols = [c for c in ['Program', 'GEM Status'] if c in df.columns]
    return df[[c for c in df.columns if c not in cols] + cols]


# -------------------- GEM / NON-GEM TAG --------------------
# Every per-student tab gets a "GEM Status" column at the end (GEM / Non-GEM / Not tagged).
# Source: card 6289 (DS-Label mapping) -> gem_label (labels 728 / 729 on the AU enrolment).
_GEM_MAP = None
GEM_ID_COLUMNS = ['user_id', 'student_user_id', 'User ID', 'UserID', 'student_id', 'form_filled_by_user_id']


def get_gem_map():
    """user_id -> 'GEM' / 'Non-GEM', fetched once per run from card 6289."""
    global _GEM_MAP
    if _GEM_MAP is not None:
        return _GEM_MAP
    _GEM_MAP = {}
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6289/query/json')
        data = validate_response(r, '6289')
        if data:
            g = pd.DataFrame(data)
            if 'gem_label' in g.columns:
                g = g.dropna(subset=['gem_label'])
                g['user_id'] = pd.to_numeric(g['user_id'], errors='coerce')
                sort_col = next((c for c in ['au_start_date', 'AU_start_date'] if c in g.columns), None)
                if sort_col:
                    g = g.sort_values(sort_col, ascending=False)   # latest AU wins
                g = g.drop_duplicates('user_id')
                _GEM_MAP = dict(zip(g['user_id'], g['gem_label']))
        if not _GEM_MAP:
            raise RuntimeError("No tagged students returned")
        print(f"🏷️  GEM map loaded: {len(_GEM_MAP)} tagged students")
    except Exception as e:
        _GEM_MAP = None
        raise RuntimeError("GEM mapping unavailable; preserving existing sheet") from e
    return _GEM_MAP


def add_gem_status(df, worksheet_name=''):
    """Put a 'GEM Status' column at the end of any per-student table."""
    if df is None or df.empty:
        return df
    if 'gem_status' in df.columns and 'GEM Status' not in df.columns:
        df = df.rename(columns={'gem_status': 'GEM Status'})
    if 'GEM Status' not in df.columns:
        id_col = next((c for c in GEM_ID_COLUMNS if c in df.columns), None)
        if id_col is None:
            print(f"   ℹ️ {worksheet_name}: no student id column — GEM Status not added")
            return df
        gem = get_gem_map()
        df = df.copy()
        df['GEM Status'] = pd.to_numeric(df[id_col], errors='coerce').map(gem).fillna('Not tagged')
    # keep GEM Status as the last column
    return df[[c for c in df.columns if c != 'GEM Status'] + ['GEM Status']]

# -------------------- MONTH REPLACEMENTS --------------------
# Each month: add the new batch's full Metabase name here.
# DS batches follow the 'YYYY NN Month' pattern (NN keeps counting up: 46 = Oct 2026, 47 = Nov 2026, ...).
MONTH_REPLACEMENTS = {
    'Data Science Certification - December 2022': '2022 12 Dec',
    'Data Science Certification - January 2023': '2023 01 Jan',
    'Data Science Certification  - February 2023': '2023 02 Feb',
    'Data Science Certification  - March 2023': '2023 03 Mar',
    'Professional Certificate Course In Data Science - April 2023': '2023 04 April',
    'Professional Certificate Course In Data Science - September 2023': '2023 09 Sept',
    'Professional Certificate Course In Data Science - June 2023': '2023 06 June',
    'Professional Certificate Course In Data Science - July 2023': '2023 07 July',
    'Professional Certificate Course In Data Science - August 2023': '2023 08 Aug',
    'Professional Certificate Course In Data Science - May 2023': '2023 05 May',
    'Professional Certificate Course In Data Science - October 2023': '2023 10 Oct',
    'Professional Certificate Course In Data Science - November 2023': '2023 11 Nov',
    'Professional Certificate Course In Data Science - December 2023': '2023 12 Dec',
    'Professional Certificate Course In Data Science - January 2024': '2024 13 Jan',
    'Professional Certificate Course In Data Science - February 2024': '2024 14 Feb',
    'Professional Certificate Course In Data Science - March 2024': '2024 15 March',
    'Professional Certificate Course In Data Science - April 2024': '2024 16 April',
    'Professional Certificate Course In Data Science - May 2024': '2024 17 May',
    'Professional Certificate Course In Data Science - June 2024': '2024 18 June',
    'Professional Certificate Course In Data Science - July 2024': '2024 19 July',
    'Professional Certificate Course In Data Science - August 2024': '2024 20 Aug',
    'Professional Certificate Course In Data Science - September 2024': '2024 21 Sept',
    'Professional Certificate Course In Data Science - October 2024': '2024 22 Oct',
    'Certification in Advance Software Development October 2024': '2024 22 Oct ASD',
    'Professional Certificate Course In Data Science - November 2024': '2024 23 Nov',
    'Professional Certificate Course In Data Science - December 2024': '2024 24 Dec',
    'Professional Certificate Course In Data Science - January 2025': '2025 25 Jan',
    'Professional Certificate Course In Data Science - February 2025': '2025 26 Feb',
    'Professional Certificate Course In Data Science - March 2025': '2025 27 March',
    'Professional Certificate Course In Data Science - April 2025': '2025 28 April',
    'Professional Certificate Course In Data Science - May 2025': '2025 29 May',
    'Professional Certificate Course In Data Science & AI - June 2025': '2025 30 June',
    'Professional Certificate Course In Data Science - July 2025': '2025 31 July',
    'Professional Certificate Course In Data Science August 2025': '2025 32 August',
    'Professional Certificate Course In Data Science September 2025': '2025 33 September',
    'Professional Certificate Course In Data Science October 2025': '2025 34 October',
    'Professional Certificate Course In Data Science November 2025': '2025 35 November',
    'Professional Certificate Course In Data Science December 2025': '2025 36 December',
    'Professional Certificate Course In Data Science January 2026': '2026 37 January',
    'Professional Certificate Course In Data Science February 2026': '2026 38 Febraury',
    'Professional Certificate Course In Data Science March 2026': '2026 39 March',
    'Professional Certificate Course In Data Science April 2026': '2026 40 April',
    'Professional Certificate Course In Data Science May 2026' : '2026 41 May',
    'Professional Certificate Course In Data Science June 2026' : '2026 42 June',
    'Professional Certificate Course In Data Science July 2026' : '2026 43 July',
    'Professional Certificate Course In Data Science August 2026' : '2026 44 August',
    'Professional Certificate Course In Data Science September 2026' : '2026 45 September',
    'Professional Certificate Course In Data Science October 2026' : '2026 46 October',
    'Professional Certificate Course In Data Science November 2026' : '2026 47 November',
    'Professional Certificate Course In Data Science December 2026' : '2026 48 December',
    'DS Xcelerate AU':'DS Xcelerate',
    'ASD Xcelerate AU':'ASD Xcelerate',
    'Agentic AI AU':'Agentic AI',
    'Agentic AI AU - March 2026':'Agentic AI AU - March 2026',
    'Agentic AI AU - April 2026':'Agentic AI AU - April 2026' , 
    'Agentic AI AU - May 2026':'Agentic AI AU - May 2026',
    'Agentic Generalist Course':'Agentic Generalist Course',
    'Agentic AI AU - June 2026':'Agentic AI AU - June 2026',
    'Agentic AI Generalist AU - June 2026':'Agentic AI Generalist AU - June 2026', 
    'Agentic AI AU - July 2026':'Agentic AI AU - July 2026',
    'Agentic AI AU - August 2026':'Agentic AI AU - August 2026',
    'Agentic AI - Generalist AU - Aug 2026':'Agentic AI - Generalist AU - Aug 2026',
    'Agentic AI AU - September 2026':'Agentic AI AU - September 2026',
    'Agentic AI AU - October 2026':'Agentic AI AU - October 2026',
    'Agentic AI AU - November 2026':'Agentic AI AU - November 2026',
    'Agentic AI AU - December 2026':'Agentic AI AU - December 2026'


}


def apply_month_replacements(series):
    """Apply month name replacements to a pandas Series"""
    def replace_month(match):
        return MONTH_REPLACEMENTS.get(match.group(0), match.group(0))
    # Sort keys longest-first so specific batch names (e.g. 'Agentic AI AU - March 2026')
    # match before their shorter prefixes (e.g. 'Agentic AI AU'). Regex alternation is
    # leftmost-match, not longest-match, so without this the prefix wins and truncates
    # the value, causing it to be dropped by the NPS batch filter.
    pattern = '|'.join(sorted(map(re.escape, MONTH_REPLACEMENTS.keys()), key=len, reverse=True))
    return series.str.replace(pattern, replace_month, regex=True)


def keep_nps_batch(name):
    """Decide whether a (replaced) batch name belongs in NPS_NEW.

    Replaces the old hardcoded batches_to_retain list, which had to be edited
    every month (October 2026 was missing, so its NPS rows were silently dropped).
    Keeps:
      - DS batches numbered 25+ ('2025 25 Jan' onwards, incl. all future months)
      - every Agentic AI / Agentic Generalist batch
    Excludes DS Xcelerate, ASD Xcelerate, 2024 and older batches, and any
    name that wasn't mapped in MONTH_REPLACEMENTS.
    """
    if not isinstance(name, str):
        return False
    m = re.match(r'^\d{4} (\d+) ', name)
    if m:
        return int(m.group(1)) >= 25
    return name.startswith('Agentic')

# -------------------- SECTION 1: NPS --------------------
def run_nps():
    print("\n📌 Running: NPS")
    
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/9452/query/json')
        data = validate_response(r, '9452')
        if not data:
            print("⚠️ Card 9452 returned NO data — skipping write. Check the card in Metabase.")
            raise RuntimeError("Missing upstream data")
        
        df = pd.DataFrame(data)
        print(f"📊 Fetched {len(df)} NPS records")
        
        df = df.rename(columns={'course_name': 'Batch'})
        df['admin_unit_name'] = apply_month_replacements(df['admin_unit_name'])

        # --- DIAGNOSTIC: batch names that are being dropped (helps spot unmapped new batches) ---
        all_batches = set(df['admin_unit_name'].dropna().unique())
        dropped = sorted(b for b in all_batches if not keep_nps_batch(b))
        if dropped:
            print(f"ℹ️ NPS batches excluded by filter: {dropped}")

        df = df[df['admin_unit_name'].apply(keep_nps_batch)].copy()
        print(f"📊 {len(df)} NPS records after batch filter")
        df['form_fill_date'] = pd.to_datetime(df['form_fill_date'])

        def get_month_bucket(date):
            if pd.isnull(date):
                return None
            month_abbr = date.strftime('%b')
            year = date.year
            if date.day <= 15:
                return f"{month_abbr}-{year} (1-15)"
            else:
                last_day = calendar.monthrange(year, date.month)[1]
                return f"{month_abbr}-{year} (16-{last_day})"

        def categorize_nps(rating):
            if pd.isna(rating):
                return None
            try:
                rating = float(rating)
            except (ValueError, TypeError):
                return None
            if rating >= 9:
                return "Promoter"
            elif rating >= 7:
                return "Passive"
            else:
                return "Detractor"

        def determine_sentiment(current_category, previous_category):
            if pd.isna(current_category) or pd.isna(previous_category):
                return "No Change"
            if current_category == previous_category:
                return "No Change"
            transitions = {
                ("Promoter", "Passive"): "Promoter → Passive",
                ("Promoter", "Detractor"): "Promoter → Detractor",
                ("Passive", "Promoter"): "Passive → Promoter",
                ("Detractor", "Promoter"): "Detractor → Promoter",
                ("Passive", "Detractor"): "Passive → Detractor",
                ("Detractor", "Passive"): "Detractor → Passive",
            }
            return transitions.get((previous_category, current_category), "No Change")

        df['month_bucket'] = df['form_fill_date'].apply(get_month_bucket)
        df = df.sort_values(['user_id', 'form_fill_date'])
        df['current_nps_category'] = df['nps_rating'].apply(categorize_nps)
        df['previous_nps_rating'] = df.groupby('user_id')['nps_rating'].shift(1)
        df['previous_nps_category'] = df['previous_nps_rating'].apply(categorize_nps)
        df['sentiment'] = df.apply(
            lambda row: determine_sentiment(row['current_nps_category'], row['previous_nps_category']), axis=1
        )
        df.loc[df['previous_nps_category'].isna(), 'sentiment'] = 'No Previous'

        write_sheet(SHEET_NPS, "NPS_NEW", df)
        
    except Exception as e:
        print(f"❌ Error in run_nps: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 2: PROJECTS VIEW --------------------
def project_export(fixed, random, labels):
    data = pd.concat([fixed, random], ignore_index=True).rename(columns={'User ID': 'user_id'})
    key = ['user_id', 'course_id', 'project_assignment_id']
    if data[key].isna().any().any() or data.duplicated(key).any():
        raise ValueError('Invalid or duplicate project keys. Check the Metabase source before publishing.')
    au = pd.DataFrame(labels)[['user_id', 'au_cum_id', 'label', 'gem_label']]
    data = data.merge(au, on=['user_id', 'au_cum_id'], how='left', validate='many_to_one')
    data.rename(columns={'mapped_au_batch': 'au_batch_name', 'mapped_au_start': 'au_start_date',
                         'gem_label': 'GEM Status'}, inplace=True)
    data['GEM Status'] = data['GEM Status'].fillna('Not tagged')
    data['project_key'] = data[key].astype('int64').astype(str).agg(':'.join, axis=1)
    print(f'Validated {len(data)} unique student-course-assignment records')
    return data


def projects_since_2025(frame: pd.DataFrame) -> pd.DataFrame:
    """Keep only Projects-1 records belonging to 2025+ student cohorts.

    au_start_date is the mapped student AU (intake) start date, NOT the
    submission date. If it is unavailable, use the explicitly stated year in
    au_batch_name. Never infer student eligibility from a project timestamp.
    An explicitly pre-2025 AU or displayed module batch is also excluded,
    including cohorts spanning 2024 and 2025.
    """
    min_year = 2025
    if not {'au_start_date', 'au_batch_name'}.intersection(frame.columns):
        raise ValueError("Missing student AU cohort fields. Projects-1 left unchanged.")

    full_year = re.compile(r'(?<!\d)(?:19|20)\d{2}(?!\d)')
    month = (
        r'jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|'
        r'jun(?:e)?|jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|'
        r'oct(?:ober)?|nov(?:ember)?|dec(?:ember)?'
    )
    short_year = re.compile(
        rf"(?<![a-z])(?:{month})[\s.'’/_–—-]+(?:[ab][\s.'’/_–—-]+)?(\d{{2}})(?!\d)",
        re.IGNORECASE,
    )

    def cohort_label_year(value):
        if pd.isna(value):
            return None
        name = str(value).strip()
        years = [int(y) for y in full_year.findall(name)]
        years.extend(2000 + int(y) for y in short_year.findall(name))
        return min(years) if years else None

    def cohort_date_year(value):
        if pd.isna(value):
            return None
        # Parse scalar values without UTC conversion: retain the calendar year
        # in the AU start date rather than shifting midnight across a year boundary.
        date = pd.to_datetime(str(value).strip(), errors='coerce')
        return int(date.year) if pd.notna(date) else None

    def year_column(field, parser):
        if field not in frame.columns:
            return pd.Series(pd.NA, index=frame.index, dtype='Int64')
        # Parse distinct values once, then map back to all rows.
        values = frame[field]
        lookup = {value: parser(value) for value in values.dropna().unique()}
        return pd.to_numeric(values.map(lookup), errors='coerce').astype('Int64')

    au_start_year = year_column('au_start_date', cohort_date_year)
    au_name_year = year_column('au_batch_name', cohort_label_year)
    module_batch_year = year_column('Batch', cohort_label_year)

    # AU start date is authoritative; explicit AU name is a fallback only.
    intake_year = au_start_year.fillna(au_name_year)
    # Fail closed for unidentified original cohorts. An explicit older year
    # in either batch label vetoes inclusion, even with a newer intake date.
    keep = (
        intake_year.ge(min_year).fillna(False)
        & (au_name_year.isna() | au_name_year.ge(min_year))
        & (module_batch_year.isna() | module_batch_year.ge(min_year))
    )
    result = frame.loc[keep].copy()
    if result.empty:
        raise ValueError("No verified 2025+ student cohorts. Projects-1 left unchanged.")

    print(
        f"Projects-1: keeping {len(result):,} of {len(frame):,} rows by student cohort; "
        f"excluded {int((~keep).sum()):,} rows "
        f"({int(intake_year.isna().sum()):,} with unknown intake year)"
    )
    return result.reset_index(drop=True)

def run_projects_view():
    print("\n📌 Running: Projects View")
    
    try:
        r1 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6959/query/json')
        time.sleep(1)
        r2 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6960/query/json')
        time.sleep(1)
        r3 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6289/query/json')

        data1 = validate_response(r1, '6959')
        data2 = validate_response(r2, '6960')
        data3 = validate_response(r3, '6289')
        
        if not data1 or not data2 or not data3:
            raise RuntimeError("One or more API responses are empty")

        df1 = pd.DataFrame(data1)
        df2 = pd.DataFrame(data2)
        concatenated_df = project_export(df1, df2, data3)
        projects_view = concatenated_df.copy()
        projects_view['au_batch_name'] = apply_month_replacements(projects_view['au_batch_name'])

        # Also update Projects-1 (full concatenated with datetime cols)
        
        concatenated_df['Submission Time'] = pd.to_datetime(concatenated_df['Submission Time'])
        concatenated_df['latest_feedback_given_time'] = pd.to_datetime(concatenated_df['latest_feedback_given_time'])
        concatenated_df['project_deadline_date'] = pd.to_datetime(concatenated_df['project_deadline_date'])
        concatenated_df['latest_feedback_month_year'] = concatenated_df['latest_feedback_given_time'].dt.strftime('%B %Y')

        # # Also update Projects-1 (full concatenated with datetime cols)
        # concatenated_df['Submission Time'] = pd.to_datetime(concatenated_df['Submission Time'], utc=True).dt.tz_convert('Asia/Kolkata')
        # concatenated_df['latest_feedback_given_time'] = pd.to_datetime(concatenated_df['latest_feedback_given_time'], utc=True).dt.tz_convert('Asia/Kolkata')
        # concatenated_df['project_deadline_date'] = pd.to_datetime(concatenated_df['project_deadline_date'], utc=True).dt.tz_convert('Asia/Kolkata')

        pending = concatenated_df['Submission Status'].eq('Submitted') & concatenated_df['Evaluation Status'].eq('Not Evaluated')
        attempts = pd.to_numeric(concatenated_df['number_of_submissions'], errors='raise')
        if concatenated_df.loc[pending & attempts.le(1), 'marks_obtained'].notna().any():
            raise ValueError('Pending first attempt has a score')
        concatenated_df['re_evaluation_flag'] = 0
        concatenated_df.loc[pending & attempts.gt(1), 're_evaluation_flag'] = 1
        concatenated_df.loc[pending & attempts.eq(1), 're_evaluation_flag'] = 2
        print('Pending first / repeat:', int((pending & attempts.eq(1)).sum()), int((pending & attempts.gt(1)).sum()))

        write_sheet(SHEET_PROJECTS_MAIN, "Projects_view", projects_view)
        write_sheet(SHEET_PROJECTS_MAIN, "Projects-1", projects_since_2025(concatenated_df))
        
    except Exception as e:
        print(f"❌ Error in run_projects_view: {e}")
        traceback.print_exc()
        raise

# Verified completed lectures (24-Dec-2026), not future schedule assumptions.
PHOENIX_BATCH = 'Spreadsheet - Phoenix Module'
DEC_B_BATCH = 'DS Spreadsheets - December 2026 - B'
LECTURE_CANARIES = {
    DEC_B_BATCH: {79622},
    PHOENIX_BATCH: {40893, 40895, 40896, 40897, 40898, 40899, 40900, 40901, 40902, 40903},
}
LECTURE_MODULES = {DEC_B_BATCH: 'DS 02 Spreadsheets', PHOENIX_BATCH: PHOENIX_BATCH}
_LECTURE_ATTENDANCE_FRAME = None


def _lecture_ids(frame, batch, batch_col='course_name'):
    values = frame.loc[frame[batch_col].eq(batch), 'lecture_id']
    return set(pd.to_numeric(values, errors='coerce').dropna().astype('int64'))


def _fresh_batch_rows(card_id, batch, source_columns):
    """Use Metabase's ignore_cache option only on a small, explicitly filtered result.
    Keep the full unfiltered export endpoint to avoid the regular query row limit.
    """
    base = f'https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/{card_id}'
    meta = requests.get(base, headers=METABASE_HEADERS, timeout=(15, 60))
    meta.raise_for_status()
    card = meta.json()
    tag_target = ['dimension', ['template-tag', 'Batch']]
    parameter = next((p for p in card.get('parameters', []) if p.get('target') == tag_target), None)
    if parameter is None:
        query = card.get('dataset_query', {})
        native = query.get('native', {})
        tags = native.get('template-tags', {}) if isinstance(native, dict) else {}
        if not tags:
            stages = query.get('stages', [])
            tags = stages[-1].get('template-tags', {}) if stages else {}
        tag = tags.get('Batch', {})
        if tag.get('type') != 'dimension' or not tag.get('widget-type'):
            raise RuntimeError(f'Cannot verify Batch field filter for card {card_id}')
        parameter = {'type': tag['widget-type'], 'target': tag_target}
        if tag.get('id'):
            parameter['id'] = tag['id']
    p = {k: parameter[k] for k in ('id', 'type', 'target') if k in parameter}
    p['value'] = [batch]
    result = requests.post(
        base + '/query', headers=METABASE_HEADERS, timeout=(15, 300),
        json={'ignore_cache': True, 'parameters': [p]},
    )
    result.raise_for_status()
    payload = result.json()
    if payload.get('status') != 'completed':
        raise RuntimeError(f'Fresh batch query did not complete for card {card_id}: {batch}')
    data = payload.get('data', {})
    columns = [column.get('name') for column in data.get('cols', [])]
    rows = data.get('rows', [])
    if not rows or len(columns) != len(set(columns)) or not set(source_columns).issubset(columns):
        raise RuntimeError(f'Empty or incompatible fresh batch result for card {card_id}: {batch}')
    fresh = pd.DataFrame(rows, columns=columns).reindex(columns=source_columns)
    if not fresh['course_name'].eq(batch).all():
        raise RuntimeError(f'Fresh query returned unexpected cohorts for card {card_id}: {batch}')
    # Result API can return an ISO timestamp for DATE; export uses YYYY-MM-DD.
    fresh['lecture_date'] = pd.to_datetime(fresh['lecture_date'], errors='raise').dt.strftime('%Y-%m-%d')
    fresh['lecture_id'] = pd.to_numeric(fresh['lecture_id'], errors='raise').astype('int64')
    return fresh


def ensure_lecture_coverage(frame, card_id):
    """Detect missing canaries; repair a stale export with a scoped fresh query."""
    for batch, expected in LECTURE_CANARIES.items():
        present = _lecture_ids(frame, batch)
        missing = expected - present
        if missing:
            print(f'⚠️ Card {card_id}: {batch} missing verified lecture IDs {sorted(missing)}; fetching fresh batch')
            fresh = _fresh_batch_rows(card_id, batch, list(frame.columns))
            fresh_ids = _lecture_ids(fresh, batch)
            # Never replace a batch with a limited, partial or inconsistent result.
            if not (expected | present).issubset(fresh_ids):
                raise RuntimeError(f'Fresh query still incomplete for card {card_id}: {batch}; preserving existing sheet')
            frame = pd.concat([frame.loc[~frame['course_name'].eq(batch)], fresh], ignore_index=True)
        cohort = frame.loc[frame['course_name'].eq(batch)]
        latest = pd.to_datetime(cohort['lecture_date'], errors='coerce').max()
        print(f'✅ Card {card_id}: {batch}, {len(_lecture_ids(frame, batch))} lectures, latest {latest}')
    return frame


def assert_report_coverage(frame, batch_col='course_name', module_col='module_name'):
    for batch, expected in LECTURE_CANARIES.items():
        cohort = frame.loc[frame[batch_col].eq(batch) & frame[module_col].eq(LECTURE_MODULES[batch])]
        missing = expected - _lecture_ids(cohort, batch, batch_col)
        if missing:
            raise RuntimeError(f'Output missing verified lectures {sorted(missing)} for {batch}; preserving existing sheet')
        print(f'✅ Output coverage: {batch}, {len(_lecture_ids(cohort, batch, batch_col))} lectures')


def merge_lecture_quality(attendance, ratings):
    """Only the two affected cohorts retain attendance rows without a rating."""
    special = attendance['course_name'].isin(LECTURE_CANARIES)
    regular = attendance.loc[~special].merge(ratings, on=['lecture_id', 'lecture_date'], how='inner')
    targeted = attendance.loc[special].merge(ratings, on=['lecture_id', 'lecture_date'], how='left')
    return pd.concat([regular, targeted], ignore_index=True)


# -------------------- SECTION 3: LECTURES DATA --------------------
def run_lectures():
    global _LECTURE_ATTENDANCE_FRAME
    print("\n📌 Running: Lectures Data")
    
    try:
        r1 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6031/query/json')
        time.sleep(1)
        r2 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/8646/query/json')

        data1 = validate_response(r1, '6031')
        data2 = validate_response(r2, '8646')
        
        if not data1 or not data2:
            raise RuntimeError("One or more API responses are empty")

        df = ensure_lecture_coverage(pd.DataFrame(data1), '6031')
        df1 = ensure_lecture_coverage(pd.DataFrame(data2), '8646')
        _LECTURE_ATTENDANCE_FRAME = df1.copy()

        print(f"📊 df: {len(df)}, df1: {len(df1)}")
        keys = ['lecture_id', 'lecture_date', 'course_name']
        unmatched = df1[keys].drop_duplicates().merge(df[keys].drop_duplicates(), on=keys, how='left', indicator=True)
        absent = unmatched.loc[unmatched['_merge'].eq('left_only')]
        print(f"📊 Attendance lectures without calendar match: {len(absent)}; latest {absent['lecture_date'].max() if len(absent) else 'none'}")
        df2 = pd.merge(df, df1, on=keys, how='inner')
        print(f"📊 After merge: {len(df2)}")
        assert_report_coverage(df2)

        # Missing historical instructor/feedback metrics are blank, not zero scores.
        # All other batches retain their established fill behavior.
        phoenix = df2['course_name'].eq(PHOENIX_BATCH)
        df2 = pd.concat([df2.loc[~phoenix].fillna(0), df2.loc[phoenix]], axis=0).sort_index()
        df2 = df2.dropna(subset=['module_name'])

        phase_2_modules = ['DS 05 Python', 'DS 06 EDA 1', 'DS 07 EDA 2']
        phase_3_modules = ['DS 08 ML 1 (old)', 'DS 09 ML 2', 'DS MLOPS']
        df2['module_group'] = df2['module_name'].apply(
            lambda x: 'Phase 2' if x in phase_2_modules
                      else 'Phase 3' if x in phase_3_modules
                      else x
        )
        df2 = df2.rename(columns={'course_name': 'Batch', 'module_name': 'Module'})
        df2 = move_segment_cols_to_end(df2)
        write_sheet(SHEET_BATCH_REPORT, "Batch_Report", df2)
        
    except Exception as e:
        print(f"❌ Error in run_lectures: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 4: ASSIGNMENT QUESTIONS BUCKET --------------------
def run_assignment_questions_bucket():
    print("\n📌 Running: Assignment Questions Bucket")
    
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/7939/query/json')
        data = validate_response(r, '7939')
        if not data:
            raise RuntimeError("Missing upstream data")
        
        df = pd.DataFrame(data)
        print(f"📊 Fetched {len(df)} records")
        
        df = df.fillna(0)
        df = df.rename(columns={'batch_name': 'Batch', 'module_name': 'Module'})
        write_sheet(SHEET_PROJECTS_MAIN, "Assignments_questions_bucket", df)
        
    except Exception as e:
        print(f"❌ Error in run_assignment_questions_bucket: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 5: PROJECTS RAW --------------------
def run_projects_raw():
    print("\n📌 Running: Projects Raw")
    
    try:
        r1 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6241/query/json')
        time.sleep(1)
        r2 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6242/query/json')
        time.sleep(1)
        r3 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6289/query/json')

        data1 = validate_response(r1, '6241')
        data2 = validate_response(r2, '6242')
        data3 = validate_response(r3, '6289')
        
        if not data1 or not data2 or not data3:
            raise RuntimeError("One or more API responses are empty")

        df1 = pd.DataFrame(data1)
        df2 = pd.DataFrame(data2)
        screened_df_1 = project_export(df1, df2, data3)
        screened_df_1['Submission Time'] = pd.to_datetime(screened_df_1['Submission Time'])
        screened_df_1['latest_feedback_given_time'] = pd.to_datetime(screened_df_1['latest_feedback_given_time'])
        screened_df_1['project_deadline_date'] = pd.to_datetime(screened_df_1['project_deadline_date'])

        write_sheet(SHEET_PROJECTS_MAIN, "Projects", screened_df_1)
        
    except Exception as e:
        print(f"❌ Error in run_projects_raw: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 6: PROJECT EVALUATIONS --------------------
def run_project_evaluations():
    print("\n📌 Running: Project Evaluations")
    
    try:
        r1 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6578/query/json')
        time.sleep(1)
        r2 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6579/query/json')

        data1 = validate_response(r1, '6578')
        data2 = validate_response(r2, '6579')
        
        if not data1 or not data2:
            raise RuntimeError("One or more API responses are empty")

        df1 = pd.DataFrame(data1)
        df2 = pd.DataFrame(data2)
        
        print(f"📊 df1: {len(df1)}, df2: {len(df2)}")
        
        df = pd.concat([df1, df2], axis=0, ignore_index=True)

        df['Submission Time'] = pd.to_datetime(df['Submission Time'])
        df['feedback_given_time'] = pd.to_datetime(df['feedback_given_time'])

        if df['submission_id'].isna().any() or df['submission_id'].duplicated().any():
            raise ValueError('Invalid or duplicate submission ID in source. Retaining prior export.')
        evaluated = df['Evaluation Status'].eq('Evaluated')
        if (evaluated != df['feedback_given_time'].notna()).any() or df.loc[~evaluated, 'marks_submission_level'].notna().any():
            raise ValueError('Evaluation status differs from completed feedback')
        filtered_df = df.rename(columns={'User ID': 'user_id'})
        print('Evaluated / pending:', int(evaluated.sum()), int((~evaluated).sum()))

        write_sheet(SHEET_EVALUATIONS, "Project_evaluations", filtered_df)
        
    except Exception as e:
        print(f"❌ Error in run_project_evaluations: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 7: LECTURE QUALITY --------------------
def run_lecture_quality():
    print("\n📌 Running: Lecture Quality")
    
    try:
        r1 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/8646/query/json')
        time.sleep(1)
        r2 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/9192/query/json')
        time.sleep(1)
        r3 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/9166/query/json')

        data1 = validate_response(r1, '8646')
        data2 = validate_response(r2, '9192')
        data3 = validate_response(r3, '9166')
        
        if not data1 or not data2 or not data3:
            raise RuntimeError("One or more API responses are empty")

        df1 = (_LECTURE_ATTENDANCE_FRAME.copy() if _LECTURE_ATTENDANCE_FRAME is not None
               else ensure_lecture_coverage(pd.DataFrame(data1), '8646'))
        df2 = pd.DataFrame(data2)
        
        print(f"📊 df1: {len(df1)}, df2: {len(df2)}")
        
        # Validate merge keys
        if 'lecture_id' not in df1.columns or 'lecture_id' not in df2.columns:
            raise RuntimeError("❌ Missing 'lecture_id' column for merge")
        if 'lecture_date' not in df1.columns or 'lecture_date' not in df2.columns:
            raise RuntimeError("❌ Missing 'lecture_date' column for merge")

        df3 = merge_lecture_quality(df1, df2)
        print(f"📊 After first merge: {len(df3)}")
        
        if df3.empty:
            raise RuntimeError("⚠️ No matching records after merge")
        
        df4 = df3.rename(columns={'course_name': 'Batch', 'lecture_date': 'date'})

        df_in_class = pd.DataFrame(data3)
        df_in_class = df_in_class.rename(columns={'batch_name': 'Batch', 'release_date': 'date'})

        df5 = pd.merge(df4, df_in_class, on=['Batch', 'date'], how='left')
        # Identity is verified even when no instructor-rating or release row exists.
        for batch, module in LECTURE_MODULES.items():
            mask = df5['Batch'].eq(batch)
            if batch == PHOENIX_BATCH:
                df5.loc[mask, 'module_name'] = module
            else:
                df5.loc[mask & (df5['module_name'].isna() | df5['module_name'].eq('')), 'module_name'] = module
            if 'batch_name' in df5.columns:
                df5.loc[mask & df5['batch_name'].isna(), 'batch_name'] = batch
        assert_report_coverage(df5, batch_col='Batch')
        print(f"📊 Final shape: {len(df5)}")
        
        df5 = move_segment_cols_to_end(df5)
        write_sheet(SHEET_BATCH_REPORT, "Lecture_Quality", df5)
        
    except Exception as e:
        print(f"❌ Error in run_lecture_quality: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 8: LECTURE SUBJECTIVE FEEDBACK --------------------
def run_lecture_subjective_feedback():
    print("\n📌 Running: Lecture Subjective Feedback")
    
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/5037/query/json')
        data = validate_response(r, '5037')
        if not data:
            raise RuntimeError("Missing upstream data")
        
        df = pd.DataFrame(data)
        print(f"📊 Fetched {len(df)} records")
        
        write_sheet(SHEET_LECTURE_SUBJ, "Lecture_Subjective_Feedback", df)
        
    except Exception as e:
        print(f"❌ Error in run_lecture_subjective_feedback: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 9: MENTOR SESSIONS --------------------
def run_mentor_sessions():
    print("\n📌 Running: Mentor Sessions")
    
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6161/query/json')
        data = validate_response(r, '6161')
        if not data:
            raise RuntimeError("Missing upstream data")
        
        df = pd.DataFrame(data)
        print(f"📊 Fetched {len(df)} records")
        
        df = df.rename(columns={'batch': 'Batch'})
        df['week_view'] = pd.to_datetime(df['week_view'])
        write_sheet(SHEET_MENTOR, "Mentor_sessions", df)
        
    except Exception as e:
        print(f"❌ Error in run_mentor_sessions: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 10: MENTOR GROUP SESSIONS --------------------
def run_mentor_group_sessions():
    print("\n📌 Running: Mentor Group Sessions")
    
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6184/query/json')
        data = validate_response(r, '6184')
        if not data:
            raise RuntimeError("Missing upstream data")
        
        df = pd.DataFrame(data)
        print(f"📊 Fetched {len(df)} records")
        
        df = df.rename(columns={'batch': 'Batch', 'Mentor Name': 'mentor_name'})
        write_sheet(SHEET_MENTOR, "Mentor_group_sessions", df)
        
    except Exception as e:
        print(f"❌ Error in run_mentor_group_sessions: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 11: MENTOR SLOTS + MENTOR BATCH --------------------
def run_mentor_slots_and_batch():
    print("\n📌 Running: Mentor Slots & Mentor-Batch")
    
    try:
        r3 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/7019/query/json')
        time.sleep(1)
        r6 = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/7941/query/json')
        
        data3 = validate_response(r3, '7019')
        data6 = validate_response(r6, '7941')
        
        if not data3 or not data6:
            raise RuntimeError("One or more API responses are empty")
        
        df3 = pd.DataFrame(data3)
        df6 = pd.DataFrame(data6)
        
        print(f"📊 df3: {len(df3)}, df6: {len(df6)}")
        
        df3['date'] = pd.to_datetime(df3['date'])

        df5 = pd.merge(df6, df3, on=['mentor_id', 'mentor_name'], how='left')
        df5 = df5.fillna(0)
        write_sheet(SHEET_MENTOR, "Mentor_slots", df3)
        write_sheet(SHEET_MENTOR, "Mentor-Batch", df5)
        
    except Exception as e:
        print(f"❌ Error in run_mentor_slots_and_batch: {e}")
        traceback.print_exc()
        raise

# -------------------- SECTION 12: MENTOR CSAT --------------------
def run_mentor_csat():
    print("\n📌 Running: Mentor CSAT")
    
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6167/query/json')
        data = validate_response(r, '6167')
        if not data:
            raise RuntimeError("Missing upstream data")
        
        df = pd.DataFrame(data)
        print(f"📊 Fetched {len(df)} records")
        
        df = df.rename(columns={'batch': 'Batch', 'Mentor Name': 'mentor_name'})
        write_sheet(SHEET_MENTOR, "Mentor_CSAT", df)
        
    except Exception as e:
        print(f"❌ Error in run_mentor_csat: {e}")
        traceback.print_exc()
        raise

# -------------------- MCQ QUIZZES (card 6230) --------------------
def run_mcq_assessments():
    print("\n📌 Running: MCQ Assessments")
    if not SHEET_MCQ or not MCQ_TAB:
        raise RuntimeError("Missing SHEET_MCQ or MCQ_TAB")
    try:
        r = mb_post('https://metabase-lierhfgoeiwhr.newtonschool.co/api/card/6230/query/json')
        data = validate_response(r, '6230')
        if not data:
            raise RuntimeError("Missing upstream data")
        df = pd.DataFrame(data)
        print(f"📊 Fetched {len(df)} records")
        # same field names the Looker source already uses
        df = df.rename(columns={'lu_batch_name': 'Batch', 'module_name': 'Module', 'Date': 'date'})
        cols = ['user_id', 'student_name', 'Batch', 'admin_unit_name', 'contest_id', 'contest_name', 'date',
                'Module', 'total_qs', 'marked_qs', 'correct_qs', 'obtained_numerator', 'module_denominator',
                'module_wise_score']
        df = df[[c for c in cols if c in df.columns] + [c for c in df.columns if c not in cols]]
        write_sheet(SHEET_MCQ, MCQ_TAB, df)
    except Exception as e:
        print(f"❌ Error in run_mcq_assessments: {e}")
        traceback.print_exc()
        raise

# -------------------- MAIN: RUN ALL --------------------
if __name__ == "__main__":
    print("🚀 Starting Data Pipeline Automation...")
    print(f"📅 Start time: {datetime.now(ZoneInfo('Asia/Kolkata')).strftime('%d-%b-%Y %H:%M:%S IST')}\n")

    tasks = [
        ("NPS",                         run_nps),
        ("Projects View",               run_projects_view),
        ("Lectures Data",               run_lectures),
        ("Assignment Questions Bucket", run_assignment_questions_bucket),
        ("Projects Raw",                run_projects_raw),
        ("Project Evaluations",         run_project_evaluations),
        ("Lecture Quality",             run_lecture_quality),
        ("Lecture Subjective Feedback", run_lecture_subjective_feedback),
        ("Mentor Sessions",             run_mentor_sessions),
        ("Mentor Group Sessions",       run_mentor_group_sessions),
        ("Mentor Slots & Batch",        run_mentor_slots_and_batch),
        ("Mentor CSAT",                 run_mentor_csat),
        ("MCQ Assessments",             run_mcq_assessments),
    ]

    success_count = 0
    failed_tasks = []

    for name, fn in tasks:
        try:
            fn()
            success_count += 1
        except Exception as e:
            print(f"❌ Error in {name}: {e}")
            failed_tasks.append(name)

    # Summary
    print("\n" + "="*60)
    print("📊 EXECUTION SUMMARY")
    print("="*60)
    print(f"✅ Successful: {success_count}/{len(tasks)}")
    if failed_tasks:
        print(f"❌ Failed: {len(failed_tasks)}")
        print(f"   Tasks: {', '.join(failed_tasks)}")
    
    current_time = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%d-%b-%Y %H:%M:%S IST")
    print(f"\n📅 End time: {current_time}")

    end_time = time.time()
    mins, secs = divmod(end_time - start_time, 60)
    print(f"⏱️  Total execution time: {int(mins)}m {int(secs)}s")
    
    if failed_tasks:
        print("\n⚠️  Pipeline completed with errors")
        raise SystemExit(1)
    else:
        print("\n🎯 Data Pipeline Automation completed successfully!")

