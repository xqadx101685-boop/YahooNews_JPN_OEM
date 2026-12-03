import os
import json
import time
import re
import random
from datetime import datetime, timedelta, timezone
from typing import List, Tuple, Optional, Set, Dict, Any
import sys
from urllib.parse import urlparse, parse_qs, urlunparse, urlencode

import gspread
from oauth2client.service_account import ServiceAccountCredentials
from bs4 import BeautifulSoup
import requests
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.chrome.options import Options
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.by import By

# --- Gemini API 関連 (v1.0 SDK) ---
from google import genai
from google.genai import types
from google.api_core.exceptions import ResourceExhausted

# --- コメント収集用モジュールのインポート ---
import comment_scraper
# ------------------------------------

print("=== 実行開始しました ===", flush=True)
sys.stdout.flush()

# ====== 設定 ======
SHARED_SPREADSHEET_ID = os.environ.get("SPREADSHEET_KEY")
if not SHARED_SPREADSHEET_ID:
    print("エラー: 環境変数 'SPREADSHEET_KEY' が設定されていません。処理を中断します。")
    sys.exit(1)

KEYWORD_FILE = "keywords.txt"
SOURCE_SPREADSHEET_ID = SHARED_SPREADSHEET_ID
SOURCE_SHEET_NAME = "Yahoo"
DEST_SPREADSHEET_ID = SHARED_SPREADSHEET_ID
MAX_SHEET_ROWS_FOR_REPLACE = 10000
MAX_PAGES = 20 

# ヘッダー (J列, K列を含む全11列)
YAHOO_SHEET_HEADERS = [
    "URL", "タイトル", "投稿日時", "ソース", "本文",
    "コメント数", "対象企業", "カテゴリ分類", "ポジネガ分類",
    "日産関連文", "日産ネガ文"
]
REQ_HEADERS = {"User-Agent": "Mozilla/5.0"}
TZ_JST = timezone(timedelta(hours=9))

# 読み込むプロンプトファイル一覧
ALL_PROMPT_FILES = [
    "prompt_gemini_role.txt",
    "prompt_target_company.txt",
    "prompt_category.txt",
    "prompt_posinega.txt",
    "prompt_nissan_mention.txt",
    "prompt_nissan_sentiment.txt",
    "prompt_comment_analysis.txt"
]

# ====== APIキー管理設定 ======
AVAILABLE_API_KEYS = []
# GOOGLE_API_KEY_1 ～ 5 をロード
AVAILABLE_API_KEY_LABELS = []  # どの環境変数だったかも記録

for i in range(1, 6):
    env_name = f"GOOGLE_API_KEY_{i}"
    key = os.environ.get(env_name)
    if key:
        # デバッグログ
        print(f"[DEBUG] {env_name}: head={key[:8]}, len={len(key)}")
        AVAILABLE_API_KEYS.append(key)
        AVAILABLE_API_KEY_LABELS.append(env_name)
    else:
        print(f"[DEBUG] {env_name} not set or empty")

# フォールバック (番号なし)
if not AVAILABLE_API_KEYS:
    single_key = os.environ.get("GOOGLE_API_KEY")
    if single_key:
        AVAILABLE_API_KEYS.append(single_key)

if not AVAILABLE_API_KEYS:
    print("警告: APIキー環境変数 (GOOGLE_API_KEY_1～5) が設定されていません。")
    GEMINI_CLIENT = None
else:
    print(f"APIキーを {len(AVAILABLE_API_KEYS)} 個ロードしました。")

# グローバル制御変数
CURRENT_KEY_INDEX = 0
DEBUG_PRINT_COUNT = 0  # ← これを追加（デバッグ表示回数の記録用）
REQUEST_COUNT_PER_KEY = 0
MAX_REQUESTS_BEFORE_ROTATE = 20  # 20回でローテーション
NORMAL_WAIT_SECONDS = 41         # RPM制限対策 (20秒以上待機)
COMMENT_PROMPT_SHOWN = False

GEMINI_PROMPT_TEMPLATE = None
COMMENT_PROMPT_TEMPLATE = None
GEMINI_FATAL_ERROR = False

# ====== ヘルパー関数群 ======
def get_current_gemini_client() -> Optional[genai.Client]:
    """ 現在のインデックスに対応するAPIキーでクライアントを作成して返す """
    if not AVAILABLE_API_KEYS:
        return None
    api_key = AVAILABLE_API_KEYS[CURRENT_KEY_INDEX]
    label = AVAILABLE_API_KEY_LABELS[CURRENT_KEY_INDEX]
    print(f"[DEBUG] Using {label}: head={api_key[:8]}, len={len(api_key)} (index={CURRENT_KEY_INDEX})")

    return genai.Client(
        api_key=api_key, 
        http_options={'timeout': 6000000}
    )

def rotate_api_key(reason="limit_reached"):
    """ APIキーを次のものに切り替える """
    global CURRENT_KEY_INDEX, REQUEST_COUNT_PER_KEY
    if not AVAILABLE_API_KEYS:
        return

    old_index = CURRENT_KEY_INDEX
    CURRENT_KEY_INDEX = (CURRENT_KEY_INDEX + 1) % len(AVAILABLE_API_KEYS)
    REQUEST_COUNT_PER_KEY = 0

    old_label = AVAILABLE_API_KEY_LABELS[old_index]
    new_label = AVAILABLE_API_KEY_LABELS[CURRENT_KEY_INDEX]
    print(f"    [Key Rotation] 理由:{reason} | {old_label} -> {new_label} に切り替えます。")

def increment_request_count():
    """ リクエスト回数をカウントし、上限を超えたらローテーションする """
    global REQUEST_COUNT_PER_KEY
    if not AVAILABLE_API_KEYS:
        return
    
    REQUEST_COUNT_PER_KEY += 1
    if REQUEST_COUNT_PER_KEY >= MAX_REQUESTS_BEFORE_ROTATE:
        rotate_api_key(reason="count_limit")

def gspread_util_col_to_letter(col_index: int) -> str:
    if col_index < 1:
        raise ValueError("Column index must be >= 1")
    return re.sub(r'\d+', '', gspread.utils.rowcol_to_a1(1, col_index))

def jst_now() -> datetime:
    return datetime.now(TZ_JST)

def format_datetime(dt_obj) -> str:
    return dt_obj.strftime("%Y/%m/%d %H:%M:%S")

def parse_post_date(raw, today_jst: datetime) -> Optional[datetime]:
    if raw is None:
        return None
    if isinstance(raw, str):
        s = raw.strip()
        # ★ 修正: "(月)" 〜 "(日)" のカッコ付き曜日を削除
        s = re.sub(r"\([月火水木金土日]\)", "", s).strip()
        s = s.replace('配信', '').strip()
        for fmt in ("%Y/%m/%d %H:%M:%S", "%y/%m/%d %H:%M", "%m/%d %H:%M", "%Y/%m/%d %H:%M"):
            try:
                dt = datetime.strptime(s, fmt)
                if fmt == "%m/%d %H:%M":
                    dt = dt.replace(year=today_jst.year)
                if dt.replace(tzinfo=TZ_JST) > today_jst + timedelta(days=31):
                    dt = dt.replace(year=dt.year - 1)
                return dt.replace(tzinfo=TZ_JST)
            except ValueError:
                pass
        return None

def build_gspread_client() -> gspread.Client:
    try:
        creds_str = os.environ.get("GCP_SERVICE_ACCOUNT_KEY")
        scope = [
            'https://spreadsheets.google.com/feeds',
            'https://www.googleapis.com/auth/drive'
        ]
        if creds_str:
            info = json.loads(creds_str)
            return gspread.authorize(
                ServiceAccountCredentials.from_json_keyfile_dict(info, scope)
            )
        else:
            return gspread.service_account(filename='credentials.json')
    except Exception as e:
        raise RuntimeError(f"Google認証失敗: {e}")

# ★ 追加: open_by_key 用の共通リトライ関数
from requests.exceptions import ConnectionError as RequestsConnectionError
from urllib3.exceptions import ProtocolError

def open_spreadsheet_with_retry(
    gc: gspread.Client,
    key: str,
    max_retries: int = 5
) -> gspread.Spreadsheet:
    """Googleスプレッドシートを 409 / 5xx / 接続系エラー時にリトライしながら開く"""
    for attempt in range(max_retries):
        try:
            return gc.open_by_key(key)

        except gspread.exceptions.APIError as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            msg = str(e)

            if status in (409, 500, 502, 503, 504) or "The operation was aborted" in msg:
                wait = 10 * (attempt + 1)
                print(
                    f"  [Retry] open_by_key で APIError {status} / '{msg}'. "
                    f"{wait}秒待機して再試行 ({attempt+1}/{max_retries}) ..."
                )
                time.sleep(wait)
                continue

            raise  # 403/404などは即座に投げる

        except (RequestsConnectionError, ProtocolError) as e:
            # ネットワーク一時切断等はリトライ対象にする
            wait = 10 * (attempt + 1)
            print(
                f"  [Retry] open_by_key で接続エラー '{e}'. "
                f"{wait}秒待機して再試行 ({attempt+1}/{max_retries}) ..."
            )
            time.sleep(wait)
            continue

    raise RuntimeError("スプレッドシートのオープンに失敗しました（リトライ上限到達）")
    
# ★ 追加: get_all_values 用の共通リトライ関数
def get_all_values_with_retry(
    ws: gspread.Worksheet,
    max_retries: int = 5,
    **kwargs
) -> list[list[str]]:
    """
    ws.get_all_values() を 409 / 5xx / 'The service is currently unavailable' などで
    リトライしながら実行するラッパー。
    kwargs は get_all_values の引数にそのまま渡す。
    """
    from gspread.exceptions import APIError  # ここで import してもOK

    for attempt in range(max_retries):
        try:
            return ws.get_all_values(**kwargs)
        except APIError as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            msg = str(e)

            if status in (409, 500, 502, 503, 504) or \
               "The service is currently unavailable" in msg or \
               "503" in msg:
                wait = 10 * (attempt + 1)
                print(
                    f"  [Retry] get_all_values で APIError {status} / '{msg}'. "
                    f"{wait}秒待機して再試行 ({attempt+1}/{max_retries}) ..."
                )
                time.sleep(wait)
                continue

            raise

    raise RuntimeError("get_all_values に失敗しました（リトライ上限到達）")

def load_keywords(filename: str) -> List[str]:
    try:
        script_dir = os.path.dirname(os.path.abspath(__file__))
        file_path = os.path.join(script_dir, filename)
        with open(file_path, 'r', encoding='utf-8') as f:
            return [line.strip() for line in f if line.strip() and not line.startswith('#')]
    except Exception:
        return []

def load_merged_prompt() -> str:
    global GEMINI_PROMPT_TEMPLATE
    if GEMINI_PROMPT_TEMPLATE:
        return GEMINI_PROMPT_TEMPLATE
    # --- ここから追加：今日の日付を取得 ---
    today_str = jst_now().strftime("%Y年%m月%d日")
    # ------------------------------------
    
    combined = []
    try:
        script_dir = os.path.dirname(os.path.abspath(__file__))
        for fname in ALL_PROMPT_FILES[:-1]:
            with open(os.path.join(script_dir, fname), 'r', encoding='utf-8') as f:
                content = f.read().strip()
                # --- ここから追加：プロンプト内の {TODAY} を置換 ---
                content = content.replace("{TODAY}", today_str)
                # ----------------------------------------------
                combined.append(content)
        
        base = combined[0] + "\n" + "\n".join(combined[1:])
        base += "\n\n【重要】\n該当する情報（特に日産への言及やネガティブ要素）がない場合は、説明文や翻訳を一切書かず、必ず単語で『なし』とだけ出力してください。"
        base += "\n\n記事本文:\n{TEXT_TO_ANALYZE}"
        GEMINI_PROMPT_TEMPLATE = base
        print(f" 記事分析用プロンプト統合ロード完了（基準日: {today_str}）。")
        return base
    except Exception as e:
        print(f"プロンプト読込エラー: {e}")
        return ""

def load_comment_prompt() -> str:
    global COMMENT_PROMPT_TEMPLATE
    if COMMENT_PROMPT_TEMPLATE:
        return COMMENT_PROMPT_TEMPLATE
    try:
        script_dir = os.path.dirname(os.path.abspath(__file__))
        with open(os.path.join(script_dir, "prompt_comment_analysis.txt"), 'r', encoding='utf-8') as f:
            content = f.read().strip()
            COMMENT_PROMPT_TEMPLATE = content.replace("{COMMENT_TEXT}", "{TEXT_TO_ANALYZE}")
            print(" コメント分析用プロンプトロード完了。")
            return COMMENT_PROMPT_TEMPLATE
    except Exception as e:
        print(f"コメントプロンプト読込エラー: {e}")
        return ""

def request_with_retry(url: str, max_retries: int = 3) -> Optional[requests.Response]:
    for attempt in range(max_retries):
        try:
            res = requests.get(url, headers=REQ_HEADERS, timeout=20)
            if res.status_code == 404:
                return None
            res.raise_for_status()
            return res
        except requests.exceptions.RequestException:
            if attempt < max_retries - 1:
                time.sleep(2 + random.random())
            else:
                return None
    return None

def set_row_height(ws: gspread.Worksheet, row_height_pixels: int):
    try:
        ws.spreadsheet.batch_update({
            "requests": [{
                "updateDimensionProperties": {
                    "range": {
                        "sheetId": ws.id,
                        "dimension": "ROWS",
                        "startIndex": 1,
                        "endIndex": ws.row_count
                    },
                    "properties": {"pixelSize": row_height_pixels},
                    "fields": "pixelSize"
                }
            }]
        })
    except:
        pass

# ★ 修正: 409 / 5xx もリトライ対象にする
def update_sheet_with_retry(ws, range_name, values, max_retries=3):
    for attempt in range(max_retries):
        try:
            ws.update(
                range_name=range_name,
                values=values,
                value_input_option='USER_ENTERED'
            )
            return
        except gspread.exceptions.APIError as e:
            msg = str(e)
            status = getattr(getattr(e, "response", None), "status_code", None)

            # 409 / 5xx / "The operation was aborted" をリトライ対象に
            if status in (409, 500, 502, 503, 504) or \
               any(c in msg for c in ['500', '502', '503', 'The operation was aborted']):
                wait = 57 * (attempt + 1)
                print(
                    f"  [Retry] シート更新でエラー {status} / '{msg}'. "
                    f"{wait}秒待機して再試行 ({attempt+1}/{max_retries}) ..."
                )
                time.sleep(wait)
            else:
                raise e
        except Exception as e:
            wait = 57 * (attempt + 1)
            print(
                f"  [Retry] 想定外のエラー ({e})。"
                f"{wait}秒待機して再試行 ({attempt+1}/{max_retries}) ..."
            )
            time.sleep(wait)
    print(f"  !! 更新失敗: {range_name}")

# ====== Gemini 共通呼び出し関数 ======
def call_gemini_api(
    prompt: str,
    is_batch: bool = False,
    schema: dict = None,
    *,
    model: str = "gemini-3.5-flash-lite",
) -> Any:
    global DEBUG_PRINT_COUNT
    increment_request_count()
    client = get_current_gemini_client()
    if not client:
        return None
    
    if DEBUG_PRINT_COUNT < 1:
        print("\n" + "="*50)
        print(f"【DEBUG: 送信プロンプト確認 ({DEBUG_PRINT_COUNT + 1}回目)】")
        print(prompt)
        print("="*50 + "\n")
        DEBUG_PRINT_COUNT += 1
    
    MAX_RETRIES = 20 
    safety_settings_free = [
        types.SafetySetting(category="HARM_CATEGORY_HATE_SPEECH", threshold="BLOCK_ONLY_HIGH"),
        types.SafetySetting(category="HARM_CATEGORY_DANGEROUS_CONTENT", threshold="BLOCK_ONLY_HIGH"),
        types.SafetySetting(category="HARM_CATEGORY_SEXUALLY_EXPLICIT", threshold="BLOCK_ONLY_HIGH"),
        types.SafetySetting(category="HARM_CATEGORY_HARASSMENT", threshold="BLOCK_ONLY_HIGH")
    ]

    for attempt in range(MAX_RETRIES):
        try:
            response = client.models.generate_content(
                model=model,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=schema,
                    safety_settings=safety_settings_free,
                    temperature=1.0, 
                ),
            )
            return json.loads(response.text.strip())

        except ResourceExhausted:
            print("    !! 429 Error (Quota Exceeded). Rotating key...")
            rotate_api_key(reason="429_error")
            client = get_current_gemini_client()
            time.sleep(57)
            continue
        
        except Exception as e:
            err_msg = str(e)

            # 403 / PERMISSION_DENIED もローテーション対象にしたい場合
            if "403" in err_msg or "PERMISSION_DENIED" in err_msg:
                print("    !! 403 PERMISSION_DENIED. Rotating key...")
                rotate_api_key(reason="403_error")
                client = get_current_gemini_client()
                time.sleep(10)
                continue

            if "restricted HarmBlockThreshold" in err_msg:
                return None

            if "429" in err_msg or "RESOURCE_EXHAUSTED" in err_msg:
                rotate_api_key(reason="429_in_msg")
                client = get_current_gemini_client()
                time.sleep(57)
                continue

            if "503" in err_msg or "overloaded" in err_msg or "UNAVAILABLE" in err_msg:
                print(f"    !! Server Overloaded (503). Rotating key and retrying...")
                rotate_api_key(reason="503_error")
                client = get_current_gemini_client()
                time.sleep(57)
                continue
                
            print(f"    ! API Error (non-retryable): {e}")
            break  # ここでは return せずループを抜ける

    # ここまで来たら、すべての試行が失敗
    return None

# ====== 記事分析用関数 ======
def analyze_article_batch(texts: List[str]) -> Optional[List[Dict[str, str]]]:
    prompt_template = load_merged_prompt()
    if not prompt_template:
        return None

    combined_text = ""
    for i, txt in enumerate(texts):
        if len(txt) > 4000:
            trimmed_txt = txt[:2500] + "\n...[中略]...\n" + txt[-1500:]
        else:
            trimmed_txt = txt
        combined_text += f"\n【記事 {i+1}】\n{trimmed_txt}\n"
    
    prompt = prompt_template.replace("{TEXT_TO_ANALYZE}", combined_text)
    prompt += f"\n\n※上記の{len(texts)}つの記事それぞれについて分析し、必ず{len(texts)}個のオブジェクトを含むJSONリスト形式で出力してください。"

    schema = {
        "type": "array",
        "items": {
            "type": "object",
            "properties": {
                "company_info": {"type": "string"},
                "category": {"type": "string"},
                "sentiment": {"type": "string"},
                "nissan_related": {"type": "string"},
                "nissan_negative": {"type": "string"}
            }
        }
    }

    result = call_gemini_api(prompt, is_batch=True, schema=schema)
    
    if result and isinstance(result, list):
        default = {
            "company_info": "N/A",
            "category": "N/A",
            "sentiment": "N/A",
            "nissan_related": "なし",
            "nissan_negative": "なし"
        }
        if len(result) < len(texts):
            result.extend([default] * (len(texts) - len(result)))
        return result[:len(texts)]
    
    return None

def analyze_article_single(text: str) -> Dict[str, str]:
    default = {
        "company_info": "N/A",
        "category": "N/A",
        "sentiment": "N/A",
        "nissan_related": "なし",
        "nissan_negative": "なし"
    }
    prompt_template = load_merged_prompt()
    if not prompt_template:
        return default

    if len(text) > 4000:
        trimmed_text = text[:2500] + "\n...[中略]...\n" + text[-1500:]
    else:
        trimmed_text = text

    prompt = prompt_template.replace("{TEXT_TO_ANALYZE}", trimmed_text)
    
    schema = {
        "type": "object",
        "properties": {
            "company_info": {"type": "string"},
            "category": {"type": "string"},
            "sentiment": {"type": "string"},
            "nissan_related": {"type": "string"},
            "nissan_negative": {"type": "string"}
        }
    }
    
    result = call_gemini_api(prompt, is_batch=False, schema=schema)
    
    if result and isinstance(result, dict):
        return {
            "company_info": result.get("company_info", "N/A"),
            "category": result.get("category", "N/A"),
            "sentiment": result.get("sentiment", "N/A"),
            "nissan_related": result.get("nissan_related", "なし"),
            "nissan_negative": result.get("nissan_negative", "なし")
        }
    return default

# ====== コメント要約用関数 ======
def analyze_comment_summary(text: str, target_company: str = "日産") -> Dict[str, Any]:
    default = {
        "nissan_product_neg": "なし",
        "summaries": ["-", "-", "-"],
        "topic_ranking": ["-", "-", "-", "-", "-"]
    }
    
    prompt_template = load_comment_prompt()
    if not prompt_template:
        return default
    # ─── ★ここから追加：カッコと直前のスペースを丸ごと削除する処理 ───
    # 例: "日産 (みずほ...)" -> "日産"、 "トヨタ (スバル)" -> "トヨタ" に綺麗に変換されます
    cleaned_company = re.sub(r'\s*\(.*?\)', '', target_company).strip()
    
    prompt = prompt_template.replace("{TEXT_TO_ANALYZE}", text[:100000]).replace("{TARGET_COMPANY}", cleaned_company)

    global COMMENT_PROMPT_SHOWN
    if not COMMENT_PROMPT_SHOWN:
        print("\n" + "="*60)
        print("【DEBUG: コメント要約用 Gemini プロンプト（最初の1回のみ）】")
        print(prompt)
        print("="*60 + "\n")
        COMMENT_PROMPT_SHOWN = True

    schema = {
        "type": "object",
        "properties": {
            "nissan_product_neg": {"type": "string"},
            "summaries": {"type": "array", "items": {"type": "string"}},
            "topic_ranking": {"type": "array", "items": {"type": "string"}}
        }
    }
    
    result = call_gemini_api(
        prompt,
        is_batch=False,
        schema=schema,
        model="gemini-3.6-flash",
    )
    return result if result else default

# ====== スクレイピング関数群 ======
from selenium.common.exceptions import TimeoutException

MAX_SELENIUM_RETRIES = 3  # Seleniumでの検索ページ取得リトライ回数

def get_yahoo_news_with_selenium(keyword: str) -> list[dict]:
    print(f"  Yahoo!ニュース検索: {keyword}")

    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--disable-gpu")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--window-size=1920,1080")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument(f"user-agent={REQ_HEADERS['User-Agent']}")
    opts.add_argument("--disable-blink-features=AutomationControlled")

    search_url = (
        f"https://news.yahoo.co.jp/search?p={keyword}&ei=utf-8"
        f"&categories=domestic,world,business,it,science,life,local"
    )

    driver = None
    success = False

    for attempt in range(MAX_SELENIUM_RETRIES):
        # 1回目以降は「リトライ中」と表示
        if attempt > 0:
            wait = 5 * attempt  # 例: 5秒, 10秒, 15秒…
            print(f"  [Retry] Seleniumで検索ページ取得再試行 ({attempt+1}/{MAX_SELENIUM_RETRIES})")
            time.sleep(wait)

        try:
            # 毎回新しいドライバを立てる方が安全
            driver = webdriver.Chrome(
                service=Service(ChromeDriverManager().install()),
                options=opts
            )
            # ページロードタイムアウトを明示的に設定（必要に応じて調整）
            driver.set_page_load_timeout(40)

            # 検索ページを開く
            driver.get(search_url)

            success = True
            break  # 正常に開けたのでループを抜ける

        except TimeoutException:
            print("  !! driver.get がタイムアウトしました。リトライします。")
            if driver:
                driver.quit()
                driver = None
            # ループ継続（attempt+1 回目へ）

        except Exception as e:
            print(f"  !! driver.get で予期せぬエラー: {e}")
            if driver:
                driver.quit()
                driver = None
            # この場合は致命的とみなして終了
            return []

    # すべての試行が失敗した場合は、このキーワードの取得を諦める
    if not success:
        print(f"  !! Seleniumで検索ページを取得できませんでした（キーワード: {keyword}）。")
        return []

    # ここから先は「成功した driver」で従来どおりの記事一覧を取る処理
    try:
        # 記事リンク a[data-cl-params*='_cl_link:title'] が出るまで待つ
        try:
            WebDriverWait(driver, 20).until(
                EC.visibility_of_element_located(
                    (By.CSS_SELECTOR, "a[data-cl-params*='_cl_link:title']")
                )
            )
        except:
            # 見つからなくても一応ページソースは見る
            pass
        time.sleep(3)

        # 「もっと見る」ボタンをクリック
        MAX_LOAD_COUNT = 3
        for i in range(MAX_LOAD_COUNT):
            try:
                more_button = WebDriverWait(driver, 10).until(
                    EC.presence_of_element_located(
                        (By.XPATH, "//button[span[contains(text(), 'もっと見る')]]")
                    )
                )
                driver.execute_script(
                    "arguments[0].scrollIntoView({behavior: 'smooth', block: 'center'});",
                    more_button
                )
                time.sleep(1)
                driver.execute_script("arguments[0].click();", more_button)
                print(f"  - 「もっと見る」ボタン押下 ({i+1}/{MAX_LOAD_COUNT})")
                time.sleep(3)
            except:
                break

        soup = BeautifulSoup(driver.page_source, "html.parser")

    finally:
        # 成功・失敗にかかわらず最後は必ずクローズ
        if driver:
            driver.quit()

    # 以下の記事抽出ロジック（元のコードと同じ）
    data = []
    today = jst_now()

    for a_tag in soup.select("a[data-cl-params*='_cl_link:title']"):
        try:
            link = a_tag.get("href") or ""
            if not link.startswith("https://news.yahoo.co.jp/articles/"):
                # 記事以外（トピックなど）はスキップ
                continue

            # =========================
            # タイトル取得ロジック（改良版）
            # =========================
            title = ""

            # 1) 文字情報ブロック（サムネイルの隣）からタイトルを取る
            info_block = a_tag.find("div", class_=re.compile(r"sc-c510c024-0"))
            if info_block:
                # info_block 内の最初の div がタイトル行
                title_div = info_block.find("div")
                if title_div:
                    title = title_div.get_text(strip=True)

            # 2) フォールバック: タイトルっぽい div を順に探す（動画時間などは除外）
            if not title:
                for div in a_tag.find_all("div"):
                    t = div.get_text(strip=True)
                    if not t:
                        continue

                    # 「1:12」など「数字:数字」だけの時間表記は除外
                    if re.fullmatch(r"\d{1,2}:\d{2}", t):
                        continue

                    # あまりに短いテキストは除外（カテゴリ名など）
                    if len(t) < 5:
                        continue

                    title = t
                    break

            # 3) 最後の最後のフォールバック
            if not title:
                title = a_tag.get_text(" ", strip=True).split("\n")[0]

            # =========================
            # 投稿日時の取得
            # =========================
            time_tag = a_tag.find("time")
            date_str = time_tag.get_text(strip=True) if time_tag else ""

            # =========================
            # ソース（配信元）の取得
            # =========================
            source = ""
            if time_tag:
                parent_div = time_tag.find_parent("div")
                if parent_div:
                    spans = parent_div.find_all("span")
                    # 例: [コメント数, "テレQ（TVQ九州放送）", "福岡"]
                    for s in spans:
                        txt = s.get_text(strip=True)
                        # 数字だけ（コメント数）などは除外
                        if not txt or txt.isdigit():
                            continue
                        source = txt
                        break

            # 投稿日時の整形
            fmt_date = date_str
            try:
                dt = parse_post_date(date_str, today)
                if dt:
                    fmt_date = format_datetime(dt)
                else:
                    # "(月)" などの曜日だけ削るフォールバック
                    fmt_date = re.sub(
                        r"$[月火水木金土日]$$", "", date_str
                    ).strip()
            except:
                pass

            data.append({
                "URL": link,
                "タイトル": title,
                "投稿日時": fmt_date,
                "ソース": source
            })

        except Exception:
            # 1件ごとのパースエラーは無視して次へ
            continue

    print(f"  取得件数: {len(data)}")
    return data

def fetch_article_body_and_comments(base_url: str) -> Tuple[str, int, Optional[str]]:
    aid = re.search(r'/articles/([a-f0-9]+)', base_url)
    if not aid:
        return "本文取得不可", -1, None
    clean_url = base_url.split('?')[0]
    full_body = []
    cmt_cnt = -1
    ext_date = None
    for page in range(1, MAX_PAGES + 1):
        res = request_with_retry(f"{clean_url}?page={page}")
        if not res:
            break
        if page > 1 and f"page={page}" not in res.url:
            break
        soup = BeautifulSoup(res.text, 'html.parser')
        if page == 1:
            btn = soup.find(
                ["button", "a"],
                attrs={"data-cl-params": re.compile(r"cmtmod")}
            )
            if btn:
                m = re.search(
                    r'(\d+)',
                    btn.get_text(strip=True).replace(",", "")
                )
                if m:
                    cmt_cnt = int(m.group(1))
            art_div = (
                soup.find('article') or
                soup.find('div', class_=re.compile(r'article_body|article_detail'))
            )
            if art_div:
                m = re.search(
                    r'(\d{1,2}/\d{1,2})\([月火水木金土日]\)(\s*)(\d{1,2}:\d{2})配信',
                    art_div.get_text()[:500]
                )
                if m:
                    ext_date = f"{m.group(1)} {m.group(3)}"
        content = (
            soup.find('article') or
            soup.find('div', class_=re.compile(r'article_detail|article_body'))
        )
        p_texts = []
        if content:
            for n in content.find_all(
                ['button', 'a', 'div'],
                class_=re.compile(r'reaction|rect|module|link|footer|comment')
            ):
                n.decompose()
            ps = (
                content.find_all(
                    'p',
                    class_=re.compile(r'sc-\w+-0\s+\w+.*highLightSearchTarget')
                ) or
                content.find_all('p')
            )
            for p in ps:
                txt = p.get_text(strip=True)
                if txt and txt not in [
                    "そう思う", "そう思わない", "学びがある",
                    "わかりやすい", "新しい視点", "私もそう思います"
                ]:
                    p_texts.append(txt)
        if not p_texts:
            if page > 1:
                break
        page_txt = "\n".join(p_texts)
        if page > 1 and len(full_body) > 0 and \
           page_txt == full_body[0].split('ーーーー\n')[-1]:
            break
        full_body.append(f"\n{page}ページ目{'ー'*30}\n{page_txt}")
        time.sleep(1)
    return "".join(full_body).strip() or "本文取得不可", cmt_cnt, ext_date

# ====== メイン処理フロー ======

# ★ 修正: open_spreadsheet_with_retry を使うように簡略化

from gspread.exceptions import WorksheetNotFound, APIError

def ensure_source_sheet(gc, max_retries=5):
    sh = open_spreadsheet_with_retry(gc, SOURCE_SPREADSHEET_ID, max_retries=max_retries)

    ws = None
    for attempt in range(max_retries):
        try:
            ws = sh.worksheet(SOURCE_SHEET_NAME)
            break  # 取得成功

        except WorksheetNotFound:
            # いきなり作らず、一度は add_worksheet を慎重に扱う
            try:
                ws = sh.add_worksheet(
                    SOURCE_SHEET_NAME,
                    MAX_SHEET_ROWS_FOR_REPLACE,
                    len(YAHOO_SHEET_HEADERS)
                )
                print("ensure_source_sheet: 新規シート 'Yahoo' を作成しました。")
                break

            except APIError as e2:
                status2 = getattr(getattr(e2, "response", None), "status_code", None)
                msg2 = str(e2)

                # 「名前が重複しています」の 400 は、既に存在しているとみなす
                if status2 == 400 and "already exists" in msg2:
                    print("ensure_source_sheet: 'Yahoo' は既に存在していました。worksheet で再取得します。")
                    ws = sh.worksheet(SOURCE_SHEET_NAME)
                    break

                # それ以外の 400 は想定外なので投げ直す
                raise

        except APIError as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            print(f"ensure_source_sheet: worksheet で APIError {status} / {e}")
            if status in (500, 502, 503, 504):
                wait = 10 * (attempt + 1)
                print(f"  -> {wait}秒待機して再試行 ({attempt+1}/{max_retries}) ...")
                time.sleep(wait)
                continue
            else:
                raise

    if ws is None:
        raise RuntimeError("ensure_source_sheet: シート取得に失敗（リトライ上限）")

    # ヘッダーはリトライ付きの update を使う方が安全
    if ws.row_values(1) != YAHOO_SHEET_HEADERS:
        update_sheet_with_retry(
            ws,
            range_name=f'A1:{gspread_util_col_to_letter(len(YAHOO_SHEET_HEADERS))}1',
            values=[YAHOO_SHEET_HEADERS]
        )

    return ws

def fetch_details_and_update_sheet(gc: gspread.Client):
    # ★ 修正: open_spreadsheet_with_retry を使用
    sh = open_spreadsheet_with_retry(gc, SOURCE_SPREADSHEET_ID)
    try:
        ws = sh.worksheet(SOURCE_SHEET_NAME)
    except:
        return
    all_values = get_all_values_with_retry(
        ws,
        value_render_option='UNFORMATTED_VALUE'
    )
    if len(all_values) <= 1:
        return
    data_rows = all_values[1:]
    now_jst = jst_now()
    # three_days_ago = (now_jst - timedelta(days=3)).replace(hour=0, minute=0, second=0, microsecond=0)
    three_days_ago = now_jst - timedelta(hours=24)
    
    for idx, data_row in enumerate(data_rows):
        if len(data_row) < len(YAHOO_SHEET_HEADERS):
            data_row.extend(
                [''] * (len(YAHOO_SHEET_HEADERS) - len(data_row))
            )
        row_num = idx + 2
        url = str(data_row[0])
        post_date_raw = str(data_row[2])
        body = str(data_row[4])
        comment_count_str = str(data_row[5])
        if not url.strip() or not url.startswith('http'):
            continue
        
        is_content_fetched = (body.strip() and body != "本文取得不可")
        post_date_dt = parse_post_date(post_date_raw, now_jst)
        # 追加: スプレッドシートの「数値形式の日付（シリアル値）」も扱う
        if post_date_dt is None:
            s = str(post_date_raw).strip()
            # 数値っぽい文字列なら、Google Sheets の日付シリアルとみなす
            if re.fullmatch(r'\d+(\.\d+)?', s):
                try:
                    serial = float(s)
                    # Google Sheets / Excel の起点日: 1899-12-30
                    base = datetime(1899, 12, 30, tzinfo=TZ_JST)
                    post_date_dt = base + timedelta(days=serial)
                except ValueError:
                    pass
        is_within_three_days = (post_date_dt and post_date_dt >= three_days_ago)
        if is_content_fetched and not is_within_three_days:
            continue
        
        needs_full_fetch = not is_content_fetched
        is_comment_only_update = is_content_fetched and is_within_three_days
        
        if needs_full_fetch:
            print(f"  - 行 {row_num}: 本文/コメント取得...")
        elif is_comment_only_update:
            print(f"  - 行 {row_num}: コメント数更新...")
        
        fetched_body, fetched_comment_count, extracted_date = \
            fetch_article_body_and_comments(url)
        
        new_body = body
        new_comment_count = comment_count_str
        new_post_date = post_date_raw
        needs_update = False
        
        if needs_full_fetch:
            if fetched_body != "本文取得不可":
                new_body = fetched_body
                needs_update = True
            elif body != "本文取得不可":
                new_body = "本文取得不可"
                needs_update = True
        
        if needs_full_fetch and \
           ("取得不可" in post_date_raw or not post_date_raw.strip()) and \
           extracted_date:
            dt = parse_post_date(extracted_date, now_jst)
            if dt:
                new_post_date = format_datetime(dt)
            else:
                new_post_date = re.sub(
                    r"\([月火水木金土日]\)$", "", extracted_date
                ).strip()
            needs_update = True
            
        if fetched_comment_count != -1:
            if str(fetched_comment_count) != comment_count_str:
                new_comment_count = str(fetched_comment_count)
                needs_update = True
        
        if needs_update:
            update_sheet_with_retry(
                ws,
                f'C{row_num}:F{row_num}',
                [[new_post_date, str(data_row[3]), new_body, new_comment_count]]
            )
            time.sleep(1 + random.random() * 0.5)

def sort_yahoo_sheet(gc: gspread.Client):
    # ★ 修正: パターンA → open_spreadsheet_with_retry を使う
    sh = open_spreadsheet_with_retry(gc, SOURCE_SPREADSHEET_ID)
    try:
        worksheet = sh.worksheet(SOURCE_SHEET_NAME)
    except:
        return
    last_row = len(worksheet.col_values(1))
    if last_row <= 1:
        return
    try:
        reqs = []
        for d in "月火水木金土日":
            reqs.append({
                "findReplace": {
                    "range": {
                        "sheetId": worksheet.id,
                        "startRowIndex": 1,
                        "endRowIndex": MAX_SHEET_ROWS_FOR_REPLACE,
                        "startColumnIndex": 2,
                        "endColumnIndex": 3
                    },
                    "find": rf"${d}$",
                    "replacement": "",
                    "searchByRegex": True
                }
            })
        
        reqs.append({
            "findReplace": {
                "range": {
                    "sheetId": worksheet.id,
                    "startRowIndex": 1,
                    "endRowIndex": MAX_SHEET_ROWS_FOR_REPLACE,
                    "startColumnIndex": 2,
                    "endColumnIndex": 3
                },
                "find": r"\s{2,}",
                "replacement": " ",
                "searchByRegex": True
            }
        })
        reqs.append({
            "findReplace": {
                "range": {
                    "sheetId": worksheet.id,
                    "startRowIndex": 1,
                    "endRowIndex": MAX_SHEET_ROWS_FOR_REPLACE,
                    "startColumnIndex": 2,
                    "endColumnIndex": 3
                },
                "find": r"^\s+|\s+$",
                "replacement": "",
                "searchByRegex": True
            }
        })
        reqs.append({
            "repeatCell": {
                "range": {
                    "sheetId": worksheet.id,
                    "startRowIndex": 1,
                    "endRowIndex": last_row,
                    "startColumnIndex": 2,
                    "endColumnIndex": 3
                },
                "cell": {
                    "userEnteredFormat": {
                        "numberFormat": {
                            "type": "DATE_TIME",
                            "pattern": "yyyy/mm/dd hh:mm:ss"
                        }
                    }
                },
                "fields": "userEnteredFormat.numberFormat"
            }
        })
        worksheet.spreadsheet.batch_update({"requests": reqs})
        time.sleep(2)
    except Exception as e:
        print(f"整形エラー: {e}")
    try:
        worksheet.sort((3, 'des'), range=f'A2:Z{last_row}')
        print(" ソート完了")
    except Exception as e:
        print(f"ソートエラー: {e}")
    set_row_height(worksheet, 21)

def analyze_with_gemini_and_update_sheet(gc: gspread.Client):
    global GEMINI_FATAL_ERROR
    # ★ 修正: open_spreadsheet_with_retry を使用
    sh = open_spreadsheet_with_retry(gc, SOURCE_SPREADSHEET_ID)
    try:
        ws = sh.worksheet(SOURCE_SHEET_NAME)
    except:
        return
    rows = get_all_values_with_retry(ws)
    data_rows = rows[1:]
    if not data_rows:
        return
    print("\n=====  ステップ４ Gemini分析 (スロースタート版) =====")
    now_jst = jst_now()
    cutoff_dt = now_jst - timedelta(hours=24)
    
    target_tasks = []

    for idx, row in enumerate(data_rows):
        row_num = idx + 2
        if len(row) < len(YAHOO_SHEET_HEADERS):
            row.extend([''] * (len(YAHOO_SHEET_HEADERS) - len(row)))

        body = str(row[4])

        # すでに G〜K が「有効な値」で埋まっていればスキップ
        # ただし、G〜I のいずれかが N/A で始まる場合は再分析対象とする
        g_to_k = [str(v).strip() for v in row[6:11]]  # G〜K列（インデックス6〜10）
        g_to_i = g_to_k[0:3]  # G, H, I列のみ（company_info, category, sentiment）

        is_all_filled = all(g_to_k)  # G〜Kがすべて非空か？
        contains_na_g_to_i = any(v.upper().startswith("N/A") for v in g_to_i)

        # G〜Kが全部埋まっていて、かつ G〜Iに N/A がなければ「分析済み」とみなしてスキップ
        if is_all_filled and not contains_na_g_to_i:
            continue

        # 本文が無い / 取得不可なら N/A を入れてスキップ（従来どおり）
        if not body.strip() or body == "本文取得不可":
            update_sheet_with_retry(
                ws,
                f'G{row_num}:K{row_num}',
                [['N/A(No Body)', 'N/A', 'N/A', 'N/A', 'N/A']]
            )
            continue

        # ★ 追加: 投稿日時が24時間以内かチェック
        post_date_raw = str(row[2])
        post_dt = parse_post_date(post_date_raw, now_jst)

        # 必要ならシリアル値（数値）もサポート（fetch_details と同じロジック）
        if post_dt is None:
            s = post_date_raw.strip()
            if re.fullmatch(r'\d+(\.\d+)?', s):
                try:
                    serial = float(s)
                    base = datetime(1899, 12, 30, tzinfo=TZ_JST)
                    post_dt = base + timedelta(days=serial)
                except ValueError:
                    pass

        # 24hより前の記事なら Gemini 対象外
        if not (post_dt and post_dt >= cutoff_dt):
            continue

        # ここまで来たものだけ Gemini 対象
        target_tasks.append({"row_num": row_num, "body": body})
    if not target_tasks:
        print("  - 新規分析対象はありません。")
        return

    # スロースタート設定: 最初の3件はバラ実行
    FAST_TRACK_LIMIT = 3
    BATCH_SIZE = 5
    
    # 1. 最初の3件を個別に処理
    for i in range(min(FAST_TRACK_LIMIT, len(target_tasks))):
        task = target_tasks[i]
        print(f"  - [スロースタート] 行 {task['row_num']} を個別分析中...")
        res = analyze_article_single(task['body'])
        n_rel, n_neg = res["nissan_related"], res["nissan_negative"]
        # (共通のクリーニングロジック)
        for txt in [n_rel, n_neg]:
            if any(x in txt for x in ["not mentioned", "no mention", "発見されませんでした", "言及はありません"]):
                if txt == n_rel:
                    n_rel = "なし"
                if txt == n_neg:
                    n_neg = "なし"
            if txt.lower() == "none":
                if txt == n_rel:
                    n_rel = "なし"
                if txt == n_neg:
                    n_neg = "なし"
        update_sheet_with_retry(
            ws,
            f"G{task['row_num']}:K{task['row_num']}",
            [[
                res["company_info"],
                res["category"],
                res["sentiment"],
                n_rel,
                n_neg
            ]]
        )
        time.sleep(NORMAL_WAIT_SECONDS)
        
    # 2. 残りをバッチ処理
    if len(target_tasks) > FAST_TRACK_LIMIT:
        remaining_tasks = target_tasks[FAST_TRACK_LIMIT:]
        for i in range(0, len(remaining_tasks), BATCH_SIZE):
            batch = remaining_tasks[i : i + BATCH_SIZE]
            texts = [t["body"] for t in batch]
            row_nums = [t["row_num"] for t in batch]
            print(f"  - 分析中 (行 {row_nums[0]} ~ {row_nums[-1]}) ...")
            results = analyze_article_batch(texts)
            if results:
                for j, res in enumerate(results):
                    n_rel, n_neg = res["nissan_related"], res["nissan_negative"]
                    for txt in [n_rel, n_neg]:
                        if any(x in txt for x in ["not mentioned", "no mention", "発見されませんでした", "言及はありません"]):
                            if txt == n_rel:
                                n_rel = "なし"
                            if txt == n_neg:
                                n_neg = "なし"
                        if txt.lower() == "none":
                            if txt == n_rel:
                                n_rel = "なし"
                            if txt == n_neg:
                                n_neg = "なし"
                    update_sheet_with_retry(
                        ws,
                        f'G{row_nums[j]}:K{row_nums[j]}',
                        [[
                            res["company_info"],
                            res["category"],
                            res["sentiment"],
                            n_rel,
                            n_neg
                        ]]
                    )
                print(f"    (Batch OK: {NORMAL_WAIT_SECONDS}s 待機)")
                time.sleep(NORMAL_WAIT_SECONDS)
            else:
                # ★ このバッチで Gemini が失敗したら、
                # ★ この run の残りのバッチはすべてスキップ
                print("    ! Gemini分析エラー発生。この以降のバッチ分析をスキップします。")
                GEMINI_FATAL_ERROR = True
                break
    print("  Gemini分析完了。")

def main():
    print("--- 統合スクリプト開始 ---")
    keys = load_keywords(KEYWORD_FILE)
    if not keys:
        sys.exit(0)
    try:
        gc = build_gspread_client()
    except Exception as e:
        print(f"致命的エラー: {e}")
        sys.exit(1)
    
    total_new_articles_count = 0
    for k in keys:
        print(f"\n===== １ 取得: {k} =====")
        data = get_yahoo_news_with_selenium(k)
        # === ここから24時間以内フィルタの追加部分 ===
        now_jst = jst_now()
        twenty_four_hours_ago = now_jst - timedelta(hours=24)
        filtered_data = []
        for d in data:
            dt = parse_post_date(d.get("投稿日時"), now_jst)
            # 日付が正しくパースでき、かつ24時間以内のものだけ残す
            if dt and dt >= twenty_four_hours_ago:
                filtered_data.append(d)
        data = filtered_data
        # === 24時間以内フィルタ ここまで ===

        ws = ensure_source_sheet(gc)
        rows = get_all_values_with_retry(ws)
        exist = set(
            str(r[0]) for r in rows[1:]
            if len(r) > 0 and str(r[0]).startswith("http")
        )

        new = [
            [d['URL'], d['タイトル'], d['投稿日時'], d['ソース']]
            for d in data if d['URL'] not in exist
        ]
        if new: 
            ws.append_rows(new, value_input_option='USER_ENTERED')
            total_new_articles_count += len(new)
        time.sleep(2)

    print(f"\n★ 新規追加記事数: 合計 {total_new_articles_count} 件")
    fetch_details_and_update_sheet(gc)
    sort_yahoo_sheet(gc)
    analyze_with_gemini_and_update_sheet(gc)
    if not GEMINI_FATAL_ERROR:
        comment_scraper.run_comment_collection(
            gc,
            SHARED_SPREADSHEET_ID,
            SOURCE_SHEET_NAME,
            analyze_comment_summary
        )
    else:
        print("  ※ Gemini分析エラー発生のため、この実行ではコメント収集・要約をスキップします。")
        
    print("\n--- 統合スクリプト完了 ---")

if __name__ == '__main__':
    if os.path.dirname(os.path.abspath(__file__)) not in sys.path:
        sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    main()
