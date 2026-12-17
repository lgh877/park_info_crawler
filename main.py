import io
import json
import logging
import os
import ssl
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from time import sleep
from urllib.error import URLError
from urllib.request import Request, urlopen

import pandas as pd
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from bs4 import BeautifulSoup
from fastapi import FastAPI, Header, HTTPException
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload, MediaIoBaseUpload

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("parking_collector")

# 크롤링 및 시간 설정
URL = "https://www.ihangangpark.kr/parking/region/region8"
PARKING_NAMES = ["여의도1주차장", "여의도3주차장"]
KST = timezone(timedelta(hours=9))
CSV_FILENAME = "yeouido_parking_hourly.csv"

# 환경변수 설정 (무료 서버 대시보드에서 입력)
GDRIVE_FOLDER_ID = os.environ.get("GDRIVE_FOLDER_ID", "")
GDRIVE_SERVICE_ACCOUNT_JSON = os.environ.get("GDRIVE_SERVICE_ACCOUNT_JSON", "")
CRON_SECRET = os.environ.get("CRON_SECRET", "")

drive_lock = threading.Lock()
scheduler = BackgroundScheduler(timezone=KST)


def get_drive_service():
    """환경변수에 등록된 서비스 계정 JSON으로 Google Drive 클라이언트를 생성합니다."""
    if not GDRIVE_SERVICE_ACCOUNT_JSON:
        raise RuntimeError("GDRIVE_SERVICE_ACCOUNT_JSON 환경변수가 설정되지 않았습니다.")
    if not GDRIVE_FOLDER_ID:
        raise RuntimeError("GDRIVE_FOLDER_ID 환경변수가 설정되지 않았습니다.")

    info = json.loads(GDRIVE_SERVICE_ACCOUNT_JSON)
    credentials = service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/drive"]
    )
    return build("drive", "v3", credentials=credentials, cache_discovery=False)


def find_csv_file_id(service) -> str | None:
    """대상 Google Drive 폴더에서 기존 CSV 파일 ID를 찾습니다."""
    query = (
        f"'{GDRIVE_FOLDER_ID}' in parents and "
        f"name = '{CSV_FILENAME}' and "
        "trashed = false"
    )
    response = service.files().list(
        q=query,
        spaces="drive",
        fields="files(id, name)",
        pageSize=1,
    ).execute()
    files = response.get("files", [])
    return files[0]["id"] if files else None


def save_parking_snapshot_to_drive(snapshot: pd.DataFrame) -> pd.DataFrame:
    """Google Drive에서 기존 CSV를 읽어 병합한 뒤 다시 업로드합니다."""
    with drive_lock:
        service = get_drive_service()
        file_id = find_csv_file_id(service)

        if file_id:
            # 기존 파일 다운로드
            request = service.files().get_media(fileId=file_id)
            buffer = io.BytesIO()
            downloader = MediaIoBaseDownload(buffer, request)
            done = False
            while not done:
                _, done = downloader.next_chunk()
            buffer.seek(0)

            previous = pd.read_csv(
                buffer,
                encoding="utf-8-sig",
                dtype={"주차가능대수": "Int64", "사이트표시값": "string"},
                keep_default_na=False,
                na_values={"주차가능대수": [""]},
            )
            for column in ["수집기준시각", "조회시각", "정보제공시간"]:
                previous[column] = pd.to_datetime(
                    previous[column], format="mixed", utc=True
                ).dt.tz_convert(KST)

            history = pd.concat([previous, snapshot], axis="index", ignore_index=True)
        else:
            history = snapshot.copy()

        history = (
            history.drop_duplicates(subset=["수집기준시각", "주차장명"])
            .sort_values(["수집기준시각", "주차장명"])
            .reset_index(drop=True)
        )

        # 메모리 버퍼에 CSV 기록 후 Drive 업로드
        csv_bytes = history.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig")
        media = MediaIoBaseUpload(
            io.BytesIO(csv_bytes), mimetype="text/csv", resumable=False
        )

        if file_id:
            service.files().update(fileId=file_id, media_body=media).execute()
        else:
            metadata = {"name": CSV_FILENAME, "parents": [GDRIVE_FOLDER_ID]}
            service.files().create(body=metadata, media_body=media, fields="id").execute()

        return history


def get_available_parking() -> pd.DataFrame:
    """여의도 1·3주차장의 현재 표시값을 가져옵니다."""
    req = Request(URL, headers={"User-Agent": "Mozilla/5.0"})
    ssl_context = ssl._create_unverified_context()
    with urlopen(req, timeout=20, context=ssl_context) as response:
        soup = BeautifulSoup(response.read(), "html.parser")

    checked_at = datetime.now(KST)
    time_tag = soup.select_one(".time-tit + .time-txt")
    if time_tag is None:
        raise ValueError("페이지에서 정보제공시간을 찾지 못했습니다.")

    source_clock = datetime.strptime(time_tag.get_text(" ", strip=True), "%I:%M:%S %p KST")
    source_time = checked_at.replace(
        hour=source_clock.hour,
        minute=source_clock.minute,
        second=source_clock.second,
        microsecond=0,
    )
    source_time = min(
        (source_time + timedelta(days=offset) for offset in (-1, 0, 1)),
        key=lambda candidate: abs(candidate - checked_at),
    )

    for table in soup.select("table"):
        headers = [tag.get_text(strip=True) for tag in table.select("thead th")]
        if "주차가능대수" in headers:
            available_index = headers.index("주차가능대수")
            break
    else:
        raise ValueError("페이지에서 주차가능대수 표를 찾지 못했습니다.")

    observations = {}
    for row in table.select("tbody tr"):
        values = [tag.get_text(" ", strip=True) for tag in row.find_all("td", recursive=False)]
        if len(values) <= available_index or values[0] not in PARKING_NAMES:
            continue

        name = values[0]
        raw_value = values[available_index]
        number = raw_value.removesuffix("대").strip().replace(",", "")
        if name in observations:
            raise ValueError(f"{name}이 주차 현황 표에 중복되어 있습니다.")

        observations[name] = {
            "조회시각": checked_at,
            "정보제공시간": source_time,
            "주차장명": name,
            "주차가능대수": int(number) if number.isdecimal() else pd.NA,
            "사이트표시값": raw_value,
        }

    missing = [name for name in PARKING_NAMES if name not in observations]
    if missing:
        raise ValueError(f"주차 현황 표에서 찾지 못한 주차장: {', '.join(missing)}")

    result = pd.DataFrame([observations[name] for name in PARKING_NAMES])
    result["주차가능대수"] = result["주차가능대수"].astype("Int64")
    return result


def collect_half_hourly_job(max_retries: int = 3, retry_delay: int = 10):
    """30분 단위(00분, 30분) 수집 실행 및 Google Drive 업로드 (실패 시 최대 3회 재시도)."""
    now = datetime.now(KST)
    floored_minute = 0 if now.minute < 30 else 30
    scheduled_at = now.replace(minute=floored_minute, second=0, microsecond=0)

    logger.info(f"[{scheduled_at:%Y-%m-%d %H:%M} KST] 주차 현황 수집 시작")

    for attempt in range(1, max_retries + 1):
        try:
            snapshot = get_available_parking()
            snapshot.insert(0, "수집기준시각", scheduled_at)
            history = save_parking_snapshot_to_drive(snapshot)
            logger.info(
                f"[{scheduled_at:%Y-%m-%d %H:%M} KST] Drive 저장 완료 (누적 {len(history)}행) -> "
                + ", ".join(
                    f"{row['주차장명']}: {row['사이트표시값']}"
                    for _, row in snapshot.iterrows()
                )
            )
            return snapshot
        except (URLError, TimeoutError, ValueError) as error:
            logger.warning(f"수집 시도 {attempt}/{max_retries} 실패: {error}")
            if attempt < max_retries:
                sleep(retry_delay)
            else:
                logger.error(f"[{scheduled_at:%Y-%m-%d %H:%M} KST] 최종 수집 실패")
                raise
        except Exception:
            logger.exception("Google Drive 저장 또는 예기치 못한 오류 발생")
            raise


@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler.add_job(
        collect_half_hourly_job,
        trigger=CronTrigger(minute="0,30", second=0, timezone=KST),
        id="yeouido_parking_30min",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=300,
    )
    scheduler.start()
    logger.info("스케줄러 시작됨 (30분 단위 / Google Drive 연동 모드)")
    yield
    scheduler.shutdown(wait=True)
    logger.info("스케줄러 종료됨")


app = FastAPI(title="여의도 한강공원 주차장 수집 API (30분 단위 / Google Drive)", lifespan=lifespan)


@app.get("/")
@app.get("/health")
def health_check():
    """서버 상태 및 다음 스케줄 확인 (무료 서버 슬립 방지용 핑 엔드포인트 겸용)"""
    job = scheduler.get_job("yeouido_parking_30min")
    return {
        "status": "running",
        "interval": "30min",
        "storage": "google_drive",
        "filename": CSV_FILENAME,
        "next_run_time": job.next_run_time.isoformat() if job and job.next_run_time else None,
    }


@app.get("/parking/now")
def fetch_current_parking():
    """저장 없이 현재 실시간 주차 가능 대수만 조회"""
    try:
        df = get_available_parking()
        return df.astype(object).where(pd.notna(df), None).to_dict(orient="records")
    except Exception as error:
        raise HTTPException(status_code=502, detail=str(error))


@app.post("/parking/collect")
def trigger_collect(x_cron_secret: str | None = Header(default=None)):
    """외부 크론(cron-job.org) 또는 수동 호출로 30분 단위 수집 및 Google Drive 저장 실행"""
    if CRON_SECRET and x_cron_secret != CRON_SECRET:
        raise HTTPException(status_code=401, detail="유효하지 않은 인증 토큰입니다.")

    try:
        snapshot = collect_half_hourly_job()
        return {
            "message": "Google Drive 저장 완료",
            "data": snapshot.astype(object).where(pd.notna(snapshot), None).to_dict(orient="records"),
        }
    except Exception as error:
        raise HTTPException(status_code=502, detail=str(error))
