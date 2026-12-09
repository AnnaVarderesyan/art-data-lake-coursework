
import os
import json
import hashlib
import logging
import time
from pathlib import Path
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv

from azure.storage.filedatalake import DataLakeServiceClient
from azure.core.exceptions import ResourceExistsError
from azure.storage.filedatalake import DataLakeServiceClient
from azure.core.exceptions import ResourceExistsError

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")

TARGET_RECORDS = 600
PAGE_SIZE = 100

BASE_DIR = PROJECT_DIR / "data"

RAW_METADATA_DIR = BASE_DIR / "raw" / "metadata"
RAW_IMAGES_DIR = BASE_DIR / "raw" / "images"

CURATED_METADATA_DIR = BASE_DIR / "curated" / "metadata"
CURATED_IMAGES_DIR = BASE_DIR / "curated" / "images"

for folder in [
    RAW_METADATA_DIR,
    RAW_IMAGES_DIR,
    CURATED_METADATA_DIR,
    CURATED_IMAGES_DIR
]:
    folder.mkdir(parents=True, exist_ok=True)



logging.basicConfig(
    filename=PROJECT_DIR / "ingestion.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)


API_URL = "https://api.artic.edu/api/v1/artworks"

FIELDS = (
    "id,title,artist_title,date_display,medium_display,dimensions,"
    "image_id,is_public_domain,api_link"
)

session = requests.Session()

session.headers.update({
    "AIC-User-Agent": "art-data-lake-coursework"
})



def calculate_sha256(content):
    return hashlib.sha256(content).hexdigest()



def collect_artworks(target=TARGET_RECORDS):

    artworks = []
    page = 1

    while len(artworks) < target:

        params = {
            "page": page,
            "limit": PAGE_SIZE,
            "fields": FIELDS
        }

        response = session.get(
            API_URL,
            params=params,
            timeout=30
        )

        response.raise_for_status()

        result = response.json()
        page_data = result.get("data", [])

        if not page_data:
            break

        artworks.extend(page_data)

        print(
            f"Metadata collected: "
            f"{min(len(artworks), target)}/{target}"
        )

        page += 1
        time.sleep(1.1)

    return artworks[:target]



def save_json(record, path):

    path.write_text(
        json.dumps(
            record,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )


def download_image(image_url, artwork_id):

    try:

        response = session.get(
            image_url,
            timeout=45
        )

        response.raise_for_status()

        content = response.content

        if not content.startswith(b"\xff\xd8"):

            logging.error(
                "%s: downloaded file is not a JPEG image",
                artwork_id
            )

            return None, None, "invalid_image"

        image_hash = calculate_sha256(content)

        return content, image_hash, "downloaded"

    except requests.RequestException as error:

        logging.error(
            "%s image error: %s",
            artwork_id,
            error
        )

        return None, None, "download_failed"



def process_artwork(item):

    source_id = item.get("id")

    if not source_id:

        logging.error("Artwork record has no source ID")

        return False

    artwork_id = f"aic_{source_id}"

    image_id = item.get("image_id")

    image_url = None
    image_hash = None
    image_status = "not_available"
    image_content = None

    if image_id and item.get("is_public_domain") is True:

        image_url = (
            f"https://www.artic.edu/iiif/2/"
            f"{image_id}/full/843,/0/default.jpg"
        )

        image_content, image_hash, image_status = download_image(
            image_url,
            artwork_id
        )

        if image_content:

            (RAW_IMAGES_DIR / f"{artwork_id}.jpg").write_bytes(
                image_content
            )

            (CURATED_IMAGES_DIR / f"{artwork_id}.jpg").write_bytes(
                image_content
            )

            time.sleep(1.1)

    record = {
        "artwork_id": artwork_id,
        "source": "Art Institute of Chicago",
        "source_id": source_id,
        "title": item.get("title"),
        "artist": item.get("artist_title"),
        "date": item.get("date_display"),
        "medium": item.get("medium_display"),
        "dimensions": item.get("dimensions"),
        "image_id": image_id,
        "image_url": image_url,
        "source_url": item.get("api_link"),
        "is_public_domain": item.get("is_public_domain"),
        "image_sha256": image_hash,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "image_status": image_status
    }

    save_json(
        record,
        RAW_METADATA_DIR / f"{artwork_id}.json"
    )

    save_json(
        record,
        CURATED_METADATA_DIR / f"{artwork_id}.json"
    )

    logging.info(
        "%s processed: %s",
        artwork_id,
        image_status
    )

    return True


# --------------------------------------------------
# 9. AZURE DATA LAKE UPLOAD
# --------------------------------------------------


def upload_directory_to_adls():

    connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    filesystem_name = os.getenv("AZURE_STORAGE_FILESYSTEM")

    if not connection_string or not filesystem_name:
        raise ValueError("Azure Storage settings are not configured")

    service_client = DataLakeServiceClient.from_connection_string(
        connection_string
    )

    filesystem_client = service_client.get_file_system_client(
        filesystem_name
    )

    try:
        filesystem_client.create_file_system()
    except ResourceExistsError:
        pass

    files = sorted(
        p for p in BASE_DIR.rglob("*") if p.is_file()
    )

    directories = set()

    for local_path in files:
        parent = local_path.relative_to(BASE_DIR).parent

        while str(parent) != ".":
            directories.add(parent.as_posix())
            parent = parent.parent

    for directory in sorted(directories):
        try:
            filesystem_client.get_directory_client(
                directory
            ).create_directory()
        except ResourceExistsError:
            pass

    uploaded = 0
    skipped = 0
    failed = 0
    total = len(files)

    for index, local_path in enumerate(files, start=1):

        relative_path = local_path.relative_to(BASE_DIR).as_posix()
        file_client = filesystem_client.get_file_client(relative_path)

        try:
            content = local_path.read_bytes()

            if file_client.exists():
                properties = file_client.get_file_properties()

                if properties.size == len(content):
                    skipped += 1
                else:
                    file_client.delete_file()
                    file_client.create_file()

                    if content:
                        file_client.append_data(
                            data=content,
                            offset=0,
                            length=len(content)
                        )
                    file_client.flush_data(len(content))
                    uploaded += 1

            else:
                file_client.create_file()

                if content:
                    file_client.append_data(
                        data=content,
                        offset=0,
                        length=len(content)
                    )

                file_client.flush_data(len(content))
                uploaded += 1

            logging.info("%s processed", relative_path)

        except Exception:
            failed += 1
            logging.exception("%s upload failed", relative_path)

        if index % 50 == 0 or index == total:
            print(
                f"Progress: {index}/{total} | "
                f"Uploaded: {uploaded} | "
                f"Skipped: {skipped} | "
                f"Failed: {failed}",
                flush=True
            )

    print("\nAzure upload summary")
    print("Total:", total)
    print("Uploaded:", uploaded)
    print("Skipped:", skipped)
    print("Failed:", failed)

    return failed == 0


# --------------------------------------------------
# 10. MAIN FUNCTION
# --------------------------------------------------

def main():

    started_at = time.time()

    artworks = collect_artworks()

    processed = 0
    downloaded_images = 0
    unavailable_images = 0

    for index, artwork in enumerate(
        artworks,
        start=1
    ):

        if process_artwork(artwork):

            processed += 1

            if (
                artwork.get("image_id")
                and artwork.get("is_public_domain") is True
            ):

                artwork_id = f"aic_{artwork['id']}"

                metadata_path = (
                    CURATED_METADATA_DIR /
                    f"{artwork_id}.json"
                )

                saved_record = json.loads(
                    metadata_path.read_text(
                        encoding="utf-8"
                    )
                )

                if saved_record["image_status"] == "downloaded":

                    downloaded_images += 1

                else:

                    unavailable_images += 1

            else:

                unavailable_images += 1

        if index % 50 == 0 or index == len(artworks):

            print(
                f"Processed records: {index}/{len(artworks)}"
            )

    duration = round(
        time.time() - started_at,
        2
    )

    summary = {
        "target_records": TARGET_RECORDS,
        "collected_records": len(artworks),
        "processed_records": processed,
        "downloaded_images": downloaded_images,
        "images_unavailable_or_failed": unavailable_images,
        "duration_seconds": duration,
        "completed_at": datetime.now(timezone.utc).isoformat()
    }

    save_json(
        summary,
        BASE_DIR / "run_summary.json"
    )

    print("\nRun summary")

    print("Processed records:", processed)
    print("Downloaded images:", downloaded_images)
    print("Images unavailable or failed:", unavailable_images)
    print("Duration (seconds):", duration)

    upload_enabled = (
        os.getenv("UPLOAD_TO_AZURE", "false").lower()
        == "true"
    )

    if upload_enabled:

        success = upload_directory_to_adls()

        if success:

            print("Azure upload completed successfully.")

        else:

            print("Azure upload completed with errors.")

    else:

        print("Local mode: Azure upload was not started.")


# --------------------------------------------------
# 11. PROGRAM ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    main()
