#!/usr/bin/env python3
"""
IMAP Email Migration Script (быстрая версия с параллельной закачкой)
- Маппинг папок: UTF-7 имена Mail.ru → стандартные имена на новом сервере
- Несколько потоков качают письма одновременно (PARALLEL_WORKERS)
- Один запрос вместо двух на письмо (Message-ID + тело за раз)
- Автореконнект при обрыве SSL/сети
- При повторном запуске копирует только новые письма

Формат accounts.txt (разделитель |):
email_A|password_A|email_B|password_B
"""

import imaplib
import re
import time
import sys
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

# ─────────────────────────────────────────────
#  НАСТРОЙКИ
# ─────────────────────────────────────────────
IMAP_SERVER_A = "imap.mail.ru"
IMAP_PORT_A   = 993
IMAP_SSL_A    = True

IMAP_SERVER_B = "YOU-IMAP-SERVER"
IMAP_PORT_B   = 993
IMAP_SSL_B    = True

ACCOUNTS_FILE      = "accounts.txt"
ACCOUNTS_DELIMITER = "|"

PARALLEL_WORKERS = 2    # параллельных потока для закачки с сервера А
FETCH_BATCH_SIZE = 100  # писем за раз в прогресс-репорте

RECONNECT_ATTEMPTS = 5
RECONNECT_DELAY    = 10  # сек между попытками реконнекта

# Папки которые не переносить вообще
SKIP_FOLDERS = set()

# Маппинг имён папок: имя на сервере А → имя на сервере Б
# Mail.ru хранит кириллицу в Modified UTF-7, новый сервер использует стандартные имена
FOLDER_MAP = {
    "&BB4EQgQ,BEAEMAQyBDsENQQ9BD0ESwQ1-": "Sent",    # Отправленные
    "&BCcENQRABD0EPgQyBDgEOgQ4-":          "Drafts",  # Черновики
    "&BBoEPgRABDcEOAQ9BDA-":              "Trash",   # Удалённые
    "&BCEEPwQwBDw-":                       "Junk",    # Спам
    "&BBoEIwQR-":                          "Junk",    # Спам (альт. имя)
}

# ─────────────────────────────────────────────
#  ЛОГИРОВАНИЕ
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            f"migration_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log",
            encoding="utf-8"
        ),
    ],
)
log = logging.getLogger(__name__)

# Лок для записи на сервер Б (append не потокобезопасен)
append_lock = threading.Lock()


# ─────────────────────────────────────────────
#  ВСПОМОГАТЕЛЬНАЯ: экранирование имени папки
# ─────────────────────────────────────────────
def imap_quote(folder):
    """Оборачивает имя папки в двойные кавычки."""
    return '"' + folder.strip('"') + '"'


# ─────────────────────────────────────────────
#  ПОДКЛЮЧЕНИЕ
# ─────────────────────────────────────────────
def _connect_once(host, port, use_ssl, user, password):
    if use_ssl:
        imap = imaplib.IMAP4_SSL(host, port)
    else:
        imap = imaplib.IMAP4(host, port)
        imap.starttls()
    imap.login(user, password)
    return imap


def connect(host, port, use_ssl, user, password, label="", silent=False):
    for attempt in range(1, RECONNECT_ATTEMPTS + 1):
        try:
            imap = _connect_once(host, port, use_ssl, user, password)
            if not silent:
                log.info(f"  ✓ Подключён{label}: {user} → {host}")
            return imap
        except Exception as e:
            log.warning(f"  ⚠ Попытка {attempt}/{RECONNECT_ATTEMPTS} {user}@{host}: {e}")
            if attempt < RECONNECT_ATTEMPTS:
                time.sleep(RECONNECT_DELAY)
    log.error(f"  ✗ Не удалось подключиться {user}@{host}")
    return None


# ─────────────────────────────────────────────
#  СПИСОК ПАПОК
# ─────────────────────────────────────────────
def list_folders(imap):
    folders = []
    status, data = imap.list()
    if status != "OK":
        return folders
    for item in data:
        if isinstance(item, bytes):
            item = item.decode("utf-8", errors="replace")
        parts = item.split(' "/" ')
        if len(parts) < 2:
            parts = item.split(" / ")
        if len(parts) >= 2:
            folders.append(parts[-1].strip().strip('"'))
    return folders


# ─────────────────────────────────────────────
#  СОЗДАТЬ ПАПКУ НА Б (если не существует)
# ─────────────────────────────────────────────
def ensure_folder(imap_b, folder, email_b, pass_b):
    for attempt in range(1, RECONNECT_ATTEMPTS + 1):
        try:
            status, _ = imap_b.select(imap_quote(folder))
            if status == "OK":
                return imap_b, True

            status, _ = imap_b.create(imap_quote(folder))
            if status == "OK":
                log.info(f"    + Создана папка: {folder}")
                return imap_b, True

            # Некоторые серверы возвращают NO если папка уже есть
            status2, _ = imap_b.select(imap_quote(folder))
            if status2 == "OK":
                return imap_b, True

            log.warning(f"    ⚠ Не удалось создать папку: {folder}")
            return imap_b, False

        except Exception as e:
            log.warning(f"    ⚠ Обрыв при создании папки {folder} (попытка {attempt}): {e}")
            if attempt < RECONNECT_ATTEMPTS:
                time.sleep(RECONNECT_DELAY)
                imap_b = connect(IMAP_SERVER_B, IMAP_PORT_B, IMAP_SSL_B,
                                 email_b, pass_b, " (реконнект Б)")
                if not imap_b:
                    return None, False
            else:
                return imap_b, False

    return imap_b, False


# ─────────────────────────────────────────────
#  СОБРАТЬ Message-ID ПИСЕМ УЖЕ ИМЕЮЩИХСЯ НА Б
# ─────────────────────────────────────────────
def get_existing_message_ids(imap_b, folder):
    existing = set()
    try:
        status, _ = imap_b.select(imap_quote(folder), readonly=True)
        if status != "OK":
            return existing

        status, data = imap_b.search(None, "ALL")
        if status != "OK" or not data[0]:
            return existing

        msg_ids = data[0].split()
        if not msg_ids:
            return existing

        for i in range(0, len(msg_ids), 500):
            batch = msg_ids[i:i + 500]
            id_range = b",".join(batch)
            try:
                st, fetch_data = imap_b.fetch(
                    id_range, "(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID)])"
                )
                if st != "OK":
                    continue
                for part in fetch_data:
                    if isinstance(part, tuple) and len(part) >= 2:
                        raw = part[1]
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="replace")
                        m = re.search(r"Message-ID:\s*(\S+)", raw, re.IGNORECASE)
                        if m:
                            existing.add(m.group(1).strip())
            except Exception as e:
                log.warning(f"      ⚠ Ошибка при чтении заголовков на Б: {e}")

    except Exception as e:
        log.warning(f"    ⚠ get_existing_message_ids ошибка: {e}")

    return existing


# ─────────────────────────────────────────────
#  РАБОЧАЯ ФУНКЦИЯ ПОТОКА:
#  забрать одно письмо с А и положить на Б
# ─────────────────────────────────────────────
def fetch_and_upload(msg_id, folder_a, folder_b, existing_ids, existing_lock,
                     email_a, pass_a, email_b, pass_b, imap_b_shared):
    """Возвращает: 'copied' | 'skipped' | 'failed'"""

    imap_a = connect(IMAP_SERVER_A, IMAP_PORT_A, IMAP_SSL_A,
                     email_a, pass_a, silent=True)
    if not imap_a:
        return "failed"

    try:
        st, _ = imap_a.select(imap_quote(folder_a), readonly=True)
        if st != "OK":
            return "failed"

        # Один запрос: Message-ID + полное письмо + флаги + дата
        st, msg_data = imap_a.fetch(
            msg_id,
            "(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID)] RFC822 FLAGS INTERNALDATE)"
        )
        if st != "OK":
            return "failed"

        msg_id_value = None
        raw_email    = None
        flags        = None
        date_time    = None

        for part in msg_data:
            if not isinstance(part, tuple) or len(part) < 2:
                continue

            hdr = (part[0].decode("utf-8", errors="replace")
                   if isinstance(part[0], bytes) else str(part[0]))

            if "FLAGS" in hdr:
                m = re.search(r"FLAGS \(([^)]*)\)", hdr)
                if m:
                    flags = m.group(1)
                m2 = re.search(r'INTERNALDATE "([^"]+)"', hdr)
                if m2:
                    date_time = imaplib.Internaldate2tuple(
                        f'* 1 FETCH (INTERNALDATE "{m2.group(1)}")'.encode()
                    )

            body = part[1]
            if isinstance(body, bytes):
                text = body.decode("utf-8", errors="replace")
                if re.match(r"(?i)message-id:", text.strip()):
                    m3 = re.search(r"Message-ID:\s*(\S+)", text, re.IGNORECASE)
                    if m3:
                        msg_id_value = m3.group(1).strip()
                else:
                    raw_email = body

        # Проверяем дубликат
        if msg_id_value:
            with existing_lock:
                if msg_id_value in existing_ids:
                    return "skipped"

        if raw_email is None:
            return "failed"

        # Готовим флаги
        upload_flags = None
        if flags:
            upload_flags = flags.replace("\\Recent", "").strip()
            upload_flags = f"({upload_flags})" if upload_flags else None
        upload_time = time.mktime(date_time) if date_time else None

        # Загружаем на Б (folder_b — уже смаппированное имя)
        for attempt in range(1, RECONNECT_ATTEMPTS + 1):
            try:
                with append_lock:
                    imap_b = imap_b_shared[0]
                    if imap_b is None:
                        return "failed"
                    st3, _ = imap_b.append(
                        imap_quote(folder_b), upload_flags, upload_time, raw_email
                    )
                if st3 == "OK":
                    if msg_id_value:
                        with existing_lock:
                            existing_ids.add(msg_id_value)
                    return "copied"
                else:
                    return "failed"
            except Exception as e:
                log.warning(f"      ⚠ Реконнект Б в воркере (попытка {attempt}): {e}")
                time.sleep(RECONNECT_DELAY)
                new_b = connect(IMAP_SERVER_B, IMAP_PORT_B, IMAP_SSL_B,
                                email_b, pass_b, " (реконнект Б)")
                with append_lock:
                    imap_b_shared[0] = new_b
                if not new_b:
                    return "failed"
                new_b, _ = ensure_folder(new_b, folder_b, email_b, pass_b)
                with append_lock:
                    imap_b_shared[0] = new_b

        return "failed"

    finally:
        try:
            imap_a.logout()
        except Exception:
            pass


# ─────────────────────────────────────────────
#  СИНХРОНИЗАЦИЯ ОДНОЙ ПАПКИ (параллельно)
#  folder_a — имя на сервере А
#  folder_b — имя на сервере Б (после маппинга)
# ─────────────────────────────────────────────
def sync_folder(imap_a, imap_b, folder_a, folder_b, email_a, pass_a, email_b, pass_b):

    # Открываем папку на А
    data = None
    for attempt in range(1, RECONNECT_ATTEMPTS + 1):
        try:
            st, data = imap_a.select(imap_quote(folder_a), readonly=True)
            if st == "OK":
                break
        except Exception:
            pass
        log.warning(f"    ⚠ Реконнект А для select (попытка {attempt})")
        time.sleep(RECONNECT_DELAY)
        imap_a = connect(IMAP_SERVER_A, IMAP_PORT_A, IMAP_SSL_A,
                         email_a, pass_a, " (реконнект А)")
        if not imap_a:
            return imap_a, imap_b, 0, 0, 0
    else:
        log.warning(f"    ⚠ Не удалось открыть папку на А: {folder_a}")
        return imap_a, imap_b, 0, 0, 0

    total_on_a = int(data[0]) if data and data[0] else 0
    if total_on_a == 0:
        log.info(f"    — Папка пуста: {folder_a}")
        return imap_a, imap_b, 0, 0, 0

    # Что уже есть на Б (по целевому имени folder_b)
    log.info(f"    → [{folder_a}] → [{folder_b}] Проверяю сервер Б...")
    existing_ids  = get_existing_message_ids(imap_b, folder_b)
    existing_lock = threading.Lock()
    log.info(f"    → На Б: {len(existing_ids)}, на А: {total_on_a}")

    # Получаем список UID на А
    try:
        imap_a.select(imap_quote(folder_a), readonly=True)
        st, msg_ids_raw = imap_a.search(None, "ALL")
    except Exception as e:
        log.warning(f"    ⚠ Не удалось получить список писем {folder_a}: {e}")
        return imap_a, imap_b, 0, 0, 0

    if st != "OK" or not msg_ids_raw[0]:
        return imap_a, imap_b, 0, 0, 0

    msg_ids = msg_ids_raw[0].split()
    imap_b_shared = [imap_b]

    copied = skipped = failed = 0
    done   = 0

    with ThreadPoolExecutor(max_workers=PARALLEL_WORKERS) as executor:
        futures = {
            executor.submit(
                fetch_and_upload,
                mid, folder_a, folder_b, existing_ids, existing_lock,
                email_a, pass_a, email_b, pass_b, imap_b_shared
            ): mid
            for mid in msg_ids
        }

        for future in as_completed(futures):
            result = future.result()
            done += 1
            if result == "copied":
                copied += 1
            elif result == "skipped":
                skipped += 1
            else:
                failed += 1

            if done % FETCH_BATCH_SIZE == 0 or done == total_on_a:
                log.info(
                    f"      {done}/{total_on_a} | "
                    f"+{copied} пропущено:{skipped} ошибок:{failed}"
                )

    imap_b = imap_b_shared[0]
    return imap_a, imap_b, copied, skipped, failed


# ─────────────────────────────────────────────
#  МИГРАЦИЯ ОДНОГО АККАУНТА
# ─────────────────────────────────────────────
def migrate_account(email_a, pass_a, email_b, pass_b):
    log.info(f"\n{'='*60}")
    log.info(f"  Аккаунт: {email_a} → {email_b}")
    log.info(f"{'='*60}")

    imap_a = connect(IMAP_SERVER_A, IMAP_PORT_A, IMAP_SSL_A, email_a, pass_a)
    if not imap_a:
        return

    imap_b = connect(IMAP_SERVER_B, IMAP_PORT_B, IMAP_SSL_B, email_b, pass_b)
    if not imap_b:
        imap_a.logout()
        return

    folders = list_folders(imap_a)
    log.info(f"  Найдено папок: {len(folders)}")

    total_copied = total_skipped = total_failed = 0

    for folder_a in folders:
        if folder_a in SKIP_FOLDERS:
            log.info(f"    ↷ Пропускаем: {folder_a}")
            continue

        # Применяем маппинг: если папка есть в словаре — берём целевое имя,
        # иначе оставляем как есть
        folder_b = FOLDER_MAP.get(folder_a, folder_a)

        if folder_a != folder_b:
            log.info(f"    ↦ Маппинг: [{folder_a}] → [{folder_b}]")

        imap_b, ok = ensure_folder(imap_b, folder_b, email_b, pass_b)
        if not ok or not imap_b:
            log.warning(f"    ✗ Пропускаем папку (не удалось создать): {folder_b}")
            continue

        imap_a, imap_b, copied, skipped, failed = sync_folder(
            imap_a, imap_b, folder_a, folder_b, email_a, pass_a, email_b, pass_b
        )
        total_copied  += copied
        total_skipped += skipped
        total_failed  += failed

        log.info(f"    ✓ {folder_b}: новых {copied}, уже было {skipped}, ошибок {failed}")

        if not imap_a or not imap_b:
            log.error("  ✗ Соединения потеряны, прерываем аккаунт")
            break

    log.info(
        f"\n  Итог для {email_a}: "
        f"новых {total_copied}, уже было {total_skipped}, ошибок {total_failed}"
    )

    for conn in (imap_a, imap_b):
        try:
            if conn:
                conn.logout()
        except Exception:
            pass


# ─────────────────────────────────────────────
#  ГЛАВНАЯ ФУНКЦИЯ
# ─────────────────────────────────────────────
def main():
    log.info("=== IMAP Sync Tool ===")
    log.info(f"Сервер А: {IMAP_SERVER_A}:{IMAP_PORT_A}")
    log.info(f"Сервер Б: {IMAP_SERVER_B}:{IMAP_PORT_B}")
    log.info(f"Воркеров: {PARALLEL_WORKERS} | Батч: {FETCH_BATCH_SIZE}")

    try:
        with open(ACCOUNTS_FILE, "r", encoding="utf-8") as f:
            lines = [l.strip() for l in f if l.strip() and not l.startswith("#")]
    except FileNotFoundError:
        log.error(f"Файл не найден: {ACCOUNTS_FILE}")
        sys.exit(1)

    log.info(f"Аккаунтов для синхронизации: {len(lines)}\n")

    for idx, line in enumerate(lines, 1):
        parts = line.split(ACCOUNTS_DELIMITER)
        if len(parts) < 4:
            log.warning(f"Строка {idx}: неверный формат — пропускаем")
            continue
        email_a, pass_a, email_b, pass_b = (p.strip() for p in parts[:4])
        migrate_account(email_a, pass_a, email_b, pass_b)

    log.info("\n=== Синхронизация завершена ===")


if __name__ == "__main__":
    main()
