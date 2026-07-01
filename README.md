# mailbox-migration-from-mail.ru

Python-скрипт для миграции почты между IMAP-серверами. Переносит все папки и письма с сохранением флагов, внутренних дат и структуры папок. Поддерживает инкрементальную синхронизацию — безопасно перезапускать при обрыве.

Написан для переноса корпоративных ящиков с **Mail.ru / VK WorkSpace** на собственный сервер, но работает с любыми двумя IMAP-серверами.

---

## Возможности

- **Инкрементальная синхронизация** — при повторном запуске копирует только письма, которых ещё нет на целевом сервере (дедупликация по `Message-ID`)
- **Параллельная загрузка** — несколько потоков одновременно качают письма с сервера А
- **Автореконнект** — восстанавливается после обрывов SSL/EOF и продолжает с того же места
- **Маппинг папок** — переводит имена в кодировке Modified UTF-7 (Mail.ru так хранит кириллицу) в стандартные имена на новом сервере
- **Сохранение метаданных** — флаги писем (`\Seen`, `\Answered` и др.) и внутренние даты сохраняются
- **Лог прогресса** — вывод идёт одновременно в stdout и в файл с временной меткой
- **Без зависимостей** — только стандартная библиотека Python (`imaplib`, `threading`, `concurrent.futures`)

---

## Требования

- Python 3.7+
- Сторонние пакеты не нужны

---

## Установка и настройка

### 1. Клонировать репозиторий

```bash
git clone https://github.com/onegin/mailbox-migration-from-mail.ru.git
cd mailbox-migration-from-mail.ru
```

### 2. Подготовить `accounts.txt`

Одна строка — один аккаунт, разделитель `|`:

```
email_на_сервере_А|пароль_А|email_на_сервере_Б|пароль_Б
```

Пример:

```
hr@company.ru|OldP@ssw0rd|hr@company.ru|NewP@ssw0rd
info@company.ru|s3cr3t|info@company.ru|newSecret
```

> **Почему `|`, а не запятая:** пароли часто содержат запятые, которые сломали бы CSV-парсинг.

Строки начинающиеся с `#` игнорируются — можно добавлять комментарии.

### 3. Настроить скрипт

В начале файла [`imap.py`](https://github.com/onegin/mailbox-migration-from-mail.ru/blob/main/imap.py) отредактируйте блок настроек:

```python
IMAP_SERVER_A = "imap.mail.ru"         # хост исходного сервера
IMAP_PORT_A   = 993                     # 993 = SSL, 143 = STARTTLS
IMAP_SSL_A    = True

IMAP_SERVER_B = "mail.yourserver.com"  # хост нового сервера
IMAP_PORT_B   = 993
IMAP_SSL_B    = True

ACCOUNTS_FILE      = "accounts.txt"
ACCOUNTS_DELIMITER = "|"

PARALLEL_WORKERS = 2    # параллельных соединений с сервером А на один ящик
FETCH_BATCH_SIZE = 100  # как часто выводить прогресс (каждые N писем)

RECONNECT_ATTEMPTS = 5
RECONNECT_DELAY    = 10  # секунд между попытками реконнекта
```

### 4. Настроить маппинг папок (если нужно)

Mail.ru хранит кириллические имена папок в кодировке Modified UTF-7. На новом сервере они называются стандартно. Маппинг уже прописан для типовых папок:

```python
FOLDER_MAP = {
    "&BB4EQgQ,BEAEMAQyBDsENQQ9BD0ESwQ1-": "Sent",    # Отправленные
    "&BCcENQRABD0EPgQyBDgEOgQ4-":          "Drafts",  # Черновики
    "&BBoEPgRABDcEOAQ9BDA-":              "Trash",   # Удалённые
    "&BCEEPwQwBDw-":                       "Junk",    # Спам
}
```

Чтобы узнать точные имена папок на исходном сервере:

```bash
python3 - << 'EOF'
import imaplib
imap = imaplib.IMAP4_SSL("imap.mail.ru", 993)
imap.login("user@domain.ru", "пароль")
_, folders = imap.list()
for f in folders:
    print(f.decode())
imap.logout()
