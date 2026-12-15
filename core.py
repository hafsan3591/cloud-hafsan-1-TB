"""TG Cloud core: multi-user SQLite metadata + Telegram storage + backup/restore + bot."""
import contextlib
import json
import logging
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import time
import zipfile

import requests
from werkzeug.security import check_password_hash, generate_password_hash


# ---------------------------------------------------------------- config
def _load_env(path=".env"):
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_env()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("tgcloud")

TOKEN = os.environ.get("BOT_TOKEN", "").strip()
CHAT_ID = os.environ.get("CHAT_ID", "").strip()
OWNER_IDS = {int(x) for x in os.environ.get("OWNER_IDS", "").replace(" ", "").split(",")
             if x.lstrip("-").isdigit()}
API = os.environ.get("TG_API", "https://api.telegram.org").rstrip("/")
DATA_DIR = os.environ.get("DATA_DIR", "data")
# Cloud Bot API: upload <= 50MB, download <= 20MB  -> chunk 19MB so every part is downloadable.
CHUNK = int(float(os.environ.get("CHUNK_MB", "19")) * 1024 * 1024)
BACKUP_HOURS = float(os.environ.get("BACKUP_HOURS", "2.5"))
BOT_ENABLED = os.environ.get("BOT_ENABLED", "1") == "1"
DELETE_FROM_TG = os.environ.get("DELETE_FROM_TELEGRAM", "1") == "1"

os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "cloud.db")


class TGError(Exception):
    pass


# ---------------------------------------------------------------- telegram
def api(method, params=None, files=None, timeout=60):
    url = f"{API}/bot{TOKEN}/{method}"
    params = {k: v for k, v in (params or {}).items() if v is not None}
    for attempt in range(4):
        try:
            r = requests.post(url, data=params, files=files, timeout=timeout)
        except requests.RequestException as e:
            if attempt == 3:
                raise TGError(f"নেটওয়ার্ক ত্রুটি: {e}")
            time.sleep(2 * (attempt + 1))
            continue
        try:
            j = r.json()
        except ValueError:
            raise TGError(f"Telegram থেকে ভুল রেসপন্স ({r.status_code})")
        if j.get("ok"):
            return j["result"]
        if j.get("error_code") == 429:
            time.sleep(j.get("parameters", {}).get("retry_after", 3) + 1)
            continue
        raise TGError(j.get("description", "Telegram ত্রুটি"))
    raise TGError("অনেকবার চেষ্টা করেও হয়নি")


def send_document(data: bytes, filename: str, caption: str = ""):
    return api("sendDocument", {"chat_id": CHAT_ID, "caption": caption[:1000]},
               files={"document": (filename, data)}, timeout=600)


def file_url(file_id):
    info = api("getFile", {"file_id": file_id})
    return f"{API}/file/bot{TOKEN}/{info['file_path']}"


# ---------------------------------------------------------------- database
SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  username TEXT NOT NULL UNIQUE COLLATE NOCASE,
  pw_hash TEXT NOT NULL,
  created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS folders(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER REFERENCES users(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  parent_id INTEGER REFERENCES folders(id) ON DELETE CASCADE,
  created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS files(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER REFERENCES users(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  folder_id INTEGER REFERENCES folders(id) ON DELETE CASCADE,
  size INTEGER NOT NULL,
  mime TEXT,
  created REAL NOT NULL,
  chunks TEXT NOT NULL
);
"""
INDEXES = """
CREATE INDEX IF NOT EXISTS idx_files_folder ON files(user_id, folder_id);
CREATE INDEX IF NOT EXISTS idx_folders_parent ON folders(user_id, parent_id);
"""

_lock = threading.RLock()


@contextlib.contextmanager
def conn():
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    try:
        yield c
        c.commit()
    except Exception:
        c.rollback()
        raise
    finally:
        c.close()


def init_db():
    """Create tables; upgrade older single-user databases (adds user_id columns)."""
    with _lock, conn() as c:
        c.executescript(SCHEMA)
        for t in ("folders", "files"):
            cols = [r["name"] for r in c.execute(f"PRAGMA table_info({t})")]
            if "user_id" not in cols:
                c.execute(f"ALTER TABLE {t} ADD COLUMN user_id INTEGER REFERENCES users(id) ON DELETE CASCADE")
        c.executescript(INDEXES)


def db_is_empty():
    with conn() as c:
        n = c.execute("SELECT (SELECT COUNT(*) FROM users)+(SELECT COUNT(*) FROM files)+(SELECT COUNT(*) FROM folders)").fetchone()[0]
    return n == 0


# ---------------------------------------------------------------- users
USER_RE = re.compile(r"^[A-Za-z0-9_.-]{3,32}$")


def create_user(username, password):
    username = (username or "").strip()
    if not USER_RE.match(username):
        raise ValueError("ইউজারনেম ৩–৩২ অক্ষরের হতে হবে (ইংরেজি অক্ষর, সংখ্যা, _ . - চলবে)")
    if len(password or "") < 6:
        raise ValueError("পাসওয়ার্ড কমপক্ষে ৬ অক্ষরের হতে হবে")
    if len(password) > 200:
        raise ValueError("পাসওয়ার্ড অনেক বড়")
    with _lock, conn() as c:
        if c.execute("SELECT 1 FROM users WHERE username=?", (username,)).fetchone():
            raise ValueError("এই ইউজারনেম আগেই নেওয়া হয়েছে")
        first = c.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0
        uid = c.execute("INSERT INTO users(username,pw_hash,created) VALUES(?,?,?)",
                        (username, generate_password_hash(password, method="pbkdf2:sha256"), time.time())).lastrowid
        if first:  # পুরনো (সিঙ্গেল-ইউজার) ডাটা প্রথম অ্যাকাউন্টের হয়ে যাবে
            c.execute("UPDATE folders SET user_id=? WHERE user_id IS NULL", (uid,))
            c.execute("UPDATE files SET user_id=? WHERE user_id IS NULL", (uid,))
        return uid


def verify_user(username, password):
    with conn() as c:
        r = c.execute("SELECT id,pw_hash FROM users WHERE username=?", ((username or "").strip(),)).fetchone()
    if r and check_password_hash(r["pw_hash"], password or ""):
        return r["id"]
    return None


def get_user(uid):
    if uid is None:
        return None
    with conn() as c:
        r = c.execute("SELECT id,username FROM users WHERE id=?", (uid,)).fetchone()
    return dict(r) if r else None


# ---------------------------------------------------------------- folders & files (all scoped by user)
def clean_name(n, default="file"):
    n = (n or "").replace("\\", "/").split("/")[-1]
    n = "".join(ch for ch in n if ch >= " ").strip()
    if n.strip(".") == "":
        n = ""
    return (n or default)[:200]


def _unique(c, table, uid, parent, name, exclude_id=None):
    col = "parent_id" if table == "folders" else "folder_id"
    base, ext = os.path.splitext(name) if table == "files" else (name, "")
    cand, i = name, 0
    while True:
        row = c.execute(f"SELECT id FROM {table} WHERE user_id=? AND {col} IS ? AND name=? COLLATE NOCASE",
                        (uid, parent, cand)).fetchone()
        if not row or row["id"] == exclude_id:
            return cand
        i += 1
        cand = f"{base} ({i}){ext}"


def _own_folder(c, uid, fid):
    return fid is None or c.execute("SELECT 1 FROM folders WHERE id=? AND user_id=?", (fid, uid)).fetchone() is not None


def folder_path(c, uid, fid):
    path = []
    while fid is not None:
        r = c.execute("SELECT id,name,parent_id FROM folders WHERE id=? AND user_id=?", (fid, uid)).fetchone()
        if not r:
            break
        path.append({"id": r["id"], "name": r["name"]})
        fid = r["parent_id"]
    return list(reversed(path))


def _stats(c, uid=None):
    if uid is None:
        r = c.execute("SELECT COUNT(*) n, COALESCE(SUM(size),0) s FROM files").fetchone()
        nf = c.execute("SELECT COUNT(*) FROM folders").fetchone()[0]
    else:
        r = c.execute("SELECT COUNT(*) n, COALESCE(SUM(size),0) s FROM files WHERE user_id=?", (uid,)).fetchone()
        nf = c.execute("SELECT COUNT(*) FROM folders WHERE user_id=?", (uid,)).fetchone()[0]
    return {"files": r["n"], "bytes": r["s"], "folders": nf,
            "users": c.execute("SELECT COUNT(*) FROM users").fetchone()[0],
            "last_backup": LAST_BACKUP.get("ts")}


def _file_dict(r, where=None):
    d = {"id": r["id"], "name": r["name"], "size": r["size"], "mime": r["mime"], "created": r["created"],
         "folder_id": r["folder_id"]}
    if where is not None:
        d["where"] = where
    return d


def list_folder(uid, fid):
    with conn() as c:
        if not _own_folder(c, uid, fid):
            fid = None
        folders = [dict(r) for r in c.execute(
            "SELECT id,name,created FROM folders WHERE user_id=? AND parent_id IS ? ORDER BY name COLLATE NOCASE", (uid, fid))]
        files = [_file_dict(r) for r in c.execute(
            "SELECT * FROM files WHERE user_id=? AND folder_id IS ? ORDER BY name COLLATE NOCASE", (uid, fid))]
        return {"folder": fid, "path": folder_path(c, uid, fid), "folders": folders, "files": files,
                "stats": _stats(c, uid)}


def search(uid, q):
    like = f"%{q}%"
    with conn() as c:
        folders = []
        for r in c.execute("SELECT id,name,created,parent_id FROM folders WHERE user_id=? AND name LIKE ? "
                           "ORDER BY name COLLATE NOCASE LIMIT 200", (uid, like)):
            d = dict(r)
            d["where"] = "/" + "/".join(p["name"] for p in folder_path(c, uid, r["parent_id"]))
            folders.append(d)
        files = []
        for r in c.execute("SELECT * FROM files WHERE user_id=? AND name LIKE ? ORDER BY name COLLATE NOCASE LIMIT 300", (uid, like)):
            files.append(_file_dict(r, "/" + "/".join(p["name"] for p in folder_path(c, uid, r["folder_id"]))))
        return {"folder": None, "path": [], "folders": folders, "files": files, "search": True, "stats": _stats(c, uid)}


def tree(uid, exclude=None):
    with conn() as c:
        rows = c.execute("SELECT id,name,parent_id FROM folders WHERE user_id=?", (uid,)).fetchall()
        kids = {}
        for r in rows:
            kids.setdefault(r["parent_id"], []).append(r)
        banned = set()
        if exclude is not None:
            stack = [exclude]
            while stack:
                x = stack.pop()
                banned.add(x)
                stack += [k["id"] for k in kids.get(x, [])]
        out = [{"id": None, "path": "/ (মূল ফোল্ডার)"}]

        def walk(pid, prefix):
            for r in sorted(kids.get(pid, []), key=lambda r: r["name"].lower()):
                if r["id"] in banned:
                    continue
                p = f"{prefix}/{r['name']}"
                out.append({"id": r["id"], "path": p})
                walk(r["id"], p)
        walk(None, "")
        return out


def create_folder(uid, parent, name):
    name = clean_name(name, "নতুন ফোল্ডার")
    with _lock, conn() as c:
        if not _own_folder(c, uid, parent):
            raise ValueError("ফোল্ডার পাওয়া যায়নি")
        name = _unique(c, "folders", uid, parent, name)
        cur = c.execute("INSERT INTO folders(user_id,name,parent_id,created) VALUES(?,?,?,?)", (uid, name, parent, time.time()))
        return {"id": cur.lastrowid, "name": name}


def ensure_path(uid, parent, path):
    """Get-or-create nested folders like 'a/b/c' under parent; returns final folder id."""
    with _lock, conn() as c:
        if not _own_folder(c, uid, parent):
            parent = None
        for part in [p for p in path.replace("\\", "/").split("/") if p and p not in (".", "..")]:
            part = clean_name(part, "folder")
            r = c.execute("SELECT id FROM folders WHERE user_id=? AND parent_id IS ? AND name=? COLLATE NOCASE",
                          (uid, parent, part)).fetchone()
            if r:
                parent = r["id"]
            else:
                parent = c.execute("INSERT INTO folders(user_id,name,parent_id,created) VALUES(?,?,?,?)",
                                   (uid, part, parent, time.time())).lastrowid
        return parent


def rename(uid, kind, iid, name):
    name = clean_name(name)
    table = "folders" if kind == "folder" else "files"
    col = "parent_id" if kind == "folder" else "folder_id"
    with _lock, conn() as c:
        r = c.execute(f"SELECT {col} p FROM {table} WHERE id=? AND user_id=?", (iid, uid)).fetchone()
        if not r:
            raise ValueError("পাওয়া যায়নি")
        name = _unique(c, table, uid, r["p"], name, exclude_id=iid)
        c.execute(f"UPDATE {table} SET name=? WHERE id=? AND user_id=?", (name, iid, uid))
        return name


def move(uid, items, dest):
    with _lock, conn() as c:
        if not _own_folder(c, uid, dest):
            raise ValueError("গন্তব্য ফোল্ডার নেই")
        for it in items:
            if it["type"] == "folder":
                fid = it["id"]
                row = c.execute("SELECT name FROM folders WHERE id=? AND user_id=?", (fid, uid)).fetchone()
                if not row:
                    raise ValueError("ফোল্ডার পাওয়া যায়নি")
                x = dest
                while x is not None:  # dest থেকে উপরে উঠে fid পেলে সাইকেল হবে
                    if x == fid:
                        raise ValueError("ফোল্ডারকে নিজের ভিতরে সরানো যায় না")
                    x = c.execute("SELECT parent_id FROM folders WHERE id=?", (x,)).fetchone()["parent_id"]
                nm = _unique(c, "folders", uid, dest, row["name"], exclude_id=fid)
                c.execute("UPDATE folders SET parent_id=?, name=? WHERE id=? AND user_id=?", (dest, nm, fid, uid))
            else:
                row = c.execute("SELECT name FROM files WHERE id=? AND user_id=?", (it["id"], uid)).fetchone()
                if not row:
                    raise ValueError("ফাইল পাওয়া যায়নি")
                nm = _unique(c, "files", uid, dest, row["name"], exclude_id=it["id"])
                c.execute("UPDATE files SET folder_id=?, name=? WHERE id=? AND user_id=?", (dest, nm, it["id"], uid))


def delete_items(uid, items):
    msg_ids = []
    with _lock, conn() as c:
        folder_ids, file_ids = [], []
        for it in items:
            if it["type"] == "folder":
                if not c.execute("SELECT 1 FROM folders WHERE id=? AND user_id=?", (it["id"], uid)).fetchone():
                    continue
                stack = [it["id"]]
                while stack:
                    x = stack.pop()
                    folder_ids.append(x)
                    stack += [r[0] for r in c.execute("SELECT id FROM folders WHERE parent_id=? AND user_id=?", (x, uid))]
            else:
                file_ids.append(it["id"])
        rows = []
        if folder_ids:
            q = ",".join("?" * len(folder_ids))
            rows += c.execute(f"SELECT chunks FROM files WHERE user_id=? AND folder_id IN ({q})", [uid] + folder_ids).fetchall()
        if file_ids:
            q = ",".join("?" * len(file_ids))
            rows += c.execute(f"SELECT chunks FROM files WHERE user_id=? AND id IN ({q})", [uid] + file_ids).fetchall()
        for r in rows:
            msg_ids += [ch["message_id"] for ch in json.loads(r["chunks"])]
        for fid in file_ids:
            c.execute("DELETE FROM files WHERE id=? AND user_id=?", (fid, uid))
        for fid in folder_ids:
            c.execute("DELETE FROM folders WHERE id=? AND user_id=?", (fid, uid))
    if DELETE_FROM_TG and msg_ids:
        threading.Thread(target=_delete_messages, args=(msg_ids,), daemon=True).start()
    return len(msg_ids)


def _delete_messages(ids):
    for mid in ids:
        try:
            api("deleteMessage", {"chat_id": CHAT_ID, "message_id": mid})
        except Exception as e:
            log.warning("deleteMessage %s failed: %s", mid, e)


def upload_file(uid, stream, name, folder_id, size, mime):
    name = clean_name(name)
    chunks = []
    if size > 0:
        parts = -(-size // CHUNK)
        for i in range(1, parts + 1):
            data = stream.read(CHUNK)
            if not data:
                break
            fname = name if parts == 1 else f"{name}.part{i:03d}"
            cap = f"👤 {uid} • 📄 {name}" + (f"\nপার্ট {i}/{parts}" if parts > 1 else "")
            m = send_document(data, fname, cap)
            chunks.append({"file_id": m["document"]["file_id"], "message_id": m["message_id"], "size": len(data)})
    with _lock, conn() as c:
        if not _own_folder(c, uid, folder_id):
            folder_id = None
        name = _unique(c, "files", uid, folder_id, name)
        cur = c.execute("INSERT INTO files(user_id,name,folder_id,size,mime,created,chunks) VALUES(?,?,?,?,?,?,?)",
                        (uid, name, folder_id, size, mime or "application/octet-stream", time.time(), json.dumps(chunks)))
        return {"id": cur.lastrowid, "name": name, "size": size}


def get_file(uid, fid):
    with conn() as c:
        r = c.execute("SELECT * FROM files WHERE id=? AND user_id=?", (fid, uid)).fetchone()
    if not r:
        return None
    d = dict(r)
    d["chunks"] = json.loads(d["chunks"])
    return d


def iter_file(chunks):
    for ch in chunks:
        url = file_url(ch["file_id"])
        with requests.get(url, stream=True, timeout=60) as resp:
            resp.raise_for_status()
            for b in resp.iter_content(65536):
                if b:
                    yield b


# ---------------------------------------------------------------- backup / restore
LAST_BACKUP = {"ts": None}
_backup_lock = threading.Lock()


def get_pinned_backup():
    chat = api("getChat", {"chat_id": CHAT_ID})
    pm = chat.get("pinned_message")
    if pm and pm.get("document") and (pm["document"].get("file_name") or "").startswith("backup_"):
        return pm
    return None


def make_backup_zip():
    tmp = tempfile.mkdtemp()
    snap = os.path.join(tmp, "cloud.db")
    src, dst = sqlite3.connect(DB_PATH), sqlite3.connect(snap)
    src.backup(dst)
    dst.close()
    src.close()
    stamp = time.strftime("%Y-%m-%d_%H-%M-%S", time.gmtime())
    zpath = os.path.join(tmp, f"backup_{stamp}.zip")
    with conn() as c:
        st = _stats(c)
    with zipfile.ZipFile(zpath, "w", zipfile.ZIP_DEFLATED) as z:
        z.write(snap, "cloud.db")  # ইউজার, পাসওয়ার্ড-হ্যাশ, ফোল্ডার ও ফাইলের তালিকা সব এখানে
        z.writestr("meta.json", json.dumps({"created_utc": stamp, "users": st["users"], "files": st["files"],
                                            "folders": st["folders"], "bytes": st["bytes"]}))
    return zpath, tmp


def do_backup():
    with _backup_lock:
        zpath, tmp = make_backup_zip()
        try:
            try:
                old = get_pinned_backup()
            except TGError:
                old = None
            with open(zpath, "rb") as f:
                data = f.read()
            with conn() as c:
                st = _stats(c)
            cap = (f"🗄 ব্যাকআপ (UTC {time.strftime('%Y-%m-%d %H:%M', time.gmtime())})\n"
                   f"👤 {st['users']} ইউজার • 📁 {st['folders']} ফোল্ডার • 📄 {st['files']} ফাইল\n"
                   f"রিস্টোর: এই ফাইলে রিপ্লাই করে /restore লিখুন")
            m = send_document(data, os.path.basename(zpath), cap)
            api("pinChatMessage", {"chat_id": CHAT_ID, "message_id": m["message_id"], "disable_notification": "true"})
            if old and old["message_id"] != m["message_id"]:
                try:
                    api("unpinChatMessage", {"chat_id": CHAT_ID, "message_id": old["message_id"]})
                except TGError as e:
                    log.warning("unpin old failed: %s", e)
            LAST_BACKUP["ts"] = time.time()
            log.info("backup done (%d bytes)", len(data))
            return m
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


def restore_from_file_id(file_id):
    url = file_url(file_id)
    tmp = tempfile.mkdtemp()
    try:
        zp = os.path.join(tmp, "b.zip")
        with requests.get(url, stream=True, timeout=60) as r:
            r.raise_for_status()
            with open(zp, "wb") as f:
                for b in r.iter_content(65536):
                    f.write(b)
        with zipfile.ZipFile(zp) as z:
            if "cloud.db" not in z.namelist():
                raise ValueError("এই জিপে cloud.db নেই — এটা ব্যাকআপ ফাইল নয়")
            z.extract("cloud.db", tmp)
        newdb = os.path.join(tmp, "cloud.db")
        con = sqlite3.connect(newdb)
        nf = con.execute("SELECT COUNT(*) FROM files").fetchone()[0]
        nd = con.execute("SELECT COUNT(*) FROM folders").fetchone()[0]
        try:
            nu = con.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        except sqlite3.Error:
            nu = 0
        con.close()
        with _lock:
            if os.path.exists(DB_PATH):
                shutil.copy(DB_PATH, DB_PATH + ".bak")
            shutil.copy(newdb, DB_PATH + ".new")
            os.replace(DB_PATH + ".new", DB_PATH)
            init_db()
        return nu, nd, nf
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def auto_restore_if_empty():
    if not (TOKEN and CHAT_ID) or not db_is_empty():
        return
    pm = get_pinned_backup()
    if pm:
        nu, nd, nf = restore_from_file_id(pm["document"]["file_id"])
        LAST_BACKUP["ts"] = pm.get("date")
        log.info("auto-restored from pinned backup: %d users, %d folders, %d files", nu, nd, nf)


# ---------------------------------------------------------------- bot
def _allowed(msg):
    uid = (msg.get("from") or {}).get("id")
    chat = msg["chat"]
    in_group = str(chat["id"]) == CHAT_ID
    if OWNER_IDS:
        return uid in OWNER_IDS and (in_group or chat.get("type") == "private")
    return in_group


def handle_message(msg):
    text = (msg.get("text") or msg.get("caption") or "").strip()
    if not text.startswith("/") or not _allowed(msg):
        return
    cmd = text.split()[0].split("@")[0].lower()
    chat_id = msg["chat"]["id"]

    def say(t):
        try:
            api("sendMessage", {"chat_id": chat_id, "text": t, "reply_to_message_id": msg["message_id"]})
        except Exception:
            try:
                api("sendMessage", {"chat_id": chat_id, "text": t})
            except Exception as e:
                log.warning("say failed: %s", e)

    try:
        if cmd in ("/start", "/help"):
            say("☁️ TG Cloud বট\n\n/backup — এখনই ব্যাকআপ জিপ তৈরি, পিন ও আগেরটা আনপিন\n"
                "/restore — ব্যাকআপ জিপে রিপ্লাই করে (বা জিপ পাঠিয়ে ক্যাপশনে) লিখুন\n/status — বর্তমান অবস্থা")
        elif cmd == "/status":
            with conn() as c:
                st = _stats(c)
            lb = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(st["last_backup"])) if st["last_backup"] else "এখনো হয়নি"
            say(f"👤 ইউজার: {st['users']}\n📁 ফোল্ডার: {st['folders']}\n📄 ফাইল: {st['files']}\n"
                f"💾 মোট সাইজ: {st['bytes'] / 1048576:.1f} MB\n🗄 শেষ ব্যাকআপ: {lb}")
        elif cmd == "/backup":
            say("⏳ ব্যাকআপ তৈরি হচ্ছে...")
            do_backup()
            say("✅ নতুন ব্যাকআপ পিন হয়েছে, আগেরটা আনপিন করা হয়েছে।")
        elif cmd == "/restore":
            target = msg.get("reply_to_message") or msg
            doc = target.get("document")
            if not doc or not (doc.get("file_name") or "").lower().endswith(".zip"):
                say("⚠️ ব্যাকআপ জিপ ফাইলটিতে রিপ্লাই করে /restore লিখুন (অথবা জিপ ফরওয়ার্ড/পাঠিয়ে ক্যাপশনে /restore দিন)।")
                return
            say("⏳ রিস্টোর হচ্ছে...")
            nu, nd, nf = restore_from_file_id(doc["file_id"])
            say(f"✅ রিস্টোর সম্পন্ন!\n👤 {nu} ইউজার • 📁 {nd} ফোল্ডার • 📄 {nf} ফাইল ফিরে এসেছে।\nএখন ওয়েবসাইট রিফ্রেশ করুন।")
    except Exception as e:
        log.exception("command %s failed", cmd)
        say(f"❌ ব্যর্থ: {e}")


def _bot_loop():
    try:
        api("deleteWebhook")
        api("setMyCommands", {"commands": json.dumps([
            {"command": "backup", "description": "এখনই ব্যাকআপ নিন"},
            {"command": "restore", "description": "জিপে রিপ্লাই করে রিস্টোর"},
            {"command": "status", "description": "স্টোরেজের অবস্থা"}])})
    except Exception as e:
        log.warning("bot setup: %s", e)
    offset = None
    while True:
        try:
            ups = api("getUpdates", {"timeout": 30, "offset": offset, "allowed_updates": json.dumps(["message"])}, timeout=45)
            for u in ups:
                offset = u["update_id"] + 1
                if "message" in u:
                    handle_message(u["message"])
        except Exception as e:
            log.warning("poll error: %s", e)
            time.sleep(5)


def _scheduler_loop():
    time.sleep(15)
    while True:
        try:
            pm = get_pinned_backup()
            last = pm["date"] if pm else None
            if last and not LAST_BACKUP["ts"]:
                LAST_BACKUP["ts"] = last
            if LAST_BACKUP["ts"]:
                last = max(last or 0, LAST_BACKUP["ts"])
            if pm and db_is_empty():
                pass  # ডাটাবেস ফাঁকা কিন্তু ব্যাকআপ আছে: খালি ডাটা দিয়ে ব্যাকআপ ওভাররাইট করব না
            elif time.time() >= (last or 0) + BACKUP_HOURS * 3600:
                do_backup()
        except Exception as e:
            log.warning("scheduler: %s", e)
        time.sleep(120)


_started = False


def start_background():
    global _started
    if _started:
        return
    _started = True
    init_db()
    if TOKEN and CHAT_ID:
        try:
            auto_restore_if_empty()
        except Exception as e:
            log.warning("auto-restore failed: %s", e)
        if BOT_ENABLED:
            threading.Thread(target=_bot_loop, daemon=True).start()
            threading.Thread(target=_scheduler_loop, daemon=True).start()
