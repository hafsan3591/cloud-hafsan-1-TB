"""TG Cloud — Flask web app (multi-user UI + JSON API)."""
import hashlib
import os
import sys
import time
from functools import wraps
from urllib.parse import quote

from flask import (Flask, Response, abort, g, jsonify, redirect, request, send_from_directory,
                   session, stream_with_context)

import core

if not core.TOKEN or not core.CHAT_ID:
    sys.exit("❌ BOT_TOKEN ও CHAT_ID সেট করুন (.env বা Render Environment-এ)")

INVITE_CODE = os.environ.get("INVITE_CODE", "").strip()  # ফাঁকা = যে কেউ অ্যাকাউন্ট খুলতে পারবে
WEB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
app = Flask(__name__, static_folder=None)
# টোকেন থেকে স্থির কী: সার্ভার রিস্টার্ট বা ডাটা রিস্টোরের পরেও লগইন সেশন বাঁচবে
app.secret_key = os.environ.get("SECRET_KEY") or hashlib.sha256(("tgcloud-session:" + core.TOKEN).encode()).hexdigest()
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE="Lax",
                  SESSION_COOKIE_SECURE=bool(os.environ.get("RENDER")),
                  PERMANENT_SESSION_LIFETIME=60 * 60 * 24 * 30)

core.start_background()

_fail = {}  # ip -> (count, first_ts)  সাধারণ ব্রুট-ফোর্স ঠেকানো


def _ip():
    return (request.headers.get("X-Forwarded-For", request.remote_addr) or "?").split(",")[0].strip()


def _throttled():
    n, t0 = _fail.get(_ip(), (0, time.time()))
    if time.time() - t0 > 600:
        _fail.pop(_ip(), None)
        return False
    return n >= 8


def _record_fail():
    n, t0 = _fail.get(_ip(), (0, time.time()))
    _fail[_ip()] = (n + 1, t0)


def auth(f):
    @wraps(f)
    def w(*a, **k):
        u = core.get_user(session.get("uid"))
        if not u:
            session.clear()
            return jsonify(error="unauthorized"), 401
        g.uid, g.username = u["id"], u["username"]
        return f(*a, **k)
    return w


def body():
    return request.get_json(silent=True) or {}


def opt_int(v):
    try:
        return int(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


# ------------------------------------------------------------- pages
@app.get("/")
def index():
    if not core.get_user(session.get("uid")):
        return redirect("/login")
    return send_from_directory(WEB, "index.html")


@app.get("/login")
def login_page():
    if core.get_user(session.get("uid")):
        return redirect("/")
    return send_from_directory(WEB, "login.html")


@app.get("/health")
def health():
    return "ok"


@app.get("/api/config")
def config():
    return jsonify(invite=bool(INVITE_CODE))


@app.post("/api/signup")
def signup():
    if _throttled():
        return jsonify(error="অনেকবার চেষ্টা হয়েছে, কিছুক্ষণ পরে আবার চেষ্টা করুন"), 429
    b = body()
    if INVITE_CODE and str(b.get("invite", "")).strip() != INVITE_CODE:
        _record_fail()
        return jsonify(error="ইনভাইট কোড ভুল"), 403
    try:
        uid = core.create_user(b.get("username"), b.get("password"))
    except ValueError as e:
        return jsonify(error=str(e)), 400
    session.clear()
    session.permanent = True
    session["uid"] = uid
    # নতুন অ্যাকাউন্ট খোলার সাথে সাথে ব্যাকআপ: ব্যর্থ হলে লুকোছাপা না করে জানানো হবে
    backed = True
    try:
        core.do_backup()
    except Exception as e:
        backed = False
        core.log.warning("signup backup failed: %s", e)
    return jsonify(ok=True, backed_up=backed)


@app.post("/api/login")
def login():
    if _throttled():
        return jsonify(error="অনেকবার ভুল হয়েছে, ১০ মিনিট পরে চেষ্টা করুন"), 429
    b = body()
    uid = core.verify_user(b.get("username"), b.get("password"))
    if uid:
        session.clear()
        session.permanent = True
        session["uid"] = uid
        return jsonify(ok=True)
    _record_fail()
    time.sleep(1)
    return jsonify(error="ইউজারনেম বা পাসওয়ার্ড ভুল"), 401


@app.post("/api/logout")
def logout():
    session.clear()
    return jsonify(ok=True)


# ------------------------------------------------------------- api
@app.get("/api/me")
@auth
def me():
    return jsonify(username=g.username)


@app.get("/api/list")
@auth
def list_():
    q = request.args.get("q", "").strip()
    if q:
        return jsonify(core.search(g.uid, q))
    return jsonify(core.list_folder(g.uid, opt_int(request.args.get("folder"))))


@app.get("/api/tree")
@auth
def tree():
    return jsonify(core.tree(g.uid, opt_int(request.args.get("exclude"))))


@app.post("/api/folder")
@auth
def new_folder():
    b = body()
    try:
        return jsonify(core.create_folder(g.uid, opt_int(b.get("parent")), b.get("name", "")))
    except ValueError as e:
        return jsonify(error=str(e)), 400


@app.post("/api/mkpath")
@auth
def mkpath():
    b = body()
    return jsonify(id=core.ensure_path(g.uid, opt_int(b.get("parent")), b.get("path", "")))


@app.post("/api/upload")
@auth
def upload():
    f = request.files.get("file")
    if not f:
        return jsonify(error="ফাইল পাওয়া যায়নি"), 400
    f.stream.seek(0, os.SEEK_END)
    size = f.stream.tell()
    f.stream.seek(0)
    try:
        row = core.upload_file(g.uid, f.stream, f.filename, opt_int(request.form.get("folder")), size, f.mimetype)
    except core.TGError as e:
        return jsonify(error=f"Telegram: {e}"), 502
    return jsonify(row)


@app.get("/api/download/<int:fid>")
@auth
def download(fid):
    row = core.get_file(g.uid, fid)
    if not row:
        abort(404)
    disp = "inline" if request.args.get("inline") == "1" else "attachment"
    headers = {
        "Content-Disposition": f"{disp}; filename=\"download\"; filename*=UTF-8''{quote(row['name'])}",
        "Content-Length": str(row["size"]),
        "Cache-Control": "private, max-age=3600",
    }
    return Response(stream_with_context(core.iter_file(row["chunks"])),
                    mimetype=row["mime"] or "application/octet-stream", headers=headers)


@app.post("/api/rename")
@auth
def rename():
    b = body()
    try:
        return jsonify(name=core.rename(g.uid, b.get("type"), int(b.get("id")), b.get("name", "")))
    except (ValueError, TypeError) as e:
        return jsonify(error=str(e)), 400


@app.post("/api/move")
@auth
def move():
    b = body()
    try:
        core.move(g.uid, [{"type": i["type"], "id": int(i["id"])} for i in b.get("items", [])], opt_int(b.get("dest")))
        return jsonify(ok=True)
    except (ValueError, TypeError, KeyError) as e:
        return jsonify(error=str(e)), 400


@app.post("/api/delete")
@auth
def delete():
    b = body()
    n = core.delete_items(g.uid, [{"type": i["type"], "id": int(i["id"])} for i in b.get("items", [])])
    return jsonify(ok=True, messages=n)


@app.post("/api/backup")
@auth
def backup():
    try:
        core.do_backup()
        return jsonify(ok=True)
    except core.TGError as e:
        return jsonify(error=f"Telegram: {e}"), 502


if __name__ == "__main__":
    app.run(host=os.environ.get("HOST", "0.0.0.0"), port=int(os.environ.get("PORT", "8000")), threaded=True)
