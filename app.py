"""TG Cloud — Flask web app (UI + JSON API)."""
import hashlib
import hmac
import os
import sys
import time
from functools import wraps
from urllib.parse import quote

from flask import (Flask, Response, abort, jsonify, redirect, request, send_from_directory,
                   session, stream_with_context)

import core

PASSWORD = os.environ.get("ADMIN_PASSWORD", "")
if not core.TOKEN or not core.CHAT_ID or not PASSWORD:
    sys.exit("❌ .env ফাইলে BOT_TOKEN, CHAT_ID ও ADMIN_PASSWORD সেট করুন (.env.example দেখুন)")

WEB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
app = Flask(__name__, static_folder=None)
app.secret_key = os.environ.get("SECRET_KEY") or hashlib.sha256((PASSWORD + core.TOKEN).encode()).hexdigest()
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE="Lax",
                  PERMANENT_SESSION_LIFETIME=60 * 60 * 24 * 30)

core.start_background()


def auth(f):
    @wraps(f)
    def w(*a, **k):
        if not session.get("ok"):
            return jsonify(error="unauthorized"), 401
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
    if not session.get("ok"):
        return redirect("/login")
    return send_from_directory(WEB, "index.html")


@app.get("/login")
def login_page():
    return send_from_directory(WEB, "login.html")


@app.get("/health")
def health():
    return "ok"


@app.post("/api/login")
def login():
    if hmac.compare_digest(str(body().get("password", "")), PASSWORD):
        session.permanent = True
        session["ok"] = True
        return jsonify(ok=True)
    time.sleep(1.2)
    return jsonify(error="পাসওয়ার্ড ভুল"), 401


@app.post("/api/logout")
def logout():
    session.clear()
    return jsonify(ok=True)


# ------------------------------------------------------------- api
@app.get("/api/list")
@auth
def list_():
    q = request.args.get("q", "").strip()
    if q:
        return jsonify(core.search(q))
    return jsonify(core.list_folder(opt_int(request.args.get("folder"))))


@app.get("/api/tree")
@auth
def tree():
    return jsonify(core.tree(opt_int(request.args.get("exclude"))))


@app.post("/api/folder")
@auth
def new_folder():
    b = body()
    try:
        return jsonify(core.create_folder(opt_int(b.get("parent")), b.get("name", "")))
    except ValueError as e:
        return jsonify(error=str(e)), 400


@app.post("/api/mkpath")
@auth
def mkpath():
    b = body()
    return jsonify(id=core.ensure_path(opt_int(b.get("parent")), b.get("path", "")))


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
        row = core.upload_file(f.stream, f.filename, opt_int(request.form.get("folder")), size, f.mimetype)
    except core.TGError as e:
        return jsonify(error=f"Telegram: {e}"), 502
    return jsonify(row)


@app.get("/api/download/<int:fid>")
@auth
def download(fid):
    row = core.get_file(fid)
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
        return jsonify(name=core.rename(b.get("type"), int(b.get("id")), b.get("name", "")))
    except (ValueError, TypeError) as e:
        return jsonify(error=str(e)), 400


@app.post("/api/move")
@auth
def move():
    b = body()
    try:
        core.move([{"type": i["type"], "id": int(i["id"])} for i in b.get("items", [])], opt_int(b.get("dest")))
        return jsonify(ok=True)
    except (ValueError, TypeError, KeyError) as e:
        return jsonify(error=str(e)), 400


@app.post("/api/delete")
@auth
def delete():
    b = body()
    n = core.delete_items([{"type": i["type"], "id": int(i["id"])} for i in b.get("items", [])])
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
