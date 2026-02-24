import os
import sys
import uuid
import json
import time
import shutil
import threading
import webbrowser
import sqlite3
import requests
import logging
from datetime import datetime
from urllib.parse import quote_plus

from flask import Flask, render_template, request, jsonify, send_from_directory, session, redirect, url_for
from flask_socketio import SocketIO, emit

import yt_dlp
from mutagen.mp3 import MP3
from mutagen.id3 import ID3, APIC, TIT2, TPE1, TALB, TDRC, TCON, USLT, error

from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import Flow
from google.auth.transport.requests import Request
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

from werkzeug.security import generate_password_hash, check_password_hash
from functools import wraps

os.environ['OAUTHLIB_INSECURE_TRANSPORT'] = '1'

def get_path(rel):
    try:
        base = sys._MEIPASS
    except:
        base = os.path.abspath(".")
    return os.path.join(base, rel)

ROOT = os.path.dirname(os.path.abspath(sys.argv[0]))
DATA_DIR = os.environ.get('DATA_DIR', ROOT)
DL_DIR = os.path.join(DATA_DIR, 'downloads')
TMP_DIR = os.path.join(DATA_DIR, 'temp_processing')
DB_PATH = os.path.join(DATA_DIR, 'vault.db')
CREDS_FILE = get_path("credentials.json")
SCOPES = ['https://www.googleapis.com/auth/drive.file']

for d in [DL_DIR, TMP_DIR]:
    if not os.path.exists(d):
        os.makedirs(d)

app = Flask(__name__, template_folder=get_path('templates'), static_folder=get_path('static'))
app.secret_key = os.urandom(24)
socketio = SocketIO(app, async_mode='threading', cors_allowed_origins="*")

def setup_db():
    with sqlite3.connect(DB_PATH) as db:
        db.execute('''CREATE TABLE IF NOT EXISTS history 
                       (id INTEGER PRIMARY KEY AUTOINCREMENT, 
                        title TEXT, 
                        url TEXT, 
                        thumbnail TEXT, 
                        timestamp DATETIME,
                        type TEXT,
                        file_path TEXT)''')
        db.execute('''CREATE TABLE IF NOT EXISTS users 
                       (id INTEGER PRIMARY KEY AUTOINCREMENT, 
                        username TEXT UNIQUE, 
                        password TEXT, 
                        status TEXT DEFAULT 'pending', 
                        role TEXT DEFAULT 'user')''')
setup_db()

def ydl_config(search=False):
    # need these settings to avoid 403s
    cfg = {
        'quiet': True,
        'no_warnings': True,
        'nocheckcertificate': True,
        'extractor_args': {'youtube': {'player_client': ['android', 'ios']}},
        'user_agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
    }
    if search:
        cfg['extract_flat'] = True
    return cfg

def find_itunes_info(query):
    try:
        url = f"https://itunes.apple.com/search?term={quote_plus(query)}&entity=song&limit=1"
        r = requests.get(url, timeout=5)
        data = r.json()
        if data['resultCount'] > 0:
            item = data['results'][0]
            return {
                'cover': item.get('artworkUrl100', '').replace('100x100', '600x600'),
                'album': item.get('collectionName', ''),
                'genre': item.get('primaryGenreName', ''),
                'year': item.get('releaseDate', '')[:4],
                'artist': item.get('artistName', ''),
                'title': item.get('trackName', '')
            }
    except:
        pass
    return None

def find_lyrics(artist, title):
    try:
        url = f"https://api.lyrics.ovh/v1/{quote_plus(artist)}/{quote_plus(title)}"
        r = requests.get(url, timeout=3)
        if r.status_code == 200:
            return r.json().get('lyrics', '')
    except:
        pass
    return ""

def tag_file(path, meta):
    q = f"{meta['artist']} {meta['title']}"
    extra = find_itunes_info(q)
    
    tags = {
        'title': extra['title'] if extra else meta['title'],
        'artist': extra['artist'] if extra else meta['artist'],
        'album': extra['album'] if extra else 'YouTube Vault',
        'year': extra['year'] if extra else str(datetime.now().year),
        'genre': extra['genre'] if extra else 'Other',
        'cover': extra['cover'] if extra else meta['thumbnail']
    }

    try:
        audio = MP3(path, ID3=ID3)
        try: audio.add_tags()
        except error: pass

        audio.tags.add(TIT2(encoding=3, text=tags['title']))
        audio.tags.add(TPE1(encoding=3, text=tags['artist']))
        audio.tags.add(TALB(encoding=3, text=tags['album']))
        audio.tags.add(TDRC(encoding=3, text=tags['year']))
        audio.tags.add(TCON(encoding=3, text=tags['genre']))

        text = find_lyrics(tags['artist'], tags['title'])
        if text:
            audio.tags.add(USLT(encoding=3, lang='eng', desc='Lyrics', text=text))

        if tags['cover']:
            img = requests.get(tags['cover']).content
            audio.tags.add(APIC(encoding=3, mime='image/jpeg', type=3, desc='Cover', data=img))
        
        audio.save()
        return tags
    except Exception as e:
        print(f"couldn't tag file: {e}")
        return meta

class Task:
    def __init__(self, sid, url, opts):
        self.sid = sid
        self.url = url
        self.opts = opts
        self.work_dir = os.path.join(TMP_DIR, str(uuid.uuid4()))
        if not os.path.exists(self.work_dir):
            os.makedirs(self.work_dir)

    def hook(self, d):
        if d['status'] == 'downloading':
            p = d.get('_percent_str', '0%').replace('%','')
            try: val = float(p)
            except: val = 0
            
            socketio.emit('dl_tick', {
                'percent': val,
                'speed': d.get('_speed_str', 'N/A'),
                'eta': d.get('_eta_str', 'N/A'),
                'status': 'Downloading...'
            }, to=self.sid)
        elif d['status'] == 'finished':
            socketio.emit('dl_tick', {'percent': 100, 'status': 'Processing...'}, to=self.sid)

    def run(self):
        try:
            audio_only = self.opts.get('is_audio', False)
            fmt = self.opts.get('format_id', 'best')
            
            y_cfg = ydl_config()
            y_cfg.update({
                'format': f"{fmt}+bestaudio/best" if not audio_only else 'bestaudio/best',
                'outtmpl': os.path.join(self.work_dir, '%(title)s.%(ext)s'),
                'progress_hooks': [self.hook]
            })

            if audio_only:
                y_cfg['postprocessors'] = [{'key': 'FFmpegExtractAudio', 'preferredcodec': 'mp3', 'preferredquality': '320'}]

            info_map = {}
            fpath = ""
            
            socketio.emit('log_msg', {'msg': 'Starting...'}, to=self.sid)
            with yt_dlp.YoutubeDL(y_cfg) as ydl:
                item = ydl.extract_info(self.url, download=True)
                info_map = {'title': item.get('title'), 'artist': item.get('uploader'), 'thumbnail': item.get('thumbnail')}
                fpath = ydl.prepare_filename(item)
                if audio_only: fpath = os.path.splitext(fpath)[0] + ".mp3"

            if audio_only and os.path.exists(fpath):
                socketio.emit('dl_tick', {'percent': 100, 'status': 'Adding tags...'}, to=self.sid)
                tag_file(fpath, info_map)

            name = "".join([c for c in os.path.basename(fpath) if c.isalnum() or c in " .-_()"]).rstrip()
            final = os.path.join(DL_DIR, name)
            shutil.move(fpath, final)
            shutil.rmtree(self.work_dir, ignore_errors=True)

            with sqlite3.connect(DB_PATH) as db:
                db.execute("INSERT INTO history (title, url, thumbnail, timestamp, type, file_path) VALUES (?, ?, ?, ?, ?, ?)",
                            (info_map['title'], self.url, info_map['thumbnail'], datetime.now(), 'audio' if audio_only else 'video', name))

            socketio.emit('done', {'filename': name, 'file_url': f"/file/{name}", 'cloud': True}, to=self.sid)

        except Exception as e:
            socketio.emit('err', {'msg': str(e)}, to=self.sid)
            shutil.rmtree(self.work_dir, ignore_errors=True)

def login_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if 'user' not in session:
            return redirect(url_for('login'))
        return f(*args, **kwargs)
    return decorated_function

def admin_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if session.get('user', {}).get('role') != 'admin':
            return redirect(url_for('home'))
        return f(*args, **kwargs)
    return decorated_function

# --- AUTH ROUTES ---

@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        user = request.json.get('username')
        pw = request.json.get('password')
        with sqlite3.connect(DB_PATH) as db:
            db.row_factory = sqlite3.Row
            res = db.execute("SELECT * FROM users WHERE username = ?", (user,)).fetchone()
            if res and check_password_hash(res['password'], pw):
                if res['status'] != 'approved':
                    return jsonify({'error': 'account pending approval'}), 403
                session['user'] = {'id': res['id'], 'username': res['username'], 'role': res['role']}
                return jsonify({'status': 'ok'})
            return jsonify({'error': 'invalid credentials'}), 401
    return render_template('login.html')

@app.route('/register', methods=['POST'])
def register():
    user = request.json.get('username')
    pw = request.json.get('password')
    if not user or not pw:
        return jsonify({'error': 'missing data'}), 400
    
    hashed = generate_password_hash(pw)
    try:
        with sqlite3.connect(DB_PATH) as db:
            # First user is admin
            count = db.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            role = 'admin' if count == 0 else 'user'
            status = 'approved' if count == 0 else 'pending'
            db.execute("INSERT INTO users (username, password, role, status) VALUES (?, ?, ?, ?)", 
                       (user, hashed, role, status))
        return jsonify({'status': 'ok'})
    except sqlite3.IntegrityError:
        return jsonify({'error': 'user exists'}), 400

@app.route('/logout')
def logout():
    session.pop('user', None)
    return redirect(url_for('login'))

@app.route('/admin')
@admin_required
def admin_panel():
    return render_template('admin.html')

@app.route('/admin/users')
@admin_required
def list_users():
    with sqlite3.connect(DB_PATH) as db:
        db.row_factory = sqlite3.Row
        users = db.execute("SELECT id, username, status, role FROM users").fetchall()
        return jsonify([dict(u) for u in users])

@app.route('/admin/approve', methods=['POST'])
@admin_required
def approve_user():
    uid = request.json.get('id')
    with sqlite3.connect(DB_PATH) as db:
        db.execute("UPDATE users SET status = 'approved' WHERE id = ?", (uid,))
    return jsonify({'status': 'ok'})

@app.route('/admin/delete', methods=['POST'])
@admin_required
def delete_user():
    uid = request.json.get('id')
    with sqlite3.connect(DB_PATH) as db:
        db.execute("DELETE FROM users WHERE id = ?", (uid,))
    return jsonify({'status': 'ok'})

# --- APP ROUTES ---

@app.route('/')
@login_required
def home():
    return render_template('index.html', user=session.get('user'))

@app.route('/search', methods=['POST'])
@login_required
def search():
    query = request.json.get('query')
    if not query: return jsonify({'error': 'what?'}), 400
    
    try:
        cfg = ydl_config(search=True)
        q = f"ytsearch12:{query}"
        
        with yt_dlp.YoutubeDL(cfg) as ydl:
            res = ydl.extract_info(q, download=False)
            items = []
            if 'entries' in res:
                for e in res['entries']:
                    items.append({
                        'id': e.get('id'),
                        'title': e.get('title'),
                        'channel': e.get('uploader'),
                        'thumbnail': e.get('thumbnail'),
                        'duration': e.get('duration_string'),
                        'url': e.get('webpage_url') or e.get('url')
                    })
            return jsonify({'results': items})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/info', methods=['POST'])
@login_required
def get_info():
    url = request.json.get('url')
    cfg = ydl_config()
    try:
        with yt_dlp.YoutubeDL(cfg) as ydl:
            item = ydl.extract_info(url, download=False)
            fmts = []
            seen = set()
            for f in item.get('formats', []):
                if f.get('vcodec') != 'none' and f.get('acodec') != 'none':
                    res = f.get('resolution')
                    if res and res not in seen:
                        fmts.append({'id': f['format_id'], 'type': 'video', 'res': res, 'ext': f['ext'], 'note': 'Best'})
                        seen.add(res)
            
            fmts.append({'id': 'bestaudio', 'type': 'audio', 'res': '320kbps', 'ext': 'mp3', 'note': 'Music'})
            if not any(x['type'] == 'video' for x in fmts):
                 fmts.append({'id': 'bestvideo+bestaudio', 'type': 'video', 'res': 'Max', 'ext': 'mp4', 'note': 'High'})

            return jsonify({
                'title': item.get('title'),
                'author': item.get('uploader'),
                'thumbnail': item.get('thumbnail'),
                'formats': fmts
            })
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/file/<name>')
@login_required
def download(name):
    return send_from_directory(DL_DIR, name, as_attachment=True)

@app.route('/history')
@login_required
def history():
    with sqlite3.connect(DB_PATH) as db:
        db.row_factory = sqlite3.Row
        cur = db.cursor()
        cur.execute("SELECT * FROM history ORDER BY timestamp DESC LIMIT 20")
        return jsonify([dict(r) for r in cur.fetchall()])

@app.route('/push_cloud', methods=['POST'])
@login_required
def push_cloud():
    if 'credentials' not in session: return jsonify({'error': 'login_needed'}), 401
    name = request.json.get('filename')
    path = os.path.join(DL_DIR, name)
    try:
        creds = Credentials(**session['credentials'])
        if creds.expired and creds.refresh_token:
            creds.refresh(Request())
            session['credentials']['token'] = creds.token
        drive = build('drive', 'v3', credentials=creds)
        meta = {'name': name}
        media = MediaFileUpload(path, resumable=True)
        f = drive.files().create(body=meta, media_body=media, fields='id').execute()
        return jsonify({'status': 'ok', 'id': f.get('id')})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/auth')
@login_required
def auth():
    if not os.path.exists(CREDS_FILE): return "no creds?", 404
    flow = Flow.from_client_secrets_file(CREDS_FILE, scopes=SCOPES)
    flow.redirect_uri = url_for('callback', _external=True)
    url, state = flow.authorization_url(access_type='offline')
    session['state'] = state
    return redirect(url)

@app.route('/callback')
@login_required
def callback():
    state = session['state']
    flow = Flow.from_client_secrets_file(CREDS_FILE, scopes=SCOPES, state=state)
    flow.redirect_uri = url_for('callback', _external=True)
    flow.fetch_token(authorization_response=request.url)
    creds = flow.credentials
    session['credentials'] = {
        'token': creds.token, 'refresh_token': creds.refresh_token,
        'token_uri': creds.token_uri, 'client_id': creds.client_id,
        'client_secret': creds.client_secret, 'scopes': creds.scopes
    }
    return redirect('/')

@socketio.on('start')
def start_task(data):
    threading.Thread(target=Task(request.sid, data.get('url'), data.get('options')).run).start()

def launch():
    time.sleep(1)
    webbrowser.open('http://127.0.0.1:5000')

if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    # Only launch browser if not on Render/Production
    if not os.environ.get('RENDER'):
        threading.Thread(target=launch).start()
    
    socketio.run(app, debug=False, host='0.0.0.0', port=port)
