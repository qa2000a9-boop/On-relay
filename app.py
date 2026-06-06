import os
import time
import subprocess
import threading
import psutil
from flask import Flask

TIKTOK_USERNAME = "@abdulaziz999989"
STREAM_KEY = "p3dq-5cex-bc1k-vet7-bsyx"
FFMPEG_LOG = "/tmp/ffmpeg.log"
MONITOR_LOG = "/tmp/monitor.log"
LOCK_FILE = "/tmp/app_monitor_core.lock"

TIKTOK_COOKIES = os.getenv("TIKTOK_COOKIES", "")
TIKTOK_COOKIES_ADULT = os.getenv("TIKTOK_COOKIES_ADULT", "")

def log(msg):
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    with open(MONITOR_LOG, "a", encoding="utf-8") as f:
        f.write(line + "\n")

def save_cookies():
    if TIKTOK_COOKIES:
        with open("/tmp/tiktok_cookies.txt", "w") as f:
            f.write(TIKTOK_COOKIES)
    if TIKTOK_COOKIES_ADULT:
        with open("/tmp/tiktok_cookies_adult.txt", "w") as f:
            f.write(TIKTOK_COOKIES_ADULT)

save_cookies()

def kill_process_tree(pid):
    try:
        parent = psutil.Process(pid)
        for child in parent.children(recursive=True):
            child.kill()
        parent.kill()
    except:
        pass

def get_tiktok_stream_url():
    # streamlink أولاً
    try:
        url = f"https://www.tiktok.com/{TIKTOK_USERNAME}/live"
        cmd = ["streamlink", "--stream-url", url, "best", "--retry-streams", "5", "--retry-open", "3"]
        if os.path.exists("/tmp/tiktok_cookies_adult.txt"):
            cmd.extend(["--cookies", "/tmp/tiktok_cookies_adult.txt"])
        elif os.path.exists("/tmp/tiktok_cookies.txt"):
            cmd.extend(["--cookies", "/tmp/tiktok_cookies.txt"])
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=25)
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip().split("\n")[0]
    except:
        pass

    # yt-dlp ثانياً
    try:
        url = f"https://www.tiktok.com/{TIKTOK_USERNAME}/live"
        cmd = [
            "yt-dlp", "--no-warnings", "--no-check-certificates",
            "--no-live-from-start", "--no-cache-dir", "--rm-cache-dir",
            "-f", "best", "--get-url", url
        ]
        if os.path.exists("/tmp/tiktok_cookies_adult.txt"):
            cmd.extend(["--cookies", "/tmp/tiktok_cookies_adult.txt"])
        elif os.path.exists("/tmp/tiktok_cookies.txt"):
            cmd.extend(["--cookies", "/tmp/tiktok_cookies.txt"])
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip().split("\n")[0]
    except:
        pass
    return None

def start_stream(stream_key, stream_url):
    if not stream_key or not stream_url:
        return None
    log("🎬 بدء البث (فيديو نسخ + صوت احترافي مع إصلاح التزامن)...")
    rtmp_url = f"rtmp://a.rtmp.youtube.com/live2/{stream_key}"

    try:
        subprocess.run(["killall", "-9", "ffmpeg", "yt-dlp", "streamlink"], stderr=subprocess.DEVNULL)
    except:
        pass

    cmd = [
        "nice", "-n", "19", "ffmpeg",
        "-hide_banner", "-loglevel", "warning",
        "-re",
        "-thread_queue_size", "2048",
        "-fflags", "+genpts",
        "-flags", "+global_header",
        "-i", stream_url,

        # فيديو: نسخ بدون أي تغيير
        "-c:v", "copy",

        # صوت: ترميز AAC 192kbps مع تنقية
        "-c:a", "aac",
        "-b:a", "192k",
        "-ar", "44100",
        "-profile:a", "aac_low",
        "-cutoff", "18000",
        "-af", "highpass=f=60,lowpass=f=17000,aresample=async=1:first_pts=0",
        "-async", "1",

        # إصلاح التزامن (يمنع تعليق "جارٍ تحضير البث")
        "-start_at_zero",
        "-copyts",
        "-vsync", "2",

        "-bsf:v", "h264_mp4toannexb",
        "-reconnect", "1",
        "-reconnect_at_eof", "1",
        "-reconnect_delay_max", "60",
        "-rtmp_live", "live",
        "-max_muxing_queue_size", "2048",
        "-f", "flv", rtmp_url
    ]

    with open(FFMPEG_LOG, "w") as stderr_file:
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                stderr=stderr_file, preexec_fn=os.setsid)
    log(f"✅ ffmpeg PID: {proc.pid}")
    return proc

current_status = {
    "live": False,
    "pid": None,
    "start_time": "",
    "last_check": "",
    "cpu_load": "?",
    "ram": "?",
    "ffmpeg_cpu": "?",
}

def monitor_loop():
    global current_status

    try:
        subprocess.run(["killall", "-9", "ffmpeg", "yt-dlp", "streamlink"], stderr=subprocess.DEVNULL)
    except:
        pass
    time.sleep(2)

    if os.path.exists(LOCK_FILE):
        try:
            with open(LOCK_FILE) as f:
                os.kill(int(f.read().strip()), 0)
            log("🔒 محرك آخر يعمل")
            return
        except:
            os.remove(LOCK_FILE)

    with open(LOCK_FILE, "w") as f:
        f.write(str(os.getpid()))

    is_streaming = False
    ffmpeg_proc = None
    was_streaming = False
    consecutive_fails = 0
    ffmpeg_restart_count = 0

    log("🚀 محرك النقل الشفاف (صمود محسّن) بدأ")

    while True:
        try:
            stream_url = get_tiktok_stream_url()

            if stream_url:
                if not was_streaming or (ffmpeg_proc and ffmpeg_proc.poll() is not None):
                    if ffmpeg_proc and ffmpeg_proc.poll() is not None:
                        exit_code = ffmpeg_proc.poll()
                        log(f"⚠️ ffmpeg مات! exit code: {exit_code}")
                        if os.path.exists(FFMPEG_LOG):
                            with open(FFMPEG_LOG) as f:
                                log("📋 آخر سجلات ffmpeg:\n" + "".join(f.readlines()[-10:]))
                        ffmpeg_restart_count += 1
                        if ffmpeg_restart_count >= 10:
                            log("💀 10 محاولات فاشلة – توقف لمدة 5 دقائق")
                            kill_process_tree(ffmpeg_proc.pid)
                            ffmpeg_proc = None
                            is_streaming = False
                            was_streaming = False
                            current_status["live"] = False
                            current_status["pid"] = None
                            time.sleep(300)
                            ffmpeg_restart_count = 0
                            continue
                        time.sleep(10)

                    log("🟢 بدء بث جديد...")
                    if ffmpeg_proc:
                        kill_process_tree(ffmpeg_proc.pid)
                    ffmpeg_proc = start_stream(STREAM_KEY, stream_url)
                    if ffmpeg_proc:
                        is_streaming = True
                        was_streaming = True
                        consecutive_fails = 0
                        ffmpeg_restart_count = 0
                        current_status["live"] = True
                        current_status["pid"] = ffmpeg_proc.pid
                        current_status["start_time"] = time.strftime("%H:%M:%S")
            else:
                consecutive_fails += 1
                if was_streaming and consecutive_fails > 5:
                    log("⏹️ توقف البث")
                    if ffmpeg_proc:
                        kill_process_tree(ffmpeg_proc.pid)
                        ffmpeg_proc = None
                    is_streaming = False
                    was_streaming = False
                    consecutive_fails = 0
                    current_status["live"] = False
                    current_status["pid"] = None

            # تحديث الإحصائيات
            try:
                load1, load5, load15 = os.getloadavg()
                mem = psutil.virtual_memory()
                current_status["cpu_load"] = f"{load1:.2f} / {load5:.2f} / {load15:.2f}"
                current_status["ram"] = f"{mem.percent:.1f}%"
            except:
                pass

            if ffmpeg_proc and ffmpeg_proc.poll() is None:
                try:
                    p = psutil.Process(ffmpeg_proc.pid)
                    current_status["ffmpeg_cpu"] = f"{p.cpu_percent(interval=1):.1f}%"
                except:
                    current_status["ffmpeg_cpu"] = "?"
            else:
                current_status["ffmpeg_cpu"] = "—"

            current_status["last_check"] = time.strftime("%H:%M:%S")
            time.sleep(30)

        except Exception as e:
            log(f"💥 خطأ: {e}")
            time.sleep(30)

app = Flask(__name__)

@app.route("/")
def index():
    s = current_status
    status_emoji = "🔴" if s["live"] else "⚫"
    html = f"""
    <html dir="rtl">
    <head><meta charset="UTF-8"><title>مراقب البث</title>
    <meta http-equiv="refresh" content="15">
    <style>
        body {{ font-family: sans-serif; background: #0e1117; color: #eee; padding: 30px; }}
        .card {{ background: #1e222d; padding: 20px; border-radius: 12px; margin: 10px 0; }}
        h1 {{ color: #ff4b4b; }}
    </style></head>
    <body>
        <h1>📡 رادار بث {TIKTOK_USERNAME}</h1>
        <div class="card">
            <strong>الحالة:</strong> {status_emoji} {"المذيع يبث الآن!" if s["live"] else "متوقف"}
            <br>معرف العملية: {s.get("pid") or "—"}
            <br>بدء البث: {s.get("start_time") or "—"}
        </div>
        <div class="card">
            <strong>تحميل المعالج (كامل):</strong> {s["cpu_load"]}
            <br><strong>الذاكرة:</strong> {s["ram"]}
            <br><strong>🎯 استهلاك ffmpeg الفعلي:</strong> {s["ffmpeg_cpu"]}
            <br>آخر فحص: {s["last_check"]}
        </div>
        <div class="card">
            <h3>آخر سجلات النظام</h3>
            <pre style="color:#aaa; background:#000; padding:10px;">{open(MONITOR_LOG).read()[-2000:] if os.path.exists(MONITOR_LOG) else "لا يوجد سجل"}</pre>
        </div>
    </body>
    </html>
    """
    return html

if __name__ == "__main__":
    log("✅ بدء تشغيل المحرك + خادم المراقبة")
    t = threading.Thread(target=monitor_loop, daemon=True)
    t.start()
    app.run(host="0.0.0.0", port=7860, debug=False)