# تقرير تدقيق وإصلاح Space `Reoo88/On`

**التاريخ:** 2026-10-06 — **النسخة المدققة قبل الإصلاح:** `9f1a134` — **النسخة الجديدة:** `relay-v2.18-headroom`

> هذا تقرير تقني وتشغيلي، وليس وعدًا بمنع كل عطل مستقبلي. TikTok وYouTube وHugging Face خدمات خارجية تتغير دون تحكم المشروع؛ الهدف هو منع الأعطال المعروفة، كشف الأعطال الجديدة بسرعة، والتعافي الآمن دون إنشاء أحداث مكررة.

## 1. الخلاصة التنفيذية

كان الـSpace يبني ويعمل، لكن وُجد عطل إنتاج حقيقي: حدث YouTube بقي `live/noData` بينما خيط الإشراف حي وعملية FFmpeg ميتة. ظل الحساب المتأثر بلا PID وبلا خرج أكثر من 14 دقيقة، ولم يظهر السبب في Container Logs لأن سجل التطبيق كان داخل الذاكرة فقط، بينما access log كان يملأ السجل بطلبات اللوحة كل خمس ثوانٍ.

السبب الجذري كان في جدولة مدير YouTube: `restart_dead_senders()` كانت داخل فرع `else`. نوم المدير كان ينتهي غالبًا عند موعد الفحص الكامل تمامًا، فيدخل فرع `tick()` في كل دورة ولا ينفذ حارس المرسل الميت. لذلك لم يكن «خيط حي + FFmpeg ميت» يُعاد تدويره.

كما ظهر أن رسالة `401 Unauthorized` عند فتح رابط الـSpace ليست فشل بناء؛ كانت نتيجة حماية HTTP Basic على `/` داخل iframe. المتصفح لا يعرض تجربة دخول مناسبة هناك، فبدت الواجهة معطلة.

تم إصلاح المشكلتين، وإصلاح عطل JavaScript كان يوقف تحديث اللوحة بسبب غياب العنصرين `#ncpu` و`#nram`، وتشديد الخصوصية والسجلات والتبعيات والاختبارات.

## 2. الأدلة المقاسة من التشغيل الحقيقي

### حالة المنصة والبناء

- Hugging Face API: الحالة `RUNNING`، العتاد `cpu-basic`، والمنفذ `7860` جاهز.
- Build logs: اكتمل بناء commit `9f1a134` بنجاح ولم يوجد Build Error.
- Container logs التي سُحبت عبر API: 632 سطرًا تقريبًا؛ معظمها طلبات لوحة دورية، بلا traceback أو exception ظاهر.
- `/` و`/?logs=container` أعادا `401` لأن middleware كان يحمي الصفحة نفسها.

### عطل البث الحقيقي

أُخذت ثلاث عينات متباعدة 20 ثانية من `/health` قبل الإصلاح:

- حدثان YouTube مفتوحان، لكن Relay فعلي واحد فقط.
- الحساب السليم: PID موجود، `source_age≈0`، والخرج يتقدم.
- الحساب المتعطل: `youtube_health=noData`، لا PID، `output_seconds=0`، وعمر آخر مصدر ارتفع من نحو 804 إلى 844 ثانية دون تعافٍ.
- CPU كان منخفضًا؛ لذلك لم يكن العطل اختناق CPU أو OOM.

هذه الحالة طابقت مسارًا برمجيًا محددًا: thread حي، FFmpeg ميت، و`restart_dead_senders()` لا تُستدعى بسبب نمط نوم الحلقة.

## 3. الإصلاحات المطبقة

### 3.1 إصلاح noData الدائم

في `youtube_manager.py`:

1. تشغيل `restart_dead_senders()` بعد **كل** مرور للمدير، سواء نُفذ `tick()` أم لا.
2. اعتبار الحالة «غير سليمة» إذا مات FFmpeg حتى لو بقي thread حيًا؛ عندها يستيقظ المدير كل ثانيتين بدل انتظار scan كامل.
3. التفريق بين:
   - مشرف جديد ما زال يفحص المصادر: مهلة آمنة افتراضيًا 120 ثانية.
   - مشرف سبق أن استقبل وسائط ثم فقد FFmpeg: إعادة تدوير بعد 5 ثوانٍ.
4. إذا لم يخرج thread خلال 3 ثوانٍ بعد وضع stop وإنهاء FFmpeg، يُفصل قيده الميت من `senders` و`RelayHub`. stop flag يمنع الخيط القديم من بدء إرسال جديد عند رجوع القراءة الشبكية.

متغيرات الضبط الاختيارية:

- `YOUTUBE_DEAD_FFMPEG_RECYCLE_SECONDS=5`
- `YOUTUBE_SUPERVISOR_START_SECONDS=120`

### 3.2 حل 401 داخل واجهة Hugging Face

- أصبحت `/` تعرض shell دخول آمنًا بدل JSON خام `Unauthorized`.
- يُدخل المشغّل قيمة Secret `PASSWORD` في النموذج؛ اسم المستخدم الداخلي `admin`.
- النموذج يرسل Basic Authorization إلى `/api/*`، ولا يضع السر في URL أو Git.
- بيانات التشغيل وعمليات التعديل تبقى محمية؛ الصفحة العامة لا تحمل بيانات حساسة.
- التخزين في `sessionStorage` خاص بعمر التبويب، مع زر خروج.

### 3.3 إصلاح اللوحة

- إضافة العنصرين المفقودين `#ncpu` و`#nram`؛ غيابهما كان يرمي JavaScript TypeError بعد كل refresh.
- عرض السقف المفتوح `0` كـ `∞` بدل `?`.
- إيقاف polling عندما تكون الصفحة مخفية، وتخفيفه من 5 إلى 10 ثوانٍ.

### 3.4 الخصوصية والأمان

- `/health` أصبح لiveness محدودًا: status/application/monitor/version فقط.
- أسماء الحسابات، room IDs، أخطاء البث، وحالة YouTube تبقى في `/api/health` و`/api/state` المحميين.
- `Cache-Control: no-store` وCSP و`nosniff` و`Referrer-Policy: no-referrer` وPermissions Policy.
- ملف التوافق القديم `tokens.json` يكتب بصلاحية `0600` بعد كل استبدال.
- لم تُعثر على أسرار hard-coded في الملفات المتتبعة.

### 3.5 سجلات قابلة للتشخيص

- أحداث التطبيق المهمة تُرسل إلى stdout بعد إخفاء URLs والحقول الشبيهة بالتوكنات.
- access log الدوري لـUvicorn معطل؛ لا يعود السجل ممتلئًا بطلبين كل خمس ثوانٍ.
- تبقى رسائل FFmpeg المصنفة مخفية الروابط والمفاتيح.

### 3.6 قابلية إعادة البناء

تم تثبيت التبعيات المباشرة بدل نطاقات مفتوحة:

- `fastapi==0.142.2`
- `uvicorn==0.54.0`
- `curl_cffi==0.16.3`
- `pydantic==2.13.5`

هذا يمنع Factory Rebuild مستقبليًا من جلب إصدار جديد تلقائيًا وتغيير السلوك دون commit.

### 3.7 حدّ أمان كوكي TikTok عند مصادر CDN

أظهر التحقق الحي بعد نشر الإصلاح الأساسي أن `@ahmadbarbooka22` استمر أكثر من 120 ثانية، بينما كان مصدر `@strongarmor` يصمت بعد 10–13 ثانية ثم يتعافى بالحارس. أثبت فحص مستقل أن الحساب مباشر وأن أول FLV عام سلّم بيانات أكثر من 12 ثانية؛ لذلك لم يكن التفسير البسيط «الحساب غير مباشر» كافيًا.

كشف تتبع طلبات الوسائط أن التطبيق كان يضيف كوكي `sessionid` يدويًا إلى روابط CDN موقعة خارج نطاق TikTok، مثل `tiktokcdn-us.com`. المتصفح لا يرسل كوكي نطاق `tiktok.com` إلى تلك المضيفات. هذا تسريب صلاحية غير لازم، وقد يغير تعامل حافة CDN مع رابط عام؛ لكنه **فرضية سببية** لمشكلة الصمت إلى أن يؤكدها رصد النسخة المنشورة.

أضيفت سياسة مركزية صغيرة:

- مضيف `tiktok.com` الحقيقي أو نطاقه الفرعي فقط يمكنه استلام ترويسات الحساب.
- روابط CDN لا تستلم إلا `Referer` العام، ولا تستدعي أصلًا دالة تحميل الكوكي.
- السياسة نفسها مطبقة على فتح FLV الأول، وإعادة إرفاق المصدر، وHLS/FFmpeg، وفحوص المدير و`ffprobe`.
- أسماء شبيهة مثل `tiktok.com.attacker.example` لا تتجاوز فحص حدود النطاق، ولا يسمح للمصدر بفرض ترويسة `Host`.

### 3.8 فصل عطل المصدر عن انسداد خرج YouTube

بعد نشر `6536328` تحسن `@strongarmor` إلى **540.6 ثانية** متصلة على الأقل بعد التعافي، لكن `@ahmadbarbooka22` عمل **300 ثانية** ثم عاد إلى دورات 10–13 ثانية. أظهر stderr الحقيقي السطر `Error opening output files: End of file`. وفي المقابل سلّم أول FLV للحسابين بيانات متصلة 90 ثانية في اختبارات مستقلة متكررة، ومنها HTTP/1.1. هذا الدليل غيّر التشخيص: عندما يتعطل فتح/كتابة RTMPS يتوقف FFmpeg عن قراءة `stdin`، فيمتلئ الأنبوب ويكبر عمر عداد المصدر **كنتيجة**؛ الاعتماد على العمر وحده كان يتهم TikTok خطأً، يقفز إلى HLS غير صالح، ولا يصل إلى علاج جهة YouTube.

الإصلاح النهائي يتبع تسلسلًا محدودًا بدل إعادة التشغيل العمياء:

1. يميز stderr وانسداد أنبوب FFmpeg عطل **output** عن صمت **source**.
2. لا يمسح روابط TikTok ولا ينتقل إلى HLS إذا كان الدليل من خرج RTMPS.
3. عند أول رفض خرج مؤكد يعيد قراءة عنوان الاستقبال والمفتاح الحاليين من YouTube API.
4. عند الرفض الثاني، ومع ثبوت وصول بايتات المصدر، يحوّل ذلك المذيع وحده إلى `matchgop`: H.264/AAC، كانفس ثابت، CFR، GOP مغلق وIDR كل ثانيتين؛ وهي صيغة YouTube الموثقة بدل تكرار `copy` الذي ترفضه الحافة.
5. يمكن فرض هذا الوضع منذ أول إطار لحساب معروف الحساسية عبر `YOUTUBE_FORCE_TRANSCODE_USERS`، مع احترام `YOUTUBE_LIGHT_MAX` حتى لا يتحول علاج مذيع إلى اختناق كل المذيعين.
6. عولج أيضًا شكل TikTok الحالي الذي يعيد `hls_pull_url` كسلسلة واحدة؛ كان استدعاء `.items()` عليها يسقط fallback كله.

هذه السياسة لا تدّعي منع انقطاع TikTok/YouTube/Hugging Face الخارجي بنسبة مطلقة، لكنها تمنع نمط الانقطاع الداخلي المقاس: إعادة `copy` كل 10 ثوانٍ مع تشخيص الطرف الخطأ.

### 3.9 CBR حقيقي بعد حكم YouTube المباشر

في تشغيل الإنتاج للنسخة `2211b63` استعاد الحسابان القبول واستمر `@strongarmor` **1380.4 ثانية** و`@ahmadbarbooka22` **1439.6 ثانية** على الأقل بلا إعادة تشغيل FFmpeg. لكن واجهة YouTube نفسها سجلت للحسابين `videoIngestionStarved [error] Video output low`، وهو حكم صريح بأن المشاهد قد يتعرض للتخزين المؤقت؛ لذلك لا تكفي عبارة «العملية ما زالت حية» للحكم بالنجاح.

كشف قياس محلي للأمر نفسه أن الجمع بين `-crf 22` و`-b:v 4500k -maxrate 4500k` لم يكن CBR: مشهد ساكن 720x1280/30 خرج عند **14.12 kbit/s** فقط، رغم أن رأس FFmpeg كان يطبع 4500 kbit/s. بعد إزالة CRF وإضافة `-minrate 4500k` و`nal-hrd=cbr:force-cfr=1` خرج القياس نفسه عند **4443.72 kbit/s**. هذه ليست زيادة اسمية للرقم، بل filler موثق داخل H.264 يحافظ على معدل النقل عند المشاهد الساكنة. يطابق ذلك توجيه YouTube الرسمي بأن ترميز البث الحي يكون CBR، ويبقي 4.5 Mbit/s فوق الحد الأدنى الرسمي لـH.264 ‏720p/30.

لكن الرصد بعد نشر CBR لم يسمح باعتباره العلاج الكامل: عاد `videoIngestionStarved` للحسابين. كشف endpoint المقاييس الرسمي للـSpace أثناء عمل التحويلين **928 عينة**: وسيط CPU ‏**99%**، وp95 ‏**101%**، وقمة **104%**؛ أي أن حصتي CPU كانتا مشبعتين فعلًا، بينما بقيت الذاكرة بعيدة عن الحد. هذا دليل مباشر على أن مورد الترميز — لا قيمة bitrate الاسمية وحدها — كان يخنق التسليم.

جُرّب `superfast` لأنه خفض زمن قياس x264 المحلي نحو 25% (`4.40x` إلى `5.84x`)، لكن حكم الإنتاج كان أوضح: أول نافذة 15 دقيقة بقي وسيط CPU فيها **91%** وp95 ‏**100%**، والنافذة التالية وسيطها **85%** وp95 ‏**99%**، ثم عاد `videoIngestionStarved` لأحمد. لذلك لا يُسمى هذا headroom. انتقل الافتراضي إلى `ultrafast`، الذي بلغ **10.86x** محليًا (أسرع 46% من `superfast`) مع إبقاء CBR/GOP/المقاس ثابتة. هذا preset يخرج H.264 Constrained Baseline بدل High، وهو مدعوم لدى YouTube لكنه أقل كفاءة ضغطًا؛ المقايضة مقصودة لأن المصدرين المقاسين أصلهما نحو 1 Mbit/s بينما الخرج 4.5 Mbit/s، ولأن صورة أقل كفاءة أفضل من تخزين مؤقت وانقطاع. يجب أن يؤكد الرصد الحي بقاء CPU دون 85% واختفاء تشخيص YouTube؛ وإلا فالخيار الصادق هو عتاد CPU Upgrade أو تحويل واحد، لا مزيد من التعديلات التخمينية.

لم تُضف primary/backup أو `tee` في هذه المرحلة: لا يعالج مسار احتياطي نقص البيانات إذا كانت النسختان من المرمّز نفسه ناقصتين، كما أن نشره من دون تحقق metadata واختبار موارد سيزيد التعقيد والمخاطر بلا دليل سببي.

## 4. سياسة أقل ترميز ممكن

السياسة الصحيحة ليست «منع الترميز دائمًا»، بل:

1. H.264/FLV صالح ومستقر → `copy` بلا x264.
2. HEVC أو تبدل مقاس/PK أو تشخيص YouTube مثل `gopSizeLong/noData` → `matchgop` عند الحاجة.
3. `YOUTUBE_LIGHT_MAX=2` → تحويلان x264 كحد أقصى للحسابين المقاسين؛ `veryfast` أشبع المورد و`superfast` بقي عند p95 ‏99–100%، لذلك يستخدمان `ultrafast` ولا يسمحان بتحويل ثالث.
4. `MAX_CONCURRENT_RELAYS=4` و`YOUTUBE_MAX_EVENTS=4` → أربعة ناشرين كحد أعلى، مع افتراض أن أغلبهم copy.
5. إذا استمر CPU فوق 85% ثلاث دقائق أو كثرت مصادر HEVC، خفض الحدين إلى 2 بدل خفض الجودة عشوائيًا.

لا يُنصح بإجبار `copy` لمصدر HEVC فقط لتوفير CPU؛ YouTube يوثق أن H.264 هو الترميز المدعوم في تشخيص `videoCodec`، وأن `gopSizeLong` يسبب buffering. التحويل المقيد لمصدر غير صالح أفضل من بث قليل CPU لكنه غير قابل للمشاهدة.

## 5. اختبارات حقيقية ومحاكاة واقعية

نفذ `verify.sh` بعد الإصلاح النهائي، والنتيجة **289/289** فحصًا ناجحًا:

- فحص بنيوي واحد يؤكد غياب التسجيل وواجهة تنزيل الفيديو.
- 25 فحص تزامن وعزل حسابات.
- 28 regression للدخول والخصوصية وحدود الكوكي وفصل عطل RTMPS عن جوع المصدر والتحويل المستهدف.
- 82 فحص relay/API/UI، منها قبول شكل HLS النصي الحالي وتثبيت إعداد الحساب المقاس في صورة التشغيل.
- 40 فحص completion، منها FFmpeg حقيقي ومقارنة مهلات الصمت 12/30/45 ثانية.
- 37 فحص watchdog بشبكة HTTP محلية وFFmpeg حقيقي، بما في ذلك الصمت، الإغلاق، cleanup، وعدم تسريب الروابط، وفرض CBR الحقيقي بلا CRF متعارض.
- 76 فحص lifecycle، منها source stall → cleanup → re-observe → session جديدة، استئناف حدث YouTube نفسه، حدود التزامن، 403، offline، HLS fallback، وعدم تراكم العمليات.

فحوص إضافية:

- `compileall`: ناجح.
- Ruff للأخطاء الحرجة/الأسماء غير المعرفة: ناجح.
- `pip check`: ناجح.
- `pip-audit -r requirements.txt`: لا توجد ثغرات معروفة في تبعيات التطبيق المثبتة وقت التدقيق.
- فحص أسرار الملفات المتتبعة: لا توجد مطابقة لتوكن HF أو Google secret أو private key.

الاختبارات المحلية لا تدّعي أنها YouTube/TikTok حقيقيان؛ الدليل الحي المستخدم لتشخيص العطل جاء من الـSpace الجاري، بينما اختبارات FFmpeg/network محلية وحقيقية وليست mocks للعملية.

## 6. إعدادات Hugging Face الموصى بها

### Variables

| المفتاح | القيمة | السبب |
|---|---:|---|
| `MAX_CONCURRENT_RELAYS` | `4` | يمنع عدد عمليات غير محدود |
| `YOUTUBE_MAX_EVENTS` | `4` | يطابق سقف الناشرين |
| `YOUTUBE_LIGHT_MAX` | `2` | يسمح بتحويل الحسابين المقاسين مع `ultrafast` ويمنع تحويلًا ثالثًا؛ الإعدادان الأبطأ أشبعا CPU |
| `YOUTUBE_FORCE_TRANSCODE_USERS` | `ahmadbarbooka22,strongarmor` | كلاهما أظهر رفض خرج بعد copy؛ التثبيت من أول إطار يمنع دورات التجربة أمام المشاهد |
| `YOUTUBE_FORCE_TRANSCODE_MODE` | `matchgop` | H.264/AAC/GOP ثابت مع إبقاء مقاس هذا الحدث مقفولًا |
| `YOUTUBE_X264_PRESET` | `ultrafast` | يوفر headroom؛ `superfast` بقي عند p95 ‏99–100% وأعاد إنذار جوع الفيديو |
| `YOUTUBE_DAILY_BUDGET` | اترك القيمة الحالية المدروسة | منع استنزاف API |

القيمة `0` تعني بلا سقف وتتقدم على Dockerfile؛ لذلك يجب ألا تبقى في Settings حتى لو كان Dockerfile يقول 4.

### Secrets

المفاتيح المطلوبة الموجودة بالاسم الصحيح:

- `PASSWORD`
- `GOOGLE_CLIENT_ID`
- `GOOGLE_CLIENT_SECRET`
- `YOUTUBE_REFRESH_TOKEN`
- `TIKTOK_SESSIONID` أو `TIKTOK_COOKIES`

لا حاجة إلى `YOUTUBE_STREAM_KEY` إذا كانت أتمتة OAuth تنشئ stream مستقلًا لكل حساب. مفتاح RTMPS بيئي واحد لا يجوز استخدامه لعدة مذيعين متزامنين.

## 7. مراقبة وتشغيل يومي قليل التدخل

### إنذارات حرجة

- حدث YouTube `live` مع `relay_pid=null` لأكثر من 30 ثانية.
- `youtube_health=noData` لأكثر من 60 ثانية.
- `source_age>20s` بينما الحساب LIVE.
- `youtube_manager=stopped` أو monitor متوقف.
- انتهاء TikTok `sid_guard` خلال أقل من ساعة.

### إنذارات تحذيرية

- CPU فوق 85% من الحصة ثلاث دقائق.
- `videoIngestionStarved` أو `bitrateLow` مستمر أكثر من دقيقتين.
- ثلاث عمليات إغلاق مبكر متتالية من وجهة YouTube.

### Runbook

1. افحص Container Logs وابحث عن `[WATCHDOG]` و`[RESTART]` و`[CLEANUP]`.
2. من اللوحة، قارن `relay_alive/PID` مع `youtube_health` و`source_age`.
3. إذا التوكن 401/403: حدّث TikTok Secret؛ لا تعدّل الكود.
4. إذا YouTube 403 `concurrentBroadcastsExceedLimit`: أغلق الحدث الزائد في Studio؛ لا تكرر POST.
5. إذا CPU مرتفع: خفض `MAX_CONCURRENT_RELAYS` و`YOUTUBE_MAX_EVENTS` إلى 2، واترك `YOUTUBE_LIGHT_MAX=1`.
6. إذا build فشل بعد تحديث تبعية: ارجع إلى آخر commit ناجح؛ التبعيات الآن pinned لتقليل هذا الاحتمال.

## 8. ما لا يمكن ضمانه برمجيًا

- TikTok ليس API بث عامة مستقرة لهذا الاستخدام؛ قد يغير schema أو signatures أو يمنع IP مركز البيانات.
- كوكيز TikTok تنتهي وقد تحتاج تحققًا بشريًا.
- YouTube يفرض quota وصلاحيات وحدود بث متزامن؛ 403 دائم لا يعالج بإعادة المحاولة السريعة.
- انقطاع Hugging Face أو إعادة تشغيل الحاوية خارج سيطرة التطبيق.
- stream copy يعتمد على صحة codec/GOP/timestamps الواردة؛ عند عدم صحتها يلزم ترميز محدود.

التصميم بعد الإصلاح يعالج هذه الحالات بمبدأ: **fail visible، لا تكرار أحداث، لا تسريب أسرار، وتعافٍ تلقائي حين يكون التعافي آمنًا**.

## 9. مصادر رسمية وتجارب مطورين

- [Hugging Face — Docker Spaces: الأسرار، UID 1000، والمنفذ والتخزين](https://huggingface.co/docs/hub/spaces-sdks-docker)
- [Hugging Face — Spaces Overview: الموارد وSecrets/Variables](https://huggingface.co/docs/hub/spaces-overview)
- [Hugging Face — إدارة Space وقراءة build/run logs برمجيًا](https://huggingface.co/docs/huggingface_hub/main/en/guides/manage-spaces)
- [تجربة مطورين: سحب logs عبر JWT/SSE](https://github.com/huggingface/huggingface_hub/issues/2667)
- [تجربة مطورين: Container logs قد تعرض startup فقط رغم عمل التطبيق](https://discuss.huggingface.co/t/docker-space-runs-normally-but-run-logs-only-show-application-startup-banner-no-container-stdout-stderr/173988)
- [تجربة مطورين: مشاكل iframe/خصوصية المتصفح مع مصادقة Spaces](https://discuss.huggingface.co/t/persistent-404-on-docker-space-app-port-routing-seems-to-be-ignored-user-josejar/159665)
- [YouTube LiveStreams: streamStatus وhealthStatus وnoData](https://developers.google.com/youtube/v3/live/docs/liveStreams)
- [YouTube: أنواع مشاكل الصحة مثل gopSizeLong وvideoIngestionStarved وvideoCodec](https://developers.google.com/youtube/v3/live/docs/liveStreams/health_status_messages)
- [YouTube Help: RTMPS، CBR، H.264/AAC، وkeyframe كل ثانيتين وبحد أقصى 4](https://support.google.com/youtube/answer/2853702?hl=en)
- [تجارب مشغلي OBS: RTMP WriteN/قطع YouTube بعد دقائق ثم reconnect](https://obsproject.com/forum/threads/rtmp-errors-streaming-to-youtube.135130/)
- [YouTube: دورة البث وشرط streamStatus=active قبل transition](https://developers.google.com/youtube/v3/live/life-of-a-broadcast)
- [YouTube: أخطاء transition وحدود البث المتزامن](https://developers.google.com/youtube/v3/live/docs/liveBroadcasts/transition)
- [FFmpeg Protocols: rw_timeout وإعادة اتصال HTTP وRTMPS](https://ffmpeg.org/ffmpeg-protocols.html)
- [تجربة مستخدم FFmpeg: استخدام rw_timeout لحل input timeout](https://ffmpeg.org/pipermail/ffmpeg-user/2019-June/044682.html)
