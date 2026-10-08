---
title: 'On'
emoji: 🚀
colorFrom: purple
colorTo: red
sdk: docker
pinned: false
app_port: 7860
---

# Reoo88/On — relay-v2.22-channel-confirmation

رصد TikTok LIVE → FFmpeg → YouTube RTMPS.
**لا تسجيل محلي، لا أرشيف فيديو، ولا ملفات فيديو على القرص.**

```text
TikTok H.264 أو H.265/FLV
  → FLVBridge: تحويل HEVC القديم إلى Enhanced RTMP hvc1
  → تمرير سجل SPS/PPS أو VPS/SPS/PPS المحدّث في الجلسة نفسها
  → FFmpeg stream copy للفيديو (من دون فك/ترميز) + تطبيع AAC فقط
  → جلسة YouTube RTMPS نفسها
```

## الدخول

افتح واجهة الـSpace وأدخل قيمة Secret المسمى `PASSWORD`؛ اسم المستخدم الداخلي ثابت `admin`.
الواجهة العامة لا تعرض بيانات تشغيلية قبل الدخول. `GET /health` عام ومحدود بحالة الحياة والإصدار فقط، أما `/api/*` فمحمي.

> لا تلصق توكن Hugging Face في الواجهة، ولا تضع أي توكن أو كوكي أو مفتاح بث داخل Git.

## تغيير قناة يوتيوب بعد تدوير Secrets

1. حدّث `GOOGLE_CLIENT_ID` و`GOOGLE_CLIENT_SECRET` و`YOUTUBE_REFRESH_TOKEN` للقناة المطلوبة.
2. اضغط **فحص OAuth والقناة**: تظهر القناة المفوضة الجديدة والقناة السابقة إن اختلفتا. الفحص لا يعتمد التبديل وحده.
3. اضغط **اعتماد القناة الجديدة فقط** وأكّد اسمها ومعرّفها، إن أردت تبديل الربط دون بدء بث؛ أو **تفعيل البث التلقائي** مع تأكيد القناة لبدء الأتمتة.

لا يحذف التبديل أحداث القناة السابقة ولا يعدّلها عبر YouTube API: يوقف مرسلاتها، يؤرشف قيودها محليًا مع معرّف قناتها، ويُسقط مصادرها ومفاتيح RTMPS المخزنة في الذاكرة. الاعتماد وحده يترك الأتمتة معطلة عند التبديل. تبقى الحماية من تغيّر القناة غير المؤكد مفعلة، ولا حاجة لحذف `youtube-api-state.json` أو تفريغ التخزين.

إصلاح الواجهة: نتيجة الفحص منفصلة الآن عن قناة السجل؛ التحديث الدوري لا يعيد اختيار القناة القديمة. يعاد فحص OAuth قبل الاعتماد/التفعيل، ويُرفض الطلب إذا لم يطابق التفويض معرّف القناة الذي أكّدته.

## كوكيز تيك توك

تُقبل قيمة `sessionid`، أو سطر `Cookie` كامل، أو تصدير الكوكيز بصيغة JSON. يستبعد محلل JSON الكوكيز المنتهية ونطاقات المواقع الأخرى ويختار كوكي `www.tiktok.com` الأكثر تخصيصًا عند تكرار الاسم. لا تُحفظ القيم في Git ولا تُعرض في الـAPI.

أسرار Hugging Face تتقدم على مخزن الواجهة: `TIKTOK_SESSIONID` يتقدم على `TIKTOK_COOKIES`. عند تدوير الجلسة، حدّث القيمتين إلى سطر الكوكيز الجديد نفسه، أو احذف السر القديم `TIKTOK_SESSIONID` واكتفِ بـ`TIKTOK_COOKIES`؛ لا تترك سرًا قديمًا يحجب الكوكيز الجديدة. تاريخ `sid_guard` تقديري، والقبول الفعلي تقرره تيك توك وقد تنتهي الجلسة قبل هذا التاريخ.

## حدود الموارد الموصى بها لـ CPU Basic

الصورة تضبط:

- `MAX_CONCURRENT_RELAYS=4`: أربع عمليات نشر كحد أعلى.
- `YOUTUBE_MAX_EVENTS=4`: أربعة أحداث يوتيوب كحد أعلى.
- `YOUTUBE_LIGHT_MAX=0` و`YOUTUBE_AUTO_TRANSCODE=0`: لا تحويل فيديو في المسار الافتراضي. H.264 يُنسخ كما هو، وH.265 يُحمل بـEnhanced RTMP `hvc1`. يبقى كود x264 القديم خيار تشغيل يدويًا فقط ولا يدخل في إصلاح تبدل سجلات المفكك.

متغيرات إعدادات الـSpace تتقدم على Dockerfile. اترك سقفي الناشرين/الأحداث على `4`، وراقب الشبكة وحكم YouTube؛ كلفة stream copy وAAC أقل كثيرًا من تحويلي x264 اللذين سبق أن أشبعا موردي CPU.

## الاعتمادية

- تغيّر `AVCDecoderConfigurationRecord` أو `HEVCDecoderConfigurationRecord` لا يرمي `FormatChanged` ولا يقتل FFmpeg: يمر السجل الجديد قبل الإطار الذي يحتاجه عبر RTMPS المفتوح نفسه.
- `FLVBridge` يحافظ على بايتات الصورة وCTS، ويصل أزمنة DTS عند تجديد رابط HTTP-FLV من دون رأس FLV ثانٍ. سجل جديد كامل يحل محل السابق؛ لا تُخلط مجموعات قد تحمل IDs متعارضة.
- FFmpeg 7 ينقل تغيير extradata من demuxer إلى muxer ويعيد كتابة SequenceStart؛ يثبت الاختبار الحتمي ذلك لـH.264 وH.265.
- يسجل `stream_monitor.py` أحداث `CODEC_CHANGE` و`RESOLUTION_CHANGE` و`BITRATE_CHANGE` و`KEYFRAME_CHANGE` و`SOURCE_CHANGE` و`RECONNECT` و`CONNECTION_ERROR` و`YOUTUBE_HEALTH` في `logs/stream_events.json` داخل Storage Bucket، من دون وسائط أو روابط أو مفاتيح.
- إذا صمت رابط الجودة المثبت وبقي TikTok يعيد الرابط نفسه، يختار الجسر أقرب FLV أقل جودة من عائلة الترميز نفسها ويدخله في FFmpeg/RTMP المفتوح بدل ترك YouTube يتوقف. لا يقطع مصدرًا منخفضًا يعمل لمجرد تحسين الدقة؛ يعيد الجودة المفضلة فقط عند تجديد طبيعي لاحق بعد استقرار افتراضي قدره 300 ثانية (`YOUTUBE_SOURCE_UPGRADE_SECONDS`).
- يمكن قراءة آخر الأحداث من المسار المحمي `GET /api/stream-events?limit=200&broadcaster=user`، والملف محدود افتراضيًا إلى 10,000 سجل وصلاحيته `0600`.
- إذا بقي خيط الإشراف حيًا ومات FFmpeg لسبب آخر، يعيد watchdog تدويره بدل بقاء YouTube في `noData`.
- روابط المصدر الموقعة تُرصد من جديد، مع حارس صمت افتراضي 12 ثانية. تُسحب صحة YouTube كل 20 ثانية أثناء الحدث وتدخل السجل. الوضع الافتراضي يمنع تحويل الفيديو؛ خيارات `matchgop` القديمة لا تعمل إلا إذا فعّلها المشغل ورفع `YOUTUBE_LIGHT_MAX` عمدًا.
- الحماية من تكرار مذيع واحد ومن خلط مذيعين على مفتاح RTMPS بيئي واحد مفعلة.
- الحالة والتوكنات تحفظ في Storage Bucket المركب على `/data`؛ كوكيز TikTok المخزنة تُكتب بصلاحية `0600`.
- كوكي TikTok لا يُرسل إلى روابط CDN الموقعة خارج `tiktok.com`؛ طلبات الوسائط العامة تستعمل `Referer` فقط.
- سجلات الأحداث المهمة تذهب إلى stdout، بينما access log الدوري معطل لتسهيل التشخيص.

> **حد معروف:** تبدل المقاس/الـprofile داخل **الترميز نفسه** مدعوم ومختبر. أما تبدل H.264↔H.265 على track واحد فيمثله الجسر بايتيًا من دون رمي استثناء، لكن FFmpeg 7 ينشئ له `AVStream` متأخرًا لا يدخل في خريطة الخرج المفتوحة. لذلك تُثبّت سياسة المصدر الترميز نفسه عند تجديد الرابط ولا تدّعي تبدلًا سلسًا بين codecين؛ دعمه الحقيقي يحتاج ناشر RTMP tag-level أو مسار Enhanced-RTMP متعدد المسارات واختبار قبول YouTube، لا دمج SPS/PPS ولا إعادة تشغيل مخفية.

## تنبيه التشغيل جنبًا إلى جنب

إذا فُعّلت أتمتة OAuth هنا **وعلى** `Reoo88/Tktktk` بالقناة نفسها، قد يفتح التطبيقان حدثين للمذيع نفسه. شغّل الأتمتة في Space واحد لكل قناة، أو استخدم قنوات/مفاتيح مختلفة.

## تحقق محلي

```bash
PASSWORD=test DATA_DIR="$(mktemp -d)" sh verify.sh
```

تفاصيل التشخيص، الأدلة، المخاطر، وخطة التشغيل: [`AUDIT_AR.md`](./AUDIT_AR.md).

## Privacy Policy & Terms

This application uses YouTube API Services to allow authenticated users to broadcast live content to their own YouTube channels.
- By using this app, users agree to be bound by the [YouTube Terms of Service](https://www.youtube.com/t/terms) and [Google Privacy Policy](https://www.google.com/policies/privacy).
- We do not store or share personal user data with third parties.
