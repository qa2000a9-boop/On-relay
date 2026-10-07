---
title: 'On'
emoji: 🚀
colorFrom: purple
colorTo: red
sdk: docker
pinned: false
app_port: 7860
---

# Reoo88/On — relay-v2.18-headroom

رصد TikTok LIVE → FFmpeg → YouTube RTMPS.
**لا تسجيل محلي، لا أرشيف فيديو، ولا ملفات فيديو على القرص.**

```text
TikTok LIVE
  → رصد مستقل لكل حساب
  → H.264/FLV أولًا
  → stream copy إن كان صالحًا
  → matchgop/x264 عند الحاجة فقط
  → YouTube RTMPS (OAuth لكل حساب، أو مفتاح بيئي واحد)
```

## الدخول

افتح واجهة الـSpace وأدخل قيمة Secret المسمى `PASSWORD`؛ اسم المستخدم الداخلي ثابت `admin`.
الواجهة العامة لا تعرض بيانات تشغيلية قبل الدخول. `GET /health` عام ومحدود بحالة الحياة والإصدار فقط، أما `/api/*` فمحمي.

> لا تلصق توكن Hugging Face في الواجهة، ولا تضع أي توكن أو كوكي أو مفتاح بث داخل Git.

## حدود الموارد الموصى بها لـ CPU Basic

الصورة تضبط:

- `MAX_CONCURRENT_RELAYS=4`: أربع عمليات نشر كحد أعلى.
- `YOUTUBE_MAX_EVENTS=4`: أربعة أحداث يوتيوب كحد أعلى.
- `YOUTUBE_LIGHT_MAX=2`: تحويلان x264 متزامنان كحد أقصى. أشبع CBR مع `veryfast` المورد (وسيط 99% من 2 vCPU)، وبقي `superfast` عند وسيط 85–91% وp95 ‏99–100% مع عودة إنذار YouTube؛ لذلك تستخدم الصورة `ultrafast` الذي كان أسرع محليًا `10.86x` مقابل `5.84x` لـ`superfast`. البقية تستخدم copy أو تنتظر.

قيمة `0` في Variables تعني بلا سقف، ومتغيرات إعدادات الـSpace تتقدم على قيم Dockerfile. للاستخدام الآمن اترك الحدين على `4`، وخفّضهما إلى `2` إذا كثرت مصادر HEVC/PK أو بقي CPU فوق 85%؛ لا تُبقِ تحويلين إذا أثبت القياس بعد `ultrafast` أن المورد ما زال مشبعًا.

## الاعتمادية

- إذا بقي خيط الإشراف حيًا ومات FFmpeg، يعيد watchdog تدويره بدل بقاء YouTube في `noData`.
- يميّز الحارس انسداد خرج RTMPS عن صمت TikTok: يحدّث عنوان الاستقبال أولًا، وبعد رفضين متتاليين يحوّل ذلك المذيع وحده إلى `matchgop` ثابت بدل عاصفة COPY/HLS.
- روابط المصدر الموقعة تُرصد من جديد، مع حارس صمت افتراضي 12 ثانية.
- للحساب الذي يلزم تثبيته منذ أول إطار: `YOUTUBE_FORCE_TRANSCODE_USERS=user1,user2` و`YOUTUBE_FORCE_TRANSCODE_MODE=matchgop`؛ يلتزم ذلك بسقف `YOUTUBE_LIGHT_MAX` ولا يعمّم الترميز على الجميع.
- مسار x264 يستخدم CBR فعليًا (`bitrate=minrate=maxrate` مع `nal-hrd=cbr`) لا CRF محدود الذروة؛ هذا يبقي معدل البيانات ثابتًا حتى في المشاهد الساكنة ويعالج السبب المقاس لتشخيص YouTube `videoIngestionStarved` الناتج عن هبوط الفيديو إلى معدل شبه صفري.
- الحماية من تكرار مذيع واحد ومن خلط مذيعين على مفتاح RTMPS بيئي واحد مفعلة.
- الحالة والتوكنات تحفظ في Storage Bucket المركب على `/data`؛ كوكيز TikTok المخزنة تُكتب بصلاحية `0600`.
- كوكي TikTok لا يُرسل إلى روابط CDN الموقعة خارج `tiktok.com`؛ طلبات الوسائط العامة تستعمل `Referer` فقط.
- سجلات الأحداث المهمة تذهب إلى stdout، بينما access log الدوري معطل لتسهيل التشخيص.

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
