---
title: 'On'
emoji: 🚀
colorFrom: purple
colorTo: red
sdk: docker
pinned: false
app_port: 7860
---

# Reoo88/On — نفس محرك Tktktk (relay-v2.9-confirm)

سبيس ثانٍ لنفس المشروع: رصد تيك توك → FFmpeg → YouTube RTMPS.
**لا تسجيل. لا أرشيف. لا ملفات فيديو على القرص.**

```
TikTok LIVE
  → اكتشاف الحساب
  → مصدر مستقل لكل مذيع (H264/FLV أولاً)
  → FFmpeg (stream copy إن أمكن)
  → YouTube RTMPS (OAuth لكل حساب، أو مفتاح بيئة واحد فقط)
```

## سقف التزامن

`MAX_CONCURRENT_RELAYS=5` و `YOUTUBE_MAX_EVENTS=5` في الصورة.
عطل مذيع لا يوقف الباقين. مفتاح RTMPS البيئي واحد = ناشر واحد.

## تنبيه التشغيل جنبًا إلى جنب مع Tktktk

هذه نسخة ثانية من المحرك. إذا فُعّلت أتمتة OAuth هنا **وعلى** `Reoo88/Tktktk` بنفس قناة يوتيوب، قد يُفتح حدثان لنفس المذيع على نفس الحساب. شغّل الأتمتة في سبيس واحد لكل قناة، أو استخدم قناة/مفاتيح مختلفة.

المطلوب للتشغيل: `PASSWORD` (HTTP Basic، المستخدم `admin`). OAuth اختياري للعنوان؛ الفيديو يعمل بـ RTMPS.

`GET /health` عام. لا تضع توكنات في Git.
