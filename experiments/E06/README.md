# E06 — Offset restart

پیش‌نیاز استقرار و smoke موفق روی namespace مستقل A4 است. هر اجرا یک run_id تازه دارد و گروه پیش‌فرض از پیشوند a4 استفاده می‌کند.

```bash
experiments/E06/run.sh runs/E06-review
experiments/E06/verify.sh runs/E06-review
experiments/E06/cleanup.sh runs/E06-review
```

انتظار: توقف کامل گروه Analytics، ثبت offset فعلی و reset یک پارتیشن، مشاهده replay و ثابت‌ماندن آثار.

ورودی‌ها در `fixtures/scenario.json` به همراه `source/a4/model.py` ساخته می‌شوند. شاهد اصلی `observations.json`، فرمان‌ها و خروجی خام در `commands.jsonl` و نتیجهٔ ماشین‌خوان در `result.json` است. ابزار verify همهٔ checks را از شواهد محاسبه می‌کند. گروه Analytics در پایان به تنظیم اولیه بازمی‌گردد. cleanup داده‌های قابل بررسی را نگه می‌دارد.
