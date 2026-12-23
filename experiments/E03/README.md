# E03 — Repeated event

پیش‌نیاز استقرار و smoke موفق روی namespace مستقل A4 است. هر اجرا یک run_id تازه دارد و گروه پیش‌فرض از پیشوند a4 استفاده می‌کند.

```bash
experiments/E03/run.sh runs/E03-review
experiments/E03/verify.sh runs/E03-review
experiments/E03/cleanup.sh runs/E03-review
```

انتظار: یک ارسال HTTP، delivery تکراری در offset متفاوت و ID conflict. خروجی ثابت و duplicate/quarantine قابل شمارش.

ورودی‌ها در `fixtures/scenario.json` به همراه `source/a4/model.py` ساخته می‌شوند. شاهد اصلی `observations.json`، فرمان‌ها و خروجی خام در `commands.jsonl` و نتیجهٔ ماشین‌خوان در `result.json` است. ابزار verify همهٔ checks را از شواهد محاسبه می‌کند. گروه Analytics در پایان به تنظیم اولیه بازمی‌گردد. cleanup داده‌های قابل بررسی را نگه می‌دارد.
