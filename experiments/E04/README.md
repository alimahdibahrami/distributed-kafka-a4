# E04 — Partition key and order

پیش‌نیاز استقرار و smoke موفق روی namespace مستقل A4 است. هر اجرا یک run_id تازه دارد و گروه پیش‌فرض از پیشوند a4 استفاده می‌کند.

```bash
experiments/E04/run.sh runs/E04-review
experiments/E04/verify.sh runs/E04-review
experiments/E04/cleanup.sh runs/E04-review
```

انتظار: چند حساب با ترتیب مشخص، یک پارتیشن برای هر حساب و ترتیب ثبت آثار متناسب با offset.

ورودی‌ها در `fixtures/scenario.json` به همراه `source/a4/model.py` ساخته می‌شوند. شاهد اصلی `observations.json`، فرمان‌ها و خروجی خام در `commands.jsonl` و نتیجهٔ ماشین‌خوان در `result.json` است. ابزار verify همهٔ checks را از شواهد محاسبه می‌کند. گروه Analytics در پایان به تنظیم اولیه بازمی‌گردد. cleanup داده‌های قابل بررسی را نگه می‌دارد.
